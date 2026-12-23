package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
	"bnema.dev/vev/internal/usecase/agentactivity"
)

// newBubbleClock is a MockClock whose timers run on the bubble's fake time, so
// a blocking receive advances to the next one.
//
//testpolicy:realtime fake-time helper called only from synctest bubbles
func newBubbleClock(t *testing.T) *portsmocks.MockClock {
	t.Helper()
	clock := portsmocks.NewMockClock(t)
	clock.EXPECT().Now().RunAndReturn(time.Now).Maybe()
	clock.EXPECT().NewTimer(mock.Anything).RunAndReturn(func(delay time.Duration) ports.Timer {
		real := time.NewTimer(delay)
		timer := portsmocks.NewMockTimer(t)
		timer.EXPECT().C().Return(real.C).Maybe()
		timer.EXPECT().Stop().RunAndReturn(real.Stop).Maybe()
		return timer
	}).Maybe()
	return clock
}

type catalogueConn struct {
	tr     *portsmocks.MockServerConnection
	frames chan []byte
	// input ends the pending ReceiveClient, as a client message or EOF does.
	input  chan error
	closed chan struct{}
}

func newCatalogueConn(t *testing.T, sendErr error) *catalogueConn {
	t.Helper()
	c := &catalogueConn{
		tr:     portsmocks.NewMockServerConnection(t),
		frames: make(chan []byte, 16),
		input:  make(chan error, 1),
		closed: make(chan struct{}),
	}
	var once sync.Once
	c.tr.EXPECT().ReceiveClient().RunAndReturn(func() (protocol.ClientMessage, error) {
		select {
		case err := <-c.input:
			return nil, err
		case <-c.closed:
			return nil, io.EOF
		}
	}).Maybe()
	c.tr.EXPECT().SendServer(mock.Anything).RunAndReturn(func(message protocol.ServerMessage) error {
		if update, ok := message.(protocol.CatalogueUpdate); ok && sendErr == nil {
			c.frames <- update.Catalog
		}
		return sendErr
	}).Maybe()
	c.tr.EXPECT().Close().RunAndReturn(func() error {
		once.Do(func() { close(c.closed) })
		return nil
	}).Maybe()
	return c
}

func (c *catalogueConn) next(t *testing.T) catalogue.RemoteCatalog {
	t.Helper()
	var out catalogue.RemoteCatalog
	require.NoError(t, json.Unmarshal(<-c.frames, &out))
	require.NoError(t, catalogue.ValidateRemoteCatalog(out))
	return out
}

//testpolicy:realtime fake-time helper called only from synctest bubbles
func (c *catalogueConn) requireQuiet(t *testing.T, window time.Duration) {
	t.Helper()
	select {
	case frame := <-c.frames:
		t.Fatalf("unexpected catalogue update: %s", frame)
	case <-time.After(window):
	}
}

// startCatalogueWatch serves a watch over one session with one tab and returns
// once the first document arrived.
func startCatalogueWatch(t *testing.T, interval time.Duration) (*Daemon, *session, *catalogueConn, func()) {
	t.Helper()
	d := newTestDaemon(t, nil, newBubbleClock(t))
	sess := newPreviewSession(t, d, "tab-1")
	conn := newCatalogueConn(t, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.serveCatalogueWatch(conn.tr, protocol.CatalogueWatch{MinInterval: interval})
	}()
	start := time.Now()
	first := conn.next(t)
	require.Zero(t, time.Since(start), "the first document is immediate")
	require.Len(t, first.Sessions, 1)
	synctest.Wait()
	return d, sess, conn, func() {
		conn.input <- io.EOF
		<-done
		require.Empty(t, *d.catalogueWatchers.list.Load(), "the watch unregisters")
	}
}

func TestCatalogueWatchPushes(t *testing.T) {
	// Spacing plus revalidation stays below the keepalive, so a revalidated
	// change cannot be mistaken for one.
	const interval = 500 * time.Millisecond
	setAgent := func(d *Daemon, sess *session, state agentactivity.State) {
		seedAgentStatus(d, sess, sess.tabs[0], sess.tabs[0].focusedPane(), agentPaneStatus{state: state})
	}
	tests := []struct {
		name   string
		change func(*Daemon, *session)
		after  time.Duration
		check  func(*testing.T, catalogue.RemoteCatalogTab)
	}{
		{
			name: "agent change", after: interval,
			change: func(d *Daemon, sess *session) { setAgent(d, sess, agentactivity.Working) },
			check: func(t *testing.T, tab catalogue.RemoteCatalogTab) {
				require.Equal(t, domain.AgentActivityWorking, tab.Agent)
			},
		},
		{
			name: "bell", after: interval,
			change: func(d *Daemon, sess *session) { d.noteAttention(sess, sess.tabs[0]) },
			check:  func(t *testing.T, tab catalogue.RemoteCatalogTab) { require.True(t, tab.Attention) },
		},
		{
			name: "burst coalesces", after: interval,
			change: func(d *Daemon, sess *session) {
				setAgent(d, sess, agentactivity.Working)
				d.noteAttention(sess, sess.tabs[0])
				setAgent(d, sess, agentactivity.Blocked)
			},
			check: func(t *testing.T, tab catalogue.RemoteCatalogTab) {
				require.True(t, tab.Attention)
				require.Equal(t, domain.AgentActivityBlocked, tab.Agent)
			},
		},
		{
			name: "unhooked change is revalidated", after: interval + catalogueRevalidate,
			change: func(_ *Daemon, sess *session) {
				sess.mu.Lock()
				defer sess.mu.Unlock()
				sess.tabs[0].name = "quiet"
			},
			check: func(t *testing.T, tab catalogue.RemoteCatalogTab) { require.Equal(t, "quiet", tab.Name) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, sess, conn, stop := startCatalogueWatch(t, interval)
				defer stop()
				start := time.Now()
				tt.change(d, sess)
				update := conn.next(t)
				require.Equal(t, tt.after, time.Since(start))
				tt.check(t, update.Sessions[0].Tabs[0])
				// The keepalive is the next frame due.
				conn.requireQuiet(t, protocol.CatalogueWatchKeepalive-time.Millisecond)
			})
		})
	}
}

func TestCatalogueWatchKeepalive(t *testing.T) {
	tests := []struct {
		name     string
		interval time.Duration
	}{
		{name: "short spacing", interval: protocol.CatalogueWatchMinInterval},
		{name: "revalidation coincides", interval: time.Second},
		{name: "due during the spacing", interval: protocol.CatalogueWatchMaxInterval},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, _, conn, stop := startCatalogueWatch(t, tt.interval)
				defer stop()
				start := time.Now()
				// A wake without a change sends nothing.
				d.notifyCatalogue()
				for beat := 1; beat <= 2; beat++ {
					conn.next(t)
					require.Equal(t, time.Duration(beat)*protocol.CatalogueWatchKeepalive, time.Since(start))
				}
			})
		})
	}
}

func TestCatalogueWatchEnds(t *testing.T) {
	tooManyTabs := func(sess *session) {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		for len(sess.tabs) <= catalogue.RemoteCatalogMaxTabsPerSess {
			sess.tabs = append(sess.tabs, sess.tabs[0])
		}
	}
	tests := []struct {
		name     string
		interval time.Duration
		sendErr  error
		before   func(*session)
		end      func(*Daemon, *session, *catalogueConn)
	}{
		{name: "client closes", end: func(_ *Daemon, _ *session, c *catalogueConn) { c.input <- io.EOF }},
		{name: "client sends", end: func(_ *Daemon, _ *session, c *catalogueConn) { c.input <- nil }},
		{name: "daemon shuts down", end: func(d *Daemon, _ *session, _ *catalogueConn) { d.hardCancel() }},
		{name: "send fails", sendErr: errors.New("link down")},
		{name: "build fails at once", before: tooManyTabs},
		{name: "build fails later", end: func(d *Daemon, sess *session, _ *catalogueConn) {
			tooManyTabs(sess)
			d.notifyCatalogue()
		}},
		{name: "invalid interval", interval: time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, nil, newBubbleClock(t))
				sess := newPreviewSession(t, d, "tab-1")
				if tt.before != nil {
					tt.before(sess)
				}
				conn := newCatalogueConn(t, tt.sendErr)
				interval := tt.interval
				if interval == 0 {
					interval = time.Second
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					d.serveCatalogueWatch(conn.tr, protocol.CatalogueWatch{MinInterval: interval})
				}()
				if tt.end != nil {
					conn.next(t)
					tt.end(d, sess, conn)
				}
				<-done
				<-conn.closed
			})
		})
	}
}

func TestHandleConnServesCatalogueWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newBubbleClock(t))
		conn := portsmocks.NewMockServerConnection(t)
		updates := make(chan protocol.ServerMessage, 1)
		closed := make(chan struct{})
		var once sync.Once
		conn.EXPECT().ReceiveClient().Return(protocol.CatalogueWatch{MinInterval: time.Second}, nil).Once()
		conn.EXPECT().ReceiveClient().RunAndReturn(func() (protocol.ClientMessage, error) {
			<-closed
			return nil, io.EOF
		}).Once()
		conn.EXPECT().SendServer(mock.Anything).RunAndReturn(func(message protocol.ServerMessage) error {
			updates <- message
			return nil
		}).Once()
		conn.EXPECT().Close().RunAndReturn(func() error {
			once.Do(func() { close(closed) })
			return nil
		}).Maybe()
		done := make(chan struct{})
		go func() {
			defer close(done)
			d.handleConn(conn)
		}()
		require.IsType(t, protocol.CatalogueUpdate{}, <-updates)
		d.hardCancel()
		<-done
	})
}

func TestCatalogueWakeHooks(t *testing.T) {
	tests := []struct {
		name string
		act  func(*testing.T, *Daemon, *session)
	}{
		{name: "session registered", act: func(t *testing.T, d *Daemon, _ *session) {
			d.mu.Lock()
			defer d.mu.Unlock()
			require.True(t, d.registerSessionLocked(&session{sessionCore: sessionCore{id: "other"}}))
		}},
		{name: "session removed", act: func(t *testing.T, d *Daemon, sess *session) {
			d.mu.Lock()
			defer d.mu.Unlock()
			require.True(t, d.unregisterSessionLocked(sess))
		}},
		{name: "session used", act: func(_ *testing.T, d *Daemon, sess *session) { d.touchMRU(sess) }},
		{name: "tab renamed", act: func(t *testing.T, d *Daemon, sess *session) {
			require.NoError(t, d.renameTab(sess, sess.tabs[0], "renamed"))
		}},
		{name: "tab closed", act: func(t *testing.T, d *Daemon, sess *session) {
			require.NoError(t, d.closeTab(sess, sess.tabs[1], false))
		}},
		{name: "bell raised", act: func(_ *testing.T, d *Daemon, sess *session) { d.noteAttention(sess, sess.tabs[0]) }},
		{name: "agent published", act: func(_ *testing.T, d *Daemon, sess *session) {
			seedAgentStatus(d, sess, sess.tabs[0], sess.tabs[0].focusedPane(), agentPaneStatus{state: agentactivity.Working})
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, nil, newBubbleClock(t))
				sess := newPreviewSession(t, d, "tab-1", "tab-2")
				d.notifyCatalogue() // no watcher: a no-op
				var wakes []chan struct{}
				for i := range 2 {
					wake, remove := d.catalogueWatchers.add()
					defer remove()
					require.Len(t, *d.catalogueWatchers.list.Load(), i+1, fmt.Sprintf("watcher %d", i))
					wakes = append(wakes, wake)
				}
				tt.act(t, d, sess)
				synctest.Wait()
				for _, wake := range wakes {
					require.Len(t, wake, 1)
				}
			})
		})
	}
}

// TestCatalogueWatchDoesNotDelayShutdown proves a permanent watch holds up
// neither a session purge nor daemon shutdown: Serve returns without any timer
// having to fire.
func TestCatalogueWatchDoesNotDelayShutdown(t *testing.T) {
	tests := []struct {
		name string
		stop func(*Daemon, context.CancelFunc)
	}{
		{name: "stop request", stop: func(d *Daemon, _ context.CancelFunc) { d.shutdownAll(protocol.ReasonServerShutdown) }},
		{name: "process cancellation", stop: func(_ *Daemon, cancel context.CancelFunc) { cancel() }},
		{name: "kill all, then stop", stop: func(d *Daemon, _ context.CancelFunc) {
			d.purgeAllSessions(protocol.ReasonSessionKilled)
			d.shutdownAll(protocol.ReasonServerShutdown)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, nil, newBubbleClock(t))
				newPreviewSession(t, d, "tab-1")
				conn := newCatalogueConn(t, nil)
				conn.tr.EXPECT().ReceiveClient().Unset()
				first := true
				conn.tr.EXPECT().ReceiveClient().RunAndReturn(func() (protocol.ClientMessage, error) {
					if first {
						first = false
						return protocol.CatalogueWatch{MinInterval: time.Second}, nil
					}
					<-conn.closed
					return nil, io.EOF
				})
				listener := portsmocks.NewMockServerListener(t)
				listening := make(chan struct{})
				var once sync.Once
				listener.EXPECT().Accept().Return(conn.tr, nil).Once()
				listener.EXPECT().Accept().RunAndReturn(func() (ports.ServerConnection, error) {
					<-listening
					return nil, io.EOF
				}).Once()
				listener.EXPECT().Close().RunAndReturn(func() error {
					once.Do(func() { close(listening) })
					return nil
				})
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				served := make(chan error, 1)
				go func() { served <- d.Serve(ctx, listener) }()
				conn.next(t)

				start := time.Now()
				tt.stop(d, cancel)
				require.NoError(t, <-served)
				require.Zero(t, time.Since(start))
				<-conn.closed
			})
		})
	}
}

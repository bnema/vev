package daemon

import (
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/wire"
)

const testCopySequence = "\x1b]52;c;aGVsbG8=\x07"

// copyThenExitPTY copies once with OSC 52, then its program exits.
func copyThenExitPTY(t *testing.T) *portsmocks.MockPTY {
	t.Helper()
	p := chunkReadPTY(t, []byte(testCopySequence))
	p.EXPECT().Resize(mock.Anything).Return(nil).Maybe()
	p.EXPECT().Pid().Return(4243).Maybe()
	return p
}

// startPaneReader runs the reader of the tab's pane, and returns a channel that
// closes once the reader has torn the pane down.
func startPaneReader(d *Daemon, sess *session, tb *tab) <-chan struct{} {
	done := make(chan struct{})
	d.sessWg.Add(1)
	go func() {
		defer close(done)
		d.ptyReader(sess, tb, tb.focusedPane())
	}()
	return done
}

// endSession stops the timers of a session that outlives its test.
func endSession(t *testing.T, d *Daemon, sess *session) {
	t.Helper()
	require.NoError(t, d.killSession(sess, protocol.ReasonSessionKilled, false))
}

func readerDone(done <-chan struct{}) bool {
	synctest.Wait()
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func TestExitedPaneSendsItsCopyWhileAnotherTabStays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quiet, release := newBlockingPTY(t)
		defer release()
		d, sess, ac, sends := newManualSessionWithPTYs(t, quiet, copyThenExitPTY(t))
		defer endSession(t, d, sess)
		publishActiveClipboardCapability(d, sess, ac, ac.transport())

		require.True(t, readerDone(startPaneReader(d, sess, sess.tabs[1])))
		copies := 0
		for len(sends) != 0 {
			copies += strings.Count(string((<-sends).Payload), testCopySequence)
		}
		require.Equal(t, 1, copies)
		require.Len(t, sess.tabs, 1, "the exited pane must be closed")
	})
}

func TestExitedPaneWithoutCopyDoesNotWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quiet, release := newBlockingPTY(t)
		defer release()
		clock, timers := newSignalClock(t, 16)
		exited := chunkReadPTY(t)
		exited.EXPECT().Resize(mock.Anything).Return(nil).Maybe()
		d, sess, ac, _ := newManualSessionWithPTYsClock(t, clock, quiet, exited)
		defer endSession(t, d, sess)
		publishActiveClipboardCapability(d, sess, ac, ac.transport())

		require.True(t, readerDone(startPaneReader(d, sess, sess.tabs[1])))
		require.Nil(t, findTimer(timers, clipboardExitWait))
	})
}

// findTimer returns the first published timer of duration d, or nil.
func findTimer(timers <-chan *testTimer, d time.Duration) *testTimer {
	for {
		select {
		case timer := <-timers:
			if timer.duration == d {
				return timer
			}
		default:
			return nil
		}
	}
}

// The wait covers a copy that left the queue and is still being sent.
func TestClipboardWaitCoversTheSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quiet, release := newBlockingPTY(t)
		defer release()
		d, sess, ac, _ := newManualSessionWithPTYs(t, quiet)
		gate := newSendGate()
		defer gate.open()
		tr, _ := newTrackedConnection(t, withSendFunc(func(wire.Envelope, *connLog) error {
			gate.enter()
			gate.wait()
			return nil
		}))
		ac.replaceTransport(tr)
		publishActiveClipboardCapability(d, sess, ac, tr)
		d.forwardClipboardAsync(clipboardOwnerLease(t, sess), "aGVsbG8=")
		requireReceived(t, gate.entered, "the copy was not sent")

		waited := make(chan struct{})
		go func() {
			defer close(waited)
			d.awaitClipboardSends(sess.tabs[0].focusedPane())
		}()
		require.False(t, readerDone(waited))
		gate.open()
		require.True(t, readerDone(waited))
	})
}

// stuckCopy is a session where the copy of an exited program stays queued
// because the worker never gets to it, as behind a client that does not read.
type stuckCopy struct {
	d      *Daemon
	sess   *session
	tab    *tab // its program exited
	timers <-chan *testTimer
	reader <-chan struct{}
}

func newStuckCopy(t *testing.T, ptys ...ports.PTY) stuckCopy {
	t.Helper()
	clock, timers := newSignalClock(t, 64)
	d, sess, ac, _ := newManualSessionWithPTYsClock(t, clock, append(ptys, copyThenExitPTY(t))...)
	publishActiveClipboardCapability(d, sess, ac, ac.transport())
	sess.mu.Lock()
	sess.clipboardWorkerRunning = true
	sess.mu.Unlock()
	tb := sess.tabs[len(sess.tabs)-1]
	reader := startPaneReader(d, sess, tb)
	require.False(t, readerDone(reader), "the pane must stay open while its copy is queued")
	return stuckCopy{d: d, sess: sess, tab: tb, timers: timers, reader: reader}
}

func TestStuckClientDelaysOnlyTheExitedPane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quiet, release := newBlockingPTY(t)
		defer release()
		second := chunkReadPTY(t)
		second.EXPECT().Resize(mock.Anything).Return(nil).Maybe()
		stuck := newStuckCopy(t, quiet, second)
		defer endSession(t, stuck.d, stuck.sess)
		limit := findTimer(stuck.timers, clipboardExitWait)
		require.NotNil(t, limit)

		// Another pane exits meanwhile: it does not wait for the client.
		other := stuck.sess.tabs[1]
		require.True(t, readerDone(startPaneReader(stuck.d, stuck.sess, other)))
		require.False(t, readerDone(stuck.reader))
		require.Len(t, stuck.sess.tabs, 2)

		limit.fire()
		require.True(t, readerDone(stuck.reader), "the wait must end at its limit")
		require.Len(t, stuck.sess.tabs, 1)
	})
}

// The timer of the wait never fires here.
func TestPendingCopyDoesNotDelayKillMoveOrShutdown(t *testing.T) {
	tests := []struct {
		name string
		act  func(*testing.T, stuckCopy)
	}{
		{"kill", func(t *testing.T, s stuckCopy) {
			require.NoError(t, s.d.closePane(s.sess, s.tab, s.tab.focusedPane().id, nil, true))
		}},
		{"move", func(_ *testing.T, s stuckCopy) {
			publishPaneOwner(s.tab.focusedPane(), s.sess, s.tab, 0)
		}},
		{"owner revoked", func(_ *testing.T, s stuckCopy) {
			p := s.tab.focusedPane()
			p.mu.Lock()
			p.clearOwnerLocked()
			p.mu.Unlock()
		}},
		{"shutdown", func(_ *testing.T, s stuckCopy) { s.tab.focusedPane().cancel() }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				quiet, release := newBlockingPTY(t)
				defer release()
				stuck := newStuckCopy(t, quiet)
				defer endSession(t, stuck.d, stuck.sess)
				test.act(t, stuck)
				require.True(t, readerDone(stuck.reader), "the reader must stop waiting")
			})
		})
	}

	// Teardown already began when the reader sees the end of the PTY.
	t.Run("before the end of the PTY", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clock, timers := newSignalClock(t, 16)
			quiet, release := newBlockingPTY(t)
			defer release()
			d, sess, ac, _ := newManualSessionWithPTYsClock(t, clock, quiet)
			publishActiveClipboardCapability(d, sess, ac, ac.transport())
			p := sess.tabs[0].focusedPane()
			require.True(t, beginClipboardSends(p.effectLease(), 1))
			p.cancel()
			d.awaitClipboardSends(p)
			require.Nil(t, findTimer(timers, clipboardExitWait))
		})
	})
}

// The last output of the program arrives while its pane is resized, so its copy
// is only found once the resize ends.
func TestExitedPaneSendsACopyStoredDuringAResize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quiet, release := newBlockingPTY(t)
		defer release()
		resizing, resized := newSendGate(), newSendGate()
		defer resized.open()
		exited := portsmocks.NewMockPTY(t)
		exited.EXPECT().Resize(mock.Anything).RunAndReturn(func(domain.Geometry) error {
			resizing.enter()
			resized.wait()
			return nil
		})
		output := []byte(testCopySequence)
		exited.EXPECT().Read(mock.Anything).RunAndReturn(func(buf []byte) (int, error) {
			<-resizing.entered
			if len(output) == 0 {
				return 0, io.EOF
			}
			n := copy(buf, output)
			output = output[n:]
			return n, nil
		})
		exited.EXPECT().Close().Return(nil).Maybe()
		exited.EXPECT().Pid().Return(4243).Maybe()
		d, sess, ac, sends := newManualSessionWithPTYs(t, quiet, exited)
		defer endSession(t, d, sess)
		publishActiveClipboardCapability(d, sess, ac, ac.transport())
		tb := sess.tabs[1]
		tb.mu.Lock()
		tb.size = domain.Size{Cols: 60, Rows: 20}
		tb.bumpLayoutGenerationLocked()
		tb.mu.Unlock()

		go sess.geometry.applyTabLayout(d, sess, tb)
		reader := startPaneReader(d, sess, tb)
		require.False(t, readerDone(reader), "the pane must stay open while its output is stored")
		resized.open()
		require.True(t, readerDone(reader))
		copies := 0
		for len(sends) != 0 {
			copies += strings.Count(string((<-sends).Payload), testCopySequence)
		}
		require.Equal(t, 1, copies)
		require.Len(t, sess.tabs, 1)
	})
}

func TestHeldResizeDoesNotKeepAnExitedPane(t *testing.T) {
	tests := []struct {
		name string
		end  func(*Daemon, *pane, *session, *testTimer)
	}{
		{"limit", func(_ *Daemon, _ *pane, _ *session, limit *testTimer) { limit.fire() }},
		{"move", func(_ *Daemon, p *pane, sess *session, _ *testTimer) { publishPaneOwner(p, sess, sess.tabs[0], 0) }},
		{"kill", func(_ *Daemon, p *pane, _ *session, _ *testTimer) { closePaneProcess(p) }},
		{"shutdown", func(_ *Daemon, p *pane, _ *session, _ *testTimer) { p.cancel() }},
		{"resize ends without a copy", func(d *Daemon, p *pane, sess *session, _ *testTimer) {
			d.replayResizePending(sess, sess.tabs[0], p, false, domain.Rect{})
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				quiet, release := newBlockingPTY(t)
				defer release()
				clock, timers := newSignalClock(t, 16)
				d, sess, _, _ := newManualSessionWithPTYsClock(t, clock, quiet)
				p := sess.tabs[0].focusedPane()
				p.resizeApplying = true
				waited := make(chan struct{})
				go func() {
					defer close(waited)
					d.awaitClipboardSends(p)
				}()
				require.False(t, readerDone(waited))
				limit := findTimer(timers, clipboardExitWait)
				require.NotNil(t, limit)
				test.end(d, p, sess, limit)
				require.True(t, readerDone(waited))
			})
		})
	}
}

// A copy the worker drops while its pane keeps its owner must still be released.
func TestDroppedCopyIsReleased(t *testing.T) {
	tests := []struct {
		name string
		drop func(*testing.T, *session, *attachedClient)
	}{
		{"client replaced its transport", func(t *testing.T, _ *session, ac *attachedClient) {
			ac.replaceTransport(newQuietConnection(t))
		}},
		{"session ended", func(_ *testing.T, sess *session, _ *attachedClient) { sess.cancel() }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				quiet, release := newBlockingPTY(t)
				defer release()
				d, sess, ac, sends := newManualSessionWithPTYs(t, quiet)
				publishActiveClipboardCapability(d, sess, ac, ac.transport())
				sess.mu.Lock()
				sess.clipboardWorkerRunning = true // hold the worker
				sess.mu.Unlock()
				p := sess.tabs[0].focusedPane()
				pending := func() int {
					p.mu.Lock()
					defer p.mu.Unlock()
					return p.clipboardSends.pending
				}
				d.forwardClipboardAsync(clipboardOwnerLease(t, sess), "aGVsbG8=")
				require.Equal(t, 1, pending())

				test.drop(t, sess, ac)
				d.clipboardWorker(sess)
				require.Zero(t, pending())
				require.Empty(t, sends, "the copy must be dropped")
			})
		})
	}
}

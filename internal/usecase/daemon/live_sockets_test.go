package daemon

import (
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
)

const (
	liveWayland = "/vev/live/id/wayland"
	liveAgent   = "/vev/live/id/ssh-agent"
)

func TestLinkLiveSockets(t *testing.T) {
	id := domain.IncarnationID{1}
	type expect = *portsmocks.MockLiveSockets_Expecter
	tests := []struct {
		name string
		env  []string
		mock func(expect)
		want []string
	}{
		{
			name: "both sockets are replaced by their addresses",
			env:  []string{"XDG_RUNTIME_DIR=/run/u", "WAYLAND_DISPLAY=wayland-1", "SSH_AUTH_SOCK=/agent", "A=1"},
			mock: func(m expect) {
				m.Link(id, ports.LiveSocketWayland, "/run/u", "wayland-1").Return(liveWayland, nil).Once()
				m.Link(id, ports.LiveSocketSSHAgent, "/run/u", "/agent").Return(liveAgent, nil).Once()
			},
			want: []string{"XDG_RUNTIME_DIR=/run/u", "WAYLAND_DISPLAY=" + liveWayland, "SSH_AUTH_SOCK=" + liveAgent, "A=1"},
		},
		{
			name: "a session without a display reaches the running desktop and drops the stale agent",
			env:  []string{"XDG_RUNTIME_DIR=/run/u", "XDG_SESSION_TYPE=tty"},
			mock: func(m expect) {
				m.DiscoverWayland("/run/u").Return("/run/u/wayland-0", true, nil).Once()
				m.Link(id, ports.LiveSocketWayland, "/run/u", "/run/u/wayland-0").Return(liveWayland, nil).Once()
				m.Unlink(id, ports.LiveSocketSSHAgent).Return(nil).Once()
			},
			want: []string{"XDG_RUNTIME_DIR=/run/u", "XDG_SESSION_TYPE=tty", "WAYLAND_DISPLAY=" + liveWayland},
		},
		{
			name: "a headless host gets no address",
			env:  []string{"XDG_RUNTIME_DIR=/run/u", "SSH_AUTH_SOCK="},
			mock: func(m expect) {
				m.DiscoverWayland("/run/u").Return("", false, nil).Once()
				m.Unlink(id, ports.LiveSocketSSHAgent).Return(nil).Once()
			},
			want: []string{"XDG_RUNTIME_DIR=/run/u", "SSH_AUTH_SOCK="},
		},
		{
			name: "an x11 session removes the wayland link",
			env:  []string{"XDG_SESSION_TYPE=x11", "DISPLAY=:0"},
			mock: func(m expect) {
				m.Unlink(id, ports.LiveSocketWayland).Return(nil).Once()
				m.Unlink(id, ports.LiveSocketSSHAgent).Return(nil).Once()
			},
			want: []string{"XDG_SESSION_TYPE=x11", "DISPLAY=:0"},
		},
		{
			name: "failures keep the raw values",
			env:  []string{"WAYLAND_DISPLAY=wayland-1", "SSH_AUTH_SOCK=/agent"},
			mock: func(m expect) {
				m.Link(id, mock.Anything, "", mock.Anything).Return("", errors.New("read-only")).Twice()
			},
			want: []string{"WAYLAND_DISPLAY=wayland-1", "SSH_AUTH_SOCK=/agent"},
		},
		{
			name: "failed discovery and removal set nothing",
			env:  []string{"XDG_RUNTIME_DIR=/run/u"},
			mock: func(m expect) {
				m.DiscoverWayland("/run/u").Return("", false, errors.New("denied")).Once()
				m.Unlink(id, ports.LiveSocketSSHAgent).Return(errors.New("denied")).Once()
			},
			want: []string{"XDG_RUNTIME_DIR=/run/u"},
		},
		{
			name: "without the port the environment is unchanged",
			env:  []string{"WAYLAND_DISPLAY=wayland-1", "SSH_AUTH_SOCK=/agent"},
			want: []string{"WAYLAND_DISPLAY=wayland-1", "SSH_AUTH_SOCK=/agent"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := newTestDaemon(t, nil, newStubClock(t))
			if tt.mock != nil {
				sockets := portsmocks.NewMockLiveSockets(t)
				tt.mock(sockets.EXPECT())
				WithLiveSockets(sockets)(d)
			}
			sess := &session{sessionCore: sessionCore{incarnation: id}, env: copyEnvironment(tt.env)}
			d.syncLiveSockets(sess)
			sess.mu.Lock()
			defer sess.mu.Unlock()
			require.Equal(t, tt.want, sess.paneEnvironmentLocked())
			require.Equal(t, tt.env, sess.env, "the session keeps raw values")
		})
	}
}

// TestLiveSocketsFollowAttach starts a session over SSH and attaches from the
// desktop: panes keep one address, which is repointed, and every consumer of
// the session environment receives it.
func TestLiveSocketsFollowAttach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, closeFactory := newControlPTYFactory(t, nil)
		d := newTestDaemon(t, factory, newStubClock(t))
		t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
		sockets := portsmocks.NewMockLiveSockets(t)
		WithLiveSockets(sockets)(d)
		sockets.EXPECT().DiscoverWayland("/run/u").Return("/run/u/wayland-0", true, nil).Once()
		sockets.EXPECT().Link(mock.Anything, ports.LiveSocketWayland, "/run/u", "/run/u/wayland-0").Return(liveWayland, nil).Once()
		sockets.EXPECT().Unlink(mock.Anything, ports.LiveSocketSSHAgent).Return(nil).Once()

		sshEnv := []string{"XDG_RUNTIME_DIR=/run/u", "SSH_CONNECTION=10.0.0.2 1 10.0.0.1 22"}
		sess, err := createSessionForTest(d, "work", true, "/", defaultSize, terminalEnv{}, sshEnv)
		require.NoError(t, err)
		// Waiting first keeps the background floating spare off factory.Calls.
		openedEnv := func(call int) []string {
			synctest.Wait()
			return factory.Calls[call].Arguments.Get(3).([]string)
		}
		require.Contains(t, openedEnv(0), "WAYLAND_DISPLAY="+liveWayland)

		sockets.EXPECT().Link(sess.incarnation, ports.LiveSocketWayland, "/run/u", "wayland-1").Return(liveWayland, nil).Once()
		sockets.EXPECT().Link(sess.incarnation, ports.LiveSocketSSHAgent, "/run/u", "/agent").Return(liveAgent, nil).Once()
		tr, _ := newCapturingTransport(t)
		desktop := []string{"XDG_RUNTIME_DIR=/run/u", "WAYLAND_DISPLAY=wayland-1", "SSH_AUTH_SOCK=/agent"}
		ac, err := d.attachClient(sess, tr, defaultSize, attachClientOptions{clientEnv: desktop})
		require.NoError(t, err)

		stable := []string{"WAYLAND_DISPLAY=" + liveWayland, "SSH_AUTH_SOCK=" + liveAgent}
		require.NoError(t, d.createTab(sess, defaultSize))
		synctest.Wait()
		require.Subset(t, openedEnv(len(factory.Calls)-1), stable)

		spec, err := d.newFloatingLaunchSpec(sess, sess.tabs[0], d.currentFloatingConfig(), false)
		require.NoError(t, err)
		require.Subset(t, spec.env, stable)

		_, barEnv, _ := d.collectBarScriptContext(sess, "")
		require.Subset(t, barEnv, stable)

		exported, err := controlExec{d: d, sess: sess}.SessionEnvironment(true)
		require.NoError(t, err)
		var values map[string]*string
		require.NoError(t, json.Unmarshal([]byte(exported), &values))
		require.Equal(t, liveWayland, *values["WAYLAND_DISPLAY"])
		require.Equal(t, liveAgent, *values["SSH_AUTH_SOCK"])

		d.clientGone(sess, ac, ac.transport(), true)
		synctest.Wait()
	})
}

func TestSessionEnvironmentExportKeepsDiscoveredDisplayGroup(t *testing.T) {
	raw := []string{"SSH_CONNECTION=c"}
	got, err := sessionEnvironmentExport(raw, append(copyEnvironment(raw), "WAYLAND_DISPLAY="+liveWayland), true)
	require.NoError(t, err)
	var values map[string]*string
	require.NoError(t, json.Unmarshal([]byte(got), &values))
	require.Equal(t, liveWayland, *values["WAYLAND_DISPLAY"])
	require.NotContains(t, values, "DISPLAY", "a shell keeps its own DISPLAY")
}

func TestRestoredPanesReceiveLiveAddresses(t *testing.T) {
	factory, closeFactory := newControlPTYFactory(t, nil)
	d := newTestDaemon(t, factory, newStubClock(t))
	t.Cleanup(closeFactory)
	sockets := portsmocks.NewMockLiveSockets(t)
	WithLiveSockets(sockets)(d)
	id := domain.IncarnationID{7}
	d.inactive["work"] = inactiveSession{name: "work", incarnation: id}
	d.baseEnv = []string{"SSH_AUTH_SOCK=/agent", "XDG_SESSION_TYPE=x11"}
	sockets.EXPECT().Unlink(id, ports.LiveSocketWayland).Return(nil).Once()
	sockets.EXPECT().Link(id, ports.LiveSocketSSHAgent, "", "/agent").Return(liveAgent, nil).Once()

	tabs, err := d.restoreSnapshotTabs(t.Context(), d.serveCtx, restoreAcceptanceSession(t, "work"))
	require.NoError(t, err)
	defer closeRestoredTabs(tabs)
	require.NotEmpty(t, factory.Calls)
	for _, call := range factory.Calls {
		require.Contains(t, call.Arguments.Get(3).([]string), "SSH_AUTH_SOCK="+liveAgent)
	}
}

// TestConcurrentLiveSocketSyncs holds one repoint open while a later attach
// adopts a new environment: repoints never overlap and the newest one wins.
func TestConcurrentLiveSocketSyncs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		sockets := portsmocks.NewMockLiveSockets(t)
		WithLiveSockets(sockets)(d)
		entered, release := make(chan struct{}), make(chan struct{})
		var targets []string
		inFlight := false
		sockets.EXPECT().Link(mock.Anything, ports.LiveSocketSSHAgent, "", mock.Anything).
			RunAndReturn(func(_ domain.IncarnationID, _ ports.LiveSocket, _, value string) (string, error) {
				assert.False(t, inFlight, "repoints of one session overlap")
				inFlight = true
				if value == "/old" {
					close(entered)
					<-release
				}
				targets = append(targets, value)
				inFlight = false
				return liveAgent, nil
			})
		sockets.EXPECT().DiscoverWayland("").Return("", false, nil)

		sess := &session{sessionCore: sessionCore{incarnation: domain.IncarnationID{1}}, env: []string{"SSH_AUTH_SOCK=/old"}}
		done := make(chan struct{}, 2)
		repoint := func() { d.syncLiveSockets(sess); done <- struct{}{} }
		go repoint()
		<-entered
		sess.mu.Lock()
		sess.env = []string{"SSH_AUTH_SOCK=/new"}
		sess.mu.Unlock()
		go repoint()
		close(release)
		<-done
		<-done
		require.Equal(t, []string{"/old", "/new"}, targets)
	})
}

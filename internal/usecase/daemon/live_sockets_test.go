package daemon

import (
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/layout"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	snapcodec "bnema.dev/vev/internal/snapshotcodec"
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
				// Running programs must not keep the previous client's agent.
				m.Unlink(id, ports.LiveSocketSSHAgent).Return(nil).Once()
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
			name: "a dead agent address is dropped and unlinked",
			env:  []string{"XDG_SESSION_TYPE=x11", "SSH_AUTH_SOCK=/dead", "A=1"},
			mock: func(m expect) {
				m.Unlink(id, ports.LiveSocketWayland).Return(nil).Once()
				m.Link(id, ports.LiveSocketSSHAgent, "", "/dead").Return("", ports.ErrDeadLiveAddress).Once()
				m.Unlink(id, ports.LiveSocketSSHAgent).Return(nil).Once()
			},
			want: []string{"XDG_SESSION_TYPE=x11", "A=1"},
		},
		{
			name: "a dead wayland address falls back to discovery",
			env:  []string{"XDG_RUNTIME_DIR=/run/u", "WAYLAND_DISPLAY=/dead"},
			mock: func(m expect) {
				m.Link(id, ports.LiveSocketWayland, "/run/u", "/dead").Return("", ports.ErrDeadLiveAddress).Once()
				m.DiscoverWayland("/run/u").Return("/run/u/wayland-0", true, nil).Once()
				m.Link(id, ports.LiveSocketWayland, "/run/u", "/run/u/wayland-0").Return(liveWayland, nil).Once()
				m.Unlink(id, ports.LiveSocketSSHAgent).Return(nil).Once()
			},
			want: []string{"XDG_RUNTIME_DIR=/run/u", "WAYLAND_DISPLAY=" + liveWayland},
		},
		{
			name: "a dead wayland address without a desktop is omitted",
			env:  []string{"XDG_RUNTIME_DIR=/run/u", "WAYLAND_DISPLAY=/dead"},
			mock: func(m expect) {
				m.Link(id, ports.LiveSocketWayland, "/run/u", "/dead").Return("", ports.ErrDeadLiveAddress).Once()
				m.DiscoverWayland("/run/u").Return("", false, nil).Once()
				m.Unlink(id, ports.LiveSocketSSHAgent).Return(nil).Once()
			},
			want: []string{"XDG_RUNTIME_DIR=/run/u"},
		},
		{
			name: "a dead wayland address in an x11 session is omitted",
			env:  []string{"XDG_SESSION_TYPE=x11", "WAYLAND_DISPLAY=/dead"},
			mock: func(m expect) {
				m.Link(id, ports.LiveSocketWayland, "", "/dead").Return("", ports.ErrDeadLiveAddress).Once()
				m.Unlink(id, ports.LiveSocketWayland).Return(nil).Once()
				m.Unlink(id, ports.LiveSocketSSHAgent).Return(nil).Once()
			},
			want: []string{"XDG_SESSION_TYPE=x11"},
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
				sockets.EXPECT().PublishEnvironment(id, []byte(shellEnvironment(tt.want))).Return(nil).Once()
				sockets.EXPECT().FishHook(id).Return("", false).Once()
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
		var published []string
		sockets.EXPECT().PublishEnvironment(mock.Anything, mock.Anything).RunAndReturn(func(_ domain.IncarnationID, data []byte) error {
			published = append(published, string(data))
			return nil
		}).Twice()
		sockets.EXPECT().FishHook(mock.Anything).Return("", false).Twice()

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
		require.Equal(t, []string{
			"WAYLAND_DISPLAY=" + liveWayland + "\nXDG_RUNTIME_DIR=/run/u\nSSH_CONNECTION=10.0.0.2 1 10.0.0.1 22\n",
			"WAYLAND_DISPLAY=" + liveWayland + "\nXDG_RUNTIME_DIR=/run/u\nSSH_AUTH_SOCK=" + liveAgent + "\n",
		}, published)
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
	sockets.EXPECT().PublishEnvironment(id, []byte("XDG_SESSION_TYPE=x11\nSSH_AUTH_SOCK="+liveAgent+"\n")).Return(nil).Once()
	sockets.EXPECT().FishHook(id).Return("source hook", true).Once()
	d.baseEnv = append(d.baseEnv, "SHELL=/usr/bin/fish")

	tabs, live, err := d.restoreSnapshotTabs(t.Context(), d.serveCtx, restoreAcceptanceSession(t, "work"))
	require.NoError(t, err)
	defer closeRestoredTabs(tabs)
	// The restored session keeps what its panes got, without publishing again.
	sess := d.newRestoredSession(snapcodec.Session{Name: "work"}, d.serveCtx, func() {}, tabs, live)
	require.Equal(t, liveState{sshAgent: liveAgent, fishHook: "source hook"}, sess.live)
	require.NotEmpty(t, factory.Calls)
	for _, call := range factory.Calls {
		require.Equal(t, []string{"-C", "source hook"}, call.Arguments.Get(2))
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
		sess := &session{sessionCore: sessionCore{incarnation: domain.IncarnationID{1}}, env: []string{"SSH_AUTH_SOCK=/old"}}
		sockets.EXPECT().Link(mock.Anything, ports.LiveSocketSSHAgent, "", mock.Anything).
			RunAndReturn(func(_ domain.IncarnationID, _ ports.LiveSocket, _, value string) (string, error) {
				assert.False(t, inFlight, "repoints of one session overlap")
				inFlight = true
				if value == "/old" {
					// A later attach must wait on liveMu, not repoint beside this one.
					assert.False(t, sess.liveMu.TryLock(), "liveMu is not held while repointing")
					close(entered)
					<-release
				}
				targets = append(targets, value)
				inFlight = false
				return liveAgent, nil
			})
		sockets.EXPECT().DiscoverWayland("").Return("", false, nil)
		sockets.EXPECT().PublishEnvironment(mock.Anything, mock.Anything).Return(nil)
		sockets.EXPECT().FishHook(mock.Anything).Return("", false)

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

// TestShellHookLaunch opens every kind of pane and checks which of them get
// the prompt hook and its baseline.
func TestShellHookLaunch(t *testing.T) {
	const hook = "source hook"
	client := []string{"XDG_SESSION_TYPE=x11", "XDG_SESSION_ID=1", "XAUTHORITY=a\nb", "VEV_SHELL_ENV=inherited"}
	const baseline = "XDG_SESSION_TYPE=x11\nXDG_SESSION_ID=1\n"
	tests := []struct {
		name       string
		shell      string
		override   bool
		publishErr error
		noScript   bool
		hooked     bool
	}{
		{name: "fish", shell: "/usr/bin/fish", hooked: true},
		{name: "another shell", shell: "/bin/bash"},
		{name: "shell override", shell: "/usr/bin/fish", override: true},
		{name: "environment not published", shell: "/usr/bin/fish", publishErr: errors.New("read-only")},
		{name: "script unavailable", shell: "/usr/bin/fish", noScript: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				factory, closeFactory := newControlPTYFactory(t, nil)
				d := newTestDaemon(t, factory, newStubClock(t))
				t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
				if tt.override {
					WithShell(tt.shell, nil)(d)
				}
				sockets := portsmocks.NewMockLiveSockets(t)
				WithLiveSockets(sockets)(d)
				sockets.EXPECT().Unlink(mock.Anything, mock.Anything).Return(nil)
				sockets.EXPECT().PublishEnvironment(mock.Anything, []byte(baseline)).Return(tt.publishErr).Once()
				if tt.publishErr == nil {
					sockets.EXPECT().FishHook(mock.Anything).Return(hook, !tt.noScript).Once()
				}

				env := append([]string{"SHELL=" + tt.shell}, client...)
				sess, err := createSessionForTest(d, "work", true, "/", defaultSize, terminalEnv{}, env)
				require.NoError(t, err)
				require.NoError(t, d.createTab(sess, defaultSize))
				synctest.Wait()

				check := func(args, env []string, hooked bool) {
					t.Helper()
					got, ok := lookupEnvironment(env, ports.ShellEnvironmentVariable)
					require.Equal(t, hooked, ok)
					if hooked {
						require.Equal(t, []string{"-C", hook}, args[len(args)-2:])
						require.Equal(t, baseline, got)
					} else {
						require.NotContains(t, args, "-C")
					}
				}
				require.NotEmpty(t, factory.Calls)
				for _, call := range factory.Calls {
					check(call.Arguments.Get(2).([]string), call.Arguments.Get(3).([]string), tt.hooked)
				}
				tb := sess.tabs[0]
				pane := tb.focusedPane()
				_, err = d.spawnPaneOpAt(sess, tb, pane, func(tree *layout.Tree, oldFocus, newID layout.PaneID, area domain.Rect) error {
					return tree.Split(oldFocus, layout.Right, true, newID, area, paneMetrics)
				})
				require.NoError(t, err)
				synctest.Wait()
				split := factory.Calls[len(factory.Calls)-1]
				check(split.Arguments.Get(2).([]string), split.Arguments.Get(3).([]string), tt.hooked)

				// The floating spare is launched from this same spec.
				cfg := d.currentFloatingConfig()
				cfg.Command = ""
				spec, err := d.newFloatingLaunchSpec(sess, tb, cfg, false)
				require.NoError(t, err)
				check(spec.args, spec.env, tt.hooked)
				cfg.Command = "htop"
				spec, err = d.newFloatingLaunchSpec(sess, tb, cfg, false)
				require.NoError(t, err)
				require.Equal(t, []string{"-lc", "htop"}, spec.args)
				check(spec.args, spec.env, false)
			})
		})
	}
}

// TestDeadLiveAddressesAreNotHandedOut covers a client inside a pane whose
// session lost its sockets, creating a session and then attaching to it again.
func TestDeadLiveAddressesAreNotHandedOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, closeFactory := newControlPTYFactory(t, nil)
		d := newTestDaemon(t, factory, newStubClock(t))
		t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
		sockets := portsmocks.NewMockLiveSockets(t)
		WithLiveSockets(sockets)(d)
		sockets.EXPECT().Link(mock.Anything, mock.Anything, "", mock.Anything).Return("", ports.ErrDeadLiveAddress)
		sockets.EXPECT().DiscoverWayland("").Return("", false, nil)
		sockets.EXPECT().Unlink(mock.Anything, ports.LiveSocketSSHAgent).Return(nil)
		sockets.EXPECT().PublishEnvironment(mock.Anything, []byte("SSH_CONNECTION=c\n")).Return(nil)
		sockets.EXPECT().FishHook(mock.Anything).Return("source hook", true)

		env := []string{"SHELL=/usr/bin/fish", "WAYLAND_DISPLAY=/dead-wayland", "SSH_AUTH_SOCK=/dead-agent", "SSH_CONNECTION=c"}
		check := func(sess *session) {
			t.Helper()
			_, barEnv, _ := d.collectBarScriptContext(sess, "")
			require.Equal(t, []string{"SHELL=/usr/bin/fish", "SSH_CONNECTION=c"}, barEnv)
			exported, err := controlExec{d: d, sess: sess}.SessionEnvironment(true)
			require.NoError(t, err)
			var values map[string]*string
			require.NoError(t, json.Unmarshal([]byte(exported), &values))
			require.Contains(t, values, "SSH_AUTH_SOCK")
			require.Nil(t, values["SSH_AUTH_SOCK"])
			require.NotContains(t, values, "WAYLAND_DISPLAY")
		}

		sess, err := createSessionForTest(d, "work", true, "/", defaultSize, terminalEnv{}, env)
		require.NoError(t, err)
		synctest.Wait()
		for _, call := range factory.Calls {
			opened := call.Arguments.Get(3).([]string)
			baseline, ok := lookupEnvironment(opened, ports.ShellEnvironmentVariable)
			require.True(t, ok)
			require.Equal(t, "SSH_CONNECTION=c\n", baseline)
			for _, key := range []string{"WAYLAND_DISPLAY", "SSH_AUTH_SOCK"} {
				_, ok := lookupEnvironment(opened, key)
				require.False(t, ok, key)
			}
		}
		check(sess)
		d.syncLiveSockets(sess)
		check(sess)
	})
}

// TestRestoredPanesOmitDeadLiveAddresses covers a daemon started from a pane
// whose session lost its sockets.
func TestRestoredPanesOmitDeadLiveAddresses(t *testing.T) {
	factory, closeFactory := newControlPTYFactory(t, nil)
	d := newTestDaemon(t, factory, newStubClock(t))
	t.Cleanup(closeFactory)
	sockets := portsmocks.NewMockLiveSockets(t)
	WithLiveSockets(sockets)(d)
	id := domain.IncarnationID{7}
	d.inactive["work"] = inactiveSession{name: "work", incarnation: id}
	d.baseEnv = []string{"SHELL=/bin/sh", "WAYLAND_DISPLAY=/dead-wayland", "SSH_AUTH_SOCK=/dead-agent"}
	sockets.EXPECT().Link(id, mock.Anything, "", mock.Anything).Return("", ports.ErrDeadLiveAddress).Twice()
	sockets.EXPECT().DiscoverWayland("").Return("", false, nil).Once()
	sockets.EXPECT().Unlink(id, ports.LiveSocketSSHAgent).Return(nil).Once()
	sockets.EXPECT().PublishEnvironment(id, []byte("")).Return(nil).Once()
	sockets.EXPECT().FishHook(id).Return("", false).Once()

	tabs, _, err := d.restoreSnapshotTabs(t.Context(), d.serveCtx, restoreAcceptanceSession(t, "work"))
	require.NoError(t, err)
	defer closeRestoredTabs(tabs)
	require.NotEmpty(t, factory.Calls)
	for _, call := range factory.Calls {
		env := call.Arguments.Get(3).([]string)
		for _, key := range []string{"WAYLAND_DISPLAY", "SSH_AUTH_SOCK"} {
			_, ok := lookupEnvironment(env, key)
			require.False(t, ok, key)
		}
	}
}

// TestMoveRepointsTheDestination moves a tab between sessions: a following
// client's environment is published for the destination, and without one
// nothing is.
func TestMoveRepointsTheDestination(t *testing.T) {
	tests := []struct {
		name   string
		follow bool
	}{
		{name: "following client", follow: true},
		{name: "no following client"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, source, ac, destination, _, releases := setupMovePickerSessions(t, 0)
				defer releaseAll(releases)
				sockets := portsmocks.NewMockLiveSockets(t)
				WithLiveSockets(sockets)(d)
				ac.setClientEnvironment([]string{"XDG_SESSION_TYPE=x11", "DISPLAY=:0", "SSH_AUTH_SOCK=/mover"})
				destination.env = []string{"XDG_SESSION_TYPE=x11", "SSH_AUTH_SOCK=/old"}
				if tt.follow {
					id := destination.incarnation
					sockets.EXPECT().Unlink(id, ports.LiveSocketWayland).Return(nil).Once()
					sockets.EXPECT().Link(id, ports.LiveSocketSSHAgent, "", "/mover").Return(liveAgent, nil).Once()
					sockets.EXPECT().PublishEnvironment(id, []byte("DISPLAY=:0\nXDG_SESSION_TYPE=x11\nSSH_AUTH_SOCK="+liveAgent+"\n")).Return(nil).Once()
					sockets.EXPECT().FishHook(id).Return("", false).Once()
				}

				require.NoError(t, d.moveTab(moveTabRequest{
					Follow: tt.follow, Attachment: ac,
					Source:      moveSessionLocator{ID: source.id, Incarnation: source.incarnation, Name: source.name},
					SourceTabID: "source-tab",
					Destination: moveSessionLocator{ID: destination.id, Incarnation: destination.incarnation, Name: destination.name},
				}))
				synctest.Wait()
				require.Len(t, destination.tabs, 2)
			})
		})
	}
}

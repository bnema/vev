package daemon

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/layout"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
)

var shutdownTestSize = domain.Size{Cols: 80, Rows: 24}

// endProgramsBeforeFinalCheckpoint makes the stop wait until every pane reader
// has handled the end of its program before it goes on, as the real daemon does.
// It must run inside a synctest bubble.
func endProgramsBeforeFinalCheckpoint(d *Daemon) {
	cancel := d.paneProcessCancel
	d.paneProcessCancel = func() {
		cancel()
		synctest.Wait()
	}
}

func panesPerTab(sess *session) []int {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	counts := make([]int, 0, len(sess.tabs))
	for _, tb := range sess.tabs {
		tb.mu.Lock()
		counts = append(counts, len(layout.LeafIDs(tb.tree.Root)))
		tb.mu.Unlock()
	}
	return counts
}

// A daemon stop cancels every pane process, so every reader sees its program
// end. Those ends are the stop's own doing and must leave the layout that the
// final checkpoint saves untouched.
func TestShutdownKeepsTabsAndPanesWhenPaneProgramsEnd(t *testing.T) {
	newSession := func(t *testing.T, d *Daemon, name string) *session {
		t.Helper()
		sess, err := createSessionForTest(d, name, false, "/tmp", shutdownTestSize, terminalEnv{}, nil)
		require.NoError(t, err)
		return sess
	}
	tests := []struct {
		name  string
		setup func(*testing.T, *Daemon) []*session
		want  [][]int
	}{
		{
			name: "split panes and a second tab",
			setup: func(t *testing.T, d *Daemon) []*session {
				sess := newSession(t, d, "work")
				require.NoError(t, d.splitPane(sess, nil, layout.Right))
				require.NoError(t, d.createTab(sess, shutdownTestSize))
				return []*session{sess}
			},
			want: [][]int{{2, 1}},
		},
		{
			name: "single pane tabs",
			setup: func(t *testing.T, d *Daemon) []*session {
				sess := newSession(t, d, "work")
				require.NoError(t, d.createTab(sess, shutdownTestSize))
				require.NoError(t, d.createTab(sess, shutdownTestSize))
				return []*session{sess}
			},
			want: [][]int{{1, 1, 1}},
		},
		{
			name: "stacked panes",
			setup: func(t *testing.T, d *Daemon) []*session {
				sess := newSession(t, d, "work")
				require.NoError(t, d.stackPane(sess, nil))
				require.NoError(t, d.stackPane(sess, nil))
				return []*session{sess}
			},
			want: [][]int{{3}},
		},
		{
			// The floating pane and the spare shell are not saved: their ends
			// must not disturb the tiled panes either.
			name: "open floating pane",
			setup: func(t *testing.T, d *Daemon) []*session {
				sess := newSession(t, d, "work")
				require.NoError(t, d.splitPane(sess, nil, layout.Right))
				require.NoError(t, d.toggleFloating(sess, nil))
				synctest.Wait()
				tb := sess.firstTab()
				tb.mu.Lock()
				defer tb.mu.Unlock()
				require.Equal(t, floatingVisible, tb.floating.state)
				return []*session{sess}
			},
			want: [][]int{{2}},
		},
		{
			name: "pane moved to another session",
			setup: func(t *testing.T, d *Daemon) []*session {
				source := newSession(t, d, "source")
				destination := newSession(t, d, "destination")
				require.NoError(t, d.splitPane(source, nil, layout.Right))
				sourceTab, destinationTab := source.firstTab(), destination.firstTab()
				sourceTab.mu.Lock()
				moved := sourceTab.focusedPane()
				sourceTab.mu.Unlock()
				require.NoError(t, d.movePane(movePaneRequest{
					Source:           moveSessionLocator{ID: source.id, Incarnation: source.incarnation},
					SourceTabID:      domain.TabStableID(sourceTab.stableID),
					SourcePaneID:     domain.PaneStableID(moved.stableID),
					Destination:      moveSessionLocator{ID: destination.id, Incarnation: destination.incarnation},
					DestinationTabID: domain.TabStableID(destinationTab.stableID),
				}))
				return []*session{source, destination}
			},
			want: [][]int{{1}, {2}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, newLifetimePTYFactory(t), newStubClock(t))
				sessions := tt.setup(t, d)
				synctest.Wait()
				layouts := func() [][]int {
					got := make([][]int, 0, len(sessions))
					for _, sess := range sessions {
						got = append(got, panesPerTab(sess))
					}
					return got
				}
				require.Equal(t, tt.want, layouts())
				endProgramsBeforeFinalCheckpoint(d)

				require.False(t, d.shutdownAll(protocol.ReasonServerShutdown))
				synctest.Wait()

				require.Equal(t, tt.want, layouts())
			})
		})
	}
}

// Outside a daemon stop, ending a program or killing a session still removes
// what the user asked to remove.
func TestUserStillRemovesPanesAndSessions(t *testing.T) {
	tests := []struct {
		name     string
		act      func(*testing.T, *Daemon, *session)
		wantLive []int
	}{
		{
			name: "program ends in a split pane",
			act: func(t *testing.T, _ *Daemon, sess *session) {
				p := sess.firstTab().focusedPane()
				require.NoError(t, p.pty.Close())
			},
			wantLive: []int{1, 1},
		},
		{
			name: "kill session",
			act: func(t *testing.T, d *Daemon, sess *session) {
				require.NoError(t, d.killSession(sess, protocol.ReasonSessionKilled, true))
			},
		},
		{
			name: "kill all sessions",
			act: func(t *testing.T, d *Daemon, _ *session) {
				require.False(t, d.purgeAllSessions(protocol.ReasonSessionKilled).Failed())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, newLifetimePTYFactory(t), newStubClock(t))
				sess, err := createSessionForTest(d, "work", false, "/tmp", shutdownTestSize, terminalEnv{}, nil)
				require.NoError(t, err)
				require.NoError(t, d.splitPane(sess, nil, layout.Right))
				require.NoError(t, d.createTab(sess, shutdownTestSize))
				synctest.Wait()

				tt.act(t, d, sess)
				synctest.Wait()

				d.mu.Lock()
				_, live := d.sessions[sess.id]
				_, stored := d.inactive["work"]
				d.mu.Unlock()
				require.Equal(t, tt.wantLive != nil, live)
				require.False(t, stored)
				if live {
					require.Equal(t, tt.wantLive, panesPerTab(sess))
				}
				d.shutdownAll(protocol.ReasonServerShutdown)
			})
		})
	}
}

package daemon

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/keys"
	"bnema.dev/vev/internal/usecase/ui"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestResolveLocalSessionMarks(t *testing.T) {
	tests := []struct {
		name   string
		marked bool
		color  domain.MarkColor
	}{
		{"unmarked", false, domain.MarkColorNone},
		{"marked uncolored", true, domain.MarkColorNone},
		{"marked red", true, domain.MarkColorRed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lifecycle := newTestLifecycle(t)
			sess := &session{sessionCore: sessionCore{incarnation: lifecycle}, tabs: []*tab{{}, {marked: tt.marked}}}
			d := &Daemon{sessions: map[domain.SessionID]*session{"work": sess}}
			entries := []recentRouteDisplay{{lifecycle: lifecycle}, {kind: recentRouteRemote, lifecycle: lifecycle}, {lifecycle: newTestLifecycle(t)}}
			if tt.marked {
				d.sessionMarks.Store(lifecycle, tt.color)
			}
			d.resolveSessionMarks(entries)
			require.Equal(t, tt.marked, entries[0].marked)
			require.Equal(t, tt.color, entries[0].markColor)
			for _, other := range entries[1:] {
				require.False(t, other.marked)
				require.Equal(t, domain.MarkColorNone, other.markColor)
			}
		})
	}
}

func TestSessionMarkCellsAndWidths(t *testing.T) {
	for _, ranked := range []bool{false, true} {
		for _, activity := range []statusActivity{activityNone, activityWorking, activityDone, activityBell} {
			t.Run(fmt.Sprintf("%t/%d", ranked, activity), func(t *testing.T) {
				glyphs := ui.ASCIIGlyphs()
				styles := resolveStyles(nil)
				cell := sessionCellPaint{frame: pulseFrameCount / 2, spinner: glyphs.Spinner, glyphs: glyphs, done: styles.AgentDone, styles: &styles}
				row := make([]renderer.Cell, 30)
				x := 0
				entry := recentRouteDisplay{name: "work", marked: true, activity: activity}
				wantWidth := recentRouteDisplayWidth(entry)
				if ranked {
					drawRankedStatusSessionEntry(row, &x, rankedRecent{rank: 1, name: "work", marked: true, activity: activity}, styles.SurfaceInactive, cell)
					wantWidth += 2
				} else {
					drawStatusSessionEntry(row, &x, entry, styles.SurfaceInactive, cell)
				}
				require.Equal(t, wantWidth, x)
				require.Contains(t, rowText(row), "#")
				if activity != activityNone {
					require.Equal(t, 10, recentRouteDisplayWidth(entry))
				}
				for _, c := range row {
					if c.Rune == '#' {
						require.True(t, c.Style.Bold)
						require.Equal(t, styles.SurfaceInactive.BackgroundRGB, c.Style.BackgroundRGB)
					}
				}
				require.Empty(t, fitMRU([]recentRouteDisplay{entry}, wantWidth-1, 0, "", ranked))
			})
		}
	}
}

func TestToggleMarkRepaintsRouteViewer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, ac, _, releases := newManualTabSession(t, 1)
		defer releases[0]()
		other, sends := addAgentTestSession(t, d, "other")
		viewer := testAttachment(other)
		viewer.setRouteSnapshot(protocol.RecentRouteSnapshot{Generation: 1, Entries: []protocol.RecentRouteEntry{{Key: 1, Generation: 1, Name: sess.name, Visited: true, Target: protocol.ExactSessionTarget{LifecycleID: sess.incarnation, SessionName: sess.name}}}})
		rc := d.attachCoordinator(other, nil, viewer, true)
		rc.opts.clock = nil
		(daemonKeyHandler{d: d, ac: ac}).Action(keys.ActionToggleMark, nil)
		d.handlePromptInput(ac, []byte("\r"))
		rc.fireCurrent(false)
		screen := renderer.NewScreen(viewer.geometrySnapshot().Size.Cols, viewer.geometrySnapshot().Size.Rows)
		apply := func() {
			for _, frame := range drainAllFrames(sends) {
				if envelopeMessageName(t, frame.Payload) == "Output" {
					screen.Write(unmarshalTestOutput(t, frame.Payload).Data)
				}
			}
		}
		apply()
		require.Contains(t, screenLineText(screen, screen.Rows()-1), string(ui.NerdGlyphs().Mark))
		(daemonKeyHandler{d: d, ac: ac}).Action(keys.ActionToggleMark, nil)
		rc.fireCurrent(false)
		apply()
		require.NotContains(t, screenLineText(screen, screen.Rows()-1), string(ui.NerdGlyphs().Mark))
	})
}

func TestSessionMarkRemoval(t *testing.T) {
	for _, removeSession := range []bool{false, true} {
		t.Run(fmt.Sprint(removeSession), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, sess, _, _, releases := newManualTabSession(t, 2)
				for _, release := range releases {
					defer release()
				}
				sess.mu.Lock()
				sess.tabs[1].marked = true
				d.publishSessionMarkLocked(sess)
				sess.mu.Unlock()
				_, ok := d.sessionMarks.Load(sess.incarnation)
				require.True(t, ok)
				if removeSession {
					require.NoError(t, d.killSession(sess, protocol.ReasonSessionKilled, false))
				} else {
					require.NoError(t, d.closeTab(sess, sess.tabs[1], false))
				}
				_, ok = d.sessionMarks.Load(sess.incarnation)
				require.False(t, ok)
			})
		})
	}
}

func TestSessionMarkColorAggregate(t *testing.T) {
	base := time.Unix(100, 0)
	type mark struct {
		marked    bool
		color     domain.MarkColor
		coloredAt time.Time
	}
	tests := []struct {
		name      string
		marks     [3]mark
		wantOK    bool
		wantColor domain.MarkColor
	}{
		{"latest wins", [3]mark{{true, domain.MarkColorRed, base}, {true, domain.MarkColorBlue, base.Add(time.Second)}}, true, domain.MarkColorBlue},
		{"unmarking latest falls back", [3]mark{{true, domain.MarkColorRed, base}, {false, domain.MarkColorNone, time.Time{}}}, true, domain.MarkColorRed},
		{"tie picks lowest index", [3]mark{{true, domain.MarkColorGreen, base}, {true, domain.MarkColorCyan, base}}, true, domain.MarkColorGreen},
		{"older colored beats uncolored", [3]mark{{true, domain.MarkColorRed, base}, {true, domain.MarkColorNone, time.Time{}}}, true, domain.MarkColorRed},
		{"all uncolored is none but marked", [3]mark{{true, domain.MarkColorNone, time.Time{}}, {true, domain.MarkColorNone, time.Time{}}}, true, domain.MarkColorNone},
		{"none marked removes session", [3]mark{}, false, domain.MarkColorNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, sess, _, _, releases := newManualTabSession(t, 3)
				for _, release := range releases {
					defer release()
				}
				sess.mu.Lock()
				for i, m := range tt.marks {
					sess.tabs[i].marked, sess.tabs[i].markColor, sess.tabs[i].markColoredAt = m.marked, m.color, m.coloredAt
				}
				d.publishSessionMarkLocked(sess)
				sess.mu.Unlock()
				view := sess.snapshotView(viewOptions{})
				value, ok := d.sessionMarks.Load(sess.incarnation)
				require.Equal(t, tt.wantOK, ok)
				require.Equal(t, tt.wantOK, view.marked)
				require.Equal(t, tt.wantColor, view.markColor)
				if ok {
					require.Equal(t, tt.wantColor, value)
				}
			})
		})
	}
}

// setMarkClock gives d a clock whose Now reads *now.
func setMarkClock(t *testing.T, d *Daemon, now *time.Time) {
	t.Helper()
	clock := portsmocks.NewMockClock(t)
	clock.EXPECT().Now().RunAndReturn(func() time.Time { return *now }).Maybe()
	clock.EXPECT().NewTimer(mock.Anything).Return(newStubTimer(t)).Maybe()
	d.clock = clock
}

func TestSessionMarkRecolor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, _, _, releases := newManualTabSession(t, 2)
		for _, release := range releases {
			defer release()
		}
		now := time.Unix(1000, 0)
		setMarkClock(t, d, &now)
		a, b := sess.tabs[0], sess.tabs[1]
		aggregate := func() domain.MarkColor {
			value, ok := d.sessionMarks.Load(sess.incarnation)
			require.True(t, ok)
			return value.(domain.MarkColor)
		}
		require.NoError(t, d.toggleMark(sess, a, "", domain.MarkColorRed))
		now = now.Add(time.Second)
		require.NoError(t, d.toggleMark(sess, b, "", domain.MarkColorBlue))
		require.Equal(t, domain.MarkColorBlue, aggregate())

		now = now.Add(time.Second)
		require.NoError(t, d.saveMark(sess, a, "", domain.MarkColorGreen))
		require.Equal(t, domain.MarkColorGreen, aggregate(), "recoloring the older tab makes its color the latest")
		require.NotEqual(t, a.markedAt, a.markColoredAt, "markedAt keeps the jump-mark order")

		now = now.Add(time.Second)
		require.NoError(t, d.saveMark(sess, b, "note", domain.MarkColorBlue))
		require.Equal(t, domain.MarkColorGreen, aggregate(), "saving an unchanged color does not reorder")

		now = now.Add(time.Second)
		require.NoError(t, d.saveMark(sess, a, "", domain.MarkColorNone))
		require.True(t, a.markColoredAt.IsZero())
		require.Equal(t, domain.MarkColorBlue, aggregate(), "an uncolored tab falls back to the other color")
	})
}

func TestUnmarkClearsColor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, ac, _, releases := newManualTabSession(t, 1)
		defer releases[0]()
		stopOverlayTimersAtCleanup(t, ac)
		exec := paletteExec{d: d, sess: sess, ac: ac}
		require.NoError(t, exec.ToggleMark())
		d.handlePromptInput(ac, []byte("\t\r"))
		tb := sess.tabs[0]
		require.Equal(t, domain.MarkColorRed, tb.markColor)
		require.False(t, tb.markColoredAt.IsZero())

		require.NoError(t, exec.ToggleMark())
		require.False(t, tb.marked)
		require.Equal(t, domain.MarkColorNone, tb.markColor)
		require.True(t, tb.markColoredAt.IsZero())
		_, ok := d.sessionMarks.Load(sess.incarnation)
		require.False(t, ok)
	})
}

func TestSaveMarkOnUnmarkedTabChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, _, _, releases := newManualTabSession(t, 1)
		defer releases[0]()
		tb := sess.tabs[0]
		require.NoError(t, d.saveMark(sess, tb, "note", domain.MarkColorRed))
		require.False(t, tb.marked)
		require.Empty(t, tb.markNote)
		require.Equal(t, domain.MarkColorNone, tb.markColor)
		require.True(t, tb.markColoredAt.IsZero())
		_, ok := d.sessionMarks.Load(sess.incarnation)
		require.False(t, ok)
	})
}

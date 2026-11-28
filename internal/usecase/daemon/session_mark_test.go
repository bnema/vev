package daemon

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	renderer "bnema.dev/vev-vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/keys"
	"bnema.dev/vev/internal/usecase/ui"
	"github.com/stretchr/testify/require"
)

func TestResolveLocalSessionMarks(t *testing.T) {
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprint(marked), func(t *testing.T) {
			lifecycle := newTestLifecycle(t)
			sess := &session{sessionCore: sessionCore{incarnation: lifecycle}, tabs: []*tab{{}, {marked: marked}}}
			d := &Daemon{sessions: map[domain.SessionID]*session{"work": sess}}
			entries := []recentRouteDisplay{{lifecycle: lifecycle}, {kind: recentRouteRemote, lifecycle: lifecycle}, {lifecycle: newTestLifecycle(t)}}
			if marked {
				d.sessionMarks.Store(lifecycle, domain.MarkColorNone)
			}
			d.resolveSessionMarks(entries)
			require.Equal(t, marked, entries[0].marked)
			require.False(t, entries[1].marked)
			require.False(t, entries[2].marked)
		})
	}
}

func TestSessionMarkCellsAndWidths(t *testing.T) {
	for _, ranked := range []bool{false, true} {
		for _, activity := range []statusActivity{activityNone, activityWorking, activityDone, activityBell} {
			t.Run(fmt.Sprintf("%t/%d", ranked, activity), func(t *testing.T) {
				glyphs := ui.ASCIIGlyphs()
				styles := resolveStyles(nil)
				cell := sessionCellPaint{frame: pulseFrameCount / 2, spinner: glyphs.Spinner, glyphs: glyphs, done: styles.AgentDone}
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

func TestMarkFlagFollowsTitleColor(t *testing.T) {
	styles := resolveStyles(nil)
	glyphs := ui.ASCIIGlyphs()
	faded := styles.SurfaceInactive
	faded.ForegroundRGB.R, faded.ForegroundRGB.G, faded.ForegroundRGB.B = 10, 20, 30
	faded.HasForegroundRGB = true
	tests := []struct {
		name  string
		style renderer.Style
	}{
		{"active MRU entry", styles.SurfaceActive},
		{"faded MRU entry", faded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			row := make([]renderer.Cell, 30)
			x := 0
			cell := sessionCellPaint{glyphs: glyphs, done: styles.AgentDone}
			drawStatusSessionEntry(row, &x, recentRouteDisplay{name: "work", marked: true}, tt.style, cell)
			var name, flag *renderer.Cell
			for i := range row {
				switch row[i].Rune {
				case 'w':
					name = &row[i]
				case glyphs.Mark:
					flag = &row[i]
				}
			}
			require.NotNil(t, name)
			require.NotNil(t, flag)
			require.True(t, flag.Style.Bold)
			require.Equal(t, name.Style.Foreground, flag.Style.Foreground)
			require.Equal(t, name.Style.HasForegroundRGB, flag.Style.HasForegroundRGB)
			require.Equal(t, name.Style.ForegroundRGB, flag.Style.ForegroundRGB)
			require.Equal(t, name.Style.BackgroundRGB, flag.Style.BackgroundRGB)
		})
	}
}

func TestTopBarMarkFlagMatchesName(t *testing.T) {
	styles := resolveStyles(nil)
	glyphs := ui.ASCIIGlyphs()
	for _, active := range []bool{false, true} {
		t.Run(fmt.Sprintf("active=%t", active), func(t *testing.T) {
			row := make([]renderer.Cell, 30)
			drawTopBarActivity(row, statusSnapshot{tabs: []statusTab{{name: "tab", active: active, marked: true}}}, 0, 0, nil, glyphs, "", styles)
			surface, nameStyle := styles.SurfaceInactive, styles.TabInactive
			if active {
				surface, nameStyle = styles.SurfaceActive, styles.TabActive
			}
			var flag *renderer.Cell
			for i := range row {
				if row[i].Rune == glyphs.Mark {
					flag = &row[i]
				}
			}
			require.NotNil(t, flag)
			require.True(t, flag.Style.Bold)
			require.Equal(t, nameStyle.Foreground, flag.Style.Foreground)
			require.Equal(t, nameStyle.HasForegroundRGB, flag.Style.HasForegroundRGB)
			require.Equal(t, nameStyle.ForegroundRGB, flag.Style.ForegroundRGB)
			require.Equal(t, surface.BackgroundRGB, flag.Style.BackgroundRGB)
		})
	}
}

func TestSessionMarkColorAggregate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, _, _, releases := newManualTabSession(t, 3)
		for _, release := range releases {
			defer release()
		}
		base := time.Unix(100, 0)
		type mark struct {
			marked bool
			color  domain.MarkColor
			at     time.Time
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
			{"older colored beats newer uncolored", [3]mark{{true, domain.MarkColorRed, base}, {true, domain.MarkColorNone, base.Add(time.Second)}}, true, domain.MarkColorRed},
			{"all uncolored is none but marked", [3]mark{{true, domain.MarkColorNone, base}, {true, domain.MarkColorNone, base.Add(time.Second)}}, true, domain.MarkColorNone},
			{"none marked removes session", [3]mark{}, false, domain.MarkColorNone},
		}
		for _, tt := range tests {
			sess.mu.Lock()
			for i, m := range tt.marks {
				sess.tabs[i].marked, sess.tabs[i].markColor, sess.tabs[i].markedAt = m.marked, m.color, m.at
			}
			d.publishSessionMarkLocked(sess)
			sess.mu.Unlock()
			view := sess.snapshotView(viewOptions{})
			value, ok := d.sessionMarks.Load(sess.incarnation)
			require.Equal(t, tt.wantOK, ok, tt.name)
			require.Equal(t, tt.wantOK, view.marked)
			require.Equal(t, tt.wantColor, view.markColor, tt.name)
			if ok {
				require.Equal(t, tt.wantColor, value)
			}
		}
	})
}

package daemon

import (
	"testing"
	"testing/synctest"

	renderer "bnema.dev/vev-vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/usecase/ui"
	"github.com/stretchr/testify/require"
)

func TestMarkPromptColorKeys(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  domain.MarkColor
	}{
		{"enter keeps none", "\r", domain.MarkColorNone},
		{"tab cycles forward", "\t\r", domain.MarkColorRed},
		{"two tabs", "\t\t\r", domain.MarkColorGreen},
		{"shift-tab wraps back", "\x1b[Z\r", domain.MarkColorCyan},
		{"tab then shift-tab", "\t\x1b[Z\r", domain.MarkColorNone},
		{"seven tabs wrap", "\t\t\t\t\t\t\t\r", domain.MarkColorNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, sess, ac, _, releases := newManualTabSession(t, 1)
				defer releases[0]()
				stopOverlayTimersAtCleanup(t, ac)
				require.NoError(t, (paletteExec{d: d, sess: sess, ac: ac}).ToggleMark())
				require.True(t, ac.overlays.prompt.HasChoices())
				d.handlePromptInput(ac, []byte(tt.input))
				require.True(t, sess.tabs[0].marked)
				require.Equal(t, tt.want, sess.tabs[0].markColor)
			})
		})
	}
}

func TestEditMarkPromptPreselects(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		wantNote  string
		wantColor domain.MarkColor
	}{
		{"enter keeps both", "\r", "old", domain.MarkColorBlue},
		{"tab changes color", "\t\r", "old", domain.MarkColorMagenta},
		{"note and color", "!\x1b[Z\r", "old!", domain.MarkColorYellow},
		{"escape keeps both", "\t\x1b", "old", domain.MarkColorBlue},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, sess, ac, _, releases := newManualTabSession(t, 1)
				defer releases[0]()
				stopOverlayTimersAtCleanup(t, ac)
				sess.tabs[0].marked, sess.tabs[0].markNote, sess.tabs[0].markColor = true, "old", domain.MarkColorBlue
				sess.mu.Lock()
				d.publishSessionMarkLocked(sess)
				sess.mu.Unlock()
				require.NoError(t, (paletteExec{d: d, sess: sess, ac: ac}).EditMark())
				require.Equal(t, "old", ac.overlays.prompt.Value())
				require.Equal(t, int(domain.MarkColorBlue), ac.overlays.prompt.Selected())
				d.handlePromptInput(ac, []byte(tt.input))
				require.Equal(t, tt.wantNote, sess.tabs[0].markNote)
				require.Equal(t, tt.wantColor, sess.tabs[0].markColor)
				_, ok := d.sessionMarks.Load(sess.incarnation)
				require.True(t, ok)
			})
		})
	}
}

func TestPlainPromptIgnoresTab(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, ac, _, releases := newManualTabSession(t, 1)
		defer releases[0]()
		stopOverlayTimersAtCleanup(t, ac)
		d.enterPrompt(sess, ac, " Rename ", "x", func(string) error { return nil })
		d.handlePromptInput(ac, []byte("\t\x1b[Z"))
		require.False(t, ac.overlays.prompt.HasChoices())
		require.Equal(t, 0, ac.overlays.prompt.Selected())
		require.Equal(t, "x", ac.overlays.prompt.Value())
	})
}

func TestPromptModalHeight(t *testing.T) {
	for _, tt := range []struct {
		choices bool
		want    int
	}{{false, 4}, {true, 5}} {
		require.Equal(t, tt.want, promptModalFor(" p ", tt.choices).FixedHeight)
	}
}

func TestMarkFlagRenderedWithColor(t *testing.T) {
	styles := resolveStyles(nil)
	glyphs := ui.ASCIIGlyphs()
	flagOf := func(row []renderer.Cell) renderer.Style {
		for _, c := range row {
			if c.Rune == glyphs.Mark {
				return c.Style
			}
		}
		t.Fatal("flag not drawn")
		return renderer.Style{}
	}
	colors := []domain.MarkColor{domain.MarkColorNone, domain.MarkColorRed}

	for _, color := range colors {
		for _, active := range []bool{false, true} {
			row := make([]renderer.Cell, 30)
			drawTopBarActivity(row, statusSnapshot{tabs: []statusTab{{name: "tab", active: active, marked: true, markColor: color}}}, 0, 0, nil, glyphs, "", styles)
			surface, name := styles.SurfaceInactive, styles.TabInactive
			if active {
				surface, name = styles.SurfaceActive, styles.TabActive
			}
			entry := surface
			entry.Foreground, entry.HasForegroundRGB, entry.ForegroundRGB = name.Foreground, name.HasForegroundRGB, name.ForegroundRGB
			got := flagOf(row)
			require.Equal(t, styles.MarkFlag(entry, color, 0, 0), got, "top bar color=%v active=%t", color, active)
			if color == domain.MarkColorNone {
				require.Equal(t, name.ForegroundRGB, got.ForegroundRGB)
			}
		}
	}

	recent := []struct {
		name       string
		style      renderer.Style
		idx, count int
	}{
		{"active entry", styles.SurfaceActive, 0, 0},
		{"first MRU", styles.MRUStyle(0, 3), 0, 3},
		{"faded MRU", styles.MRUStyle(2, 3), 2, 3},
	}
	for _, color := range colors {
		for _, tt := range recent {
			row := make([]renderer.Cell, 30)
			x := 0
			cell := sessionCellPaint{glyphs: glyphs, done: styles.AgentDone, markFlag: styles.MarkFlag, mruIndex: tt.idx, mruCount: tt.count}
			drawStatusSessionEntry(row, &x, recentRouteDisplay{name: "work", marked: true, markColor: color}, tt.style, cell)
			require.Equal(t, styles.MarkFlag(tt.style, color, tt.idx, tt.count), flagOf(row), "%s color=%v", tt.name, color)
		}
	}
}

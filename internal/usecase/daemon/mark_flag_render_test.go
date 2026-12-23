package daemon

import (
	"testing"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	themeui "bnema.dev/vev/internal/usecase/theme"
	"bnema.dev/vev/internal/usecase/ui"
	"github.com/stretchr/testify/require"
)

func markFlagTheme() (themeui.TerminalColors, renderer.RGB) {
	red := renderer.RGB{R: 0xff, G: 0xa0, B: 0xa0}
	th := themeui.TerminalColors{
		Foreground: renderer.RGB{R: 0xd8, G: 0xdc, B: 0xe8}, Background: renderer.RGB{R: 0x08, G: 0x09, B: 0x0a},
		HasFG: true, HasBG: true, Known: true,
	}
	th.Palette[1], th.Palette[4] = red, renderer.RGB{R: 0x40, G: 0x80, B: 0xff}
	th.PaletteKnown = 1<<1 | 1<<4
	return th, red
}

// findCell returns the first cell drawing r.
func findCell(t *testing.T, row []renderer.Cell, r rune) renderer.Cell {
	t.Helper()
	for _, c := range row {
		if c.Rune == r {
			return c
		}
	}
	t.Fatalf("cell %q not drawn", r)
	return renderer.Cell{}
}

func TestMarkFlagRendering(t *testing.T) {
	th, red := markFlagTheme()
	accent := domain.ThemeAccent{Mode: domain.ThemeAccentSlot, Slot: 4}
	full := themeui.Resolve(th, themeui.ChromePolicy{Accent: accent}).Styles
	reduced := themeui.ResolveForColor(th, themeui.ChromePolicy{Accent: accent}, terminalcap.ColorCapabilities{Mode: terminalcap.ANSI16}).Styles
	glyphs := ui.ASCIIGlyphs()

	recent := func(styles themeui.Styles, entries []recentRouteDisplay, ranked []rankedRecent) []renderer.Cell {
		row := make([]renderer.Cell, 60)
		drawStatusBarState(row, barState{status: statusSnapshot{session: "s"}, mru: entries, rankedRecent: ranked, glyphs: glyphs}, styles)
		return row
	}
	entries := func(color domain.MarkColor, marked int) []recentRouteDisplay {
		out := []recentRouteDisplay{{name: "aaa"}, {name: "bbb"}, {name: "ccc"}}
		out[marked].marked, out[marked].markColor = true, color
		return out
	}
	top := func(styles themeui.Styles, active bool, color domain.MarkColor) []renderer.Cell {
		row := make([]renderer.Cell, 40)
		drawTopBarActivity(row, statusSnapshot{tabs: []statusTab{{name: "tab", active: active, marked: true, markColor: color}}}, 0, 0, nil, glyphs, "", styles)
		return row
	}

	t.Run("recent bar", func(t *testing.T) {
		tests := []struct {
			name   string
			color  domain.MarkColor
			marked int // entry index among three MRU entries
			check  func(t *testing.T, flag, name renderer.Cell, entry renderer.Style)
		}{
			{"none keeps the title color", domain.MarkColorNone, 0, func(t *testing.T, flag, name renderer.Cell, _ renderer.Style) {
				require.Equal(t, name.Style.ForegroundRGB, flag.Style.ForegroundRGB)
				require.True(t, flag.Style.Bold)
			}},
			{"red on the newest entry is the palette red", domain.MarkColorRed, 0, func(t *testing.T, flag, _ renderer.Cell, _ renderer.Style) {
				require.Equal(t, red, flag.Style.ForegroundRGB)
			}},
			{"red on a faded entry is dimmed", domain.MarkColorRed, 2, func(t *testing.T, flag, _ renderer.Cell, entry renderer.Style) {
				require.Equal(t, full.MarkFlag(entry, domain.MarkColorRed, 2, 3).ForegroundRGB, flag.Style.ForegroundRGB)
				require.NotEqual(t, red, flag.Style.ForegroundRGB)
				require.NotEqual(t, full.MarkFlag(entry, domain.MarkColorRed, 0, 0), flag.Style)
			}},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				row := recent(full, entries(tt.color, tt.marked), nil)
				entry := full.MRUStyle(tt.marked, 3)
				flag := findCell(t, row, glyphs.Mark)
				name := findCell(t, row, []rune([]string{"aaa", "bbb", "ccc"}[tt.marked])[0])
				require.Equal(t, entry.BackgroundRGB, flag.Style.BackgroundRGB)
				tt.check(t, flag, name, entry)
			})
		}
		t.Run("ranked entry does not fade", func(t *testing.T) {
			row := recent(full, nil, []rankedRecent{{rank: 3, name: "ccc", marked: true, markColor: domain.MarkColorRed}})
			flag := findCell(t, row, glyphs.Mark)
			require.Equal(t, red, flag.Style.ForegroundRGB)
			require.Equal(t, full.MarkFlag(full.SurfaceInactive, domain.MarkColorRed, 0, 0), flag.Style)
		})
	})

	t.Run("top bar", func(t *testing.T) {
		tests := []struct {
			name   string
			styles themeui.Styles
			active bool
			color  domain.MarkColor
			check  func(t *testing.T, flag renderer.Style, name themeui.Styles)
		}{
			{"red inactive tab is red", full, false, domain.MarkColorRed, func(t *testing.T, flag renderer.Style, _ themeui.Styles) {
				require.Equal(t, red, flag.ForegroundRGB)
				require.Equal(t, full.SurfaceInactive.BackgroundRGB, flag.BackgroundRGB)
				require.True(t, flag.Bold)
			}},
			{"none keeps the name color", full, false, domain.MarkColorNone, func(t *testing.T, flag renderer.Style, s themeui.Styles) {
				require.Equal(t, s.TabInactive.ForegroundRGB, flag.ForegroundRGB)
			}},
			{"red active tab stays red without contrast", full, true, domain.MarkColorRed, func(t *testing.T, flag renderer.Style, s themeui.Styles) {
				// red lacks 3:1 contrast on the accent surface; the flag keeps it anyway.
				require.Less(t, themeui.ContrastRatio(red, s.SurfaceActive.BackgroundRGB), 3.0)
				require.Equal(t, red, flag.ForegroundRGB)
				require.Equal(t, s.SurfaceActive.BackgroundRGB, flag.BackgroundRGB)
				require.True(t, flag.Bold)
			}},
			{"none active tab keeps the name color", full, true, domain.MarkColorNone, func(t *testing.T, flag renderer.Style, s themeui.Styles) {
				require.Equal(t, s.TabActive.ForegroundRGB, flag.ForegroundRGB)
				require.Equal(t, s.SurfaceActive.BackgroundRGB, flag.BackgroundRGB)
			}},
			{"ANSI16 inactive tab uses the indexed slot", reduced, false, domain.MarkColorRed, func(t *testing.T, flag renderer.Style, _ themeui.Styles) {
				require.Equal(t, 1, flag.Foreground)
				require.False(t, flag.HasForegroundRGB)
			}},
			{"ANSI16 active inverse tab keeps the entry style", reduced, true, domain.MarkColorRed, func(t *testing.T, flag renderer.Style, s themeui.Styles) {
				require.True(t, flag.Inverse)
				require.Equal(t, s.TabActive.Foreground, flag.Foreground)
			}},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				flag := findCell(t, top(tt.styles, tt.active, tt.color), glyphs.Mark)
				tt.check(t, flag.Style, tt.styles)
			})
		}
	})
}

package theme

import (
	"testing"

	renderer "bnema.dev/vev-vt"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
)

func TestMarkFlag(t *testing.T) {
	red := renderer.RGB{R: 0xff, G: 0x40, B: 0x40}
	cyan := renderer.RGB{R: 0x00, G: 0xc8, B: 0xc8}
	palette := func(known uint16) Theme {
		th := rampTheme(false)
		th.Palette[1], th.Palette[6] = red, cyan
		th.PaletteKnown = known
		return th
	}
	entry := func(fg, bg renderer.RGB) renderer.Style {
		s := renderer.DefaultStyle()
		s.HasForegroundRGB, s.ForegroundRGB = true, fg
		s.HasBackgroundRGB, s.BackgroundRGB = true, bg
		return s
	}
	dark := renderer.RGB{R: 0x20, G: 0x20, B: 0x20}
	light := renderer.RGB{R: 0xe0, G: 0xe0, B: 0xe0}
	termBG := rampTheme(false).Background
	base := entry(light, dark)
	inverse := base
	inverse.Inverse = true
	mono := renderer.DefaultStyle()

	tests := []struct {
		name     string
		theme    Theme
		mode     terminalcap.ColorMode
		entry    renderer.Style
		color    domain.MarkColor
		index    int
		count    int
		wantFG   renderer.RGB // used when wantRGB
		wantRGB  bool
		wantSlot int // used when !wantRGB
		wantBold bool
	}{
		{name: "known slot uses palette RGB", theme: palette(1<<1 | 1<<6), mode: terminalcap.TrueColor, entry: base, color: domain.MarkColorRed, count: 1, wantRGB: true, wantFG: red},
		{name: "unknown slot falls back to indexed", theme: palette(0), mode: terminalcap.TrueColor, entry: base, color: domain.MarkColorRed, count: 1, wantSlot: 1},
		{name: "ANSI16 uses indexed slot", theme: palette(1 << 1), mode: terminalcap.ANSI16, entry: mono, color: domain.MarkColorRed, count: 1, wantSlot: 1},
		{name: "monochrome keeps entry", theme: palette(1 << 1), mode: terminalcap.Monochrome, entry: mono, color: domain.MarkColorRed, count: 1, wantSlot: -1},
		{name: "inverse entry keeps entry", theme: palette(1 << 1), mode: terminalcap.TrueColor, entry: inverse, color: domain.MarkColorRed, count: 1, wantRGB: true, wantFG: light},
		{name: "low contrast keeps entry fg", theme: palette(1 << 6), mode: terminalcap.TrueColor, entry: entry(light, cyan), color: domain.MarkColorCyan, count: 1, wantRGB: true, wantFG: light},
		{name: "oldest MRU entry fades 60 percent", theme: palette(1 << 1), mode: terminalcap.TrueColor, entry: base, color: domain.MarkColorRed, index: 4, count: 5, wantRGB: true, wantFG: Blend(red, termBG, 0.6)},
		{name: "middle MRU entry fades proportionally", theme: palette(1 << 1), mode: terminalcap.TrueColor, entry: base, color: domain.MarkColorRed, index: 1, count: 3, wantRGB: true, wantFG: Blend(red, termBG, 0.3)},
		{name: "none keeps entry", theme: palette(1 << 1), mode: terminalcap.TrueColor, entry: base, color: domain.MarkColorNone, count: 1, wantRGB: true, wantFG: light},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			styles := ResolveForColor(tt.theme, domain.ThemeAccent{Mode: domain.ThemeAccentAuto}, terminalcap.ColorCapabilities{Mode: tt.mode}).Styles
			got := styles.MarkFlag(tt.entry, tt.color, tt.index, tt.count)
			require.True(t, got.Bold)
			require.Equal(t, tt.entry.Inverse, got.Inverse)
			require.Equal(t, tt.entry.BackgroundRGB, got.BackgroundRGB)
			require.Equal(t, tt.entry.HasBackgroundRGB, got.HasBackgroundRGB)
			if tt.wantRGB {
				require.True(t, got.HasForegroundRGB)
				require.Equal(t, tt.wantFG, got.ForegroundRGB)
				return
			}
			require.False(t, got.HasForegroundRGB)
			require.Equal(t, tt.wantSlot, got.Foreground)
		})
	}
}

func TestMarkSwatch(t *testing.T) {
	red := renderer.RGB{R: 0xff, G: 0x40, B: 0x40}
	th := rampTheme(false)
	th.Palette[1], th.PaletteKnown = red, 1<<1
	accent := domain.ThemeAccent{Mode: domain.ThemeAccentAuto}
	full := Resolve(th, accent).Styles
	reduced := ResolveForColor(th, accent, terminalcap.ColorCapabilities{Mode: terminalcap.ANSI16}).Styles

	tests := []struct {
		name   string
		styles Styles
		color  domain.MarkColor
		want   func(Styles) renderer.Style
	}{
		{"none is plain prompt", full, domain.MarkColorNone, func(s Styles) renderer.Style { return s.PromptBase }},
		{"known slot RGB", full, domain.MarkColorRed, func(s Styles) renderer.Style {
			p := s.PromptBase
			p.HasForegroundRGB, p.ForegroundRGB = true, red
			return p
		}},
		{"indexed fallback", full, domain.MarkColorBlue, func(s Styles) renderer.Style {
			p := s.PromptBase
			p.Foreground = 4
			return p
		}},
		{"reduced indexed", reduced, domain.MarkColorGreen, func(s Styles) renderer.Style {
			p := s.PromptBase
			p.Foreground = 2
			return p
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want(tt.styles), tt.styles.MarkSwatch(tt.color))
		})
	}
}

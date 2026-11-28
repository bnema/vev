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
		{name: "low contrast keeps the chosen color", theme: palette(1 << 6), mode: terminalcap.TrueColor, entry: entry(light, cyan), color: domain.MarkColorCyan, count: 1, wantRGB: true, wantFG: cyan},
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

func TestMarkFlagFadesLikeMRUEntries(t *testing.T) {
	red := renderer.RGB{R: 0xff, G: 0xa0, B: 0xa0}
	th := rampTheme(false)
	th.Palette[1], th.Palette[4] = red, renderer.RGB{R: 0x40, G: 0x80, B: 0xff}
	th.PaletteKnown = 1<<1 | 1<<4
	ramp := Resolve(th, domain.ThemeAccent{Mode: domain.ThemeAccentSlot, Slot: 4}).Styles
	neutral := Resolve(th, domain.ThemeAccent{Mode: domain.ThemeAccentSlot, Slot: 9}).Styles
	require.True(t, ramp.markFade)
	require.False(t, neutral.markFade)

	tests := []struct {
		name       string
		styles     Styles
		idx, count int
		fade       bool
	}{
		{"newest of three", ramp, 0, 3, false},
		{"middle of three", ramp, 1, 3, true},
		{"oldest of three", ramp, 2, 3, true},
		{"single entry", ramp, 0, 1, false},
		{"oldest of nine", ramp, 8, 9, true},
		{"beyond cached counts is unfaded", ramp, 9, 10, false},
		{"no fade count zero", ramp, 0, 0, false},
		{"neutral path is unfaded", neutral, 2, 3, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entry := tt.styles.MRUStyle(tt.idx, tt.count)
			got := tt.styles.MarkFlag(entry, domain.MarkColorRed, tt.idx, tt.count)
			want := red
			if tt.fade {
				want = dimText(red, entry.BackgroundRGB, mruTextDim(tt.idx, tt.count))
				require.NotEqual(t, red, want, "fade must change the color")
			}
			require.True(t, got.HasForegroundRGB)
			require.Equal(t, want, got.ForegroundRGB)
			require.Equal(t, entry.BackgroundRGB, got.BackgroundRGB)
		})
	}
}

// TestMarkFlagKeepsLowContrastColors pins the chosen palette color on the
// newest (unfaded) MRU entry even when it contrasts poorly with the entry:
// here the noctalia red (#fd4663) on its teal accent surface, about 2:1.
func TestMarkFlagKeepsLowContrastColors(t *testing.T) {
	red := renderer.RGB{R: 0xfd, G: 0x46, B: 0x63}
	brightRed := renderer.RGB{R: 0xff, G: 0x6a, B: 0x7b}
	th := Theme{Foreground: renderer.RGB{R: 0xf2, G: 0xf3, B: 0xf3}, HasFG: true, HasBG: true, Known: true, UsePalette: true}
	th.Palette[1], th.Palette[9] = red, brightRed
	th.PaletteKnown = 1<<1 | 1<<9
	styles := Resolve(th, domain.ThemeAccent{Mode: domain.ThemeAccentRGB, RGB: [3]uint8{0x74, 0xe7, 0xd4}}).Styles
	for _, count := range []int{1, 3} {
		entry := styles.MRUStyle(0, count)
		require.Less(t, ContrastRatio(red, entry.BackgroundRGB), accentContrastMin)
		got := styles.MarkFlag(entry, domain.MarkColorRed, 0, count)
		require.True(t, got.HasForegroundRGB)
		require.Equal(t, red, got.ForegroundRGB, "count %d", count)
		require.True(t, got.Bold)
	}
}

func TestMarkFlagFadeKeepsMidContrastColors(t *testing.T) {
	// Contrast against the (2, 3) MRU entry is 3.56: above accentContrastMin,
	// below normalTextContrast, so dimText would leave it unfaded.
	mid := renderer.RGB{R: 0xb0, G: 0x60, B: 0x60}
	dark := renderer.RGB{R: 0x60, G: 0x10, B: 0x10}
	tests := []struct {
		name   string
		normal renderer.RGB
		bright renderer.RGB
		known  bool
		base   renderer.RGB // the color expected before fading
	}{
		{"mid-contrast normal color", mid, renderer.RGB{}, false, mid},
		{"bright variant is ignored", mid, dark, true, mid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			th := rampTheme(false)
			th.Palette[1], th.Palette[4], th.Palette[9] = tt.normal, renderer.RGB{R: 0x40, G: 0x80, B: 0xff}, tt.bright
			th.PaletteKnown = 1<<1 | 1<<4
			if tt.known {
				th.PaletteKnown |= 1 << 9
			}
			styles := Resolve(th, domain.ThemeAccent{Mode: domain.ThemeAccentSlot, Slot: 4}).Styles
			require.True(t, styles.markFade)
			entry := styles.MRUStyle(2, 3)
			ratio := ContrastRatio(tt.base, entry.BackgroundRGB)
			require.GreaterOrEqual(t, ratio, accentContrastMin)
			require.Less(t, ratio, normalTextContrast)
			require.Equal(t, tt.base, dimText(tt.base, entry.BackgroundRGB, mruTextDim(2, 3)), "dimText alone would not fade")

			got := styles.MarkFlag(entry, domain.MarkColorRed, 2, 3).ForegroundRGB
			require.Equal(t, dimTo(tt.base, entry.BackgroundRGB, mruTextDim(2, 3), accentContrastMin), got)
			require.NotEqual(t, tt.base, got, "the flag fades")
			require.GreaterOrEqual(t, ContrastRatio(got, entry.BackgroundRGB), accentContrastMin)
		})
	}
}

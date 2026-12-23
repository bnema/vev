package theme

import (
	"testing"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	"github.com/stretchr/testify/require"
)

func TestChromePolicyPaletteInheritance(t *testing.T) {
	for _, tt := range []struct {
		name   string
		policy ChromePolicy
		want   bool
	}{
		{name: "zero value inherits", want: true},
		{name: "palette off", policy: ChromePolicy{PaletteOff: true}},
		{name: "forced dark", policy: ChromePolicy{Mode: domain.ThemeDark}},
		{name: "forced light", policy: ChromePolicy{Mode: domain.ThemeLight}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, tt.policy.inheritsPalette())
		})
	}
}

func TestResolveSeparatesChromeAndDimColors(t *testing.T) {
	reported := renderer.RGB{R: 0xb3, G: 0xb4, B: 0x98}
	terminal := TerminalColors{
		Foreground:   renderer.RGB{R: 1, G: 2, B: 3},
		Background:   renderer.RGB{},
		HasFG:        true,
		HasBG:        true,
		Known:        true,
		PaletteKnown: 1 << 12,
	}
	terminal.Palette[12] = reported

	for _, tt := range []struct {
		name       string
		terminal   TerminalColors
		policy     ChromePolicy
		wantChrome TerminalColors
		wantDim    TerminalColors
	}{
		{
			name: "auto uses terminal for both", terminal: terminal,
			wantChrome: terminal, wantDim: terminal,
		},
		{
			name: "palette off changes chrome policy not dim facts", terminal: terminal,
			policy: ChromePolicy{PaletteOff: true}, wantChrome: terminal, wantDim: terminal,
		},
		{
			name: "forced dark keeps usable terminal dim colors", terminal: terminal,
			policy: ChromePolicy{Mode: domain.ThemeDark}, wantChrome: BuiltinDark, wantDim: terminal,
		},
		{
			name: "forced light keeps usable terminal dim colors", terminal: terminal,
			policy: ChromePolicy{Mode: domain.ThemeLight}, wantChrome: BuiltinLight, wantDim: terminal,
		},
		{
			name:       "forced dark without terminal defaults falls back to chrome and reported palette",
			terminal:   TerminalColors{Palette: terminal.Palette, PaletteKnown: terminal.PaletteKnown},
			policy:     ChromePolicy{Mode: domain.ThemeDark},
			wantChrome: BuiltinDark,
			wantDim: func() TerminalColors {
				dim := BuiltinDark
				dim.Palette, dim.PaletteKnown = terminal.Palette, terminal.PaletteKnown
				return dim
			}(),
		},
		{
			name:       "auto without usable terminal defaults stays unusable",
			terminal:   TerminalColors{Palette: terminal.Palette, PaletteKnown: terminal.PaletteKnown},
			wantChrome: TerminalColors{Palette: terminal.Palette, PaletteKnown: terminal.PaletteKnown},
			wantDim:    TerminalColors{Palette: terminal.Palette, PaletteKnown: terminal.PaletteKnown},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resolved := Resolve(tt.terminal, tt.policy)
			require.Equal(t, tt.wantChrome, resolved.Chrome)
			require.Equal(t, tt.wantDim, resolved.Dim)
		})
	}
}

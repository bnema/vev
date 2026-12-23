package ui

import (
	"testing"

	vt "bnema.dev/libnefer/vt"

	"bnema.dev/vev/internal/domain"
)

func TestResolveGlyphs(t *testing.T) {
	tests := []struct {
		name    string
		mode    domain.GlyphMode
		console bool
		want    domain.GlyphMode
	}{
		{name: "auto", mode: domain.GlyphsAuto, want: domain.GlyphsNerd},
		{name: "auto console", mode: domain.GlyphsAuto, console: true, want: domain.GlyphsASCII},
		{name: "nerd on console", mode: domain.GlyphsNerd, console: true, want: domain.GlyphsNerd},
		{name: "unicode", mode: domain.GlyphsUnicode, console: true, want: domain.GlyphsUnicode},
		{name: "ascii", mode: domain.GlyphsASCII, want: domain.GlyphsASCII},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ResolveGlyphs(tt.mode, tt.console).Mode; got != tt.want {
				t.Fatalf("ResolveGlyphs = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestGlyphSetDoneGlyph(t *testing.T) {
	tests := []struct {
		name string
		set  GlyphSet
		want rune
	}{
		{name: "nerd md-bell_check", set: NerdGlyphs(), want: '\U000F11E5'},
		{name: "unicode", set: UnicodeGlyphs(), want: '✓'},
		{name: "ascii", set: ASCIIGlyphs(), want: '*'},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.set.Done != tt.want {
				t.Fatalf("Done = %q, want %q", tt.set.Done, tt.want)
			}
			if w := vt.RuneWidth(tt.want); w != 1 {
				t.Fatalf("%q is %d cells, want 1", tt.want, w)
			}
		})
	}
}

func TestGlyphSetsAreOneCell(t *testing.T) {
	for _, set := range []GlyphSet{NerdGlyphs(), UnicodeGlyphs(), ASCIIGlyphs()} {
		runes := append([]rune{set.Attention, set.Done, set.Mark, set.Swatch, set.SwatchNone}, set.Spinner...)
		for _, r := range runes {
			if vt.RuneWidth(r) != 1 {
				t.Errorf("set %d: %q is %d cells", set.Mode, r, vt.RuneWidth(r))
			}
		}
	}
	if got := (GlyphSet{}).OrNerd().Mode; got != domain.GlyphsNerd {
		t.Errorf("zero set resolves to %d, want nerd", got)
	}
	for _, r := range string(ASCIIGlyphs().Attention) + string(ASCIIGlyphs().Done) + string(ASCIIGlyphs().Mark) + string(ASCIIGlyphs().Swatch) + string(ASCIIGlyphs().SwatchNone) + string(ASCIIGlyphs().Spinner) {
		if r > 0x7e {
			t.Errorf("ascii set holds %q", r)
		}
	}
}

func TestGlyphSetDefaultSpinners(t *testing.T) {
	tests := []struct {
		name string
		set  GlyphSet
		want []rune
	}{
		{name: "nerd", set: NerdGlyphs(), want: []rune(`|/-\`)},
		{name: "unicode", set: UnicodeGlyphs(), want: []rune(`|/-\`)},
		{name: "ascii", set: ASCIIGlyphs(), want: []rune(`|/-\`)},
		{name: "auto", set: ResolveGlyphs(domain.GlyphsAuto, false), want: []rune(`|/-\`)},
		{name: "auto console", set: ResolveGlyphs(domain.GlyphsAuto, true), want: []rune(`|/-\`)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if string(tt.set.Spinner) != string(tt.want) {
				t.Fatalf("spinner = %q, want %q", string(tt.set.Spinner), string(tt.want))
			}
		})
	}
}

func TestGlyphSetMarkGlyph(t *testing.T) {
	for _, tt := range []struct {
		name string
		set  GlyphSet
		want rune
	}{
		{"nerd", NerdGlyphs(), '\U000F023B'},
		{"unicode", UnicodeGlyphs(), '⚑'},
		{"ascii", ASCIIGlyphs(), '#'},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.set.Mark != tt.want {
				t.Fatalf("Mark = %q, want %q", tt.set.Mark, tt.want)
			}
			if w := vt.RuneWidth(tt.set.Mark); w != 1 {
				t.Fatalf("Mark width = %d, want 1", w)
			}
		})
	}
}

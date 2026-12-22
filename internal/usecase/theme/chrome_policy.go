package theme

import "bnema.dev/vev/internal/domain"

// ChromePolicy is the user's choice for vev's own UI. Its zero value is the default config.
type ChromePolicy struct {
	Mode       domain.ThemeMode
	PaletteOff bool
	Accent     domain.ThemeAccent
}

// Colors returns the colors vev's own UI is built from, which panes also report
// to programs: the terminal's in auto mode, else the forced built-in theme.
func (p ChromePolicy) Colors(t TerminalColors) TerminalColors {
	switch p.Mode {
	case domain.ThemeDark:
		return BuiltinDark
	case domain.ThemeLight:
		return BuiltinLight
	default:
		return t
	}
}

// inheritsPalette reports whether vev's own UI may use the terminal's palette.
func (p ChromePolicy) inheritsPalette() bool {
	return p.Mode == domain.ThemeAuto && !p.PaletteOff
}

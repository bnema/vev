package theme

import (
	renderer "bnema.dev/vev-vt"
	"bnema.dev/vev/internal/domain"
)

// withMarkColors resolves every mark color to a foreground-only style: the
// terminal palette RGB when known, else the indexed slot. The terminal
// background is kept so MarkFlag can fade like MRUFade.
func withMarkColors(s Styles, t Theme) Styles {
	for c := domain.MarkColorRed; c < domain.MarkColorCount; c++ {
		slot := c.Slot()
		if rgb, ok := t.PaletteColor(slot); ok {
			s.markColors[c] = foregroundStyle(rgb)
			continue
		}
		style := renderer.DefaultStyle()
		style.Foreground = slot
		s.markColors[c] = style
	}
	s.markBG, s.markHasBG = t.Background, t.HasBG
	return s
}

func hasForeground(s renderer.Style) bool { return s.HasForegroundRGB || s.Foreground >= 0 }

// MarkFlag returns the style of a tab mark flag drawn next to an entry's name.
// None, monochrome and inverse entries keep the entry colors. In RGB mode a
// color that lacks contrast against the entry background falls back to the
// entry foreground (checked before fading). Faded MRU entries fade the flag by
// the same amount as MRUFade.
func (s Styles) MarkFlag(entry renderer.Style, c domain.MarkColor, mruIndex, mruCount int) renderer.Style {
	entry.Bold = true
	if !c.Valid() || c == domain.MarkColorNone || entry.Inverse {
		return entry
	}
	color := s.markColors[c]
	if !hasForeground(color) {
		return entry
	}
	if color.HasForegroundRGB {
		if entry.HasBackgroundRGB && ContrastRatio(color.ForegroundRGB, entry.BackgroundRGB) < accentContrastMin {
			return entry
		}
		if mruCount > 1 && entry.HasBackgroundRGB && s.markHasBG {
			amount := (float64(mruIndex) / float64(mruCount-1)) * 0.6
			color.ForegroundRGB = Blend(color.ForegroundRGB, s.markBG, amount)
		}
	}
	entry.Foreground = color.Foreground
	entry.HasForegroundRGB = color.HasForegroundRGB
	entry.ForegroundRGB = color.ForegroundRGB
	return entry
}

// MarkSwatch returns the picker swatch style: PromptBase with the color's
// foreground, or plain PromptBase for None.
func (s Styles) MarkSwatch(c domain.MarkColor) renderer.Style {
	style := s.PromptBase
	if !c.Valid() || c == domain.MarkColorNone {
		return style
	}
	color := s.markColors[c]
	if hasForeground(color) {
		style.Foreground = color.Foreground
		style.HasForegroundRGB = color.HasForegroundRGB
		style.ForegroundRGB = color.ForegroundRGB
	}
	return style
}

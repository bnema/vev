package theme

import (
	renderer "bnema.dev/vev-vt"
	"bnema.dev/vev/internal/domain"
)

// withMarkColors resolves every mark color to a foreground-only style: the
// terminal palette RGB when known (with its bright variant), else the indexed
// slot. fade records whether MRU entry text is faded, which MarkFlag mirrors.
func withMarkColors(s Styles, t Theme, fade bool) Styles {
	for c := domain.MarkColorRed; c < domain.MarkColorCount; c++ {
		slot := c.Slot()
		if rgb, ok := t.PaletteColor(slot); ok {
			s.markColors[c] = foregroundStyle(rgb)
			if bright, ok := t.PaletteColor(slot + 8); ok {
				s.markBright[c] = markBrightColor{rgb: bright, known: true}
			}
			continue
		}
		style := renderer.DefaultStyle()
		style.Foreground = slot
		s.markColors[c] = style
	}
	s.markFade = fade
	return s
}

// markBrightColor is a mark color's bright palette variant, when known.
type markBrightColor struct {
	rgb   renderer.RGB
	known bool
}

func hasForeground(s renderer.Style) bool { return s.HasForegroundRGB || s.Foreground >= 0 }

// MarkFlag returns the style of a tab mark flag drawn next to an entry's name.
// None, monochrome and inverse entries keep the entry colors. In RGB mode a
// color that lacks contrast against the entry background falls back to its
// bright palette variant, then to the entry foreground (checked before
// fading). Faded MRU entries fade the flag like their text (see MRUStyle):
// toward the entry background by mruTextDim, never below accentContrastMin,
// only for counts MRUStyle caches and only on the ramp path.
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
			bright := s.markBright[c]
			if !bright.known || ContrastRatio(bright.rgb, entry.BackgroundRGB) < accentContrastMin {
				return entry
			}
			color.ForegroundRGB = bright.rgb
		}
		if s.markFade && mruCount > 1 && mruCount <= len(s.mruStyles) && entry.HasBackgroundRGB {
			color.ForegroundRGB = dimTo(color.ForegroundRGB, entry.BackgroundRGB, mruTextDim(mruIndex, mruCount), accentContrastMin)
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

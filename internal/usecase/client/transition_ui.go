package client

import (
	"time"

	"bytes"
	"fmt"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/usecase/ui"
)

// SpinnerInterval is how long each frame of a client-drawn spinner shows: the
// transition notices and the picker's Working cells.
const SpinnerInterval = 120 * time.Millisecond

var transitionSpinnerFrames = [...]rune{'⠋', '⠙', '⠹', '⠸', '⠼', '⠴', '⠦', '⠧', '⠇', '⠏'}

// transitionSpinner returns the connecting spinner for glyphs: the braille
// spinner with Nerd Font glyphs, the set's own spinner otherwise.
func transitionSpinner(glyphs ui.GlyphSet) []rune {
	if glyphs.Mode == domain.GlyphsUnicode || glyphs.Mode == domain.GlyphsASCII {
		return glyphs.Spinner
	}
	return transitionSpinnerFrames[:]
}

// RenderTransitionNotice draws one connecting frame for the terminal owner
// with the spinner of the client's glyph set.
func RenderTransitionNotice(size domain.Size, frame int, message string, glyphs ui.GlyphSet) []byte {
	var out bytes.Buffer
	frames := transitionSpinner(glyphs)
	if _, err := drawClientToast(&out, size, fmt.Sprintf("%c %s", frames[frame%len(frames)], message), domain.AnchorCenter, domain.NoticeInfo); err != nil {
		return nil
	}
	return out.Bytes()
}

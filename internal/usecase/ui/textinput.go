package ui

import (
	"unicode"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
)

// TextInput stores editable single-line text as runes for terminal overlay
// input models. The caret sits between runes; the zero value is an empty
// input with its caret at the end, so Insert appends.
type TextInput struct {
	runes []rune
	caret int
}

// Insert types r at the caret.
func (t *TextInput) Insert(r rune) {
	t.clampCaret()
	t.runes = append(t.runes, 0)
	copy(t.runes[t.caret+1:], t.runes[t.caret:])
	t.runes[t.caret] = r
	t.caret++
}

// Backspace deletes the rune before the caret.
func (t *TextInput) Backspace() {
	t.clampCaret()
	if t.caret == 0 {
		return
	}
	t.runes = append(t.runes[:t.caret-1], t.runes[t.caret:]...)
	t.caret--
}

// Delete deletes the rune under the caret.
func (t *TextInput) Delete() {
	t.clampCaret()
	if t.caret >= len(t.runes) {
		return
	}
	t.runes = append(t.runes[:t.caret], t.runes[t.caret+1:]...)
}

// DeleteWordBefore deletes the word before the caret, with the spaces that
// follow it, like a shell's Ctrl-W.
func (t *TextInput) DeleteWordBefore() {
	t.clampCaret()
	start := t.caret
	for start > 0 && unicode.IsSpace(t.runes[start-1]) {
		start--
	}
	for start > 0 && !unicode.IsSpace(t.runes[start-1]) {
		start--
	}
	t.runes = append(t.runes[:start], t.runes[t.caret:]...)
	t.caret = start
}

// DeleteToStart deletes everything before the caret, like a shell's Ctrl-U.
func (t *TextInput) DeleteToStart() {
	t.clampCaret()
	t.runes = append(t.runes[:0], t.runes[t.caret:]...)
	t.caret = 0
}

// Left moves the caret one rune left.
func (t *TextInput) Left() { t.clampCaret(); t.caret = max(t.caret-1, 0) }

// Right moves the caret one rune right.
func (t *TextInput) Right() { t.clampCaret(); t.caret = min(t.caret+1, len(t.runes)) }

// Home moves the caret before the first rune.
func (t *TextInput) Home() { t.caret = 0 }

// End moves the caret after the last rune.
func (t *TextInput) End() { t.caret = len(t.runes) }

// Caret is the caret position in runes.
func (t *TextInput) Caret() int { t.clampCaret(); return t.caret }

// Len is the number of runes.
func (t *TextInput) Len() int { return len(t.runes) }

func (t *TextInput) Value() string { return string(t.runes) }

// SetValue replaces the text and puts the caret at its end.
func (t *TextInput) SetValue(value string) {
	t.runes = []rune(value)
	t.caret = len(t.runes)
}

func (t *TextInput) clampCaret() { t.caret = min(max(t.caret, 0), len(t.runes)) }

// DrawInputLine draws prefix + value. The caret is not drawn: the daemon
// places the real terminal cursor at InputCaret, so client predictive echo
// can type ahead on the input line.
func DrawInputLine(f renderer.Frame, y int, prefix, value string, style renderer.Style) {
	if y < 0 || y >= f.Height {
		return
	}
	DrawText(f, 0, y, f.Width, prefix+value, style)
}

// InputCaret is the caret column of an input line drawn by DrawInputLine on
// row 0 of a frame of size inner. It reports false when the frame has no row
// or prefix + value leaves no room for the caret, so a clipped line never
// shows a misplaced cursor.
func InputCaret(inner domain.Size, prefix, value string) (int, bool) {
	col := 0
	for _, r := range prefix + value {
		col += renderer.RuneWidth(r)
	}
	return col, inner.Rows > 0 && col < inner.Cols
}

package ui

import (
	"testing"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	"github.com/stretchr/testify/require"
)

func TestTextInputEditsValue(t *testing.T) {
	var input TextInput

	input.Insert('w')
	input.Insert('ø')
	input.Insert('k')
	require.Equal(t, "wøk", input.Value())

	input.Backspace()
	require.Equal(t, "wø", input.Value())

	input.SetValue("ship")
	require.Equal(t, "ship", input.Value())
}

func TestTextInputEditsAtTheCaret(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		edit      func(*TextInput)
		wantValue string
		wantCaret int
	}{
		{name: "insert in the middle", value: "ac", edit: func(t *TextInput) { t.Left(); t.Insert('b') }, wantValue: "abc", wantCaret: 2},
		{name: "backspace at start does nothing", value: "ab", edit: func(t *TextInput) { t.Home(); t.Backspace() }, wantValue: "ab", wantCaret: 0},
		{name: "delete under the caret", value: "abc", edit: func(t *TextInput) { t.Home(); t.Delete() }, wantValue: "bc", wantCaret: 0},
		{name: "delete at end does nothing", value: "ab", edit: func(t *TextInput) { t.Delete() }, wantValue: "ab", wantCaret: 2},
		{name: "word before the caret", value: "git log  ", edit: func(t *TextInput) { t.DeleteWordBefore() }, wantValue: "git ", wantCaret: 4},
		{name: "word keeps text after the caret", value: "one two", edit: func(t *TextInput) { t.Left(); t.Left(); t.DeleteWordBefore() }, wantValue: "one wo", wantCaret: 4},
		{name: "to start", value: "abc", edit: func(t *TextInput) { t.Left(); t.DeleteToStart() }, wantValue: "c", wantCaret: 0},
		{name: "caret stays in bounds", value: "a", edit: func(t *TextInput) { t.Right(); t.Right(); t.Left(); t.Left(); t.Left() }, wantValue: "a", wantCaret: 0},
		{name: "wide runes", value: "日本", edit: func(t *TextInput) { t.Left(); t.Insert('x') }, wantValue: "日x本", wantCaret: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var input TextInput
			input.SetValue(tt.value)
			tt.edit(&input)
			require.Equal(t, tt.wantValue, input.Value())
			require.Equal(t, tt.wantCaret, input.Caret())
		})
	}
}

func TestDrawInputLineDrawsPrefixAndValueWithoutCaret(t *testing.T) {
	frame := renderer.NewFrame(6, 1)
	style := renderer.DefaultStyle()

	DrawInputLine(frame, 0, "> ", "abc", style)

	require.Equal(t, '>', frame.At(0, 0).Rune)
	require.Equal(t, ' ', frame.At(1, 0).Rune)
	require.Equal(t, 'a', frame.At(2, 0).Rune)
	require.Equal(t, 'b', frame.At(3, 0).Rune)
	require.Equal(t, 'c', frame.At(4, 0).Rune)
	require.False(t, frame.At(5, 0).Style.Inverse, "the real terminal cursor is the caret")
}

func TestInputCaret(t *testing.T) {
	for _, tt := range []struct {
		name          string
		width, rows   int
		prefix, value string
		wantCol       int
		wantOK        bool
	}{
		{name: "after value", width: 6, rows: 1, prefix: "> ", value: "abc", wantCol: 5, wantOK: true},
		{name: "empty value", width: 6, rows: 1, prefix: "/", wantCol: 1, wantOK: true},
		{name: "wide runes count two columns", width: 8, rows: 1, prefix: "> ", value: "日本", wantCol: 6, wantOK: true},
		{name: "value fills the line", width: 5, rows: 1, prefix: "> ", value: "abc", wantCol: 5, wantOK: false},
		{name: "value clipped", width: 4, rows: 1, prefix: "> ", value: "abcdef", wantCol: 8, wantOK: false},
		{name: "no row", width: 6, rows: 0, prefix: "> ", value: "a", wantCol: 3, wantOK: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			col, ok := InputCaret(domain.Size{Cols: tt.width, Rows: tt.rows}, tt.prefix, tt.value)
			require.Equal(t, tt.wantCol, col)
			require.Equal(t, tt.wantOK, ok)
		})
	}
}

func TestDrawInputLineIgnoresInvalidRow(t *testing.T) {
	frame := renderer.NewFrame(4, 1)

	DrawInputLine(frame, 2, "> ", "abc", renderer.DefaultStyle())

	require.Equal(t, ' ', frame.At(0, 0).Rune)
}

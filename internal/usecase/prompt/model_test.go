package prompt

import (
	"strings"
	"testing"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	"github.com/stretchr/testify/require"
)

func TestModelPrefillAndEditingClearsError(t *testing.T) {
	m := New(" Rename session ", "0")
	require.Equal(t, " Rename session ", m.Title())
	require.Equal(t, "0", m.Value())

	m.SetError("name already in use")
	m.Insert('x')
	require.Equal(t, "0x", m.Value())
	require.Empty(t, m.errMsg)

	m.SetError("bad")
	m.Backspace()
	require.Equal(t, "0", m.Value())
	require.Empty(t, m.errMsg)
}

func TestModelRenderDrawsInputAndError(t *testing.T) {
	m := New(" Rename session ", "work")
	m.SetError("name already in use")

	frame := m.Render(domain.Size{Cols: 24, Rows: 2})

	require.Equal(t, "> work                  ", promptRowText(frame.Row(0)))
	require.False(t, frame.At(6, 0).Style.Inverse, "the real terminal cursor is the caret, none is drawn")
	col, ok := m.Caret(domain.Size{Cols: 24, Rows: 2})
	require.True(t, ok)
	require.Equal(t, 6, col, "caret follows prefilled value")
	require.Equal(t, "name already in use     ", promptRowText(frame.Row(1)))
	require.True(t, frame.At(0, 1).Style.Inverse, "error line is visually distinct")
}

func promptRowText(row []renderer.Cell) string {
	var b strings.Builder
	for _, c := range row {
		if c.Rune == 0 {
			b.WriteRune(' ')
			continue
		}
		b.WriteRune(c.Rune)
	}
	return b.String()
}

func TestModelRenderHandlesTinySize(t *testing.T) {
	m := New(" Rename session ", "work")

	frame := m.Render(domain.Size{Cols: 0, Rows: 0})

	require.Equal(t, 0, frame.Width)
	require.Equal(t, 0, frame.Height)
}

func TestModelRenderStyledFillsBaseAndSelection(t *testing.T) {
	m := New(" Rename ", "x")
	base := renderer.Style{Foreground: 1, Background: 2}
	selection := renderer.Style{Foreground: 3, Background: 4}
	frame := m.RenderStyled(domain.Size{Cols: 12, Rows: 2}, RenderStyles{Base: base, Selection: selection})

	require.True(t, frame.At(11, 1).Style.Equal(base), "blank filler keeps base surface")
	require.True(t, frame.At(3, 0).Style.Equal(base), "caret cell keeps base surface under the real cursor")
}

func TestModelCycleChoice(t *testing.T) {
	choices := []Choice{{'a', "A"}, {'b', "B"}, {'c', "C"}}
	tests := []struct {
		name     string
		choices  []Choice
		selected int
		delta    int
		want     int
	}{
		{"forward", choices, 0, 1, 1},
		{"wrap forward", choices, 2, 1, 0},
		{"wrap back", choices, 0, -1, 2},
		{"large delta", choices, 1, 7, 2},
		{"clamped initial high", choices, 9, 0, 2},
		{"clamped initial low", choices, -4, 0, 0},
		{"no choices is no-op", nil, 0, 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewWithChoices(" t ", "", tt.choices, tt.selected)
			m.SetError("bad")
			m.CycleChoice(tt.delta)
			require.Equal(t, tt.want, m.Selected())
			require.Equal(t, len(tt.choices) > 0, m.HasChoices())
			if len(tt.choices) > 0 {
				require.Empty(t, m.errMsg)
			} else {
				require.Equal(t, "bad", m.errMsg, "no-op keeps the error")
			}
		})
	}
}

func TestModelRenderChoices(t *testing.T) {
	choices := []Choice{{'a', "alpha"}, {'b', "beta"}, {'c', "gamma"}}
	base := renderer.Style{Foreground: 1, Background: 2}
	swatch := []renderer.Style{{Foreground: 5, Background: 2}, {Foreground: 6, Background: 2}}
	tests := []struct {
		name     string
		cols     int
		rows     int
		selected int
		row1     string
		row2     string
		bracket  int
	}{
		{"first selected", 30, 3, 0, "  [a] b  c   alpha", "", 2},
		{"second selected", 30, 3, 1, "   a [b] c   beta", "", 5},
		{"error moves to row 2", 30, 3, 2, "   a  b [c]  gamma", "bad", 8},
		{"truncated label", 14, 3, 0, "  [a] b  c   a", "bad", 2},
		{"no error row without room", 30, 2, 0, "  [a] b  c   alpha", "", 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := NewWithChoices(" t ", "x", choices, tt.selected)
			if tt.row2 != "" {
				m.SetError(tt.row2)
			}
			frame := m.RenderStyled(domain.Size{Cols: tt.cols, Rows: tt.rows}, RenderStyles{Base: base, Selection: base, Choices: swatch})
			require.Equal(t, tt.row1+strings.Repeat(" ", tt.cols-len(tt.row1)), promptRowText(frame.Row(1)))
			if tt.rows > 2 {
				want := tt.row2
				for len(want) < tt.cols {
					want += " "
				}
				require.Equal(t, want, promptRowText(frame.Row(2)))
			}
			require.Equal(t, '[', frame.At(tt.bracket, 1).Rune)
			require.True(t, frame.At(tt.bracket, 1).Style.Bold)
			require.True(t, frame.At(tt.bracket+2, 1).Style.Bold)
			// glyph cells: choice style, missing entry falls back to base.
			require.True(t, frame.At(3, 1).Style.Equal(swatch[0]))
			require.True(t, frame.At(6, 1).Style.Equal(swatch[1]))
			require.True(t, frame.At(9, 1).Style.Equal(base), "missing choice style uses base")
			require.Equal(t, "> x", promptRowText(frame.Row(0))[:3])
		})
	}
}

func TestModelWithoutChoicesKeepsErrorOnRow1(t *testing.T) {
	m := New(" t ", "x")
	m.SetError("bad")
	frame := m.Render(domain.Size{Cols: 6, Rows: 3})
	require.Equal(t, "bad   ", promptRowText(frame.Row(1)))
	require.Equal(t, "      ", promptRowText(frame.Row(2)))
}

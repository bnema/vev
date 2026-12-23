package prompt

import (
	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/usecase/ui"
)

// RenderStyles contains daemon-supplied semantic chrome roles. The zero value
// is intentionally not used by RenderStyled; isolated Render callers retain
// the historic neutral defaults.
type RenderStyles struct {
	Base      renderer.Style
	Selection renderer.Style
	// Choices holds one glyph style per choice; a missing entry uses Base.
	Choices []renderer.Style
}

// Choice is one entry of the optional choice row: a glyph and the label shown
// while it is selected.
type Choice struct {
	Glyph rune
	Label string
}

type Model struct {
	title  string
	text   ui.TextInput
	errMsg string

	choices  []Choice
	selected int
}

func New(title, initial string) *Model {
	m := &Model{title: title}
	m.text.SetValue(initial)
	return m
}

// NewWithChoices is New plus a row of choices below the input. selected is
// clamped to the valid range.
func NewWithChoices(title, initial string, choices []Choice, selected int) *Model {
	m := New(title, initial)
	m.choices = append([]Choice(nil), choices...)
	if len(m.choices) > 0 {
		m.selected = min(max(selected, 0), len(m.choices)-1)
	}
	return m
}

// HasChoices reports whether the prompt has a choice row.
func (m *Model) HasChoices() bool { return m != nil && len(m.choices) > 0 }

// Selected is the index of the selected choice (0 without choices).
func (m *Model) Selected() int {
	if m == nil {
		return 0
	}
	return m.selected
}

// CycleChoice moves the selection by delta, wrapping around. It does nothing
// without choices.
func (m *Model) CycleChoice(delta int) {
	if !m.HasChoices() {
		return
	}
	m.errMsg = ""
	n := len(m.choices)
	m.selected = ((m.selected+delta)%n + n) % n
}

func (m *Model) Insert(r rune) {
	if m == nil {
		return
	}
	m.errMsg = ""
	m.text.Insert(r)
}

func (m *Model) Backspace() {
	if m == nil {
		return
	}
	m.errMsg = ""
	m.text.Backspace()
}

func (m *Model) Value() string {
	if m == nil {
		return ""
	}
	return m.text.Value()
}

// promptInputPrefix leads the value line on row 0 of the rendered frame.
const promptInputPrefix = "> "

// Caret is the value caret column on row 0 of a Render frame of size inner
// (see ui.InputCaret).
func (m *Model) Caret(inner domain.Size) (int, bool) {
	return ui.InputCaret(inner, promptInputPrefix, m.Value())
}

func (m *Model) Title() string {
	if m == nil {
		return ""
	}
	return m.title
}

func (m *Model) SetError(msg string) {
	if m != nil {
		m.errMsg = msg
	}
}

func (m *Model) Render(inner domain.Size, accentStyle ...renderer.Style) renderer.Frame {
	base := renderer.DefaultStyle()
	selection := base
	selection.Inverse = true
	if len(accentStyle) > 0 {
		selection = accentStyle[0]
	}
	return m.RenderStyled(inner, RenderStyles{Base: base, Selection: selection})
}

// RenderStyled renders with explicit chrome roles captured by the daemon.
func (m *Model) RenderStyled(inner domain.Size, styles RenderStyles) renderer.Frame {
	frame := renderer.NewFrame(max(inner.Cols, 0), max(inner.Rows, 0))
	if frame.Width == 0 || frame.Height == 0 {
		return frame
	}
	ui.FillRect(frame, domain.Rect{Width: frame.Width, Height: frame.Height}, renderer.Cell{Rune: ' ', Style: styles.Base})
	ui.DrawInputLine(frame, 0, promptInputPrefix, m.Value(), styles.Base)
	errRow := 1
	if m.HasChoices() {
		m.drawChoices(frame, 1, styles)
		errRow = 2
	}
	if frame.Height > errRow && m != nil && m.errMsg != "" {
		ui.DrawText(frame, 0, errRow, frame.Width, m.errMsg, styles.Selection)
	}
	return frame
}

// drawChoices draws the choice row: " g " per choice, "[g]" for the selected
// one, then the selected label.
func (m *Model) drawChoices(frame renderer.Frame, y int, styles RenderStyles) {
	bracket := styles.Base
	bracket.Bold = true
	x := len(promptInputPrefix)
	for i, c := range m.choices {
		glyphStyle := styles.Base
		if i < len(styles.Choices) {
			glyphStyle = styles.Choices[i]
		}
		left, right, edge := " ", " ", styles.Base
		if i == m.selected {
			left, right, edge = "[", "]", bracket
		}
		x = ui.DrawText(frame, x, y, frame.Width, left, edge)
		x = ui.DrawText(frame, x, y, frame.Width, string(c.Glyph), glyphStyle)
		x = ui.DrawText(frame, x, y, frame.Width, right, edge)
	}
	ui.DrawText(frame, x, y, frame.Width, "  "+m.choices[m.selected].Label, styles.Base)
}

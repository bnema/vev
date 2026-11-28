package domain

// MarkColor is an optional tab mark color stored as an ANSI palette slot, so
// it renders in every color mode. MarkColorNone follows the title color.
type MarkColor uint8

const (
	MarkColorNone MarkColor = iota
	MarkColorRed
	MarkColorGreen
	MarkColorYellow
	MarkColorBlue
	MarkColorMagenta
	MarkColorCyan
)

// MarkColorCount is the number of MarkColor values, including None.
const MarkColorCount = 7

var markColorNames = [MarkColorCount]string{"", "red", "green", "yellow", "blue", "magenta", "cyan"}

// Valid reports whether c is a defined mark color.
func (c MarkColor) Valid() bool { return c < MarkColorCount }

// Slot returns the ANSI palette slot (1..6), or -1 for None and invalid values.
func (c MarkColor) Slot() int {
	if c == MarkColorNone || !c.Valid() {
		return -1
	}
	return int(c)
}

// String returns the lowercase color name; None and invalid values are "".
func (c MarkColor) String() string {
	if !c.Valid() {
		return ""
	}
	return markColorNames[c]
}

// Cycle moves delta steps through all values, wrapping around.
func (c MarkColor) Cycle(delta int) MarkColor {
	n := MarkColorCount
	return MarkColor(((int(c)+delta)%n + n) % n)
}

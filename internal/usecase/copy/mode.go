package copy

import (
	"encoding/base64"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode"

	vt "bnema.dev/libnefer/vt"
	renderer "bnema.dev/libnefer/vt/ansi"
	"bnema.dev/libnefer/vt/graphics"
)

const OSC52MaxPayloadBytes = 75_000

// Snapshot is the immutable scrollback document: sealed history plus a cloned
// screen. screenBounds and screenRowIDs are parallel to screen rows, exactly as
// the history view's own metadata is parallel to its chunk rows.
type Snapshot struct {
	history       vt.HistoryView
	screen        renderer.Frame
	screenBounds  []vt.LineBound
	screenRowIDs  []vt.RowID
	graphics      *graphics.Snapshot
	Width, Height int
}

func NewSnapshot(historySource *vt.History, screen vt.CellSource, bounds []vt.LineBound, rowIDs []vt.RowID) Snapshot {
	return newSnapshot(historySource, screen, bounds, append([]vt.RowID(nil), rowIDs...))
}

// NewSnapshotFromScreen captures a screen while its owner holds the Screen
// lock. Screen.RowIDs returns the one owned copy required for immutable
// snapshot state; newSnapshot takes that slice directly without duplicating
// it. The live screen's rowIDs cannot be transferred or shared because later
// scroll, resize, and clear mutations update that storage.
func NewSnapshotFromScreen(historySource *vt.History, screen *vt.Screen) Snapshot {
	if screen == nil {
		return NewSnapshot(historySource, renderer.Frame{}, nil, nil)
	}
	snapshot := newSnapshot(historySource, screen, screen.LineBounds(), screen.RowIDs())
	snapshot.graphics = screen.GraphicsSnapshot()
	return snapshot
}

// Graphics returns the immutable graphics scene frozen with the screen, or nil
// when the snapshot was not captured from a screen.
func (s Snapshot) Graphics() *graphics.Snapshot { return s.graphics }

func newSnapshot(historySource *vt.History, screen vt.CellSource, bounds []vt.LineBound, screenRowIDs []vt.RowID) Snapshot {
	owned := renderer.NewFrame(screen.Columns(), screen.Rows())
	for y := range screen.Rows() {
		for x := range screen.Columns() {
			owned.Set(x, y, screen.Cell(x, y))
		}
	}
	var history vt.HistoryView
	if historySource != nil {
		history = historySource.SealAndView()
	}
	return Snapshot{
		history:      history,
		screen:       owned,
		screenBounds: append([]vt.LineBound(nil), bounds...),
		screenRowIDs: screenRowIDs,
		Width:        screen.Columns(),
		Height:       screen.Rows(),
	}
}

// NewSnapshotFromLines builds a snapshot from raw rows and their bounds. It
// exists for tests; production code goes through NewSnapshot.
func NewSnapshotFromLines(rows [][]renderer.Cell, bounds []vt.LineBound, width, height int) Snapshot {
	history := vt.NewHistory(vt.HistoryConfig{
		MaxRows:   max(len(rows), 1),
		MaxBytes:  math.MaxUint64, // Input is already owned and bounded by the caller.
		ChunkRows: 256,
	})
	for i, row := range rows {
		bound := vt.LineBound{End: len(row)}
		if i < len(bounds) {
			bound = bounds[i]
		}
		if err := history.Append(row, bound); err != nil {
			panic("copy snapshot: configured history rejected supplied row")
		}
	}
	return Snapshot{history: history.SealAndView(), Width: width, Height: height}
}

// NewSnapshotFromRows builds a snapshot whose rows are all hard logical lines.
func NewSnapshotFromRows(rows [][]renderer.Cell, width, height int) Snapshot {
	return NewSnapshotFromLines(rows, nil, width, height)
}

func (s Snapshot) Len() int { return s.history.Len() + s.screen.Height }
func (s Snapshot) Row(i int) []renderer.Cell {
	if i < 0 {
		return nil
	}
	if i < s.history.Len() {
		return s.history.Row(i)
	}
	i -= s.history.Len()
	if i >= s.screen.Height {
		return nil
	}
	return s.screen.Row(i)
}

func (s Snapshot) RowWidth(y int) int {
	if y < 0 {
		return 0
	}
	if y < s.history.Len() {
		return s.history.RowWidth(y)
	}
	y -= s.history.Len()
	if y >= s.screen.Height {
		return 0
	}
	return s.screen.Width
}

func (s Snapshot) Cell(x, y int) renderer.Cell {
	if y < 0 || x < 0 {
		return renderer.BlankCell()
	}
	if y < s.history.Len() {
		return s.history.Cell(x, y)
	}
	y -= s.history.Len()
	if y >= s.screen.Height || x >= s.screen.Width {
		return renderer.BlankCell()
	}
	return s.screen.Cell(x, y)
}

func (s Snapshot) CopyRow(y int, dst []renderer.Cell) int {
	if y < 0 {
		return 0
	}
	if y < s.history.Len() {
		return s.history.CopyRow(y, dst)
	}
	y -= s.history.Len()
	if y >= s.screen.Height {
		return 0
	}
	n := min(len(dst), s.screen.Width)
	for x := range n {
		dst[x] = s.screen.Cell(x, y)
	}
	return n
}

// Bound returns the logical extent of row i, dispatching between sealed history
// and the live screen exactly as Row does.
func (s Snapshot) Bound(i int) vt.LineBound {
	if i < 0 {
		return vt.LineBound{}
	}
	if i < s.history.Len() {
		return s.history.Bound(i)
	}
	i -= s.history.Len()
	if i >= s.screen.Height || i >= len(s.screenBounds) {
		return vt.LineBound{}
	}
	return s.screenBounds[i]
}

// RowIDs returns an owned copy of physical row identities in document order.
func (s Snapshot) RowIDs() []vt.RowID {
	ids := make([]vt.RowID, s.Len())
	for i := range ids {
		ids[i] = s.RowID(i)
	}
	return ids
}

// RowID returns the identity of document row i, or zero when it is unavailable.
func (s Snapshot) RowID(i int) vt.RowID {
	if i < 0 {
		return 0
	}
	if i < s.history.Len() {
		return s.history.RowID(i)
	}
	i -= s.history.Len()
	if i >= s.screen.Height || i >= len(s.screenRowIDs) {
		return 0
	}
	return s.screenRowIDs[i]
}

// FindRowID returns the document row containing id, or -1 when it is absent.
func (s Snapshot) FindRowID(id vt.RowID) int {
	if id == 0 {
		return -1
	}
	if row := s.history.FindRowID(id); row >= 0 {
		return row
	}
	offset := s.history.Len()
	for i, candidate := range s.screenRowIDs {
		if i >= s.screen.Height {
			break
		}
		if candidate == id {
			return offset + i
		}
	}
	return -1
}

// textRows streams every row as text: one rune per non-continuation cell
// (zero runes read as spaces) plus each rune's cell column and the row width.
// The slices are only valid during the callback.
type textRows func(yield func(row int, runes []rune, columns []int, width int) bool) error

// TextSnapshot is an immutable text-only view of a pane's scrollback: the
// history view plus the visible screen's runes. Unlike Snapshot it neither
// seals the history tail nor copies styles, bounds, row IDs or graphics, so a
// search can capture it repeatedly without fragmenting history.
type TextSnapshot struct {
	history vt.HistoryView
	// screen holds the visible rows' runes back to back; rowEnds[y] ends row y.
	screen  []rune
	rowEnds []int
}

// NewTextSnapshot captures history and screen text while the owner holds the
// pane lock. The history view reuses the tail copy the history already
// caches, and sealed pages are shared, not copied.
func NewTextSnapshot(history *vt.History, screen vt.CellSource) TextSnapshot {
	var snapshot TextSnapshot
	if history != nil {
		snapshot.history = history.View()
	}
	if screen == nil {
		return snapshot
	}
	rows, cols := screen.Rows(), screen.Columns()
	snapshot.screen = make([]rune, 0, rows*cols)
	snapshot.rowEnds = make([]int, 0, rows)
	for y := range rows {
		for x := range cols {
			cell := screen.Cell(x, y)
			if cell.Continuation {
				continue
			}
			r := cell.Rune
			if r == 0 {
				r = ' '
			}
			snapshot.screen = append(snapshot.screen, r)
		}
		snapshot.rowEnds = append(snapshot.rowEnds, len(snapshot.screen))
	}
	return snapshot
}

// RangeText streams every row's text, oldest first: one rune per
// non-continuation cell, zero runes reading as spaces. runes is only valid
// during the callback. It restores at most one cold history page at a time
// and never populates the page cache, so scanning a large scrollback keeps
// memory flat.
func (s TextSnapshot) RangeText(yield func(row int, runes []rune) bool) error {
	stopped := false
	err := s.history.RangeText(func(i int, runes []rune, _ []int, _ int) bool {
		if !yield(i, runes) {
			stopped = true
			return false
		}
		return true
	})
	if err != nil || stopped {
		return err
	}
	offset, start := s.history.Len(), 0
	for y, end := range s.rowEnds {
		if !yield(offset+y, s.screen[start:end:end]) {
			return nil
		}
		start = end
	}
	return nil
}

func (s Snapshot) rangeText(yield func(int, []rune, []int, int) bool) error {
	stopped := false
	err := s.history.RangeText(func(i int, runes []rune, columns []int, width int) bool {
		if !yield(i, runes, columns, width) {
			stopped = true
			return false
		}
		return true
	})
	if err != nil || stopped {
		return err
	}
	offset := s.history.Len()
	var runes []rune
	var columns []int
	for y := range s.screen.Height {
		runes, columns = s.screen.AppendRowText(runes[:0], columns[:0], y)
		if !yield(offset+y, runes, columns, s.screen.Width) {
			return nil
		}
	}
	return nil
}

type SearchMatch struct {
	Row, Start, End int
	Text            string
} // End is exclusive display-cell offset.

type Mode struct {
	document    *Document
	navigator   Navigator
	selection   Selection
	ViewportTop int
	SearchQuery string
	Searches    []SearchMatch
	SearchIndex int
}

// rowPool recycles the semantic rows lent to RenderRowsRange callbacks.
// Renderers snapshot Mode by value, so the buffer cannot live on Mode.
var rowPool sync.Pool

func NewMode(doc *Document) *Mode {
	m := &Mode{document: doc, SearchIndex: -1}
	if doc != nil && doc.Len() > 0 {
		m.navigator = NewNavigator(Pos{Row: doc.Len() - 1})
		m.navigator.Set(doc, m.navigator.Pos)
		m.ViewportTop = max(doc.Len()-max(doc.Height(), 1), 0)
	}
	return m
}
func (m *Mode) Document() *Document {
	if m == nil {
		return nil
	}
	return m.document
}
func (m *Mode) Cursor() Pos {
	if m == nil {
		return Pos{}
	}
	return m.navigator.Pos
}
func (m *Mode) Selection() Selection {
	if m == nil {
		return Selection{}
	}
	return m.selection
}
func (m *Mode) SetPosition(p Pos) bool {
	if m == nil {
		return false
	}
	changed := m.navigator.Set(m.document, p)
	m.adjustViewport()
	return changed
}
func (m *Mode) move(op func(*Document) bool, stream bool) bool {
	if m == nil || m.document == nil {
		return false
	}
	if stream && m.selection.Enabled && m.selection.Granularity == Line {
		m.selection.AsCharacter()
	}
	changed := op(m.document)
	if changed {
		if m.selection.Enabled {
			m.selection.Extend(m.navigator.Pos)
		}
		m.adjustViewport()
	}
	return changed
}
func (m *Mode) Left() bool         { return m.move(m.navigator.Left, true) }
func (m *Mode) Right() bool        { return m.move(m.navigator.Right, true) }
func (m *Mode) Up() bool           { return m.move(m.navigator.Up, false) }
func (m *Mode) Down() bool         { return m.move(m.navigator.Down, false) }
func (m *Mode) WordNext() bool     { return m.move(m.navigator.WordNext, true) }
func (m *Mode) WordBackward() bool { return m.move(m.navigator.WordBackward, true) }
func (m *Mode) WordEnd() bool      { return m.move(m.navigator.WordEnd, true) }
func (m *Mode) MoveRows(delta int) bool {
	if delta == 0 {
		return false
	}
	changed := false
	op := m.Up
	if delta > 0 {
		op = m.Down
	}
	for range abs(delta) {
		if !op() {
			break
		}
		changed = true
	}
	return changed
}

// ScrollRows moves the viewport and cursor together for mouse-wheel input.
// Unlike keyboard navigation, reversing direction scrolls immediately rather
// than first walking the cursor to the opposite edge of the viewport.
func (m *Mode) ScrollRows(delta int) bool {
	if m == nil || m.document == nil || m.document.Len() == 0 || delta == 0 {
		return false
	}
	d := m.document
	oldTop := m.ViewportTop
	maxTop := max(d.Len()-max(d.Height(), 1), 0)
	top := oldTop + min(max(delta, -oldTop), maxTop-oldTop)
	row := m.navigator.Pos.Row
	row += min(max(delta, -row), d.Len()-1-row)
	changed := m.move(func(d *Document) bool { return m.navigator.moveVertical(d, row) }, false)
	m.ViewportTop = top
	return changed || oldTop != top
}

func (m *Mode) Page(pages int) bool {
	if m == nil || m.document == nil {
		return false
	}
	return m.move(func(d *Document) bool { return m.navigator.Page(d, pages*max(d.Height(), 1)) }, false)
}
func (m *Mode) Top() bool    { return m.move(m.navigator.Top, false) }
func (m *Mode) Bottom() bool { return m.move(m.navigator.Bottom, false) }
func (m *Mode) AtBottom() bool {
	if m == nil || m.document == nil || m.document.Len() == 0 {
		return m != nil && m.ViewportTop == 0
	}
	return m.navigator.Pos.Row == m.document.Len()-1 && m.ViewportTop == max(m.document.Len()-max(m.document.Height(), 1), 0)
}
func (m *Mode) ToggleLineSelection() {
	if m.selection.Enabled {
		m.selection = Selection{}
		return
	}
	m.selection = NewLineSelection(m.navigator.Pos)
}
func (m *Mode) StartCharacterSelection(p Pos) bool {
	if m == nil || m.document == nil {
		return false
	}
	p, ok := m.document.Normalize(p)
	if !ok {
		return false
	}
	m.navigator.Set(m.document, p)
	m.selection = Selection{Anchor: p, Active: p, Granularity: Character, Enabled: true}
	m.adjustViewport()
	return true
}
func (m *Mode) ExtendCharacterSelection(p Pos) bool {
	if m == nil || !m.selection.Enabled {
		return false
	}
	p, ok := m.document.Normalize(p)
	if !ok {
		return false
	}
	m.selection.AsCharacter()
	m.selection.Extend(p)
	m.navigator.Set(m.document, p)
	m.adjustViewport()
	return true
}
func (m *Mode) SelectWordAt(p Pos) bool {
	if m == nil {
		return false
	}
	s, ok := NewWordSelection(m.document, p)
	if !ok {
		return false
	}
	m.selection = s
	m.navigator.Set(m.document, s.Active)
	m.adjustViewport()
	return true
}
func (m *Mode) ExtendWordSelection(p Pos) bool {
	if m == nil || !m.selection.Enabled {
		return false
	}
	_, end, ok := m.document.WordBounds(p)
	if !ok {
		return false
	}
	m.selection.Granularity = Word
	m.selection.Extend(end)
	m.navigator.Set(m.document, end)
	m.adjustViewport()
	return true
}
func (m *Mode) Search(query string) bool {
	if m == nil {
		return false
	}
	return m.SetSearchMatches(query, FindMatches(m.document, query), 0)
}
func (m *Mode) SetSearchMatches(query string, matches []SearchMatch, index int) bool {
	if m == nil {
		return false
	}
	m.SearchQuery = strings.TrimSpace(query)
	if len(matches) == 0 {
		m.Searches = nil
		m.SearchIndex = -1
		return false
	}
	m.Searches = append(m.Searches[:0], matches...)
	m.SearchIndex = min(max(index, 0), len(matches)-1)
	m.moveToSearchMatch(matches[m.SearchIndex])
	return true
}
func (m *Mode) NextSearchMatch(delta int) bool {
	if m == nil || len(m.Searches) == 0 || delta == 0 {
		return false
	}
	m.SearchIndex = (m.SearchIndex + delta) % len(m.Searches)
	if m.SearchIndex < 0 {
		m.SearchIndex += len(m.Searches)
	}
	match := m.Searches[m.SearchIndex]
	m.moveToSearchMatch(match)
	return true
}
func (m *Mode) moveToSearchMatch(match SearchMatch) {
	if m == nil || m.document == nil {
		return
	}
	pos, ok := m.document.Normalize(Pos{Row: match.Row, Col: match.Start})
	if !ok {
		return
	}
	m.navigator.Set(m.document, pos)
	if m.selection.Enabled {
		m.selection.Extend(m.navigator.Pos)
	}
	m.adjustViewport()
}
func (m *Mode) SelectedText() string {
	if m == nil {
		return ""
	}
	return m.selection.Text(m.document)
}
func (m *Mode) adjustViewport() {
	if m == nil || m.document == nil || m.document.Len() == 0 {
		return
	}
	rows := max(m.document.Height(), 1)
	if m.navigator.Pos.Row < m.ViewportTop {
		m.ViewportTop = m.navigator.Pos.Row
	}
	if m.navigator.Pos.Row >= m.ViewportTop+rows {
		m.ViewportTop = m.navigator.Pos.Row - rows + 1
	}
	m.ViewportTop = min(max(m.ViewportTop, 0), max(m.document.Len()-rows, 0))
}

func FindMatches(doc *Document, query string) []SearchMatch {
	query = strings.TrimSpace(query)
	if doc == nil || query == "" {
		return nil
	}
	return findMatches(query, doc.Snapshot().rangeText)
}

func findMatches(query string, rows textRows) []SearchMatch {
	needle := lowerRunes(query)
	matches := []SearchMatch{}
	var hay []rune
	err := rows(func(row int, runes []rune, columns []int, width int) bool {
		hay = hay[:0]
		for _, r := range runes {
			hay = append(hay, unicode.ToLower(r))
		}
		text := ""
		for start := 0; start+len(needle) <= len(hay); {
			if !slices.Equal(hay[start:start+len(needle)], needle) {
				start++
				continue
			}
			if text == "" {
				// Same text as Document.LineText, built from the runes in hand.
				text = strings.TrimRight(string(runes), " ")
			}
			end := start + len(needle)
			cellEnd := width
			if end < len(columns) {
				cellEnd = columns[end]
			}
			matches = append(matches, SearchMatch{Row: row, Start: columns[start], End: cellEnd, Text: text})
			start += len(needle)
		}
		return true
	})
	if err != nil {
		// Discard partial results without taking down the daemon on corrupt history.
		return nil
	}
	return matches
}
func lowerRunes(s string) []rune {
	rs := []rune(s)
	for i, r := range rs {
		rs[i] = unicode.ToLower(r)
	}
	return rs
}

func (m *Mode) Render(styles ...renderer.Style) renderer.Frame {
	if m == nil || m.document == nil {
		return renderer.NewFrame(0, 0)
	}
	frame := renderer.NewFrame(m.document.Width(), m.document.Height()+1)
	m.RenderRows(func(y int, row []renderer.Cell) { frame.WriteRow(y, 0, row) }, styles...)
	return frame
}

// RenderRows paints viewport rows followed by the status row at Document.Height().
// The callback borrows a reusable semantic row only until it returns. Rendering
// directly into a compositor avoids building and then decoding a compact frame.
func (m *Mode) RenderRows(paint func(int, []renderer.Cell), styles ...renderer.Style) {
	if m == nil || m.document == nil {
		return
	}
	m.RenderRowsRange(0, m.document.Height(), paint, styles...)
}

// RenderRowsRange paints viewport rows in [start, end), then the status row.
// Row coordinates remain viewport-relative and the callback borrows each row.
func (m *Mode) RenderRowsRange(start, end int, paint func(int, []renderer.Cell), styles ...renderer.Style) {
	if m == nil || m.document == nil {
		return
	}
	d := m.document
	selectionBounds, hasSelectionBounds := m.selection.bounds(d)
	selection, hasSelection := optionalStyle(styles, 1)
	cursor, cursorValid := d.Normalize(m.navigator.Pos)
	buf, _ := rowPool.Get().(*[]renderer.Cell)
	if buf == nil || cap(*buf) < d.Width() {
		row := make([]renderer.Cell, d.Width())
		buf = &row
	}
	defer rowPool.Put(buf)
	row := (*buf)[:d.Width()]
	for y := max(start, 0); y < min(end, d.Height()); y++ {
		src := m.ViewportTop + y
		for x := range row {
			row[x] = renderer.BlankCell()
		}
		if src >= d.Len() {
			paint(y, row)
			continue
		}
		n := d.snapshot.CopyRow(src, row)
		if match, ok := m.currentSearchMatchForRow(src); ok {
			for x := max(match.Start, 0); x < min(match.End, len(row)); x++ {
				applySelectionStyle(&row[x].Style, selection, hasSelection)
			}
		}
		cursorCovered := false
		if hasSelectionBounds {
			bound := d.snapshot.Bound(src)
			width := d.RowWidth(src)
			cells, rangeCells := row[:n], row
			if n < width {
				cells = d.Row(src)
				rangeCells = cells
			}
			limit := contentEndOf(cells, bound)
			r, ok := selectionBounds.rangeForCells(src, rangeCells, limit)
			if ok {
				for x := max(r.Start, 0); x <= min(r.End, len(row)-1); x++ {
					toggleInverse(&row[x].Style)
				}
				if col, ok := selectionBounds.newlineMarkerAt(src, limit, width, bound.Soft); ok && col < len(row) {
					toggleInverse(&row[col].Style)
					if cursorValid && cursor.Row == src && cursor.Col == col {
						cursorCovered = true
					}
				}
				if cursorValid && r.Row == cursor.Row && cursor.Col >= r.Start && cursor.Col <= r.End {
					cursorCovered = true
				}
			}
		}
		if src == cursor.Row && cursorValid && !cursorCovered && len(row) > 0 {
			cursorCol := min(cursor.Col, len(row)-1)
			applySelectionStyle(&row[cursorCol].Style, selection, hasSelection)
		}
		paint(y, row)
	}
	status := inverseStyle()
	if len(styles) > 0 {
		status = styles[0]
	}
	drawCopyStatus(row, m, d.Len(), status)
	paint(d.Height(), row)
}
func (m *Mode) currentSearchMatchForRow(row int) (SearchMatch, bool) {
	if m == nil || m.SearchIndex < 0 || m.SearchIndex >= len(m.Searches) {
		return SearchMatch{}, false
	}
	v := m.Searches[m.SearchIndex]
	return v, v.Row == row
}
func optionalStyle(styles []renderer.Style, idx int) (renderer.Style, bool) {
	if idx >= len(styles) {
		return renderer.Style{}, false
	}
	return styles[idx], true
}
func toggleInverse(dst *renderer.Style) { dst.Inverse = !dst.Inverse }

func applySelectionStyle(dst *renderer.Style, style renderer.Style, ok bool) {
	if !ok || style.Equal(inverseStyle()) {
		dst.Inverse = true
		return
	}
	*dst = style
}
func inverseStyle() renderer.Style { s := renderer.DefaultStyle(); s.Inverse = true; return s }
func drawCopyStatus(row []renderer.Cell, m *Mode, total int, style renderer.Style) {
	for i := range row {
		row[i] = renderer.Cell{Rune: ' ', Style: style}
	}
	col := 0
	put := func(text string) {
		for _, r := range text {
			if col >= len(row) {
				return
			}
			row[col] = renderer.Cell{Rune: r, Style: style}
			col++
		}
	}
	var digits [20]byte
	putInt := func(n int) {
		for _, b := range strconv.AppendInt(digits[:0], int64(n), 10) {
			if col >= len(row) {
				return
			}
			row[col] = renderer.Cell{Rune: rune(b), Style: style}
			col++
		}
	}
	if m.selection.Enabled {
		put(" [SELECT] ")
	} else {
		put(" [SCROLL] ")
	}
	if total > 0 {
		putInt(m.navigator.Pos.Row + 1)
		put("/")
		putInt(total)
		put(" ")
	} else {
		put("0/0 ")
	}
	if m.SearchQuery != "" {
		if len(m.Searches) > 0 && m.SearchIndex >= 0 && m.SearchIndex < len(m.Searches) {
			putInt(m.SearchIndex + 1)
			put("/")
			putInt(len(m.Searches))
			put(" ")
		}
		put("/")
		put(m.SearchQuery)
		put(" ")
	}
}

func OSC52(text string) [][]byte {
	if len([]byte(text)) > OSC52MaxPayloadBytes {
		return nil
	}
	return [][]byte{[]byte("\x1b]52;c;" + base64.StdEncoding.EncodeToString([]byte(text)) + "\x07")}
}
func OSC52FromBase64(b64 string) []byte {
	decoded, err := base64.StdEncoding.DecodeString(b64)
	if err != nil || len(decoded) > OSC52MaxPayloadBytes {
		return nil
	}
	return []byte("\x1b]52;c;" + b64 + "\x07")
}
func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}

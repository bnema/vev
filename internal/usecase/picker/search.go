package picker

import (
	"slices"
	"strings"
	"unicode"

	renderer "bnema.dev/vev-vt"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/fuzzy"
)

// MaxSearchQueryRunes bounds the query line.
const MaxSearchQueryRunes = 256

// maxSearchTerms bounds how many space-separated terms one query scores.
const maxSearchTerms = 8

// The query line filters the list as soon as it holds text, whether or not it
// has focus: leaving the editor (Esc) keeps the filter so j/k move through the
// matches. A filtered list is flat and ranked by fuzzy score, best first; an
// empty query shows the grouped tree.

// SearchEdit is one editing key applied to the query line.
type SearchEdit uint8

const (
	EditBackspace SearchEdit = iota + 1
	EditDelete
	EditLeft
	EditRight
	EditHome
	EditEnd
	EditDeleteWord
	EditDeleteToStart
)

// searchHaystack is one row's folded search text: the owning session (for a
// tab row), the label, and the detail, separated by single spaces. The field
// offsets map a matched rune position back to the drawn field.
type searchHaystack struct {
	runes        []rune
	labelStart   int
	detailStart  int
	contextWidth int
}

// fieldPositions maps haystack positions inside [start, end) to field-local
// rune positions.
func fieldPositions(positions []int, start, end int) []int {
	var out []int
	for _, p := range positions {
		if p >= start && p < end {
			out = append(out, p-start)
		}
	}
	return out
}

// buildHaystack folds one row's searchable fields into a reused rune slice.
func buildHaystack(dst []rune, context, label, detail string) searchHaystack {
	h := searchHaystack{}
	dst = dst[:0]
	if context != "" {
		dst = appendFolded(dst, context)
		h.contextWidth = len(dst)
		dst = append(dst, ' ')
	}
	h.labelStart = len(dst)
	dst = appendFolded(dst, label)
	h.detailStart = len(dst) + 1
	if detail != "" {
		dst = append(dst, ' ')
		dst = appendFolded(dst, detail)
	}
	h.runes = dst
	return h
}

func appendFolded(dst []rune, s string) []rune {
	for _, r := range s {
		dst = append(dst, unicode.ToLower(r))
	}
	return dst
}

// searchTerms splits the folded query into at most maxSearchTerms terms.
func searchTerms(query string) [][]rune {
	fields := strings.Fields(strings.ToLower(query))
	if len(fields) > maxSearchTerms {
		fields = fields[:maxSearchTerms]
	}
	terms := make([][]rune, 0, len(fields))
	for _, f := range fields {
		terms = append(terms, []rune(f))
	}
	return terms
}

// rankedRow is one match: the row index and its summed score.
type rankedRow struct {
	idx   int
	score int
}

// EnterSearch gives the query line focus. The current query is kept, with the
// caret at its end, so the filter can be refined.
func (m *Model) EnterSearch() {
	if m == nil || m.searchActive {
		return
	}
	m.searchActive = true
	m.query.End()
}

// LeaveSearch returns focus to the list and keeps the filter.
func (m *Model) LeaveSearch() {
	if m == nil {
		return
	}
	m.searchActive = false
}

// SearchActive reports whether the query line has focus.
func (m *Model) SearchActive() bool { return m != nil && m.searchActive }

// Filtered reports whether a non-empty query narrows the list.
func (m *Model) Filtered() bool { return m != nil && m.query.Len() != 0 }

// Query is the query line's text.
func (m *Model) Query() string {
	if m == nil {
		return ""
	}
	return m.query.Value()
}

// QueryCaret is the caret position in runes.
func (m *Model) QueryCaret() int {
	if m == nil {
		return 0
	}
	return m.query.Caret()
}

// InsertSearch types r at the caret while the query line has focus.
func (m *Model) InsertSearch(r rune) {
	if m == nil || !m.searchActive || !unicode.IsPrint(r) || m.query.Len() >= MaxSearchQueryRunes {
		return
	}
	before := m.query.Value()
	m.query.Insert(r)
	m.queryChanged(before)
}

// InsertSearchText types pasted text at the caret as one line: control runes
// are dropped and whitespace runs become one space.
func (m *Model) InsertSearchText(text string) {
	if m == nil || !m.searchActive {
		return
	}
	before := m.query.Value()
	space := false
	for _, r := range text {
		if m.query.Len() >= MaxSearchQueryRunes {
			break
		}
		if unicode.IsSpace(r) {
			space = true
			continue
		}
		if !unicode.IsPrint(r) {
			continue
		}
		if space && m.query.Caret() > 0 {
			m.query.Insert(' ')
		}
		space = false
		m.query.Insert(r)
	}
	m.queryChanged(before)
}

// EditSearch applies one editing key while the query line has focus.
func (m *Model) EditSearch(edit SearchEdit) {
	if m == nil || !m.searchActive {
		return
	}
	before := m.query.Value()
	switch edit {
	case EditBackspace:
		m.query.Backspace()
	case EditDelete:
		m.query.Delete()
	case EditLeft:
		m.query.Left()
	case EditRight:
		m.query.Right()
	case EditHome:
		m.query.Home()
	case EditEnd:
		m.query.End()
	case EditDeleteWord:
		m.query.DeleteWordBefore()
	case EditDeleteToStart:
		m.query.DeleteToStart()
	}
	m.queryChanged(before)
}

// ClearSearch empties the query, in either focus.
func (m *Model) ClearSearch() {
	if m == nil || m.query.Len() == 0 {
		return
	}
	before := m.query.Value()
	m.query.SetValue("")
	m.queryChanged(before)
}

// queryChanged re-ranks after an edit. Appending to the query can only narrow
// the matches, so it re-scores just the previous ones.
func (m *Model) queryChanged(before string) {
	after := m.query.Value()
	if after == before {
		return
	}
	narrowing := before != "" && strings.HasPrefix(after, before)
	m.refreshSearch(true, narrowing)
}

// MatchCount is the number of rows the query shows, or every destination row
// when the list is not filtered.
func (m *Model) MatchCount() int {
	if m == nil {
		return 0
	}
	if m.Filtered() {
		return len(m.ranked)
	}
	count := 0
	for _, r := range m.rows {
		if r.focusable() {
			count++
		}
	}
	return count
}

// ReplaceFrom applies a fresh canonical row snapshot while retaining the
// attachment-local search editor and exact cursor when that key still exists.
// Callers serialize this mutation with their picker ownership lock.
func (m *Model) ReplaceFrom(next *Model) {
	if m == nil || next == nil {
		return
	}
	key, hadKey := m.cursorKey()
	m.intent = next.intent
	m.sort = next.sort
	m.lines = append(m.lines[:0], next.lines...)
	m.rebuild(key, hadKey, next.selected)
}

func (m *Model) rowMatches(idx int) bool {
	if !m.Filtered() {
		return true
	}
	return idx >= 0 && idx < len(m.matched) && m.matched[idx]
}

// refreshSearch recomputes the ranked matches and re-places the cursor: the
// editor never leaves it on a row the query hides. When the query changed
// (selectFirst) the cursor rests on the best match.
func (m *Model) refreshSearch(selectFirst, narrowing bool) {
	if !m.Filtered() {
		m.ranked, m.matched = nil, nil
		m.refreshView()
		if selectFirst {
			m.normalizeCursor()
		}
		return
	}
	terms := searchTerms(m.query.Value())
	candidates := m.ranked
	if !narrowing || candidates == nil {
		candidates = nil
	}
	scored := make([]rankedRow, 0, len(m.rows))
	score := func(idx int) {
		r := &m.rows[idx]
		if !r.focusable() {
			return
		}
		total, ok := m.scoreRow(r, terms)
		if ok {
			scored = append(scored, rankedRow{idx: idx, score: total})
		}
	}
	if candidates != nil {
		for _, idx := range candidates {
			score(idx)
		}
	} else {
		for idx := range m.rows {
			score(idx)
		}
	}
	// Stable: equal scores keep the published (recency) order.
	slices.SortStableFunc(scored, func(a, b rankedRow) int {
		if a.score != b.score {
			return b.score - a.score
		}
		return a.idx - b.idx
	})
	ranked := make([]int, len(scored))
	matched := make([]bool, len(m.rows))
	for i, s := range scored {
		ranked[i] = s.idx
		matched[s.idx] = true
	}
	m.ranked, m.matched = ranked, matched
	m.refreshView()
	if selectFirst {
		m.selected = -1
		if len(ranked) > 0 {
			m.selected = ranked[0]
		}
		return
	}
	m.normalizeCursor()
}

// scoreRow sums every term's best score against the row; every term must
// match. It reuses the model's scratch buffer.
func (m *Model) scoreRow(r *row, terms [][]rune) (int, bool) {
	total := 0
	for _, term := range terms {
		if need := fuzzy.RankBufferLen(len(term)); len(m.scratch) < need {
			m.scratch = make([]int, need)
		}
		s, _, ok := fuzzy.Rank(r.hay.runes, term, m.scratch)
		if !ok {
			return 0, false
		}
		total += s
	}
	return total, true
}

// matchPositions reports the matched rune positions of one drawn field, for
// highlighting. It re-scores only the rows being drawn.
func (m *Model) matchPositions(idx int, field matchField) []int {
	if m == nil || !m.Filtered() || !m.rowMatches(idx) {
		return nil
	}
	r := &m.rows[idx]
	var positions []int
	for _, term := range searchTerms(m.query.Value()) {
		_, pos, ok := fuzzy.Rank(r.hay.runes, term, nil)
		if !ok {
			return nil
		}
		positions = append(positions, pos...)
	}
	slices.Sort(positions)
	positions = slices.Compact(positions)
	h := r.hay
	switch field {
	case matchContext:
		return fieldPositions(positions, 0, h.contextWidth)
	case matchName:
		return fieldPositions(positions, h.labelStart, h.detailStart-1)
	default:
		return fieldPositions(positions, h.detailStart, len(h.runes))
	}
}

type matchField uint8

const (
	matchName matchField = iota
	matchDetail
	matchContext
)

// normalizeCursor places the cursor on a drawn row. It keeps the current row
// when it qualifies; otherwise a query takes its best match, a fold hands the
// cursor to the collapsed section, and anything else takes the nearest
// eligible row. It clears the cursor when nothing qualifies.
func (m *Model) normalizeCursor() {
	if m == nil || m.eligible(m.selected) {
		return
	}
	if m.Filtered() {
		m.selected = -1
		if len(m.ranked) > 0 {
			m.selected = m.ranked[0]
		}
		return
	}
	if m.selected >= 0 && m.selected < len(m.hidden) && m.hidden[m.selected] {
		// A row a collapsed section hides leaves the cursor on that section.
		if section := m.sectionOf(m.selected); m.eligible(section) {
			m.selected = section
			return
		}
	}
	hint := m.selected
	m.selected = -1
	m.SelectNearestRow(hint)
	if m.selected < 0 {
		m.selected = m.firstEligible()
	}
}

func textCellWidth(text string) int {
	width := 0
	for _, r := range text {
		width += renderer.RuneWidth(r)
	}
	return width
}

// contextLabel is the owning session's name drawn before a tab row in the
// ranked list.
func (r row) contextLabel() string {
	if r.line.Kind != protocol.PickerLineTab {
		return ""
	}
	return r.context
}

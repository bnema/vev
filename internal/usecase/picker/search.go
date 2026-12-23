package picker

import (
	"slices"
	"strings"
	"unicode"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/fuzzy"
	"bnema.dev/vev/internal/usecase/ui"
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
// rune positions, appended to dst[:0].
func fieldPositions(dst, positions []int, start, end int) []int {
	out := dst[:0]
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

// Filtered reports whether the query holds at least one term and so narrows
// the list. A whitespace-only query filters nothing.
func (m *Model) Filtered() bool { return m != nil && len(m.terms) != 0 }

// HasQuery reports whether the query line holds any text, even blanks.
func (m *Model) HasQuery() bool { return m != nil && m.query.Len() != 0 }

// Query is the query line's text.
func (m *Model) Query() string {
	if m == nil {
		return ""
	}
	return m.query.Value()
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
		if unicode.IsSpace(r) {
			space = true
			continue
		}
		if !unicode.IsPrint(r) {
			continue
		}
		need := 1
		if space && m.query.Caret() > 0 {
			need = 2
		}
		if m.query.Len()+need > MaxSearchQueryRunes {
			break
		}
		if need == 2 {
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
	applyEdit(&m.query, edit)
	m.queryChanged(before)
}

// applyEdit applies one editing key to an input line.
func applyEdit(t *ui.TextInput, edit SearchEdit) {
	switch edit {
	case EditBackspace:
		t.Backspace()
	case EditDelete:
		t.Delete()
	case EditLeft:
		t.Left()
	case EditRight:
		t.Right()
	case EditHome:
		t.Home()
	case EditEnd:
		t.End()
	case EditDeleteWord:
		t.DeleteWordBefore()
	case EditDeleteToStart:
		t.DeleteToStart()
	}
}

// ClearSearch empties the query, in either focus.
func (m *Model) ClearSearch() {
	if !m.HasQuery() {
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
	wasFiltered := m.Filtered()
	m.terms = searchTerms(m.query.Value())
	if !m.Filtered() {
		m.ranked, m.matched = nil, nil
		m.refreshView()
		if selectFirst {
			m.normalizeCursor()
		}
		return
	}
	terms := m.terms
	var candidates []int
	if narrowing && wasFiltered {
		candidates = m.ranked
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
	// The index tiebreak keeps equal scores in the published (recency) order.
	slices.SortFunc(scored, func(a, b rankedRow) int {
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

// rowPositions computes the matched haystack positions of one drawn row into
// the model's position buffer, for highlighting. Only drawn rows are
// re-scored, once each per frame.
func (m *Model) rowPositions(idx int) []int {
	if m == nil || !m.Filtered() || !m.rowMatches(idx) {
		return nil
	}
	m.posBuf = m.posBuf[:0]
	r := &m.rows[idx]
	for _, term := range m.terms {
		if need := fuzzy.RankBufferLen(len(term)); len(m.scratch) < need {
			m.scratch = make([]int, need)
		}
		_, pos, ok := fuzzy.Rank(r.hay.runes, term, m.scratch)
		if !ok {
			return nil
		}
		m.posBuf = append(m.posBuf, pos...)
	}
	slices.Sort(m.posBuf)
	m.posBuf = slices.Compact(m.posBuf)
	return m.posBuf
}

// matchPositions maps a row's matched positions (from rowPositions) to one
// drawn field. The result aliases the model's field buffer and is valid until
// the next call.
func (m *Model) matchPositions(idx int, positions []int, field matchField) []int {
	if len(positions) == 0 {
		return nil
	}
	h := m.rows[idx].hay
	switch field {
	case matchContext:
		m.fieldBuf = fieldPositions(m.fieldBuf, positions, 0, h.contextWidth)
	case matchName:
		m.fieldBuf = fieldPositions(m.fieldBuf, positions, h.labelStart, h.detailStart-1)
	default:
		m.fieldBuf = fieldPositions(m.fieldBuf, positions, h.detailStart, len(h.runes))
	}
	return m.fieldBuf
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

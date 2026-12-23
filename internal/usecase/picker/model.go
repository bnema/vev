package picker

import (
	"fmt"
	"slices"
	"strings"

	renderer "bnema.dev/vev-vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/ui"
)

const (
	MinPreviewWidth           = 24
	MinHorizontalPreviewWidth = 48
	MinListWidth              = 16
	MinHorizontalListWidth    = 20
	MaxListWidth              = 44
	MinPaneHeight             = 4
	MinStackHeight            = 12
)

// SortMode orders the rows of one source locally. The source publishes its
// lines with rank and ephemeral markers; the presenting client decides the
// order, so two attachments of the same daemon never share a sort mode.
type SortMode uint8

const (
	// SortRecent orders every run by the source's recency rank.
	SortRecent SortMode = iota
	// SortGrouped puts named sessions before ephemeral ones inside each run,
	// each keeping recency order.
	SortGrouped
)

// Mode is what keys currently drive.
type Mode uint8

const (
	// ModeList moves through the list; single letters are commands.
	ModeList Mode = iota
	// ModeSearch edits the query line; letters type.
	ModeSearch
	// ModeRename edits the selected session's new name.
	ModeRename
	// ModeConfirmDelete waits for y to delete the selected session.
	ModeConfirmDelete
)

// Config describes one presented model: which intent produced the lines, the
// source's cursor hint, and the local sort order.
type Config struct {
	Intent protocol.PickerIntent
	Cursor protocol.PickerCursor
	Sort   SortMode
}

// RenderStyles are the styles Render uses to draw list rows. The zero value
// (all renderer.Style{}) is never used directly; Render falls back to
// defaultRenderStyles when no RenderStyles is supplied, mirroring the styling
// of a non-truecolor client.
type RenderStyles struct {
	Selection      renderer.Style // selected row fill + suffixes
	SelectionName  renderer.Style // selected row name segment
	SelectionMuted renderer.Style // selected row detail segment
	Name           renderer.Style // non-selected name segment
	Detail         renderer.Style // non-selected detail segment
	// Background fills otherwise unused interior cells. Base owns ordinary
	// rows, preserving a distinct inactive surface from modal chrome.
	Background     renderer.Style
	Base           renderer.Style // non-selected row fill + suffixes
	Stopped        renderer.Style // full row style for non-selected stopped rows (fill, name, detail, suffix)
	Separator      renderer.Style // preview separator and header rules
	Tree           renderer.Style // foreground of tree prefixes on non-selected rows; zero keeps them dimmed
	Status         renderer.Style // one-row picker-local contextual help
	SearchMatch    renderer.Style // matched runes on ordinary rows
	SelectionMatch renderer.Style // matched runes on the selected row
	// ProblemBold draws error and warning dots bold. A monochrome terminal
	// drops the fixed problem colors, so weight is what sets them apart.
	ProblemBold bool
	// AgentDone colors the Done glyph on non-selected rows; only its
	// foreground is used, and zero keeps the row style.
	AgentDone renderer.Style
}

// DefaultRenderStyles returns the picker's built-in styles. monochrome selects
// the attribute-only variant: tree lines are dimmed instead of grey and
// problem dots are bold, since no color survives on such a terminal.
func DefaultRenderStyles(monochrome bool) RenderStyles {
	styles := defaultRenderStyles()
	if monochrome {
		styles.Tree = renderer.Style{} // zero Tree keeps the dimmed row style
		styles.ProblemBold = true
		styles.AgentDone = renderer.Style{}
	}
	return styles
}

func defaultRenderStyles() RenderStyles {
	selection := renderer.DefaultStyle()
	selection.Inverse = true
	base := renderer.DefaultStyle()
	separator := renderer.DefaultStyle()
	separator.Attrs = renderer.AttrDim
	stopped := renderer.DefaultStyle()
	stopped.Attrs = renderer.AttrDim
	stopped.Italic = true
	searchMatch := base
	searchMatch.Bold = true
	selectionMatch := selection
	selectionMatch.Bold = true
	// Tree lines use the palette's bright black (the theme's grey) rather
	// than SGR dim: terminals such as kitty draw box-drawing glyphs
	// themselves and barely dim them, so dim lines stayed near full white.
	tree := renderer.DefaultStyle()
	tree.Foreground = 244 // fixed mid grey: readable on dark and light themes
	done := renderer.DefaultStyle()
	done.Foreground = 2 // ANSI green, as the bars' indexed Done color
	return RenderStyles{Selection: selection, SelectionName: selection, SelectionMuted: selection, Name: base, Detail: base, Background: base, Base: base, Separator: separator, Tree: tree, Stopped: stopped, Status: separator, SearchMatch: searchMatch, SelectionMatch: selectionMatch, AgentDone: done}
}

// Preview is a bounded view of the selected pane's visible frame.
type Preview = ui.FrameView

type LayoutMode uint8

const (
	LayoutListOnly LayoutMode = iota
	LayoutStacked
	LayoutHorizontal
)

type Layout struct {
	Mode      LayoutMode
	List      domain.Rect
	Separator domain.Rect
	Preview   domain.Rect
}

// Geometry is the single picker layout contract consumed by rendering and
// preview sizing. Header and Query take the first inner rows, Status the
// final one; the list and preview share the rows in between.
type Geometry struct {
	Header    domain.Rect
	Query     domain.Rect
	Content   domain.Rect
	Status    domain.Rect
	Mode      LayoutMode
	List      domain.Rect
	Separator domain.Rect
	Preview   domain.Rect
}

// Model is the pure presentation state of one picker: the published lines,
// the local cursor, the query line, and the local sort order. It owns no
// target resolution and no mutation authority: the source that published a
// line resolves its opaque key when the client commits it.
type Model struct {
	intent   protocol.PickerIntent
	sort     SortMode
	lines    []protocol.PickerLine
	rows     []row
	selected int
	// searchActive gives the query line focus; the query filters whether or
	// not it has focus.
	searchActive bool
	query        ui.TextInput
	// terms is the folded query split into terms; the list is filtered while
	// it holds any.
	terms [][]rune
	// ranked lists matching row indexes best first; matched flags them.
	ranked  []int
	matched []bool
	// scratch is Rank's reusable buffer; posBuf and fieldBuf hold one drawn
	// row's highlight positions.
	scratch  []int
	posBuf   []int
	fieldBuf []int
	// mode is list, search, rename, or delete confirmation. Rename and
	// confirmation are entered from the list and return to it.
	mode   Mode
	rename ui.TextInput
	// actionKey is the row the open rename or delete confirmation applies to.
	actionKey string
	// tab is the active tab: sessions, or scrollback content.
	tab     Tab
	content *contentState
	// glyphs draws the status cell, its spinner resolved against the agents
	// config; the zero set draws Nerd Font glyphs.
	glyphs       ui.GlyphSet
	hideAgents   bool
	spinnerFrame uint64
	// spinnerDrawn reports that the last Render drew an animating cell.
	spinnerDrawn bool
	// folded names the section headers the user collapsed. It is local
	// presentation state, kept across publications by section label.
	folded map[string]bool
	// hidden and view describe which rows are drawn: a collapsed section hides
	// its rows, and a non-empty query shows only matches, ranked.
	hidden []bool
	view   []int
}

// row is one rendered line plus its folded search text.
type row struct {
	line protocol.PickerLine
	hay  searchHaystack
	// context is the owning session's name for a tab row, so a query naming
	// the session reaches its tabs, and the ranked list says whose tab it is.
	context string
	// tree is the dimmed branch prefix drawn before the label ("├─ ", "│  └─ "…).
	tree string
	// sectionID names a section header locally: its label plus its occurrence
	// among same-label sections, so two hosts sharing a label fold apart.
	sectionID string
}

func (r row) kind() protocol.PickerLineKind { return r.line.Kind }

func (r row) section() bool { return r.line.Kind == protocol.PickerLineSection }

func (r row) selectable() bool { return r.line.Actions != 0 }

// focusable reports the source's authorisation to rest the cursor on this row.
// A section header is never a destination; every other shape follows the
// published flag, so a row the source kept for inspection stays reachable while
// a row it skipped is passed over. The model lets the cursor rest on a section
// header on its own, only to fold it (see eligible).
func (r row) focusable() bool {
	return r.line.Kind != protocol.PickerLineSection && r.line.Focusable
}

// id names the row for cursor restoration. A section has no source key, so
// it is named by its sectionID, which no source key can collide with.
func (r row) id() string {
	if r.section() {
		return r.sectionID
	}
	return r.line.Key
}

func (r row) rendersAsHeader() bool {
	return r.line.Kind == protocol.PickerLineSession || r.line.Kind == protocol.PickerLineHost
}

// New builds a model from one source's published lines. Order is applied
// locally: recency or grouped, inside each section run.
func New(lines []protocol.PickerLine, config Config) *Model {
	m := &Model{intent: config.Intent, sort: config.Sort, content: newContentState()}
	m.setLines(lines, config.Cursor)
	return m
}

// SetStatusGlyphs selects the glyphs of the status cell from the client's
// resolved ui.glyphs set, and applies its agents config: agents.activity = off
// hides agent activity, and agents.spinner replaces the set's spinner or turns
// it off. A nil config keeps the defaults.
func (m *Model) SetStatusGlyphs(glyphs ui.GlyphSet, agents *domain.AgentsConfig) {
	if m == nil {
		return
	}
	glyphs = glyphs.OrNerd()
	m.glyphs, m.hideAgents = glyphs, false
	if agents == nil {
		return
	}
	m.hideAgents = !agents.Activity
	if agents.SpinnerSet {
		m.glyphs.Spinner = agents.Spinner
	}
}

// SetSpinnerFrame selects the spinner frame drawn for Working rows. Any value
// is valid: it wraps around the frame set.
func (m *Model) SetSpinnerFrame(frame uint64) {
	if m != nil {
		m.spinnerFrame = frame
	}
}

// SpinnerDrawn reports whether the last Render drew a Working cell that
// changes with the spinner frame: a row inside the drawn window, not clipped,
// with a spinner of at least two frames. A presenter animates only then.
func (m *Model) SpinnerDrawn() bool { return m != nil && m.spinnerDrawn }

// spins reports whether line's status cell changes with the spinner frame.
func (m *Model) spins(line protocol.PickerLine) bool {
	return !line.Attention && !m.hideAgents && line.Agent == domain.AgentActivityWorking && len(m.glyphs.OrNerd().Spinner) > 1
}

// statusMarker is the glyph of one row's status cell, by the bars' priority:
// bell for attention or a blocked agent, then done, then the working spinner.
// done reports the Done glyph; ok is false when the row draws no cell.
func (m *Model) statusMarker(line protocol.PickerLine) (marker string, done, ok bool) {
	agent := line.Agent
	if m.hideAgents {
		agent = domain.AgentActivityNone
	}
	// OrNerd only replaces a zero set, so a configured empty spinner stays off.
	glyphs := m.glyphs.OrNerd()
	switch {
	case line.Attention || agent == domain.AgentActivityBlocked:
		return " " + string(glyphs.Attention), false, true
	case agent == domain.AgentActivityDone:
		return " " + string(glyphs.Done), true, true
	case agent == domain.AgentActivityWorking && len(glyphs.Spinner) != 0:
		return " " + string(glyphs.Spinner[m.spinnerFrame%uint64(len(glyphs.Spinner))]), false, true
	}
	return "", false, false
}

// Intent reports which picker produced this model.
func (m *Model) Intent() protocol.PickerIntent {
	if m == nil {
		return 0
	}
	return m.intent
}

// Mode reports what keys currently drive.
func (m *Model) Mode() Mode {
	if m == nil {
		return ModeList
	}
	if m.searchActive && m.mode == ModeList {
		return ModeSearch
	}
	return m.mode
}

// SortMode reports the local ordering mode.
func (m *Model) SortMode() SortMode {
	if m == nil {
		return SortGrouped
	}
	return m.sort
}

// SetSort re-orders the rows locally, preserving the selected key.
func (m *Model) SetSort(mode SortMode) {
	if m == nil {
		return
	}
	m.sort = mode
	key, hadKey := m.cursorKey()
	m.rebuild(key, hadKey, m.selected)
}

// setLines replaces the published lines and restores the cursor by key,
// falling back to the source hint and then to the nearest focusable row.
func (m *Model) setLines(lines []protocol.PickerLine, cursor protocol.PickerCursor) {
	if m == nil {
		return
	}
	m.lines = append(m.lines[:0], lines...)
	m.rebuild(cursor.Key, cursor.Key != "", cursor.Index)
}

// ReplaceLines applies a fresh publication of the same source while retaining
// the local query and the selected key when it still exists.
func (m *Model) ReplaceLines(lines []protocol.PickerLine, cursor protocol.PickerCursor) {
	if m == nil {
		return
	}
	key, hadKey := m.cursorKey()
	above := m.keysAboveCursor()
	m.lines = append(m.lines[:0], lines...)
	if !hadKey {
		key, hadKey = cursor.Key, cursor.Key != ""
	}
	m.rebuild(key, hadKey, cursor.Index)
	if hadKey && !m.cursorRestsOn(key) {
		// The selected row left the publication (for example it was killed)
		// or stopped matching the query: rest on the nearest surviving row
		// above it instead of jumping elsewhere.
		m.selectFirstKey(above)
	}
	m.settleActionMode()
}

// cursorRestsOn reports whether the cursor is on the row with this id, or on
// the collapsed section that hides it.
func (m *Model) cursorRestsOn(id string) bool {
	current, ok := m.cursorKey()
	if !ok {
		return false
	}
	if current == id {
		return true
	}
	if !m.rows[m.selected].section() {
		return false
	}
	for idx, r := range m.rows {
		if r.id() == id {
			return m.sectionOf(idx) == m.selected
		}
	}
	return false
}

// keysAboveCursor lists the row keys drawn above the cursor, nearest first.
// Section headers are left out: a removed row never hands the cursor to a
// header.
func (m *Model) keysAboveCursor() []string {
	pos := m.viewPosition(m.selected)
	var keys []string
	for p := pos - 1; p >= 0; p-- {
		if i := m.view[p]; m.target(i) {
			keys = append(keys, m.rows[i].id())
		}
	}
	return keys
}

// selectFirstKey moves the cursor to the first key still present, if any.
func (m *Model) selectFirstKey(keys []string) {
	index := make(map[string]int, len(m.rows))
	for idx, candidate := range m.rows {
		if m.eligible(idx) {
			index[candidate.id()] = idx
		}
	}
	for _, key := range keys {
		if idx, ok := index[key]; ok {
			m.selected = idx
			return
		}
	}
}

// ReplaceProjection atomically changes the daemon-authored projection and its
// local sort mode while retaining search and selection state.
func (m *Model) ReplaceProjection(lines []protocol.PickerLine, cursor protocol.PickerCursor, mode SortMode) {
	if m == nil {
		return
	}
	m.sort = mode
	m.ReplaceLines(lines, cursor)
}

// rebuild recomputes the row list from the published lines. Search matches are
// row-index keyed, so they are recomputed here, before the cursor is restored:
// restoration consults them to keep the cursor on a row the query shows.
func (m *Model) rebuild(key string, hadKey bool, fallbackIndex int) {
	m.rows = m.rows[:0]
	run := make([]protocol.PickerLine, 0, len(m.lines))
	flush := func() {
		if len(run) == 0 {
			return
		}
		for _, line := range m.sortRun(run) {
			// The picker draws its own gap before a detail. A source such as a
			// tab title (" (fish)") may already lead with a space, which would
			// double it; every source, local or remote, is trimmed here.
			line.Detail = strings.TrimSpace(line.Detail)
			m.rows = append(m.rows, row{line: line})
		}
		run = run[:0]
	}
	sections := make(map[string]int)
	for _, line := range m.lines {
		if line.Kind == protocol.PickerLineSection {
			flush()
			sectionID := fmt.Sprintf("\x00section:%d:%s", sections[line.Label], line.Label)
			sections[line.Label]++
			m.rows = append(m.rows, row{line: line, sectionID: sectionID})
			continue
		}
		run = append(run, line)
	}
	flush()
	// One backing array holds every row's folded text: the haystacks are
	// built once per publication, never per keystroke.
	// Byte lengths bound rune counts; the context is the previous session's
	// label.
	total, label := 0, 0
	for i := range m.rows {
		r := &m.rows[i]
		if r.line.Kind == protocol.PickerLineSession {
			label = len(r.line.Label)
		}
		total += len(r.line.Label) + len(r.line.Detail) + 2
		if r.line.Kind == protocol.PickerLineTab {
			total += label + 1
		}
	}
	session := ""
	backing := make([]rune, 0, total)
	for i := range m.rows {
		r := &m.rows[i]
		switch r.line.Kind {
		case protocol.PickerLineSession:
			session = r.line.Label
		case protocol.PickerLineTab:
			r.context = session
		default:
			session = ""
		}
		if r.section() {
			continue
		}
		start := len(backing)
		h := buildHaystack(backing[start:start], r.context, r.line.Label, r.line.Detail)
		backing = append(backing, h.runes...)
		h.runes = backing[start:len(backing):len(backing)]
		r.hay = h
	}
	m.ranked, m.matched = nil, nil
	m.refreshSearch(false, false)
	m.restoreSelection(key, hadKey, fallbackIndex)
}

// refreshView recomputes which rows are drawn. A non-empty query draws only
// the matching rows, ranked best first, and ignores folds. Otherwise every
// row is drawn in tree order except those under a collapsed section.
func (m *Model) refreshView() {
	hidden := make([]bool, len(m.rows))
	if m.Filtered() {
		for i := range hidden {
			hidden[i] = true
		}
		view := make([]int, 0, len(m.ranked))
		for _, i := range m.ranked {
			hidden[i] = false
			m.rows[i].tree = "" // the ranked list is flat
			view = append(view, i)
		}
		m.hidden, m.view = hidden, view
		return
	}
	folded := false
	for i, r := range m.rows {
		if r.section() {
			folded = m.folded[r.sectionID]
			continue
		}
		hidden[i] = folded
	}
	view := make([]int, 0, len(m.rows))
	for i := range m.rows {
		if !hidden[i] {
			view = append(view, i)
		}
	}
	m.hidden, m.view = hidden, view
	m.assignTreePrefixes()
}

// sectionFolded reports whether section row i is drawn collapsed. A query
// shows matches regardless of folds, so it never draws a section collapsed.
func (m *Model) sectionFolded(i int) bool {
	return !m.Filtered() && m.rows[i].section() && m.folded[m.rows[i].sectionID]
}

// sectionOf reports the section header row i belongs to, or -1.
func (m *Model) sectionOf(i int) int {
	for j := i; j >= 0; j-- {
		if m.rows[j].section() {
			return j
		}
	}
	return -1
}

// setFold collapses or expands the section under the cursor and reports
// whether anything changed. It never applies while a query filters the list.
func (m *Model) setFold(fold bool) bool {
	if m == nil || m.Filtered() || m.selected < 0 || m.selected >= len(m.rows) || !m.rows[m.selected].section() {
		return false
	}
	label := m.rows[m.selected].sectionID
	if m.folded[label] == fold {
		return false
	}
	folded := make(map[string]bool, len(m.folded)+1)
	for k, v := range m.folded {
		folded[k] = v
	}
	if fold {
		folded[label] = true
	} else {
		delete(folded, label)
	}
	m.folded = folded
	m.refreshView()
	return true
}

// CursorOnSection reports whether the cursor rests on a section header.
func (m *Model) CursorOnSection() bool {
	return m != nil && m.selected >= 0 && m.selected < len(m.rows) && m.rows[m.selected].section()
}

// ToggleSection collapses or expands the section header under the cursor and
// reports whether it did.
func (m *Model) ToggleSection() bool {
	if !m.CursorOnSection() {
		return false
	}
	return m.setFold(!m.folded[m.rows[m.selected].sectionID])
}

// Left collapses the section under the cursor, or moves the cursor from a row
// up to its section header. It reports whether anything changed.
func (m *Model) Left() bool {
	if m == nil || m.selected < 0 || m.selected >= len(m.rows) {
		return false
	}
	if m.rows[m.selected].section() {
		return m.setFold(true)
	}
	if section := m.sectionOf(m.selected); m.eligible(section) {
		m.selected = section
		return true
	}
	return false
}

// Right expands the section under the cursor and reports whether it did.
func (m *Model) Right() bool {
	return m.setFold(false)
}

// assignTreePrefixes gives each drawn row its tree branch: sessions and hosts
// hang off their section, tabs off their session. The last drawn sibling
// closes its branch with └─ and its children no longer continue the parent's │.
func (m *Model) assignTreePrefixes() {
	parentLast := true
	for p, i := range m.view {
		r := &m.rows[i]
		switch {
		case r.section():
			r.tree = ""
		case r.rendersAsHeader():
			last := true
			for _, j := range m.view[p+1:] {
				if m.rows[j].section() {
					break
				}
				if m.rows[j].rendersAsHeader() {
					last = false
					break
				}
			}
			parentLast = last
			r.tree = treeBranch(last)
		case r.kind() == protocol.PickerLineTab:
			last := p+1 >= len(m.view) || m.rows[m.view[p+1]].kind() != protocol.PickerLineTab
			stem := "│  "
			if parentLast {
				stem = "   "
			}
			r.tree = stem + treeBranch(last)
		default:
			r.tree = ""
		}
	}
}

func treeBranch(last bool) string {
	if last {
		return "└─ "
	}
	return "├─ "
}

// sortRun orders one section run locally. Recency keeps the source's
// published order; grouped moves ephemeral sessions behind named ones without
// disturbing the relative order inside each group.
func (m *Model) sortRun(lines []protocol.PickerLine) []protocol.PickerLine {
	if len(lines) < 2 || m.sort != SortGrouped {
		return lines
	}
	named := make([]protocol.PickerLine, 0, len(lines))
	ephemeral := make([]protocol.PickerLine, 0, len(lines))
	for _, line := range lines {
		if line.Ephemeral {
			ephemeral = append(ephemeral, line)
			continue
		}
		named = append(named, line)
	}
	return append(named, ephemeral...)
}

func (m *Model) restoreSelection(key string, hadKey bool, fallbackIndex int) {
	if hadKey {
		for idx, candidate := range m.rows {
			if m.eligible(idx) && candidate.id() == key {
				m.selected = idx
				return
			}
		}
		// A row inside a collapsed section keeps the cursor on that section.
		if !m.Filtered() {
			for idx, candidate := range m.rows {
				if candidate.id() == key && idx < len(m.hidden) && m.hidden[idx] {
					if section := m.sectionOf(idx); m.eligible(section) {
						m.selected = section
						return
					}
				}
			}
		}
	}
	if m.Filtered() {
		m.selected = -1
		if len(m.ranked) > 0 {
			m.selected = m.ranked[0]
		}
		return
	}
	m.selected = -1
	m.SelectNearestRow(fallbackIndex)
	if m.selected < 0 {
		m.selected = m.firstEligible()
	}
}

// eligible reports whether the cursor may rest on row i: the row is drawn,
// and either the source authorised it as a destination and the query, when
// there is one, matches it, or it is a section header outside a query.
func (m *Model) eligible(i int) bool {
	if m == nil || i < 0 || i >= len(m.rows) || i < len(m.hidden) && m.hidden[i] {
		return false
	}
	if m.rows[i].section() {
		return !m.Filtered()
	}
	if !m.rows[i].focusable() {
		return false
	}
	return m.rowMatches(i)
}

// target reports whether the cursor may fall back to row i on its own: an
// eligible row that is not a section header.
func (m *Model) target(i int) bool {
	return m.eligible(i) && !m.rows[i].section()
}

// restable is target, or eligible when section headers are allowed.
func (m *Model) restable(i int, sections bool) bool {
	if sections {
		return m.eligible(i)
	}
	return m.target(i)
}

// committable reports whether row i may be committed: it admits an action and
// the query, when there is one, does not exclude it.
func (m *Model) committable(i int) bool {
	if m == nil || i < 0 || i >= len(m.rows) || !m.rows[i].selectable() {
		return false
	}
	return m.rowMatches(i)
}

func (m *Model) cursorKey() (string, bool) {
	if m == nil || m.selected < 0 || m.selected >= len(m.rows) {
		return "", false
	}
	return m.rows[m.selected].id(), true
}

// Up moves the cursor one drawn row up.
func (m *Model) Up() { m.step(-1) }

// Down moves the cursor one drawn row down.
func (m *Model) Down() { m.step(1) }

// PageUp moves the cursor up by n drawn rows.
func (m *Model) PageUp(n int) { m.step(-max(n, 1)) }

// PageDown moves the cursor down by n drawn rows.
func (m *Model) PageDown(n int) { m.step(max(n, 1)) }

// Top moves the cursor to the first eligible drawn row.
func (m *Model) Top() { m.step(-1 << 30) }

// Bottom moves the cursor to the last eligible drawn row.
func (m *Model) Bottom() { m.step(1 << 30) }

// step moves the cursor of the active tab.
func (m *Model) step(delta int) {
	if m == nil {
		return
	}
	if m.tab == TabContent {
		m.contentMoveBy(delta)
		return
	}
	if delta == 1 || delta == -1 {
		m.move(delta)
		return
	}
	m.moveBy(delta)
}

// Cursor reports the line under the picker cursor independently from whether
// that row may be activated, so a refresh can preserve an anchor row. On the
// Content tab it is the tab row the selected line opens.
func (m *Model) Cursor() (protocol.PickerLine, bool) {
	if m != nil && m.tab == TabContent {
		return m.contentLine()
	}
	if m == nil || m.selected < 0 || m.selected >= len(m.rows) {
		return protocol.PickerLine{}, false
	}
	return m.rows[m.selected].line, true
}

// Selected reports the line under the cursor when it admits an action and the
// query does not exclude it.
func (m *Model) Selected() (protocol.PickerLine, bool) {
	if m != nil && m.tab == TabContent {
		line, ok := m.contentLine()
		if !ok || line.Actions&protocol.PickerCanNavigate == 0 {
			return protocol.PickerLine{}, false
		}
		return line, true
	}
	if !m.committable(m.selected) {
		return protocol.PickerLine{}, false
	}
	return m.rows[m.selected].line, true
}

// SelectedIndex reports the raw selected row index. It is -1 when the model has
// no rows or when nothing in them qualifies as a cursor destination (see
// Selected); otherwise it is a real row index even when that row is not
// selectable.
func (m *Model) SelectedIndex() int {
	if m == nil {
		return -1
	}
	if m.tab == TabContent {
		return m.content.selected
	}
	return m.selected
}

// SelectNearestRow selects the nearest eligible row at or after idx, falling
// back to the last eligible row before it. Section headers are taken only when
// no other row qualifies.
func (m *Model) SelectNearestRow(idx int) {
	if m == nil || len(m.rows) == 0 {
		return
	}
	idx = clamp(idx, 0, len(m.rows)-1)
	for _, sections := range [2]bool{false, true} {
		for i := idx; i < len(m.rows); i++ {
			if m.restable(i, sections) {
				m.selected = i
				return
			}
		}
		for i := idx - 1; i >= 0; i-- {
			if m.restable(i, sections) {
				m.selected = i
				return
			}
		}
	}
}

// viewPosition is the drawn position of row i, or -1.
func (m *Model) viewPosition(i int) int {
	if m == nil || i < 0 {
		return -1
	}
	return slices.Index(m.view, i)
}

// move steps the cursor to the next eligible drawn row in the drawn order:
// tree order, or rank order while a query filters the list.
func (m *Model) move(delta int) {
	if m == nil || len(m.rows) == 0 {
		return
	}
	if !m.eligible(m.selected) {
		m.selected = m.firstEligible()
		return
	}
	pos := m.viewPosition(m.selected)
	for p := pos + delta; p >= 0 && p < len(m.view); p += delta {
		if i := m.view[p]; m.eligible(i) {
			m.selected = i
			return
		}
	}
}

// moveBy steps the cursor by up to |delta| eligible drawn rows, stopping at
// the last one reachable.
func (m *Model) moveBy(delta int) {
	if m == nil || len(m.rows) == 0 || delta == 0 {
		return
	}
	if !m.eligible(m.selected) {
		m.selected = m.firstEligible()
	}
	step := 1
	if delta < 0 {
		step, delta = -1, -delta
	}
	pos := m.viewPosition(m.selected)
	if pos < 0 {
		return
	}
	for p := pos + step; p >= 0 && p < len(m.view) && delta > 0; p += step {
		if i := m.view[p]; m.eligible(i) {
			m.selected = i
			delta--
		}
	}
}

// firstEligible reports the first drawn row the cursor may rest on,
// preferring any row over a section header.
func (m *Model) firstEligible() int {
	for _, sections := range [2]bool{false, true} {
		for _, i := range m.view {
			if m.restable(i, sections) {
				return i
			}
		}
	}
	return -1
}

func (s SortMode) Title() string {
	if s == SortGrouped {
		return "grouped"
	}
	return "recent"
}

// sectionSessions counts the session and host rows under section row i.
func (m *Model) sectionSessions(i int) int {
	count := 0
	for j := i + 1; j < len(m.rows) && !m.rows[j].section(); j++ {
		if m.rows[j].rendersAsHeader() {
			count++
		}
	}
	return count
}

// sessionCount counts session rows.
func (m *Model) sessionCount() int {
	count := 0
	for _, r := range m.rows {
		if r.line.Kind == protocol.PickerLineSession {
			count++
		}
	}
	return count
}

func clamp(n, low, high int) int {
	if n < low {
		return low
	}
	if n > high {
		return high
	}
	return n
}

// ChooseGeometry reserves the header and query rows at the top and the status
// row at the bottom before solving the list and preview layout. A box too
// short for all three keeps the query line and status first.
func ChooseGeometry(inner domain.Size) Geometry {
	if inner.Cols <= 0 || inner.Rows <= 0 {
		return Geometry{}
	}
	g := Geometry{}
	top := 0
	if inner.Rows >= 4 {
		g.Header = domain.Rect{Width: inner.Cols, Height: 1}
		top = 1
	}
	if inner.Rows >= 3 {
		g.Query = domain.Rect{Y: top, Width: inner.Cols, Height: 1}
		top++
	}
	bottom := inner.Rows
	if inner.Rows >= 2 {
		bottom--
		g.Status = domain.Rect{Y: bottom, Width: inner.Cols, Height: 1}
	}
	contentRows := max(bottom-top, 0)
	layout := ChooseLayout(domain.Size{Cols: inner.Cols, Rows: contentRows})
	shift := func(r domain.Rect) domain.Rect {
		if r.Width == 0 || r.Height == 0 {
			return r
		}
		r.Y += top
		return r
	}
	g.Content = domain.Rect{Y: top, Width: inner.Cols, Height: contentRows}
	g.Mode = layout.Mode
	g.List, g.Separator, g.Preview = shift(layout.List), shift(layout.Separator), shift(layout.Preview)
	return g
}

func ChooseLayout(inner domain.Size) Layout {
	if inner.Cols <= 0 || inner.Rows <= 0 {
		return Layout{}
	}
	if inner.Rows >= MinPaneHeight {
		listWidth := clamp(inner.Cols*40/100, MinListWidth, MaxListWidth)
		listWidth = min(listWidth, inner.Cols-MinHorizontalPreviewWidth-1)
		previewWidth := inner.Cols - listWidth - 1
		if listWidth >= MinHorizontalListWidth && previewWidth >= MinHorizontalPreviewWidth {
			return Layout{
				Mode:      LayoutHorizontal,
				List:      domain.Rect{Width: listWidth, Height: inner.Rows},
				Separator: domain.Rect{X: listWidth, Width: 1, Height: inner.Rows},
				Preview:   domain.Rect{X: listWidth + 1, Width: previewWidth, Height: inner.Rows},
			}
		}
	}
	if inner.Rows >= MinStackHeight && inner.Cols >= MinPreviewWidth {
		listHeight := max(MinPaneHeight, inner.Rows*40/100)
		previewHeight := inner.Rows - listHeight - 1
		return Layout{
			Mode:      LayoutStacked,
			List:      domain.Rect{Width: inner.Cols, Height: listHeight},
			Separator: domain.Rect{Y: listHeight, Width: inner.Cols, Height: 1},
			Preview:   domain.Rect{Y: listHeight + 1, Width: inner.Cols, Height: previewHeight},
		}
	}
	return Layout{Mode: LayoutListOnly, List: domain.Rect{Width: inner.Cols, Height: inner.Rows}}
}

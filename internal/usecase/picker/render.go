package picker

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/ui"
)

// queryPrompt leads the query line; renamePrompt leads the rename field.
const (
	queryPrompt  = "> "
	renamePrompt = "rename › "
)

// Render draws the picker into a frame of size inner: the tabs and status
// header, the query line, the list (sessions or content) beside or above the
// preview, and the key help.
func (m *Model) Render(inner domain.Size, preview Preview, styles ...RenderStyles) renderer.Frame {
	frame := renderer.NewFrame(max(inner.Cols, 0), max(inner.Rows, 0))
	geometry := ChooseGeometry(inner)
	styleSet := defaultRenderStyles()
	if len(styles) > 0 {
		styleSet = styles[0]
	}
	ui.FillRect(frame, domain.Rect{Width: frame.Width, Height: frame.Height}, renderer.Cell{Rune: ' ', Style: styleSet.Background})
	if m != nil {
		m.spinnerDrawn = false
	}
	m.renderHeader(frame, geometry.Header, styleSet)
	m.renderQuery(frame, geometry.Query, styleSet)
	if m.Tab() == TabContent {
		// Scrollback lines are wide: they take the whole body, no preview.
		m.renderContent(frame, geometry.Content, styleSet)
		m.renderStatus(frame, geometry.Status, styleSet)
		return frame
	}
	m.renderList(frame, geometry.List, styleSet)
	switch geometry.Mode {
	case LayoutHorizontal:
		ui.DrawSeparator(frame, geometry.Separator, ui.SeparatorVertical, styleSet.Separator)
	case LayoutStacked:
		ui.DrawSeparator(frame, geometry.Separator, ui.SeparatorHorizontal, styleSet.Separator)
	}
	ui.BlitFrame(frame, geometry.Preview, preview, ui.VerticalAnchorBottom)
	m.renderStatus(frame, geometry.Status, styleSet)
	return frame
}

// Caret is the caret position of the focused input line inside a frame of
// size inner, or false when no input line has focus or its caret is clipped.
// The presenter places the terminal cursor there.
func (m *Model) Caret(inner domain.Size) (x, y int, ok bool) {
	if m == nil {
		return 0, 0, false
	}
	geometry := ChooseGeometry(inner)
	if geometry.Query.Width == 0 {
		return 0, 0, false
	}
	if m.Mode() != ModeSearch && m.Mode() != ModeRename {
		return 0, 0, false
	}
	prefix, value, caret := m.inputLine()
	_, offset := scrollInput(value, caret, geometry.Query.Width-textCellWidth(prefix)-1)
	col := geometry.Query.X + textCellWidth(prefix) + offset
	if col >= geometry.Query.X+geometry.Query.Width {
		return 0, 0, false
	}
	return col, geometry.Query.Y, true
}

// scrollInput returns value from the first rune shown so the caret stays
// within width cells, and the caret's cell offset from there. The caller's
// clip drops what runs past the line.
func scrollInput(value string, caret, width int) (string, int) {
	if width <= 0 {
		return "", 0
	}
	runes := []rune(value)
	caret = clamp(caret, 0, len(runes))
	// Walk back from the caret while the runes before it still fit.
	start, offset := caret, 0
	for start > 0 {
		w := renderer.RuneWidth(runes[start-1])
		if offset+w > width {
			break
		}
		offset += w
		start--
	}
	return string(runes[start:]), offset
}

// inputLine is the prompt, text and caret of the input line: the rename
// field while renaming, the query otherwise.
func (m *Model) inputLine() (prefix, value string, caret int) {
	if m.Mode() == ModeRename {
		return renamePrompt, m.rename.Value(), m.rename.Caret()
	}
	return queryPrompt, m.query.Value(), m.query.Caret()
}

// renderHeader draws the tabs on the left and the status on the right. The
// active tab is bracketed and bold; the status is dropped first when space
// runs out.
func (m *Model) renderHeader(frame renderer.Frame, rect domain.Rect, styles RenderStyles) {
	if rect.Width <= 0 || rect.Height <= 0 {
		return
	}
	muted := styles.Status
	active := styles.Name
	active.Bold = true
	x := rect.X + 1
	clipX := rect.X + rect.Width
	tabs := []struct {
		tab   Tab
		label string
	}{{TabSessions, "Sessions"}}
	if m.HasContentTab() {
		tabs = append(tabs, struct {
			tab   Tab
			label string
		}{TabContent, "Content"})
	}
	for i, t := range tabs {
		if i > 0 {
			x = ui.DrawText(frame, x, rect.Y, clipX, " ", muted)
		}
		if t.tab == m.Tab() {
			x = ui.DrawText(frame, x, rect.Y, clipX, "["+t.label+"]", active)
		} else {
			x = ui.DrawText(frame, x, rect.Y, clipX, " "+t.label+" ", muted)
		}
	}
	status := m.statusText()
	if status == "" {
		return
	}
	width := textCellWidth(status)
	if x+2+width > clipX-1 {
		return
	}
	ui.DrawText(frame, clipX-1-width, rect.Y, clipX, status, muted)
}

// statusText is the header's right side: match and session counts on the
// Sessions tab, search progress on the Content tab.
func (m *Model) statusText() string {
	if m == nil {
		return ""
	}
	if m.Tab() == TabContent {
		switch {
		case m.ContentLoading():
			return "searching…"
		case m.content.err != "":
			return "search failed"
		case utf8.RuneCountInString(m.contentQuery()) < MinContentQueryRunes:
			return ""
		}
		hits := len(m.contentHits())
		text := fmt.Sprintf("%d lines", hits)
		if hits == 1 {
			text = "1 line"
		}
		if m.content.partial {
			text += " · partial"
		}
		return text
	}
	sessions := m.sessionCount()
	text := fmt.Sprintf("%d sessions · %s", sessions, m.sort.Title())
	if sessions == 1 {
		text = "1 session · " + m.sort.Title()
	}
	if m.Filtered() {
		matches := fmt.Sprintf("%d matches · ", len(m.ranked))
		if len(m.ranked) == 1 {
			matches = "1 match · "
		}
		text = matches + text
	}
	return text
}

// renderQuery draws the query line, or the rename field while renaming. The
// prompt is bright while the line has focus and dim otherwise; an empty
// unfocused line shows a hint.
func (m *Model) renderQuery(frame renderer.Frame, rect domain.Rect, styles RenderStyles) {
	if rect.Width <= 0 || rect.Height <= 0 {
		return
	}
	text := styles.Name
	prompt := styles.Status
	if m.Mode() == ModeSearch || m.Mode() == ModeRename {
		prompt = styles.SearchMatch
	}
	prefix, value, caret := m.inputLine()
	clipX := rect.X + rect.Width
	x := ui.DrawText(frame, rect.X, rect.Y, clipX, prefix, prompt)
	if value == "" && m.Mode() != ModeSearch && m.Mode() != ModeRename {
		hint := "/ to search"
		if m.Tab() == TabContent {
			hint = "/ to search scrollback"
		}
		ui.DrawText(frame, x, rect.Y, clipX, hint, styles.Status)
		return
	}
	shown, _ := scrollInput(value, caret, clipX-x-1)
	ui.DrawText(frame, x, rect.Y, clipX, shown, text)
}

// statusDot is the one-cell problem marker. It is drawn only when something
// is wrong, in a fixed xterm-256 color so it reads the same in any terminal
// and theme: red down or error, yellow stale, magenta version mismatch, blue
// no daemon. Healthy and stopped rows carry no dot: a stopped row is already
// muted, and the toast explains each failure in words.
const statusDot = "●"

// Fixed xterm-256 problem colors, shared with client toast borders so one
// color always means one thing.
const (
	ColorProblemError = 167 // red
	ColorProblemWarn  = 179 // yellow
)

// lineStatusColor is the xterm-256 index for a problem status, or -1 for none.
func lineStatusColor(status protocol.PickerLineStatus) int {
	switch status {
	case protocol.PickerLineStatusDown, protocol.PickerLineStatusError:
		return ColorProblemError
	case protocol.PickerLineStatusStale:
		return ColorProblemWarn
	case protocol.PickerLineStatusVersion:
		return 170 // magenta
	case protocol.PickerLineStatusNoDaemon:
		return 67 // blue
	default:
		return -1
	}
}

// drawStatusBadge draws a problem dot right-aligned on row y. The dot keeps
// its own color even on the inverse selected row.
func drawStatusBadge(frame renderer.Frame, rect domain.Rect, y, clipX int, badge string, base renderer.Style, status protocol.PickerLineStatus, problemBold bool) {
	if badge == "" {
		return
	}
	style := base
	style.Inverse = false
	style.Foreground = lineStatusColor(status)
	style.HasForegroundRGB = false
	if color := lineStatusColor(status); problemBold && (color == ColorProblemError || color == ColorProblemWarn) {
		style.Bold = true
	}
	ui.DrawText(frame, max(rect.X, clipX-textCellWidth(badge)), rect.Y+y, clipX, badge, style)
}

func lineStatusBadge(status protocol.PickerLineStatus) string {
	if lineStatusColor(status) < 0 {
		return ""
	}
	return statusDot
}

// renderList draws each visible row. Unfiltered rows hang in their tree: a
// dimmed branch prefix, the name (bold on unselected live session and host
// headers), the status cell, then for headers a right-aligned muted
// detail and a problem dot. Filtered rows are flat and ranked, and a tab row
// names its session first ("work › shell"). A tight width truncates the
// detail before the name.
func (m *Model) renderList(frame renderer.Frame, rect domain.Rect, styles RenderStyles) {
	if m == nil || rect.Width <= 0 || rect.Height <= 0 {
		return
	}
	visible := min(rect.Height, frame.Height-rect.Y)
	if len(m.view) == 0 && m.Filtered() {
		ui.DrawText(frame, rect.X+1, rect.Y, rect.X+rect.Width, "no matches", styles.Status)
		return
	}
	offset := m.scrollOffset(visible)
	clipX := rect.X + rect.Width
	filtered := m.Filtered()
	for y := range visible {
		if offset+y >= len(m.view) {
			break
		}
		idx := m.view[offset+y]
		r := m.rows[idx]
		positions := m.rowPositions(idx)
		base, nameStyle, detailStyle := styles.Base, styles.Name, styles.Detail
		if r.section() {
			nameStyle = styles.Detail
		}
		if idx == m.selected {
			base, nameStyle, detailStyle = styles.Selection, styles.SelectionName, styles.SelectionMuted
		}
		if r.line.Stopped && idx != m.selected {
			base, nameStyle, detailStyle = styles.Stopped, styles.Stopped, styles.Stopped
		}
		if r.line.Dim && !(r.section() && idx == m.selected) {
			base.Attrs |= renderer.AttrDim
			nameStyle.Attrs |= renderer.AttrDim
			detailStyle.Attrs |= renderer.AttrDim
		}
		ui.FillRect(frame, domain.Rect{X: rect.X, Y: rect.Y + y, Width: rect.Width, Height: 1}, renderer.Cell{Rune: ' ', Style: base})
		matchStyle := styles.SearchMatch
		if idx == m.selected {
			matchStyle = styles.SelectionMatch
		}

		name := r.line.Label
		if r.section() {
			nameStyle.Bold = true
			marker := "▾ "
			if m.sectionFolded(idx) {
				marker = "▸ "
				name += fmt.Sprintf(" (%d)", m.sectionSessions(idx))
			}
			name = marker + name
		} else if r.rendersAsHeader() && idx != m.selected && !r.line.Stopped {
			nameStyle.Bold = true
		}
		treeX := rect.X
		if filtered {
			treeX = ui.DrawText(frame, rect.X, rect.Y+y, clipX, " ", base)
			if ctx := r.contextLabel(); ctx != "" {
				ctxStyle := detailStyle
				ctxShown := ui.TruncateText(ctx, max(clipX-treeX-4, 0))
				ctxPositions := visibleMatchPositions(m.matchPositions(idx, positions, matchContext), ctxShown, ctxShown != ctx)
				treeX = drawMatchedText(frame, treeX, rect.Y+y, clipX, ctxShown, ctxStyle, matchStyle, ctxPositions)
				treeX = ui.DrawText(frame, treeX, rect.Y+y, clipX, " › ", detailStyle)
			}
		} else if r.tree != "" {
			treeStyle := base
			// A caller style set without its own Tree style keeps the row's
			// colors dimmed; a zero Tree style would be black on black.
			if idx == m.selected || r.line.Stopped || styles.Tree == (renderer.Style{}) {
				treeStyle.Attrs |= renderer.AttrDim
			} else {
				// Only the foreground comes from Tree: the row's fill and its
				// dimming (a Dim line) stay as they are.
				treeStyle.Foreground = styles.Tree.Foreground
				treeStyle.HasForegroundRGB = styles.Tree.HasForegroundRGB
				treeStyle.ForegroundRGB = styles.Tree.ForegroundRGB
			}
			treeX = ui.DrawText(frame, rect.X, rect.Y+y, max(rect.X, clipX-2), r.tree, treeStyle)
		}
		badge := ""
		if r.rendersAsHeader() || r.section() {
			badge = lineStatusBadge(r.line.Status)
		}
		contentClipX := clipX
		nameWidth := max(clipX-treeX, 0)
		badgeWidth := textCellWidth(badge)
		if badge != "" {
			nameWidth = max(clipX-treeX-badgeWidth-1, 0)
			contentClipX = max(rect.X, clipX-badgeWidth-1)
		}
		originalName := name
		name = ui.TruncateText(name, nameWidth)
		namePositions := visibleMatchPositions(m.matchPositions(idx, positions, matchName), name, name != originalName)
		x := drawMatchedText(frame, treeX, rect.Y+y, contentClipX, name, nameStyle, matchStyle, namePositions)

		if r.section() {
			drawStatusBadge(frame, rect, y, clipX, badge, base, r.line.Status, styles.ProblemBold)
			continue
		}
		marker, done, animates := m.statusMarker(r.line)
		markerStyle := base
		// The selected row keeps its own colors: a foreground under its
		// inverse video would paint the cell's background.
		if done && idx != m.selected && styles.AgentDone != (renderer.Style{}) {
			markerStyle.Foreground = styles.AgentDone.Foreground
			markerStyle.HasForegroundRGB = styles.AgentDone.HasForegroundRGB
			markerStyle.ForegroundRGB = styles.AgentDone.ForegroundRGB
		}
		if r.rendersAsHeader() {
			// The glyph follows one blank: both must fit to be drawn.
			m.spinnerDrawn = m.spinnerDrawn || animates && x+1 < contentClipX
			if marker != "" && x < contentClipX {
				// A session header shows the highest state of its tabs.
				x = ui.DrawText(frame, x, rect.Y+y, contentClipX, marker, markerStyle)
			}
			// The short detail (tab count, attached marker) is right-aligned
			// before the badge, muted but not dimmed so it stays readable.
			if r.line.Detail != "" && x < contentClipX-1 {
				detail := ui.TruncateText(r.line.Detail, contentClipX-x-1)
				detailX := max(x+1, contentClipX-textCellWidth(detail))
				detailPositions := visibleMatchPositions(m.matchPositions(idx, positions, matchDetail), detail, detail != r.line.Detail)
				drawMatchedText(frame, detailX, rect.Y+y, contentClipX, detail, detailStyle, matchStyle, detailPositions)
			}
			drawStatusBadge(frame, rect, y, clipX, badge, base, r.line.Status, styles.ProblemBold)
			continue
		}

		m.spinnerDrawn = m.spinnerDrawn || animates && x+1 < clipX
		if marker != "" {
			x = ui.DrawText(frame, x, rect.Y+y, clipX, marker, markerStyle)
		}

		if r.line.Detail != "" && x < clipX {
			x = ui.DrawText(frame, x, rect.Y+y, clipX, " ", detailStyle)
		}
		detail := ui.TruncateText(r.line.Detail, clipX-x)
		detailPositions := visibleMatchPositions(m.matchPositions(idx, positions, matchDetail), detail, detail != r.line.Detail)
		drawMatchedText(frame, x, rect.Y+y, clipX, detail, detailStyle, matchStyle, detailPositions)
	}
}

// renderContent draws the Content tab: one matched scrollback line per row,
// prefixed with its session and tab, the query words highlighted.
func (m *Model) renderContent(frame renderer.Frame, rect domain.Rect, styles RenderStyles) {
	if m == nil || rect.Width <= 0 || rect.Height <= 0 {
		return
	}
	clipX := rect.X + rect.Width
	hits := m.contentHits()
	if len(hits) == 0 {
		msg := "type at least 2 characters to search scrollback"
		switch {
		case m.ContentLoading():
			msg = "searching…"
		case m.content.err != "":
			msg = m.content.err
		case utf8.RuneCountInString(m.contentQuery()) >= MinContentQueryRunes:
			msg = "no matches"
		}
		ui.DrawText(frame, rect.X+1, rect.Y, clipX, ui.TruncateText(msg, rect.Width-1), styles.Status)
		return
	}
	visible := min(rect.Height, frame.Height-rect.Y)
	selected := m.content.selected
	offset := 0
	if selected >= visible {
		offset = selected - visible + 1
	}
	terms := contentTerms(m.contentQuery())
	for y := range visible {
		i := offset + y
		if i >= len(hits) {
			break
		}
		hit := hits[i]
		base, nameStyle, detailStyle, matchStyle := styles.Base, styles.Name, styles.Detail, styles.SearchMatch
		if i == selected {
			base, nameStyle, detailStyle, matchStyle = styles.Selection, styles.SelectionName, styles.SelectionMuted, styles.SelectionMatch
		}
		if hit.Key == "" {
			base.Attrs |= renderer.AttrDim
			nameStyle.Attrs |= renderer.AttrDim
			detailStyle.Attrs |= renderer.AttrDim
		}
		ui.FillRect(frame, domain.Rect{X: rect.X, Y: rect.Y + y, Width: rect.Width, Height: 1}, renderer.Cell{Rune: ' ', Style: base})
		where := hit.Session
		if hit.Tab != "" {
			where += " › " + hit.Tab
		}
		where = ui.TruncateText(where, max(rect.Width/3, 8))
		x := ui.DrawText(frame, rect.X+1, rect.Y+y, clipX, where, detailStyle)
		x = ui.DrawText(frame, x, rect.Y+y, clipX, "  ", base)
		text := windowAround(hit.Text, terms, clipX-x)
		drawMatchedText(frame, x, rect.Y+y, clipX, text, nameStyle, matchStyle, termPositions(text, terms))
	}
}

// contentTerms splits the folded query into its words.
func contentTerms(query string) []string {
	return strings.Fields(strings.ToLower(query))
}

// windowAround trims text to width cells, keeping the first matched word in
// view: a long line is cut before the match and marked with "…".
func windowAround(text string, terms []string, width int) string {
	text = strings.Join(strings.Fields(text), " ")
	if width <= 0 {
		return ""
	}
	if textCellWidth(text) <= width {
		return text
	}
	lower := strings.ToLower(text)
	first := -1
	for _, term := range terms {
		if i := strings.Index(lower, term); i >= 0 && (first < 0 || i < first) {
			first = i
		}
	}
	runes := []rune(text)
	start := 0
	if first > 0 {
		firstRune := utf8.RuneCountInString(lower[:first])
		start = max(firstRune-width/4, 0)
	}
	out := string(runes[start:])
	if start > 0 {
		out = "…" + out
	}
	return ui.TruncateText(out, width)
}

// termPositions reports the rune positions of every term occurrence in text.
func termPositions(text string, terms []string) []int {
	lower := []rune(strings.ToLower(text))
	var positions []int
	for _, term := range terms {
		needle := []rune(term)
		if len(needle) == 0 {
			continue
		}
		for i := 0; i+len(needle) <= len(lower); i++ {
			if slices.Equal(lower[i:i+len(needle)], needle) {
				for k := range needle {
					positions = append(positions, i+k)
				}
			}
		}
	}
	slices.Sort(positions)
	return slices.Compact(positions)
}

func visibleMatchPositions(positions []int, rendered string, truncated bool) []int {
	if !truncated || len(positions) == 0 {
		return positions
	}
	limit := max(utf8.RuneCountInString(rendered)-1, 0) // the final rune is the ellipsis
	visible := make([]int, 0, len(positions))
	for _, position := range positions {
		if position < limit {
			visible = append(visible, position)
		}
	}
	return visible
}

func drawMatchedText(frame renderer.Frame, x, y, clipX int, text string, base, match renderer.Style, positions []int) int {
	if len(positions) == 0 {
		return ui.DrawText(frame, x, y, clipX, text, base)
	}
	positionIndex := 0
	runeIndex := 0
	var buf [utf8.UTFMax]byte
	for _, r := range text {
		style := base
		for positionIndex < len(positions) && positions[positionIndex] < runeIndex {
			positionIndex++
		}
		if positionIndex < len(positions) && positions[positionIndex] == runeIndex {
			style = match
			positionIndex++
		}
		n := utf8.EncodeRune(buf[:], r)
		x = ui.DrawText(frame, x, y, clipX, string(buf[:n]), style)
		if x >= clipX {
			break
		}
		runeIndex++
	}
	return x
}

// renderStatus draws the key help for the current mode, or the delete
// confirmation.
func (m *Model) renderStatus(frame renderer.Frame, rect domain.Rect, styles RenderStyles) {
	if rect.Width <= 0 || rect.Height <= 0 || rect.Y < 0 || rect.Y >= frame.Height {
		return
	}
	style := styles.Status
	ui.FillRect(frame, rect, renderer.Cell{Rune: ' ', Style: style})
	if m != nil && m.Mode() == ModeConfirmDelete {
		warn := styles.Name
		warn.Bold = true
		text := "delete " + m.ActionLabel() + "?  y confirm  any key cancel"
		ui.DrawText(frame, rect.X+1, rect.Y, rect.X+rect.Width, ui.TruncateText(text, rect.Width-1), warn)
		return
	}
	text := strings.Join(m.helpGroups(rect.Width), "  ")
	ui.DrawText(frame, rect.X+1, rect.Y, rect.X+rect.Width, ui.TruncateText(text, rect.Width-1), style)
}

// helpGroups lists the keys the current mode answers, most useful first, in
// short form on a narrow box.
func (m *Model) helpGroups(width int) []string {
	if m == nil {
		return nil
	}
	// The long form is kept only when it fits the status row.
	if long := m.helpGroupsForm(false); textCellWidth(strings.Join(long, "  ")) <= width-1 {
		return long
	}
	return m.helpGroupsForm(true)
}

func (m *Model) helpGroupsForm(narrow bool) []string {
	pick := func(long, short string) string {
		if narrow {
			return short
		}
		return long
	}
	switch m.Mode() {
	case ModeRename:
		return []string{"enter rename", "esc cancel"}
	case ModeSearch:
		enter := pick("enter "+m.enterVerb(), "enter")
		if m.CursorOnSection() && m.Tab() == TabSessions {
			enter = "enter fold"
		}
		groups := []string{enter, pick("↑↓ move", "↑↓")}
		if m.HasContentTab() {
			groups = append(groups, pick("tab switch", "tab"))
		}
		return append(groups, pick("esc done", "esc"))
	}
	var groups []string
	line, hasCursor := m.Cursor()
	if hasCursor && line.Dim && line.StatusDetail != "" && m.Tab() == TabSessions {
		groups = append(groups, line.StatusDetail)
	}
	if m.CursorOnSection() && m.Tab() == TabSessions {
		groups = append(groups, pick("enter/h/l fold", "h/l"))
	} else {
		groups = append(groups, pick("enter "+m.enterVerb(), "enter"))
	}
	groups = append(groups, pick("j/k move", "j/k"), pick("/ search", "/"))
	if m.HasContentTab() {
		if m.Tab() == TabContent {
			groups = append(groups, pick("tab sessions", "tab"))
		} else {
			groups = append(groups, pick("tab content", "tab"))
		}
	}
	if m.Tab() == TabSessions {
		if _, _, ok := m.renameTarget(); ok {
			groups = append(groups, pick("r rename", "r"))
		}
		if selected, ok := m.Selected(); ok && selected.Actions&protocol.PickerCanKill != 0 {
			groups = append(groups, pick("x delete", "x"))
		}
		groups = append(groups, pick("s sort", "s"))
	}
	if m.HasQuery() {
		groups = append(groups, pick("esc clear", "esc"))
	} else {
		groups = append(groups, pick("esc close", "esc"))
	}
	return groups
}

// enterVerb names what Enter does on the cursor row, so the help never
// promises an action the source did not authorise.
func (m *Model) enterVerb() string {
	line, ok := m.Selected()
	if !ok {
		return "unavailable"
	}
	return actionVerb(line, m.intent)
}

// actionVerb names what Enter does on one row.
func actionVerb(line protocol.PickerLine, intent protocol.PickerIntent) string {
	if line.Actions == 0 {
		return "unavailable"
	}
	if line.Actions&protocol.PickerCanMove != 0 {
		if intent == protocol.PickerIntentMoveTab {
			return "move"
		}
		return "move pane"
	}
	if line.Stopped {
		return "restart"
	}
	return "open"
}

// scrollOffset is the first drawn position so the cursor row stays visible.
func (m *Model) scrollOffset(visible int) int {
	if visible <= 0 || len(m.view) <= visible || m.selected < 0 {
		return 0
	}
	position := slices.Index(m.view, m.selected)
	if position < visible {
		return 0
	}
	return min(position-visible+1, len(m.view)-visible)
}

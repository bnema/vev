package picker

import (
	"strings"
	"unicode/utf8"

	"bnema.dev/vev/internal/protocol"
)

// Tab is one picker tab: the session list, or scrollback content.
type Tab uint8

const (
	// TabSessions lists sessions and tabs, fuzzy-filtered by the query.
	TabSessions Tab = iota
	// TabContent lists scrollback lines that contain every query word.
	TabContent
)

// MinContentQueryRunes is the shortest query a content search runs for:
// shorter words match nearly every line.
const MinContentQueryRunes = 2

// ContentHit is one scrollback line that matched, resolved by the presenter
// to the row key that opens its tab. An empty Key keeps the hit visible but
// not committable.
type ContentHit struct {
	Key     string
	Session string
	Tab     string
	Text    string
}

// ContentRequest is one content search the presenter must run. An empty
// Query retires the pending and running search: the query no longer asks for
// one.
type ContentRequest struct {
	Generation uint64
	Query      string
}

// Retire reports whether the request cancels the search instead of running
// one.
func (r ContentRequest) Retire() bool { return r.Query == "" }

// contentState holds the Content tab: the newest issued query and the answer
// to the newest answered one.
type contentState struct {
	generation uint64
	issued     string
	loading    bool
	hits       []ContentHit
	answered   string
	partial    bool
	err        string
	selected   int
}

func newContentState() *contentState { return &contentState{} }

// Tab reports the active tab.
func (m *Model) Tab() Tab {
	if m == nil {
		return TabSessions
	}
	return m.tab
}

// HasContentTab reports whether this picker offers the Content tab: only
// navigation does, since a move destination is a session, never a line.
func (m *Model) HasContentTab() bool {
	return m != nil && m.intent == protocol.PickerIntentNavigation
}

// SwitchTab cycles to the next tab and reports whether it changed.
func (m *Model) SwitchTab() bool {
	if !m.HasContentTab() || m.mode == ModeRename || m.mode == ModeConfirmDelete {
		return false
	}
	if m.tab == TabSessions {
		m.tab = TabContent
	} else {
		m.tab = TabSessions
	}
	return true
}

// contentQuery is the trimmed query a content search runs for.
func (m *Model) contentQuery() string { return strings.TrimSpace(m.query.Value()) }

// ContentRequest reports a new content search for the current query, once
// per distinct query, while the Content tab is shown. The presenter debounces
// it; a newer request supersedes an older one by generation. When the query
// drops below MinContentQueryRunes after a search was issued, it reports one
// retiring request so the presenter cancels that search.
func (m *Model) ContentRequest() (ContentRequest, bool) {
	if m == nil || m.tab != TabContent || m.content == nil {
		return ContentRequest{}, false
	}
	c := m.content
	query := m.contentQuery()
	if utf8.RuneCountInString(query) < MinContentQueryRunes {
		retire := c.issued != "" || c.loading
		c.issued, c.loading, c.err = "", false, ""
		c.hits, c.answered, c.partial, c.selected = nil, "", false, 0
		if !retire {
			return ContentRequest{}, false
		}
		// The in-flight answer belongs to a query the user no longer has
		// on the line: a new generation drops it.
		c.generation++
		return ContentRequest{Generation: c.generation}, true
	}
	if query == c.issued {
		return ContentRequest{}, false
	}
	c.generation++
	c.issued, c.loading, c.err = query, true, ""
	return ContentRequest{Generation: c.generation, Query: query}, true
}

// ApplyContent installs the answer to one content request unless a newer
// query superseded it. The cursor stays on the same line when it is still
// present.
func (m *Model) ApplyContent(generation uint64, hits []ContentHit, partial bool, err string) bool {
	if m == nil || m.content == nil || generation != m.content.generation {
		return false
	}
	c := m.content
	prev, hadPrev := m.contentSelected()
	c.loading = false
	if err != "" {
		// Forget the failed query so the next keystroke retries it.
		c.err, c.issued = err, ""
		return true
	}
	c.err = ""
	c.hits, c.partial, c.answered = hits, partial, c.issued
	c.selected = 0
	if hadPrev {
		for i, hit := range hits {
			if hit == prev {
				c.selected = i
				break
			}
		}
	}
	return true
}

// ContentFailed reports whether the shown content search failed; the next
// ContentRequest retries it.
func (m *Model) ContentFailed() bool {
	return m != nil && m.tab == TabContent && m.content != nil && m.content.err != ""
}

// ContentLoading reports whether a content search is in flight.
func (m *Model) ContentLoading() bool {
	return m != nil && m.content != nil && m.content.loading
}

// contentHits is the shown answer: the current query's, or the previous one
// while the next search runs.
func (m *Model) contentHits() []ContentHit {
	if m == nil || m.content == nil || utf8.RuneCountInString(m.contentQuery()) < MinContentQueryRunes {
		return nil
	}
	if m.content.loading || m.content.answered == m.contentQuery() {
		return m.content.hits
	}
	return nil
}

func (m *Model) contentSelected() (ContentHit, bool) {
	hits := m.contentHits()
	if m.content == nil || m.content.selected < 0 || m.content.selected >= len(hits) {
		return ContentHit{}, false
	}
	return hits[m.content.selected], true
}

func (m *Model) contentMoveBy(delta int) {
	hits := m.contentHits()
	if len(hits) == 0 {
		return
	}
	m.content.selected = clamp(m.content.selected+delta, 0, len(hits)-1)
}

// contentLine is the presented line of the selected content hit. Its key is
// the tab row it opens, so the commit path needs nothing new.
func (m *Model) contentLine() (protocol.PickerLine, bool) {
	hit, ok := m.contentSelected()
	if !ok || hit.Key == "" {
		return protocol.PickerLine{}, false
	}
	idx := m.rowIndex(hit.Key)
	if idx < 0 {
		return protocol.PickerLine{}, false
	}
	return m.rows[idx].line, true
}

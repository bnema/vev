package daemon

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"time"
	"unicode"

	"bnema.dev/libnefer/vt/copymode"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol/catalogue"
)

// Scrollback content search.
//
// The picker's Content tab asks for every scrollback line of the local live
// sessions that contains all query words. Nothing is indexed and nothing is
// loaded up front: each pane's history is captured as an unsealed text view
// (copymode.NewTextSnapshot, taken under the pane lock, sharing sealed pages by
// identity and never sealing the live tail), then scanned off every lock. A
// scan restores at most one cold page at a time and never fills the page
// cache, so memory stays flat however large the scrollback is. Panes are
// captured one at a time, just before each is scanned, so a held view never
// pins more than one pane's pages.
//
// One search runs at a time; a newer one waits for the slot. The scan stops at
// its time budget, at its hit bound, or when the caller's context ends, and
// then reports a partial answer.

// contentSearchBudget bounds one search, far below the 10-second control
// deadline.
const contentSearchBudget = 2 * time.Second

// errInvalidContentQuery rejects a query with no word or beyond its bounds.
var errInvalidContentQuery = errors.New("invalid content search query")

// contentSearchTarget is one pane to scan, with the identity its hits carry.
type contentSearchTarget struct {
	lifecycle domain.SessionLifecycleID
	session   string
	mru       uint64
	tabIndex  int
	tabID     string
	tab       string
	pane      *pane
}

// SearchContent answers one scrollback search over the local live sessions,
// most recently used session first, newest lines first inside each pane.
func (d *Daemon) SearchContent(ctx context.Context, query string) (catalogue.ContentSearchResult, error) {
	result := catalogue.ContentSearchResult{SchemaVersion: catalogue.ContentSearchSchemaVersion, Hits: []catalogue.ContentSearchHit{}}
	terms, ok := catalogue.ContentSearchTerms(query)
	if !ok {
		return result, errInvalidContentQuery
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if d.contentSearchSlot != nil {
		select {
		case d.contentSearchSlot <- struct{}{}:
			defer func() { <-d.contentSearchSlot }()
		case <-ctx.Done():
			return result, ctx.Err()
		}
	}
	clock := d.clock
	if clock == nil {
		clock = systemClock{}
	}
	deadline := clock.Now().Add(contentSearchBudget)
	needles := make([][]rune, len(terms))
	for i, term := range terms {
		needles[i] = []rune(term)
	}
	var scratch []rune
	var budget catalogue.ContentSearchBudget
	full := false
	for _, target := range d.contentSearchTargets() {
		if full {
			break
		}
		if ctx.Err() != nil || !clock.Now().Before(deadline) || len(result.Hits) >= catalogue.ContentSearchMaxHits {
			// A search abandoned while it waited for the slot ends here,
			// before any scan.
			result.Partial = true
			break
		}
		snapshot, ok := captureContentSnapshot(target.pane)
		if !ok {
			continue
		}
		hits, partial := scanContentSnapshot(ctx, snapshot, needles, &scratch, func() bool {
			return clock.Now().Before(deadline)
		})
		result.Partial = result.Partial || partial
		for _, text := range hits {
			if len(result.Hits) >= catalogue.ContentSearchMaxHits {
				result.Partial = true
				break
			}
			hit := catalogue.ContentSearchHit{
				LifecycleID: target.lifecycle, Session: target.session,
				TabID: target.tabID, Tab: target.tab, Text: text,
			}
			if !budget.Fits(hit) {
				result.Partial, full = true, true
				break
			}
			result.Hits = append(result.Hits, hit)
		}
	}
	return result, nil
}

// contentSearchTargets lists every pane of the local live sessions, each
// with its tab identity, most recently used session first. Only references
// are gathered here; no history is touched.
func (d *Daemon) contentSearchTargets() []contentSearchTarget {
	var targets []contentSearchTarget
	for _, sess := range d.sessionsSnapshot() {
		// Tab names are written under sess.mu (renameTab), so they are
		// copied here, not under tb.mu.
		sess.mu.Lock()
		name, lifecycle, tabs := sess.name, sess.incarnation, append([]*tab(nil), sess.tabs...)
		tabNames := make([]string, len(tabs))
		for i, tb := range tabs {
			if tb != nil {
				tabNames[i] = tb.name
			}
		}
		sess.mu.Unlock()
		mru := sess.mruAt.Load()
		for i, tb := range tabs {
			if tb == nil {
				continue
			}
			tb.mu.Lock()
			panes := tb.panesSnapshot()
			if tb.floating.pane != nil {
				panes = append(panes, tb.floating.pane)
			}
			stableID, tabName := tb.stableID, tabNames[i]
			tb.mu.Unlock()
			if stableID == "" {
				continue
			}
			sort.Slice(panes, func(a, b int) bool { return panes[a].stableID < panes[b].stableID })
			for _, p := range panes {
				if p != nil {
					targets = append(targets, contentSearchTarget{lifecycle: lifecycle, session: name, mru: mru, tabIndex: i, tabID: stableID, tab: tabName, pane: p})
				}
			}
		}
	}
	sort.SliceStable(targets, func(a, b int) bool {
		if targets[a].mru != targets[b].mru {
			return targets[a].mru > targets[b].mru
		}
		if targets[a].session != targets[b].session {
			return targets[a].session < targets[b].session
		}
		return targets[a].tabIndex < targets[b].tabIndex
	})
	return targets
}

// captureContentSnapshot takes one pane's immutable text view under its lock.
// It does not seal the history tail, so repeated searches never fragment the
// pane's history; sealed pages are shared, not copied.
func captureContentSnapshot(p *pane) (copymode.TextSnapshot, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.screen == nil {
		return copymode.TextSnapshot{}, false
	}
	return copymode.NewTextSnapshot(p.history, p.screen), true
}

// scanContentSnapshot streams one snapshot off-lock and returns the matching
// lines, newest first, at most ContentSearchMaxHitsPerPane per pane. Equal
// adjacent lines (a prompt redrawn twice) are reported once. partial reports
// a scan cut short by the per-pane bound, the budget, or cancellation.
func scanContentSnapshot(ctx context.Context, snapshot copymode.TextSnapshot, needles [][]rune, scratch *[]rune, inBudget func() bool) (hits []string, partial bool) {
	// The stream runs oldest first, so a ring keeps the newest matches.
	ring := newestLines{limit: catalogue.ContentSearchMaxHitsPerPane}
	stopped := false
	_ = snapshot.RangeText(func(row int, runes []rune) bool {
		if row&255 == 0 && (ctx.Err() != nil || !inBudget()) {
			stopped = true
			return false
		}
		folded := foldRunes((*scratch)[:0], runes)
		*scratch = folded
		if containsAll(folded, needles) {
			ring.add(runes)
		} else {
			ring.breakRun()
		}
		return true
	})
	return ring.newestFirst(), stopped || ring.dropped
}

// newestLines keeps the cleaned text of the last limit matching lines,
// skipping a line equal to the matching line right before it in the
// scrollback. Its slots are byte buffers reused as the ring wraps, so a scan
// allocates per kept line only, never per matching row.
type newestLines struct {
	limit   int
	slots   [][]byte
	start   int // oldest slot once the ring is full
	newest  int // slot of the line added last, or -1 after a non-matching row
	dropped bool
	spare   []byte
}

func (n *newestLines) breakRun() { n.newest = -1 }

func (n *newestLines) add(runes []rune) {
	text := catalogue.AppendContentSearchLineText(n.spare[:0], runes)
	n.spare = text
	if len(text) == 0 {
		return
	}
	if len(n.slots) > 0 && n.newest >= 0 && bytes.Equal(text, n.slots[n.newest]) {
		return
	}
	if len(n.slots) < n.limit {
		n.slots = append(n.slots, append([]byte(nil), text...))
		n.newest = len(n.slots) - 1
		return
	}
	// Swap the evicted slot's buffer in as the next spare.
	n.slots[n.start], n.spare = text, n.slots[n.start]
	n.newest = n.start
	n.start = (n.start + 1) % n.limit
	n.dropped = true
}

func (n *newestLines) newestFirst() []string {
	out := make([]string, 0, len(n.slots))
	for i := len(n.slots) - 1; i >= 0; i-- {
		out = append(out, string(n.slots[(n.start+i)%len(n.slots)]))
	}
	return out
}

// foldRunes lowercases runes into dst.
func foldRunes(dst, runes []rune) []rune {
	for _, r := range runes {
		dst = append(dst, unicode.ToLower(r))
	}
	return dst
}

// containsAll reports whether every needle occurs in folded.
func containsAll(folded []rune, needles [][]rune) bool {
	for _, needle := range needles {
		if !containsRunes(folded, needle) {
			return false
		}
	}
	return true
}

func containsRunes(haystack, needle []rune) bool {
	n := len(needle)
	if n == 0 {
		return true
	}
outer:
	for i := 0; i+n <= len(haystack); i++ {
		if haystack[i] != needle[0] {
			continue
		}
		for k := 1; k < n; k++ {
			if haystack[i+k] != needle[k] {
				continue outer
			}
		}
		return true
	}
	return false
}

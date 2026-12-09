package daemon

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"bnema.dev/vev/internal/domain"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// contentSearchDaemon registers one live session per name, each with one tab
// whose pane printed the given lines.
func contentSearchDaemon(t *testing.T, sessions map[string][]string, mru map[string]uint64) (*Daemon, map[string]*session) {
	t.Helper()
	d := newTestDaemon(t, nil, newStubClock(t))
	byName := make(map[string]*session, len(sessions))
	for name, lines := range sessions {
		tb := newTabWithStableID("t_"+name, "p_"+name, nil, domain.Size{Cols: 40, Rows: 4})
		tb.name = "shell"
		sess := &session{sessionCore: sessionCore{id: domain.SessionID(name), name: name, incarnation: newTestLifecycle(t)}, tabs: []*tab{tb}}
		sess.mruAt.Store(mru[name])
		writeContentLines(tb.panes["pane-1"], lines)
		d.mu.Lock()
		d.sessions[sess.id] = sess
		d.mu.Unlock()
		byName[name] = sess
	}
	return d, byName
}

func writeContentLines(p *pane, lines []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, line := range lines {
		p.screen.Write([]byte(line + "\r\n"))
	}
}

func hitTexts(hits []catalogue.ContentSearchHit) []string {
	out := make([]string, 0, len(hits))
	for _, hit := range hits {
		out = append(out, hit.Session+": "+hit.Text)
	}
	return out
}

func TestSearchContent(t *testing.T) {
	sessions := map[string][]string{
		"api":  {"go test ./...", "FAIL server_test.go", "ok  bnema.dev/vev", "panic: nil map"},
		"work": {"make lint", "Error: unused import", "git push", "fail fast"},
	}
	mru := map[string]uint64{"api": 2, "work": 1}
	tests := []struct {
		name  string
		query string
		want  []string
	}{
		{name: "case insensitive, newest line first, most recent session first", query: "fail", want: []string{"api: FAIL server_test.go", "work: fail fast"}},
		{name: "every word must match", query: "test fail", want: []string{"api: FAIL server_test.go"}},
		{name: "no match", query: "kubernetes", want: []string{}},
		{name: "words match anywhere in the line", query: "go test", want: []string{"api: FAIL server_test.go", "api: go test ./..."}},
		{name: "scrolled-off history is searched", query: "./...", want: []string{"api: go test ./..."}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, byName := contentSearchDaemon(t, sessions, mru)
			result, err := d.SearchContent(context.Background(), tt.query)
			require.NoError(t, err)
			require.NoError(t, catalogue.ValidateContentSearchResult(result))
			require.Equal(t, tt.want, hitTexts(result.Hits))
			for _, hit := range result.Hits {
				sess := byName[hit.Session]
				require.Equal(t, sess.incarnation, hit.LifecycleID)
				require.Equal(t, "t_"+hit.Session, hit.TabID)
				require.Equal(t, "shell", hit.Tab)
			}
		})
	}
}

func TestSearchContentRejectsInvalidQueries(t *testing.T) {
	d, _ := contentSearchDaemon(t, map[string][]string{"api": {"x"}}, nil)
	for _, query := range []string{"", "   ", strings.Repeat("a ", catalogue.ContentSearchMaxTerms+1), "bad\x07query"} {
		_, err := d.SearchContent(context.Background(), query)
		require.ErrorIs(t, err, errInvalidContentQuery, "query %q", query)
	}
}

func TestSearchContentBoundsHitsPerPane(t *testing.T) {
	lines := make([]string, 0, 60)
	for i := range 60 {
		lines = append(lines, fmt.Sprintf("match %02d", i))
	}
	d, _ := contentSearchDaemon(t, map[string][]string{"api": lines}, nil)
	result, err := d.SearchContent(context.Background(), "match")
	require.NoError(t, err)
	require.Len(t, result.Hits, catalogue.ContentSearchMaxHitsPerPane)
	require.True(t, result.Partial)
	require.Equal(t, "match 59", result.Hits[0].Text, "the newest lines are kept")
}

func TestSearchContentSkipsRepeatedAdjacentLines(t *testing.T) {
	d, _ := contentSearchDaemon(t, map[string][]string{"api": {"$ make", "$ make", "$ make", "other", "$ make"}}, nil)
	result, err := d.SearchContent(context.Background(), "make")
	require.NoError(t, err)
	require.Equal(t, []string{"api: $ make", "api: $ make"}, hitTexts(result.Hits))
}

func TestSearchContentStopsOnCancel(t *testing.T) {
	d, _ := contentSearchDaemon(t, map[string][]string{"api": {"needle"}}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := d.SearchContent(ctx, "needle")
	require.ErrorIs(t, err, context.Canceled)
}

// TestSearchContentReadsTabNamesBesideRenames searches while a tab is renamed:
// -race sees the tab name read under the same lock that writes it.
func TestSearchContentReadsTabNamesBesideRenames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, byName := contentSearchDaemon(t, map[string][]string{"api": {"needle"}}, nil)
		sess := byName["api"]
		var wg sync.WaitGroup
		wg.Go(func() {
			for i := range 200 {
				assert.NoError(t, d.renameTab(sess, sess.tabs[0], fmt.Sprintf("t%d", i)))
			}
		})
		for range 20 {
			_, err := d.SearchContent(context.Background(), "needle")
			require.NoError(t, err)
		}
		wg.Wait()
	})
}

// TestSearchContentRunsBesideOutput scans while the pane keeps printing and
// compressing its history: the scan holds no pane lock, and -race sees no
// shared mutation between the scan's view and the live history.
func TestSearchContentRunsBesideOutput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lines := make([]string, 0, 200)
		for i := range 200 {
			lines = append(lines, fmt.Sprintf("needle %d", i))
		}
		d, byName := contentSearchDaemon(t, map[string][]string{"api": lines}, nil)
		p := byName["api"].tabs[0].panes["pane-1"]
		var wg sync.WaitGroup
		wg.Go(func() {
			for i := range 500 {
				writeContentLines(p, []string{fmt.Sprintf("output %d", i)})
				p.mu.Lock()
				_, _ = p.history.CompressIdle(4)
				p.mu.Unlock()
			}
		})
		for range 20 {
			result, err := d.SearchContent(context.Background(), "needle")
			require.NoError(t, err)
			require.NotEmpty(t, result.Hits)
		}
		wg.Wait()
	})
}

func TestSearchContentWaitsForTheSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := contentSearchDaemon(t, map[string][]string{"api": {"needle"}}, nil)
		d.contentSearchSlot <- struct{}{}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := d.SearchContent(ctx, "needle")
			done <- err
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("a second search must wait for the running one")
		default:
		}
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		<-d.contentSearchSlot
	})
}

// TestContentSearchCommandStopsWhenThePeerLeaves pins that a picker closing
// its stream cancels a search still waiting for the slot, and that no reply
// is sent to the departed peer.
func TestContentSearchCommandStopsWhenThePeerLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := contentSearchDaemon(t, map[string][]string{"api": {"needle"}}, nil)
		d.contentSearchSlot <- struct{}{}
		tr := portsmocks.NewMockServerConnection(t)
		hangUp := make(chan struct{})
		closed := make(chan struct{})
		var closeOnce sync.Once
		tr.EXPECT().ReceiveClient().RunAndReturn(func() (protocol.ClientMessage, error) {
			select {
			case <-hangUp:
			case <-closed:
			}
			return nil, io.EOF
		})
		tr.EXPECT().Close().RunAndReturn(func() error {
			closeOnce.Do(func() { close(closed) })
			return nil
		})
		done := make(chan error, 1)
		go func() {
			done <- d.handleCommand(tr, protocol.CommandRequest{Version: protocol.Version, RequestID: 1, Slug: catalogue.ContentSearchSlug, Args: []string{"needle"}, JSON: true})
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("the search waits for the slot")
		default:
		}
		close(hangUp)
		require.NoError(t, <-done)
		<-d.contentSearchSlot
	})
}

// TestSearchContentDoesNotSealHistory pins that searching never rotates the
// pane's mutable history tail into a sealed chunk: repeated searches between
// output bursts leave history laid out exactly as output alone would.
func TestSearchContentDoesNotSealHistory(t *testing.T) {
	lines := make([]string, 0, 40)
	for i := range 40 {
		lines = append(lines, fmt.Sprintf("needle %d", i))
	}
	d, byName := contentSearchDaemon(t, map[string][]string{"api": lines}, nil)
	p := byName["api"].tabs[0].panes["pane-1"]
	chunks := func() int {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.history.View().ChunkCount()
	}
	before := chunks()
	for i := range 10 {
		_, err := d.SearchContent(context.Background(), "needle")
		require.NoError(t, err)
		writeContentLines(p, []string{fmt.Sprintf("output %d", i)})
	}
	_, err := d.SearchContent(context.Background(), "needle")
	require.NoError(t, err)
	require.Equal(t, before, chunks(), "a search must not seal the history tail")
}

// TestScanContentAllocatesPerKeptLine pins that a scan over many matching
// rows allocates for the lines it keeps, not for every matching row.
func TestScanContentAllocatesPerKeptLine(t *testing.T) {
	lines := make([]string, 0, 400)
	for i := range 400 {
		lines = append(lines, fmt.Sprintf("needle %d", i))
	}
	_, byName := contentSearchDaemon(t, map[string][]string{"api": lines}, nil)
	snapshot, ok := captureContentSnapshot(byName["api"].tabs[0].panes["pane-1"])
	require.True(t, ok)
	needles := [][]rune{[]rune("needle")}
	var scratch []rune
	inBudget := func() bool { return true }
	allocs := testing.AllocsPerRun(10, func() {
		_, _ = scanContentSnapshot(context.Background(), snapshot, needles, &scratch, inBudget)
	})
	// One slot and one result string per kept line, plus the ring itself.
	require.LessOrEqual(t, allocs, float64(4*catalogue.ContentSearchMaxHitsPerPane))
}

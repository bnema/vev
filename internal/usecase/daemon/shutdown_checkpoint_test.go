package daemon

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/layout"
	snapcodec "bnema.dev/libnefer/mux/snapshot"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
)

// publications records the last checkpoint published for each session.
type publications struct {
	mu   sync.Mutex
	last map[string]snapcodec.Publication
}

func recordPublications(t *testing.T, d *Daemon) *publications {
	t.Helper()
	recorded := &publications{last: map[string]snapcodec.Publication{}}
	WithSnapshotRepository(newSnapshotRepositoryMock(t, func(m *portsmocks.MockSnapshotRepository) {
		m.EXPECT().Publish(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, p snapcodec.Publication) error {
			recorded.mu.Lock()
			defer recorded.mu.Unlock()
			recorded.last[p.Name] = p
			return nil
		}).Maybe()
	}))(d)
	startSnapshotEncodeWorker(t, d)
	return recorded
}

// forget drops what was published so far, so a later read sees only newer ones.
func (r *publications) forget() {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.last)
}

// saved decodes the last checkpoint of name: one list of panes per tab, each
// pane given as its directory and foreground program.
func (r *publications) saved(t *testing.T, name string) [][]string {
	t.Helper()
	r.mu.Lock()
	publication, ok := r.last[name]
	r.mu.Unlock()
	require.True(t, ok, "no checkpoint published for %q", name)
	manifest, err := snapcodec.UnmarshalManifest(publication.Manifest)
	require.NoError(t, err)
	tabs := make([][]string, 0, len(manifest.Tabs))
	for _, tb := range manifest.Tabs {
		require.Len(t, layout.LeafIDs(tb.Tree.Root), len(tb.Panes))
		panes := make([]string, 0, len(tb.Panes))
		for _, p := range tb.Panes {
			var argv []string
			if p.Process != nil {
				argv = p.Process.Argv
			}
			panes = append(panes, fmt.Sprintf("%s %v", p.Cwd, argv))
		}
		slices.Sort(panes)
		tabs = append(tabs, panes)
	}
	return tabs
}

// A client that leaves while the stop is closing its session changes the
// participants of that close. The session must still get its last checkpoint.
func TestShutdownCheckpointsSessionWhoseClientDetaches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pty, release := newBlockingPTY(t)
		defer release()
		d, sess, ac, _ := newManualSessionWithPTYs(t, pty)
		recorded := recordPublications(t, d)
		sess.snapEligible.Store(true)
		markSnapshotDirty(sess)
		var once sync.Once
		d.afterAttachmentEffectParticipantsSnapshotted = func(string, []*attachedClient) {
			once.Do(func() { require.True(t, d.detachIfCurrent(sess, ac)) })
		}

		require.False(t, d.shutdownAll(protocol.ReasonServerShutdown))
		synctest.Wait()

		require.Len(t, recorded.saved(t, "work"), 1)
	})
}

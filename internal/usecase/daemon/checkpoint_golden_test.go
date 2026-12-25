package daemon

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/layout"
	snapcodec "bnema.dev/libnefer/mux/snapshot"
	snapshotstore "bnema.dev/libnefer/mux/snapshot/store"
	vt "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	recoveryusecase "bnema.dev/vev/internal/usecase/recovery"
)

// These tests pin what a user's saved sessions look like today, through the
// capture, publication and restore of a whole session. They use only synthetic
// content. Panes are sorted by ID wherever they are compared: capture reads
// them from a map, so their order in a manifest changes from run to run.

const (
	goldenSessionName = "demo"
	goldenRecords     = "testdata/checkpoint-generations.golden"
)

var goldenIncarnation = domain.IncarnationID{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 1, 2, 3, 4, 5, 6, 7, 8}

// checkpointRig is a daemon that saves one session to a real repository. The
// repository and catalogue ports are generated mocks over it.
type checkpointRig struct {
	d         *Daemon
	sess      *session
	store     *snapshotstore.Repository
	storeDir  string
	catalogue *recoveryCatalogueState
	now       time.Time

	mu           sync.Mutex
	publications []snapcodec.Publication
	publishErrs  []error
	failPublish  error // returned by the next Publish, which then stores nothing
}

func newCheckpointRig(t *testing.T, tabs []*tab, inspector *portsmocks.MockProcessInspector) *checkpointRig {
	t.Helper()
	rig := &checkpointRig{storeDir: filepath.Join(t.TempDir(), "snapshots"), now: time.Unix(1_700_000_000, 0)}
	var err error
	rig.store, err = snapshotstore.New(rig.storeDir, nil)
	require.NoError(t, err)

	clock := portsmocks.NewMockClock(t)
	clock.EXPECT().Now().RunAndReturn(func() time.Time { return rig.now }).Maybe()
	clock.EXPECT().NewTimer(mock.Anything).Return(newStubTimer(t)).Maybe()

	record := domain.CatalogueRecord{Name: goldenSessionName, IncarnationID: goldenIncarnation, Cwd: "/demo", CreatedAt: 1_700_000_000}
	catalogue, state := newRecoveryCatalogueMock(t, []domain.CatalogueRecord{record})
	rig.catalogue = state
	repository := newSnapshotRepositoryMock(t, func(m *portsmocks.MockSnapshotRepository) {
		m.EXPECT().Publish(mock.Anything, mock.Anything).RunAndReturn(rig.publish).Maybe()
		m.EXPECT().SnapshotIncarnations(mock.Anything).RunAndReturn(rig.store.SnapshotIncarnations).Maybe()
		m.EXPECT().CollectIncarnationGarbage(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(rig.store.CollectIncarnationGarbage).Maybe()
	})

	rig.d = newTestDaemon(t, portsmocks.NewMockPTYFactory(t), clock)
	WithCatalogue(catalogue, []domain.CatalogueRecord{record})(rig.d)
	WithSnapshotRepository(repository)(rig.d)
	WithRecoveryCoordinator(recoveryusecase.NewCoordinator(catalogue, repository, nil))(rig.d)
	WithProcessInspector(inspector)(rig.d)

	rig.sess = &session{
		sessionCore: sessionCore{id: "sess-demo", name: goldenSessionName, createdAt: record.CreatedAt},
		ctx:         context.Background(), cancel: func() {}, tabs: tabs, cwd: "/demo",
	}
	rig.sess.incarnation = goldenIncarnation
	rig.sess.snapEligible.Store(true)
	startSnapshotEncodeWorker(t, rig.d)
	return rig
}

func (rig *checkpointRig) publish(ctx context.Context, publication snapcodec.Publication) error {
	rig.mu.Lock()
	defer rig.mu.Unlock()
	rig.publications = append(rig.publications, publication)
	err := rig.failPublish
	rig.failPublish = nil
	if err == nil {
		err = rig.store.Publish(ctx, publication)
	}
	rig.publishErrs = append(rig.publishErrs, err)
	return err
}

// checkpoint saves the session as the scheduler does and returns what was
// published, with the error of the repository.
func (rig *checkpointRig) checkpoint(t *testing.T) (snapcodec.Publication, error) {
	t.Helper()
	rig.now = rig.now.Add(snapshotInterval + time.Second)
	before := len(rig.publications)
	markSnapshotDirty(rig.sess)
	require.True(t, rig.d.scheduleSnapshot(rig.sess))
	requireSnapshotIdle(t, rig.sess)
	require.Len(t, rig.publications, before+1)
	return rig.publications[before], rig.publishErrs[before]
}

func (rig *checkpointRig) committed(t *testing.T) *domain.CheckpointRef {
	t.Helper()
	record, ok, err := rig.catalogue.Record(goldenSessionName)
	require.NoError(t, err)
	require.True(t, ok)
	return record.Committed
}

// storedGenerations lists the manifest files of the incarnation.
func (rig *checkpointRig) storedGenerations(t *testing.T) []string {
	t.Helper()
	var names []string
	root := os.DirFS(rig.storeDir)
	require.NoError(t, fs.WalkDir(root, ".", func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && strings.HasSuffix(path, ".manifest") {
			names = append(names, strings.TrimLeft(strings.TrimSuffix(entry.Name(), ".manifest"), "0"))
		}
		return err
	}))
	return names
}

type goldenPane struct {
	pane    *pane
	program []string
}

// goldenContent is a session of two tabs, the first split in two panes, with
// programs and directories. Its histories are small enough to seal and evict.
func goldenContent(t *testing.T) ([]*tab, []*pane, *portsmocks.MockProcessInspector) {
	t.Helper()
	inspector := portsmocks.NewMockProcessInspector(t)
	history := vt.HistoryConfig{MaxRows: 22, ChunkRows: 4}
	size := domain.Size{Cols: 20, Rows: 4}
	var panes []*pane
	newPane := func(n int, id layout.PaneID, program []string) *pane {
		shell, foreground := 100+n, 100+n
		if program != nil {
			foreground = 200 + n
			inspector.EXPECT().GroupArgv(foreground, shell).Return(program, nil).Maybe()
		}
		inspector.EXPECT().Cwd(shell).Return(fmt.Sprintf("/demo/dir-%d", n), nil).Maybe()
		pty := portsmocks.NewMockPTY(t)
		pty.EXPECT().Pid().Return(shell).Maybe()
		pty.EXPECT().ForegroundPgid().Return(foreground, nil).Maybe()
		p := newPaneWithStableIDAndTitle(id, fmt.Sprintf("p-demo-%d", n), pty, size, "shell", history)
		panes = append(panes, p)
		return p
	}
	left := newPane(1, "pane-1", []string{"less", "notes.txt"})
	right := newPane(2, "pane-2", nil)
	other := newPane(3, "pane-1", []string{"claude", "--resume", "demo-agent-session"})

	split := &layout.Node{Kind: layout.Split, Dir: layout.Horizontal, Children: []*layout.Node{
		{Kind: layout.Leaf, Leaf: "pane-1", Weight: 2},
		{Kind: layout.Leaf, Leaf: "pane-2", Weight: 1},
	}}
	tabs := []*tab{
		{stableID: "t-demo-1", tree: &layout.Tree{Root: split, Focus: "pane-2"}, panes: map[layout.PaneID]*pane{"pane-1": left, "pane-2": right}, nextPaneID: 3, size: domain.Size{Cols: 41, Rows: 4}},
		{stableID: "t-demo-2", tree: layout.NewTree("pane-1"), panes: map[layout.PaneID]*pane{"pane-1": other}, nextPaneID: 2, size: size},
	}
	return tabs, panes, inspector
}

// writeLines writes numbered lines with colors, attributes and wide cells; each
// fifth one is wider than the pane and wraps.
func writeLines(p *pane, label string, from, to int) {
	styles := []string{"31", "1;38;5;202", "4:3;38;2;10;20;30", "7;48;5;17", "0"}
	for i := from; i <= to; i++ {
		text := fmt.Sprintf("%s %02d 界面", label, i)
		if i%5 == 0 {
			text += " wraps past the edge of the pane"
		}
		p.screen.Write(fmt.Appendf(nil, "\x1b[%sm%s\x1b[0m\r\n", styles[i%len(styles)], text))
	}
}

func compressHistory(t *testing.T, p *pane) {
	t.Helper()
	// A page is compressed on the second visit that finds it unread.
	_, err := p.history.CompressIdle(100)
	require.NoError(t, err)
	compressed, err := p.history.CompressIdle(100)
	require.NoError(t, err)
	require.Positive(t, compressed)
}

// goldenSteps are the changes made before each of the three generations: chunks
// are sealed, then compressed, then trimmed and evicted.
func goldenSteps(t *testing.T, panes []*pane) []func() {
	t.Helper()
	left, right, other := panes[0], panes[1], panes[2]
	return []func(){
		func() {
			writeLines(left, "left", 1, 16)
			writeLines(right, "right", 1, 10)
			writeLines(other, "other", 1, 6)
		},
		func() {
			compressHistory(t, left)
			writeLines(left, "left", 17, 22)
			// The alternate screen is part of the transcript, not of history.
			right.screen.Write([]byte("primary\x1b[?1049h\x1b[32malternate 界\x1b[0m"))
		},
		func() {
			writeLines(left, "left", 23, 40)
			compressHistory(t, left)
			writeLines(other, "other", 7, 20)
		},
	}
}

func payloadID(t *testing.T, object snapcodec.Object, ref snapcodec.ObjectRef) string {
	t.Helper()
	require.Equal(t, sha256.Sum256(object.Data), [32]byte(object.Digest))
	require.Len(t, object.Data, int(ref.Size))
	kind, payload, err := snapcodec.UnmarshalObject(object.Data)
	require.NoError(t, err)
	require.Equal(t, ref.Kind, kind)
	return fmt.Sprintf("%x", sha256.Sum256(payload))[:16]
}

// describeGeneration renders all of a manifest, with objects named by their
// payload: compressed bytes depend on the Go version. "new" marks an object the
// publication supplies.
func describeGeneration(t *testing.T, publication snapcodec.Publication, known map[snapcodec.Digest]string) string {
	t.Helper()
	m, err := snapcodec.UnmarshalManifest(publication.Manifest)
	require.NoError(t, err)
	canonical, err := snapcodec.MarshalManifest(m)
	require.NoError(t, err)
	require.Equal(t, publication.Manifest, canonical)
	require.Equal(t, publication.IncarnationID, m.IncarnationID)
	require.Equal(t, publication.Name, m.Name)
	require.Equal(t, publication.Generation, m.Generation)
	require.Equal(t, publication.ParentCheckpoint, m.ParentCheckpoint)

	supplied := map[snapcodec.Digest]snapcodec.Object{}
	for _, object := range publication.Objects {
		supplied[object.Digest] = object
	}
	var referenced, inOrder []snapcodec.Digest
	name := func(ref snapcodec.ObjectRef) string {
		mark := "kept"
		if object, ok := supplied[ref.Digest]; ok {
			known[ref.Digest] = payloadID(t, object, ref)
			mark = "new "
		}
		require.Contains(t, known, ref.Digest)
		return fmt.Sprintf("%s kind=%d %s", mark, ref.Kind, known[ref.Digest])
	}
	for _, tb := range m.Tabs {
		for _, p := range tb.Panes {
			for _, ref := range append(append([]snapcodec.ObjectRef(nil), p.Sealed...), p.Tail, p.Transcript) {
				if _, ok := supplied[ref.Digest]; ok {
					referenced = append(referenced, ref.Digest)
				}
			}
		}
	}
	for _, object := range publication.Objects {
		inOrder = append(inOrder, object.Digest)
	}
	require.Equal(t, referenced, inOrder, "objects are supplied in the order of their references")

	var out strings.Builder
	parent := uint64(0)
	if m.ParentCheckpoint != nil {
		parent = m.ParentCheckpoint.Generation
	}
	fmt.Fprintf(&out, "generation=%d parent=%d name=%q incarnation=%s created=%d active=%d\n", m.Generation, parent, m.Name, m.IncarnationID, m.CreatedAt, m.Active)
	for _, tb := range m.Tabs {
		fmt.Fprintf(&out, "tab id=%q size=%dx%d next=%d focus=%q tree=%s\n", tb.StableID, tb.Cols, tb.Rows, tb.NextPaneID, tb.Focus, describeNode(tb.Tree.Root))
		slices.SortFunc(tb.Panes, func(a, b snapcodec.ManifestPane) int { return strings.Compare(string(a.ID), string(b.ID)) })
		for _, p := range tb.Panes {
			fmt.Fprintf(&out, " pane id=%q stable=%q cwd=%q", p.ID, p.StableID, p.Cwd)
			if p.Process != nil {
				fmt.Fprintf(&out, " argv=%q strategy=%q agent=%q", p.Process.Argv, p.Process.Strategy, p.Process.Opts.AgentSessionID)
			}
			out.WriteString("\n")
			for _, ref := range p.Sealed {
				fmt.Fprintf(&out, "  sealed     %s\n", name(ref))
			}
			fmt.Fprintf(&out, "  tail       %s\n  transcript %s\n", name(p.Tail), name(p.Transcript))
		}
	}
	return out.String()
}

func describeNode(n *layout.Node) string {
	if n == nil {
		return "none"
	}
	if n.Kind == layout.Leaf {
		return fmt.Sprintf("%s*%g", n.Leaf, n.Weight)
	}
	children := make([]string, len(n.Children))
	for i, child := range n.Children {
		children[i] = describeNode(child)
	}
	return fmt.Sprintf("kind%d/dir%d*%g(%s)", n.Kind, n.Dir, n.Weight, strings.Join(children, " "))
}

func requireGolden(t *testing.T, path, got string) {
	t.Helper()
	want, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, string(want), got)
}

func TestCheckpointGenerationsGolden(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tabs, panes, inspector := goldenContent(t)
		rig := newCheckpointRig(t, tabs, inspector)
		known := map[snapcodec.Digest]string{}
		var out strings.Builder
		var parent *domain.CheckpointRef
		for _, change := range goldenSteps(t, panes) {
			change()
			publication, err := rig.checkpoint(t)
			require.NoError(t, err)
			require.Equal(t, parent, publication.ParentCheckpoint)
			parent = &domain.CheckpointRef{Generation: publication.Generation, ManifestDigest: sha256.Sum256(publication.Manifest)}
			require.Equal(t, parent, rig.committed(t))
			current, err := rig.store.Current(t.Context(), goldenIncarnation)
			require.NoError(t, err)
			require.Equal(t, *parent, current)
			out.WriteString(describeGeneration(t, publication, known))
		}
		requireGolden(t, goldenRecords, out.String())

		// What was just written restores as the committed golden repository does.
		requireGolden(t, goldenRestored, restoreAndDescribe(t, rig.store, *parent))
	})
}

// newSinglePaneRig saves one pane: with a single pane per tab, a retry of an
// unchanged session encodes the same manifest.
func newSinglePaneRig(t *testing.T) (*checkpointRig, *pane) {
	t.Helper()
	tabs, panes, inspector := goldenContent(t)
	rig := newCheckpointRig(t, tabs[1:], inspector)
	writeLines(panes[2], "other", 1, 10)
	return rig, panes[2]
}

func suppliedPayloads(t *testing.T, publication snapcodec.Publication) []string {
	t.Helper()
	var out []string
	for _, object := range publication.Objects {
		_, payload, err := snapcodec.UnmarshalObject(object.Data)
		require.NoError(t, err)
		out = append(out, fmt.Sprintf("%x", sha256.Sum256(payload))[:16])
	}
	return out
}

func TestCheckpointAfterRefusedPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig, p := newSinglePaneRig(t)
		first, err := rig.checkpoint(t)
		require.NoError(t, err)
		committed := rig.committed(t)

		writeLines(p, "other", 11, 20)
		rig.failPublish = errors.New("disk refused")
		failed, err := rig.checkpoint(t)
		require.Error(t, err)

		// Nothing moved.
		require.Equal(t, committed, rig.committed(t))
		current, err := rig.store.Current(t.Context(), goldenIncarnation)
		require.NoError(t, err)
		require.Equal(t, *committed, current)
		require.Equal(t, []string{"1"}, rig.storedGenerations(t))
		require.True(t, rig.sess.snapDirty.Load())

		retried, err := rig.checkpoint(t)
		require.NoError(t, err)
		require.Equal(t, uint64(2), retried.Generation)
		require.Equal(t, failed.Manifest, retried.Manifest)
		require.Equal(t, suppliedPayloads(t, failed), suppliedPayloads(t, retried), "the retry supplies what the failure did not store")
		require.Greater(t, len(retried.Objects), 2)
		require.NotEqual(t, first.Manifest, retried.Manifest)
		require.Equal(t, []string{"1", "2"}, rig.storedGenerations(t))
		require.Equal(t, uint64(2), rig.committed(t).Generation)
	})
}

// The repository stores the generation, then the record cannot be written.
func TestCheckpointAfterRecordWriteFailure(t *testing.T) {
	for _, changed := range []bool{false, true} {
		name := "same content is accepted again"
		if changed {
			name = "other content conflicts until a collection"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rig, p := newSinglePaneRig(t)
				_, err := rig.checkpoint(t)
				require.NoError(t, err)
				committed := rig.committed(t)

				writeLines(p, "other", 11, 20)
				rig.catalogue.setReplaceErr(errors.New("record not written"))
				orphan, err := rig.checkpoint(t)
				require.NoError(t, err, "the repository accepted it")
				rig.catalogue.setReplaceErr(nil)

				orphanRef := domain.CheckpointRef{Generation: 2, ManifestDigest: sha256.Sum256(orphan.Manifest)}
				current, err := rig.store.Current(t.Context(), goldenIncarnation)
				require.NoError(t, err)
				require.Equal(t, orphanRef, current)
				require.Equal(t, committed, rig.committed(t))
				require.True(t, rig.sess.snapDirty.Load())

				if !changed {
					retried, err := rig.checkpoint(t)
					require.NoError(t, err)
					require.Equal(t, orphan.Manifest, retried.Manifest)
					require.Equal(t, &orphanRef, rig.committed(t))
					return
				}
				writeLines(p, "other", 21, 30)
				for range 2 {
					_, err = rig.checkpoint(t)
					require.ErrorContains(t, err, "immutable conflict")
					require.Equal(t, committed, rig.committed(t))
					require.Equal(t, []string{"1", "2"}, rig.storedGenerations(t))
				}

				_, err = rig.d.recovery.CollectGarbage(t.Context())
				require.NoError(t, err)
				current, err = rig.store.Current(t.Context(), goldenIncarnation)
				require.NoError(t, err)
				require.Equal(t, *committed, current)
				require.Equal(t, []string{"1"}, rig.storedGenerations(t))

				next, err := rig.checkpoint(t)
				require.NoError(t, err)
				require.Equal(t, uint64(2), next.Generation)
				require.Equal(t, uint64(2), rig.committed(t).Generation)
			})
		})
	}
}

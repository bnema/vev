package daemon

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	snapcodec "bnema.dev/libnefer/mux/snapshot"
	vt "bnema.dev/libnefer/vt"
	renderer "bnema.dev/libnefer/vt/ansi"
	"bnema.dev/vev/internal/domain"
)

// An empty tail is saved as the canonical empty blob, another one as it is.
func TestIncrementalPublicationTailPayload(t *testing.T) {
	for _, tt := range []struct {
		name string
		fill bool
	}{
		{name: "empty tail"},
		{name: "non-empty tail", fill: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			history := vt.NewHistory(vt.HistoryConfig{MaxRows: 2, ChunkRows: 2})
			if tt.fill {
				appendHistoryRow(t, history, []renderer.Cell{{Rune: 'x'}})
			}
			view := history.SnapshotView()
			want, err := vt.MarshalEmptyHistoryTail()
			require.NoError(t, err)
			if tt.fill {
				want, err = vt.MarshalHistory(view.Tail())
				require.NoError(t, err)
			}
			sess := newSnapshotTestSession(t, "work", false, "/work")

			publication, err := New(nil, nil, nil).incrementalPublication(singlePaneCapture(sess, view))

			require.NoError(t, err)
			restored, err := sessionFromGeneration(snapshotGeneration(publication))
			require.NoError(t, err)
			require.Equal(t, want, restored.Tabs[0].Panes[0].History.Tail)
		})
	}
}

func singlePaneCapture(sess *session, history vt.HistorySnapshotView) *snapshotCapture {
	terminal := snapcodec.PaneCapture{History: history, Screen: vt.NewScreen(1, 1).RecoveryTranscriptSnapshot()}
	return &snapshotCapture{session: sess, name: "work", incarnation: domain.IncarnationID{1}, generation: 1, tabs: []snapshotCaptureTab{{stableID: "t", cols: 1, rows: 1, panes: []snapshotCapturePane{{id: "p", stableID: "p", terminal: terminal}}}}}
}

func TestIncrementalPublicationEncodesAfterPaneUnlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := New(nil, nil, nil)
		sess := newSnapshotTestSession(t, "work", false, "/work")
		capture, ok := d.captureSnapshotState(sess, 1)
		if !ok {
			t.Fatal("capture rejected named session")
		}

		pane := sess.tabs[0].panes["pane-1"]
		pane.mu.Lock()
		done := make(chan error, 1)
		go func() {
			_, err := d.incrementalPublication(capture)
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("encode capture: %v", err)
			}
		case <-time.After(testWaitTimeout):
			pane.mu.Unlock()
			t.Fatal("recovery transcript encoding waited for pane lock")
		}
		pane.mu.Unlock()
	})
}

func TestSnapshotCaptureOwnsRecoveryTranscriptAcrossLiveMutations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := New(nil, nil, nil)
		sess := newSnapshotTestSession(t, "work", false, "/work")
		capture, ok := d.captureSnapshotState(sess, 1)
		require.True(t, ok)

		pane := sess.tabs[0].panes["pane-1"]
		pane.mu.Lock()
		pane.screen.Write([]byte("\x1b[1;1Hchanged"))
		pane.mu.Unlock()

		publication, err := d.incrementalPublication(capture)
		require.NoError(t, err)
		restored, err := sessionFromGeneration(snapshotGeneration(publication))
		require.NoError(t, err)
		view, err := vt.UnmarshalHistory(restored.Tabs[0].Panes[0].History.Transcript)
		require.NoError(t, err)
		require.Equal(t, "hello", strings.TrimRight(cellsString(view.Row(0)), " "))
	})
}

func TestIncrementalPublicationReusesSealedChunkObject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		history := vt.NewHistory(vt.HistoryConfig{MaxRows: 2, ChunkRows: 1})
		appendHistoryRow(t, history, []renderer.Cell{renderer.BlankCell()})
		view := history.SnapshotView()
		d := New(nil, nil, nil)
		sess := newSnapshotTestSession(t, "work", false, "/work")
		capture := singlePaneCapture(sess, view)
		first, err := d.incrementalPublication(capture)
		if err != nil {
			t.Fatal(err)
		}
		firstRef := domain.CheckpointRef{Generation: first.Generation, ManifestDigest: snapcodec.ManifestDigest(first.Manifest)}
		capture.checkpoint = firstRef
		capture.build.Commit(capture.manifest)
		capture.generation = 2
		capture.parentCheckpoint = &firstRef
		second, err := d.incrementalPublication(capture)
		if err != nil {
			t.Fatal(err)
		}
		if len(first.Objects) == 0 || len(second.Objects) == 0 {
			t.Fatal("publication omitted required objects")
		}
		require.Len(t, second.Objects, 2, "a generation must supply its tail and transcript once without resupplying persisted sealed chunks")
		kinds := make(map[snapcodec.ObjectKind]int)
		for _, object := range second.Objects {
			kind, err := snapcodec.PreflightObject(object.Data)
			require.NoError(t, err)
			kinds[kind]++
		}
		require.Equal(t, map[snapcodec.ObjectKind]int{snapcodec.HistoryTail: 1, snapcodec.RecoveryTranscript: 1}, kinds)
		require.Equal(t, &firstRef, second.ParentCheckpoint)
		manifest, err := snapcodec.UnmarshalManifest(second.Manifest)
		require.NoError(t, err)
		require.Equal(t, &firstRef, manifest.ParentCheckpoint)
	})
}

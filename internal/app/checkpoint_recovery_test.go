package app

import (
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	snapcodec "bnema.dev/libnefer/mux/snapshot"
	snapshotstore "bnema.dev/libnefer/mux/snapshot/store"
	vt "bnema.dev/libnefer/vt"
	renderer "bnema.dev/libnefer/vt/ansi"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	recoveryusecase "bnema.dev/vev/internal/usecase/recovery"
)

// The repository's on-disk layout, to damage a published generation.
func checkpointHeadPath(dir string, publication snapcodec.Publication) string {
	return filepath.Join(dir, "sessions", publication.IncarnationID.String(), "HEAD")
}

func checkpointObjectPath(dir string, publication snapcodec.Publication) string {
	digest := hex.EncodeToString(publication.Objects[0].Digest[:])
	return filepath.Join(dir, "sessions", publication.IncarnationID.String(), "objects", digest[:2], digest)
}

// real I/O: publishes and reads checkpoint files.
func TestForwardOrphanRetryValidatesCheckpointBeforeCatalogueAdvance(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*testing.T, string, snapcodec.Publication)
	}{
		{
			name: "missing object",
			mutate: func(t *testing.T, dir string, publication snapcodec.Publication) {
				t.Helper()
				require.NoError(t, os.Remove(checkpointObjectPath(dir, publication)))
			},
		},
		{
			name: "corrupt object",
			mutate: func(t *testing.T, dir string, publication snapcodec.Publication) {
				t.Helper()
				require.NoError(t, os.WriteFile(checkpointObjectPath(dir, publication), []byte("corrupt"), 0o600))
			},
		},
		{
			name: "corrupt manifest digest",
			mutate: func(t *testing.T, dir string, publication snapcodec.Publication) {
				t.Helper()
				head, err := os.ReadFile(checkpointHeadPath(dir, publication))
				require.NoError(t, err)
				head[len(head)-1]++
				require.NoError(t, os.WriteFile(checkpointHeadPath(dir, publication), head, 0o600))
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			id := domain.IncarnationID{1}
			publication := incarnationPublication(t, id, "work", 1, nil)
			commitError := errors.New("catalogue commit failed")
			record := domain.CatalogueRecord{Name: publication.Name, IncarnationID: id}
			catalogue := portsmocks.NewMockCatalogue(t)
			catalogue.EXPECT().Record(publication.Name).RunAndReturn(func(string) (domain.CatalogueRecord, bool, error) { return record, true, nil })
			replaceCalls := 0
			catalogue.EXPECT().Replace(publication.Name, mock.Anything).RunAndReturn(func(name string, next domain.CatalogueRecord) error {
				require.Equal(t, record.Name, name)
				require.Equal(t, record.Name, next.Name)
				replaceCalls++
				if replaceCalls == 1 {
					return commitError
				}
				record = next
				return nil
			})
			dir := filepath.Join(t.TempDir(), "snapshots")
			repository, err := snapshotstore.New(dir, slog.Default())
			require.NoError(t, err)
			coordinator := recoveryusecase.NewCoordinator(catalogue, repository, nil)

			_, err = coordinator.PublishCheckpoint(t.Context(), publication.Name, publication)
			require.ErrorIs(t, err, commitError)
			tt.mutate(t, dir, publication)
			_, err = coordinator.PublishCheckpoint(t.Context(), publication.Name, publication)
			require.Error(t, err)
			require.Nil(t, record.Committed, "an invalid forward orphan must not become authoritative")
			require.Equal(t, 1, replaceCalls, "retry must not advance the catalogue")
		})
	}
}

func incarnationPublication(t *testing.T, id domain.IncarnationID, name string, generation uint64, parent *domain.CheckpointRef) snapcodec.Publication {
	t.Helper()
	tail, err := snapcodec.MarshalObject(snapcodec.HistoryTail, canonicalHistoryBlob(t, "tail"))
	if err != nil {
		t.Fatal(err)
	}
	transcript, err := snapcodec.MarshalObject(snapcodec.RecoveryTranscript, canonicalHistoryBlob(t, "transcript"))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := snapcodec.MarshalManifest(snapcodec.Manifest{
		Generation: generation, IncarnationID: id, ParentCheckpoint: parent, Name: name,
		Tabs: []snapcodec.ManifestTab{{Cols: 1, Rows: 1, Panes: []snapcodec.ManifestPane{{ID: "p", Tail: snapcodec.ObjectRef{Kind: snapcodec.HistoryTail, Digest: tail.Digest, Size: uint32(len(tail.Data))}, Transcript: snapcodec.ObjectRef{Kind: snapcodec.RecoveryTranscript, Digest: transcript.Digest, Size: uint32(len(transcript.Data))}}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return snapcodec.Publication{IncarnationID: id, Name: name, Generation: generation, ParentCheckpoint: parent, Manifest: manifest, Objects: []snapcodec.Object{tail, transcript}}
}

func canonicalHistoryBlob(t testing.TB, text string) []byte {
	t.Helper()
	history := vt.NewHistory(vt.HistoryConfig{MaxRows: 1, ChunkRows: 1})
	if text != "" {
		row := make([]renderer.Cell, 0, len(text))
		for _, r := range text {
			row = append(row, renderer.Cell{Rune: r})
		}
		if err := history.Append(row, vt.LineBound{End: len(row)}); err != nil {
			t.Fatal(err)
		}
	}
	blob, err := vt.MarshalHistory(history.SealAndView())
	if err != nil {
		t.Fatal(err)
	}
	return blob
}

package daemon

import (
	"testing"

	"github.com/stretchr/testify/require"

	snapcodec "bnema.dev/libnefer/mux/snapshot"
	vt "bnema.dev/libnefer/vt"
)

// What one session recorded is not omitted from the publication of another,
// even for the same history.
func TestSnapshotEncodingIsScopedToSession(t *testing.T) {
	d := New(nil, nil, nil)
	a := newSnapshotTestSession(t, "a", false, "/a")
	b := newSnapshotTestSession(t, "b", false, "/b")
	history := vt.NewHistory(vt.HistoryConfig{MaxRows: 2, ChunkRows: 1})
	appendHistoryRow(t, history, testRow("shared"))
	view := history.SnapshotView()
	publish := func(sess *session) []snapcodec.ObjectKind {
		capture := singlePaneCapture(sess, view)
		publication, err := d.incrementalPublication(capture)
		require.NoError(t, err)
		capture.build.Commit(capture.manifest)
		var kinds []snapcodec.ObjectKind
		for _, object := range publication.Objects {
			kind, err := snapcodec.PreflightObject(object.Data)
			require.NoError(t, err)
			kinds = append(kinds, kind)
		}
		return kinds
	}
	whole := []snapcodec.ObjectKind{snapcodec.HistoryChunk, snapcodec.HistoryTail, snapcodec.RecoveryTranscript}

	require.Equal(t, whole, publish(a))
	require.Equal(t, whole, publish(b))
	require.Equal(t, whole[1:], publish(a))
}

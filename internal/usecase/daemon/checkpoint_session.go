package daemon

import (
	"bnema.dev/libnefer/mux/layout"
	snapcodec "bnema.dev/vev/internal/snapshotcodec"
)

// checkpointSession is a named session as a checkpoint describes it, decoded
// and ready to be restored. It only exists in memory.
type checkpointSession struct {
	Name      string
	CreatedAt uint64
	Active    uint16
	Tabs      []checkpointTab
}

// checkpointTab is one tab's layout, dimensions, and panes.
type checkpointTab struct {
	StableID   string
	Cols       uint16
	Rows       uint16
	NextPaneID uint64
	Focus      layout.PaneID
	Tree       *layout.Tree
	Panes      []checkpointPane
}

// checkpointPane is a pane's terminal state as opaque, canonical VT blobs.
type checkpointPane struct {
	ID           layout.PaneID
	StableID     string
	Cwd          string
	SealedChunks [][]byte // oldest-first, each a self-contained canonical history blob
	Tail         []byte   // mandatory nonempty canonical history blob
	Transcript   []byte   // mandatory nonempty canonical history blob
	Process      *snapcodec.Process
}

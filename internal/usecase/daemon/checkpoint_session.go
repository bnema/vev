package daemon

import (
	"bnema.dev/libnefer/mux/layout"
	snapcodec "bnema.dev/libnefer/mux/snapshot"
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

// checkpointPane is one pane, with its terminal state as opaque VT blobs.
type checkpointPane struct {
	ID       layout.PaneID
	StableID string
	Cwd      string
	History  snapcodec.PaneHistory
	Process  *snapcodec.Process
}

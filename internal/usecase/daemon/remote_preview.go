package daemon

import (
	"errors"

	renderer "bnema.dev/vev-vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
)

var errRemotePreviewNoSuchTarget = errors.New("daemon: remote preview target does not exist")

// remotePreviewSession resolves the exact live session lifecycle a preview
// names, or nil once that lifecycle is gone.
func (d *Daemon) remotePreviewSession(name string, lifecycle domain.SessionLifecycleID) *session {
	d.mu.Lock()
	defer d.mu.Unlock()
	sess := d.findByNameLocked(name)
	if sess == nil || sess.incarnation != lifecycle {
		return nil
	}
	return sess
}

// captureRemotePreview crops the focused pane of the exact target tab. It
// never touches VT damage or attachment render state.
func (d *Daemon) captureRemotePreview(request protocol.RemotePreviewRequest) (protocol.RemotePreview, error) {
	target := request.Target
	sess := d.remotePreviewSession(target.SessionName, target.LifecycleID)
	if sess == nil {
		return protocol.RemotePreview{}, errRemotePreviewNoSuchTarget
	}
	index, ok := remoteTargetTabIndexLocked(sess, protocol.SessionAttachTargetFromRemote(target))
	if !ok {
		return protocol.RemotePreview{}, errRemotePreviewNoSuchTarget
	}

	sess.mu.Lock()
	if index < 0 || index >= len(sess.tabs) {
		sess.mu.Unlock()
		return protocol.RemotePreview{}, errRemotePreviewNoSuchTarget
	}
	tab := sess.tabs[index]
	if tab == nil || domain.TabStableID(tab.stableID) != target.LiveTabID {
		sess.mu.Unlock()
		return protocol.RemotePreview{}, errRemotePreviewNoSuchTarget
	}
	sess.mu.Unlock()
	tab.mu.Lock()
	pane := tab.focusedPane()
	if pane == nil {
		tab.mu.Unlock()
		return protocol.RemotePreview{}, errRemotePreviewNoSuchTarget
	}
	pane.mu.Lock()
	if pane.screen == nil {
		pane.mu.Unlock()
		tab.mu.Unlock()
		return protocol.RemotePreview{}, errRemotePreviewNoSuchTarget
	}
	source := pane.screen.Snapshot()
	width := min(int(request.Width), source.Columns())
	height := min(int(request.Height), source.Rows())
	if width <= 0 || height <= 0 {
		pane.mu.Unlock()
		tab.mu.Unlock()
		return protocol.RemotePreview{}, errRemotePreviewNoSuchTarget
	}
	// The screen ends at its last row with content. When it holds fewer rows
	// than the preview, the newest scrollback fills the space above: a pane
	// restored after a daemon restart, or cleared, starts on a near-empty
	// screen while its history still holds the earlier output. The alternate
	// screen never borrows the main screen's history.
	screenRows := remotePreviewLastContentRow(source, width, 0, source.Rows()) + 1
	var history renderer.HistoryView
	if screenRows < height && pane.history != nil && !pane.screen.AltScreenActive() {
		history = pane.history.View()
	}
	revision := pane.syncGen
	pane.mu.Unlock()
	tab.mu.Unlock()
	if revision == 0 {
		revision = 1
	}

	historyRows := min(history.Len(), height-min(screenRows, height))
	screenStart := max(0, screenRows-height)
	if screenRows == 0 && historyRows == 0 {
		// A blank pane with no history shows its blank bottom rows.
		screenStart, screenRows = source.Rows()-height, source.Rows()
	}
	height = historyRows + screenRows - screenStart
	cells := make([]renderer.Cell, 0, width*height)
	for i := history.Len() - historyRows; i < history.Len(); i++ {
		cells = appendRemotePreviewRow(cells, history.Row(i), width)
	}
	for y := screenStart; y < screenRows; y++ {
		cells = appendRemotePreviewRow(cells, source.Row(y), width)
	}
	protocol.CapRemotePreviewStyles(cells)
	preview := protocol.RemotePreview{
		Version:     protocol.RemotePreviewSchemaVersion,
		Status:      protocol.RemotePreviewOK,
		LifecycleID: target.LifecycleID,
		TabID:       target.LiveTabID,
		Revision:    revision,
		Width:       uint16(width),
		Height:      uint16(height),
		Cells:       cells,
	}
	if err := protocol.ValidateRemotePreview(preview); err != nil {
		// A crop must not split a wide cell. Return a safe unavailable response
		// instead of exposing a malformed cell stream.
		return protocol.RemotePreview{}, err
	}
	return preview, nil
}

// appendRemotePreviewRow appends row cropped or padded to width. History rows
// keep the width they were written at, which may differ from the screen's.
func appendRemotePreviewRow(cells []renderer.Cell, row []renderer.Cell, width int) []renderer.Cell {
	for x := range width {
		if x >= len(row) {
			cells = append(cells, renderer.BlankCell())
			continue
		}
		cell, _ := cropRemotePreviewCell(row[x], x, width)
		cells = append(cells, cell)
	}
	return cells
}

// remotePreviewLastContentRow finds the final row with a visible glyph inside
// the bounded viewport crop. Remote terminal frames retain their full PTY
// height even when the only output is near the top; compacting the blank tail lets the
// picker bottom-anchor short output instead of clipping it away.
func remotePreviewLastContentRow(frame renderer.CellSource, width, start, end int) int {
	for y := end - 1; y >= start; y-- {
		for x := range width {
			cell, splitWideRune := cropRemotePreviewCell(frame.Cell(x, y), x, width)
			if !splitWideRune && remotePreviewCellVisible(cell) {
				return y
			}
		}
	}
	return -1
}

// cropRemotePreviewCell converts a left wide-rune half at the right crop edge
// to the styled blank that the picker can safely render. The flag distinguishes
// that replacement from an actual styled blank in the source frame.
func cropRemotePreviewCell(cell renderer.Cell, x, width int) (renderer.Cell, bool) {
	if x == width-1 && !cell.Continuation && renderer.RuneWidth(cell.Rune) == 2 {
		return renderer.Cell{Rune: ' ', Style: cell.Style}, true
	}
	return cell, false
}

func remotePreviewCellVisible(cell renderer.Cell) bool {
	return !cell.Continuation &&
		(cell.Rune != 0 && cell.Rune != ' ' || !cell.Style.Equal(renderer.DefaultStyle()))
}

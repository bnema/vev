// Package daemon holds vev's server-side session multiplexer use case.
package daemon

import (
	"strconv"
	"time"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/libnefer/vt/copymode"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/usecase/keys"
	"bnema.dev/vev/internal/usecase/mouse"
	themeui "bnema.dev/vev/internal/usecase/theme"
	"bnema.dev/vev/internal/usecase/ui"
	"bnema.dev/vev/internal/usecase/visualsearch"
)

var copySearchModal = ui.Modal{WidthPct: 100, MinWidth: 32, FixedHeight: 11, Title: " Search ", Anchor: domain.AnchorBottom, Margins: ui.Margins{Bottom: 1}}

const copyDoubleClickInterval = 500 * time.Millisecond

func sameCopyPos(a, b copymode.Pos) bool { return a.Row == b.Row && a.Col == b.Col }

// isCopyDoubleClickLocked requires rt.copyMu, not d.mu.
func (d *Daemon) isCopyDoubleClickLocked(rt *overlayRuntime, pane *pane, pos copymode.Pos, now time.Time) bool {
	candidate := rt.copyClick
	return candidate.valid && !candidate.dragged && candidate.pane == pane &&
		sameCopyPos(candidate.pos, pos) && !now.Before(candidate.at) &&
		now.Sub(candidate.at) <= copyDoubleClickInterval
}

func copyTargetPane(rt *overlayRuntime) *pane {
	if rt == nil {
		return nil
	}
	rt.copyMu.Lock()
	defer rt.copyMu.Unlock()
	if rt.copyMode == nil {
		return nil
	}
	return rt.copyPane
}

func (d *Daemon) copyWheel(sess *session, ac *attachedClient, delta int) {
	rt := ac.overlays
	rt.copyMu.Lock()
	changed, exit := rt.moveCopyWheelLocked(delta)
	rt.copyMu.Unlock()
	if !changed && !exit {
		return
	}
	// Moving within the immutable copy document does not invalidate live pane
	// captures. The compositor still redraws the overlay; leaving it resets live
	// state so attachment-local snapshots cannot survive the return to the PTY.
	d.invalidateRender(sess, ac, exit, "copymode.go")
}

func (rt *overlayRuntime) moveCopyWheelLocked(delta int) (changed, exit bool) {
	if rt.copyMode == nil || rt.copyPane == nil || rt.copyDocument == nil {
		return false, false
	}
	changed = rt.copyMode.ScrollRows(delta)
	exit = delta > 0 && rt.copyMode.AtBottom()
	if exit {
		rt.clearCopyModeLocked()
	}
	return changed, exit
}

func (d *Daemon) enterCopyMode(sess *session, ac *attachedClient) {
	tb := sess.tabForAttachment(ac)
	if tb == nil {
		return
	}
	tb.mu.Lock()
	p := tb.terminalTargetLocked()
	tb.mu.Unlock()
	if p == nil {
		return
	}
	p.mu.Lock()
	snapshot := copymode.NewSnapshotFromScreen(p.history, p.screen)
	p.mu.Unlock()
	cfg := d.currentCopyConfig()
	document := copymode.NewDocument(snapshot, cfg.WordSeparators)
	if !d.publishCopyMode(sess, ac, tb, p, document, nil, nil) {
		return
	}
	d.invalidateRender(sess, ac, true, "copymode.go")
}

// publishCopyMode serializes overlay publication after pane membership is
// revalidated. Document is the sole immutable copy payload.
func (d *Daemon) publishCopyMode(sess *session, ac *attachedClient, tb *tab, p *pane, document *copymode.Document, prepare func(*copymode.Mode), activate func(*overlayRuntime, *copymode.Mode)) bool {
	if sess == nil || ac == nil || tb == nil || p == nil || document == nil {
		return false
	}
	mode := copymode.NewMode(document)
	if prepare != nil {
		prepare(mode)
	}
	rt := ac.overlays
	rt.copyMu.Lock()
	d.stopCopyPendingTimerLocked(ac)
	rt.copyPending = nil
	rt.copyMode = nil
	rt.copyCandidate = mode
	rt.copyDocument = document
	rt.copyPane = p
	rt.copySearch = nil
	rt.copySearchPending = nil
	if activate != nil {
		rt.clearCopyPointerForTransferLocked()
	} else {
		rt.invalidateCopyPointerLocked(true)
	}
	pointerEpoch := rt.copyPointerEpoch
	rt.copyMu.Unlock()
	if d.beforeCopyModeRevalidate != nil {
		d.beforeCopyModeRevalidate()
	}
	valid := sess.tabForAttachment(ac) == tb
	if valid {
		tb.mu.Lock()
		valid = tb.panes[p.id] == p || (tb.floating.state == floatingVisible && tb.floating.pane == p)
		tb.mu.Unlock()
	}
	rt.copyMu.Lock()
	defer rt.copyMu.Unlock()
	if rt.copyCandidate != mode || rt.copyPane != p || rt.copyDocument != document {
		return false
	}
	if pointerEpoch != rt.copyPointerEpoch {
		rt.discardCopyCandidateLocked(mode)
		return false
	}
	if !valid {
		rt.clearCopyModeLocked()
		return false
	}
	rt.copyCandidate = nil
	rt.copyMode = mode
	if activate != nil {
		activate(rt, mode)
	}
	return true
}

// copyMouse receives an already mapped client-frame position. It revalidates
// the immutable snapshot under copyMu before changing selection state, so a
// concurrent scroll or pointer lifecycle transition cannot apply stale rows.
func (d *Daemon) copyMouse(sess *session, ac *attachedClient, ev mouse.Event, mapped mappedCopyMouse, snapshot copyMouseInputSnapshot, geometry copyMouseGeometry) {
	rt := ac.overlays
	if ev.Button != mouse.Left {
		return
	}
	rt.copyMu.Lock()
	if rt.copyMode != snapshot.mode || rt.copyPane != snapshot.pane || rt.copyDocument != snapshot.document ||
		rt.copyPointerEpoch != snapshot.epoch || rt.copyMode == nil || rt.copyDocument != rt.copyMode.Document() ||
		rt.copyMode.ViewportTop != snapshot.viewportTop {
		rt.copyMu.Unlock()
		return
	}
	changed := false
	switch ev.Type {
	case mouse.Press:
		changed = rt.copyMode.SetPosition(mapped.pos)
		pointer := rt.copyPointer
		if !pointer.valid || pointer.pane != mapped.pane || pointer.document != rt.copyDocument {
			rt.beginCopyPointerLocked(copyPointerState{pane: mapped.pane, document: rt.copyDocument, geometry: geometry, press: mapped.pos})
			pointer = rt.copyPointer
		}
		now := d.clock.Now()
		if d.isCopyDoubleClickLocked(rt, mapped.pane, mapped.pos, now) {
			pointer.wordDrag = rt.copyMode.SelectWordAt(mapped.pos)
			changed = pointer.wordDrag || changed
			rt.copyClick = copyClickCandidate{}
		} else {
			rt.copyClick = copyClickCandidate{valid: true, pane: mapped.pane, pos: mapped.pos, at: now}
		}
		rt.copyPointer = pointer
	case mouse.Motion:
		pointer := rt.copyPointer
		if pointer.valid && pointer.epoch == snapshot.epoch && pointer.pane == mapped.pane && pointer.document == rt.copyDocument {
			if !pointer.dragging {
				if !pointer.wordDrag {
					rt.copyMode.StartCharacterSelection(pointer.press)
				}
				pointer.dragging = true
			}
			if rt.copyClick.valid && rt.copyClick.pane == pointer.pane {
				rt.copyClick.dragged = true
			}
			if pointer.wordDrag {
				changed = rt.copyMode.ExtendWordSelection(mapped.pos) || changed
			} else {
				changed = rt.copyMode.ExtendCharacterSelection(mapped.pos) || changed
			}
			rt.copyPointer = pointer
		}
	case mouse.Release:
		pointer := rt.copyPointer
		if pointer.valid && pointer.epoch == snapshot.epoch && pointer.pane == mapped.pane && pointer.document == rt.copyDocument && pointer.dragging {
			if pointer.wordDrag {
				changed = rt.copyMode.ExtendWordSelection(mapped.pos) || changed
			} else {
				changed = rt.copyMode.ExtendCharacterSelection(mapped.pos) || changed
			}
		}
		rt.invalidateCopyPointerLocked(false)
	}
	rt.copyMu.Unlock()
	if changed {
		d.invalidateRender(sess, ac, true, "copymode.go")
	}
}

func (d *Daemon) handleCopyInput(ac *attachedClient, data []byte) {
	rt := ac.overlays
	sess := ac.currentSession()
	if sess == nil {
		return
	}
	rt.copyMu.Lock()
	if rt.copyMode == nil || rt.copyPane == nil || rt.copyDocument == nil {
		rt.copyPending = nil
		d.stopCopyPendingTimerLocked(ac)
		rt.copyMu.Unlock()
		return
	}
	if len(rt.copyPending) > 0 {
		d.stopCopyPendingTimerLocked(ac)
		data = append(append([]byte(nil), rt.copyPending...), data...)
		rt.copyPending = nil
	}
	if rt.copySearch != nil {
		changed, close, accepted := d.routeCopySearchInputLocked(rt, data)
		rt.copyMu.Unlock()
		if changed || close || accepted {
			d.invalidateRender(sess, ac, true, "copymode.go")
		}
		return
	}
	changed, copyOut, exit := false, false, false
	for i := 0; i < len(data); i++ {
		switch data[i] {
		case 'h':
			rt.copyMode.Left()
			changed = true
		case 'j':
			rt.copyMode.Down()
			changed = true
		case 'k':
			rt.copyMode.Up()
			changed = true
		case 'l':
			rt.copyMode.Right()
			changed = true
		case 'w':
			rt.copyMode.WordNext()
			changed = true
		case 'b':
			rt.copyMode.WordBackward()
			changed = true
		case 'e':
			rt.copyMode.WordEnd()
			changed = true
		case 'g':
			rt.copyMode.Top()
			changed = true
		case 'G':
			rt.copyMode.Bottom()
			changed = true
		case ' ', 'v':
			rt.copyMode.ToggleLineSelection()
			changed = true
		case '/':
			rt.copySearch = visualsearch.New(rt.copyMode.Document().Snapshot())
			rt.copySearchPending = nil
			changed = true
			if i+1 < len(data) {
				a, b, c := d.routeCopySearchInputLocked(rt, data[i+1:])
				changed = changed || a || c
				_ = b
			}
			i = len(data)
		case 'n':
			changed = rt.copyMode.NextSearchMatch(1) || changed
		case 'N':
			changed = rt.copyMode.NextSearchMatch(-1) || changed
		case '\r', '\n', 'y':
			copyOut = true
			exit = true
		case 'q', 0x03, 0x1b:
			if data[i] == 0x1b {
				tail := data[i:]
				consumed, ok := routeCopyEscape(rt.copyMode, tail)
				if ok {
					i += consumed - 1
					changed = true
					continue
				}
				if len(tail) == 1 {
					d.retainCopyESCLocked(ac)
					break
				}
				if isCopyEscapePrefix(tail) {
					rt.copyPending = append(rt.copyPending[:0], tail...)
					break
				}
			}
			exit = true
		}
	}
	text := ""
	if copyOut {
		text = rt.copyMode.SelectedText()
	}
	if exit {
		d.stopCopyPendingTimerLocked(ac)
		rt.clearCopyModeLocked()
	}
	rt.copyMu.Unlock()
	if copyOut && text != "" {
		seq := copymode.OSC52(text)
		if seq != nil {
			failed, err := d.boundedSendOutputErrTransport(ac, seq)
			if err != nil {
				d.detachOnSendError(sess, ac, failed)
				return
			}
		}
		rt.copyMu.Lock()
		if seq != nil {
			rt.statusFeedback = "copied " + strconv.Itoa(len([]rune(text))) + " chars to clipboard"
		} else {
			rt.statusFeedback = "selection too large to copy"
		}
		rt.copyMu.Unlock()
	}
	if exit || changed {
		d.invalidateRender(sess, ac, true, "copymode.go")
	}
}

// sgrMouseIntro opens every SGR mouse report.
const sgrMouseIntro = "\x1b[<"

// resumeCopyMouseReport hands copy mode's pending escape bytes back to the mouse
// scanner when data shows that they begin a report cut between two reads. The
// scanner only holds a report once it has the whole introducer.
func (ac *attachedClient) resumeCopyMouseReport(data []byte) []byte {
	rt := ac.overlays
	rt.copyMu.Lock()
	defer rt.copyMu.Unlock()
	if rt.copyMode == nil || len(rt.copyPending) == 0 {
		return data
	}
	joined := append(append([]byte(nil), rt.copyPending...), data...)
	if n := min(len(joined), len(sgrMouseIntro)); string(joined[:n]) != sgrMouseIntro[:n] {
		return data
	}
	rt.copyPending = nil
	rt.copyESC.stop()
	return joined
}

// routeCopySearchInputLocked requires rt.copyMu, not d.mu.
func (d *Daemon) routeCopySearchInputLocked(rt *overlayRuntime, data []byte) (changed, closeSearch, accepted bool) {
	routeOverlayBytes(data, &rt.copySearchPending, overlayEvents{rune: func(r rune) { rt.copySearch.Insert(r); changed = true }, backspace: func() { rt.copySearch.Backspace(); changed = true }, enter: func() {
		if _, ok := rt.copySearch.Selected(); ok {
			accepted = rt.copyMode.SetSearchMatches(rt.copySearch.Query(), rt.copySearch.Matches(), rt.copySearch.SelectedIndex())
			closeSearch = accepted
		}
	}, cancel: func() { closeSearch = true }, up: func() { rt.copySearch.Up(); changed = true }, down: func() { rt.copySearch.Down(); changed = true }})
	if changed && !closeSearch {
		d.previewCopySearchSelectionLocked(rt)
	}
	if closeSearch {
		rt.copySearch = nil
		rt.copySearchPending = nil
	}
	return
}

// previewCopySearchSelectionLocked requires rt.copyMu, not d.mu.
func (d *Daemon) previewCopySearchSelectionLocked(rt *overlayRuntime) {
	if rt == nil || rt.copyMode == nil || rt.copySearch == nil {
		return
	}
	if match, ok := rt.copySearch.Selected(); ok {
		rt.copyMode.SetPosition(copymode.Pos{Row: match.Row, Col: match.Start})
	}
}

// retainCopyESCLocked requires ac.overlays.copyMu, not d.mu.
func (d *Daemon) retainCopyESCLocked(ac *attachedClient) {
	rt := ac.overlays
	mode := rt.copyMode
	rt.copyPending = append(rt.copyPending[:0], keys.ESC)
	rt.copyESC.retain(d.clock, keys.ESCDelay, func(timer ports.Timer) {
		rt.copyMu.Lock()
		if rt.copyESC.timer != timer {
			rt.copyMu.Unlock()
			return
		}
		rt.copyPending = nil
		rt.copyESC.timer = nil
		rt.copyESC.done = nil
		if rt.copyMode != mode || rt.copyMode == nil {
			rt.copyMu.Unlock()
			return
		}
		rt.clearCopyModeLocked()
		rt.copyMu.Unlock()
		if sess := ac.currentSession(); sess != nil {
			d.invalidateRender(sess, ac, true, "copymode.go")
		}
	})
}

// stopCopyPendingTimerLocked requires ac.overlays.copyMu, not d.mu.
func (d *Daemon) stopCopyPendingTimerLocked(ac *attachedClient) { ac.overlays.copyESC.stop() }
func routeCopyEscape(m *copymode.Mode, data []byte) (int, bool) {
	if len(data) >= 3 && (data[1] == '[' || data[1] == 'O') {
		switch data[2] {
		case 'A':
			m.Up()
			return 3, true
		case 'B':
			m.Down()
			return 3, true
		}
	}
	if len(data) >= 4 && data[1] == '[' && data[3] == '~' {
		switch data[2] {
		case '5':
			m.Page(-1)
			return 4, true
		case '6':
			m.Page(1)
			return 4, true
		}
	}
	return 0, false
}
func isCopyEscapePrefix(data []byte) bool {
	return len(data) == 2 && data[0] == 0x1b && (data[1] == '[' || data[1] == 'O') || len(data) == 3 && data[0] == 0x1b && data[1] == '[' && (data[2] == '5' || data[2] == '6')
}
func composeCopyClientFrame(mode *copymode.Mode, target domain.Rect, frame renderer.Frame, styles themeui.Styles) (renderer.Frame, []renderer.Damage) {
	if mode == nil || target.Width <= 0 || target.Height <= 0 || frame.Width <= 0 || frame.Height <= 0 {
		return frame, nil
	}
	statusY := frame.Height - 1
	frame.FillRow(statusY, 0, frame.Width, renderer.Cell{Rune: ' ', Style: styles.SurfaceBar})
	mode.RenderRows(func(y int, row []renderer.Cell) {
		if y == mode.Document().Height() {
			frame.WriteRow(statusY, 0, row[:min(frame.Width, len(row))])
			return
		}
		if y >= target.Height || target.Y+y < 0 || target.Y+y >= statusY {
			return
		}
		dstX := max(target.X, 0)
		srcX := max(-target.X, 0)
		width := min(target.Width-srcX, len(row)-srcX, frame.Width-dstX)
		if width > 0 {
			frame.WriteRow(target.Y+y, dstX, row[srcX:srcX+width])
		}
	}, styles.CopyStatus, styles.Selection)
	return frame, []renderer.Damage{renderer.FullRedraw()}
}

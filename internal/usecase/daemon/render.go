// Package daemon holds vev's server-side session multiplexer use case.
package daemon

import (
	"bytes"

	"bnema.dev/libnefer/mux/layout"
	renderer "bnema.dev/libnefer/vt/ansi"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/ports"
	themeui "bnema.dev/vev/internal/usecase/theme"
)

// completedSynchronizedUpdate reports a full DEC 2026 batch contained in one
// PTY read. The VT's final state is inactive in this case, so it cannot be
// inferred from before/after SyncUpdateActive alone.
func completedSynchronizedUpdate(data []byte) bool {
	_, tail, found := bytes.Cut(data, []byte(renderer.SyncStartCSI))
	return found && bytes.Contains(tail, []byte(renderer.SyncEndCSI))
}

// paneRenderable reports dynamic composition visibility. Callers must not
// hold coordinator locks: this acquires daemon/session/tab/pane-adjacent locks.
func (d *Daemon) paneRenderable(sess *session, tb *tab, p *pane) bool {
	if sess == nil || tb == nil || p == nil {
		return false
	}
	sess.mu.Lock()
	active := sess.attachmentViewsTabLocked(tb)
	attached := len(sess.attachments) != 0
	sess.mu.Unlock()

	if !active || !attached {
		// A headless tab is still renderable while a preview subscriber
		// watches it: the preview service composes its frames from this tab.
		rc := sess.renderCoordinator()
		if rc == nil || !rc.hasPreviewSubscribers() {
			return false
		}
	}
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if tb.floating.pane == p {
		return active && attached && tb.floating.state == floatingVisible
	}
	placements, ok := solvedPlacementsLocked(tb)
	if !ok {
		return false
	}
	for _, placement := range placements {
		if placement.ID == p.id && !placement.Collapsed && placement.Content.Width > 0 && placement.Content.Height > 0 {
			return true
		}
	}
	return false
}

func (d *Daemon) readPanePTY(p *pane) {
	if p == nil {
		return
	}
	buf := make([]byte, ptyReadBufSize)
	p.mu.Lock()
	p.installScreenEffectsLocked()
	p.mu.Unlock()
	for {
		n, err := p.pty.Read(buf)
		if n > 0 {
			d.processPanePTYData(p, buf[:n], true)
		}
		if err != nil {
			lease := p.effectLease()
			if sessionName, current := paneEffectSessionName(lease); current {
				d.log.Info("pane pty closed", "err", err, "session", sessionName)
			} else {
				d.log.Info("pane pty closed", "err", err)
			}
			d.awaitClipboardSends(p)
			if p.onExit != nil {
				p.onExit()
			} else {
				d.reapPaneOwner(p)
			}
			return
		}
	}
}

// installScreenEffectsLocked routes VT side effects into the pane fields that
// processPanePTYData drains. A BEL is kept apart from notifications and
// progress so an agent-owned pane can defer it (see deferAgentBell).
func (p *pane) installScreenEffectsLocked() {
	p.screen.OnResponse = func(b []byte) { p.ptyResponses = append(p.ptyResponses, b...) }
	p.screen.OnBell = func() { p.ptyBell = true }
	p.screen.OnNotify = func(string, string) { p.ptyAttention = true }
	p.screen.OnProgress = func(bool) { p.ptyAttention = true }
	p.screen.OnClipboard = func(b64 string) { p.ptyClipboards = append(p.ptyClipboards, b64) }
}

type panePTYEffects struct {
	lease             paneEffectLease
	renderCoordinator *renderCoordinator
	wasSyncing        bool
	isSyncing         bool
	completeSyncRead  bool
	syncEnded         bool
	attention         bool
	bell              bool
	responses         []byte
	clipboards        []string
	syncCleanup       syncTimerCleanup
}

// processPanePTYData is the sole VT parsing path. While a resize apply owns the
// pane, reader calls append exact bytes and returns immediately; it never waits
// for PTY.Resize or loses a short read.
func (d *Daemon) processPanePTYData(p *pane, data []byte, bufferDuringApply bool) {
	if p == nil {
		return
	}
	p.mu.Lock()
	if bufferDuringApply && p.resizeApplying {
		p.resizePending = append(p.resizePending, data...)
		p.mu.Unlock()
		return
	}
	effects := panePTYEffects{lease: p.effectLeaseLocked()}
	owner := effects.lease.owner
	if owner != nil && owner.session != nil {
		effects.renderCoordinator = owner.session.renderCoordinator()
	}
	effects.wasSyncing = p.screen.SyncUpdateActive()
	writePaneScreenLocked(p, data)
	p.refreshTerminalTitleLocked()
	effects.isSyncing = p.screen.SyncUpdateActive()
	effects.completeSyncRead = !effects.wasSyncing && !effects.isSyncing && completedSynchronizedUpdate(data)
	if effects.wasSyncing != effects.isSyncing && owner != nil && owner.session != nil {
		if effects.isSyncing {
			syncGen := owner.session.syncGen.Add(1)
			p.syncGen = syncGen
			if effects.renderCoordinator != nil {
				lease := effects.lease
				effects.syncCleanup = effects.renderCoordinator.beginSyncBatchWithRenderability(p, syncGen, func() bool {
					return lease.Current() && d.paneRenderable(owner.session, owner.tab, p)
				}, func() {
					p.mu.Lock()
					if p.owner.Load() == lease.owner && p.syncGen == syncGen && p.screen.SyncUpdateActive() {
						p.screen.ForceSyncEnd()
					}
					p.mu.Unlock()
				})
			}
		} else {
			effects.syncEnded = effects.renderCoordinator != nil && effects.renderCoordinator.removeSyncEnd(p, p.syncGen, true)
		}
	}
	if effects.wasSyncing && effects.isSyncing && effects.renderCoordinator != nil {
		// An end sequence cut between two reads is missed here, and the next
		// whole one marks the hold. If all are cut, only the ceiling releases it.
		restarted := bytes.Contains(data, []byte(renderer.SyncEndCSI))
		effects.renderCoordinator.noteSyncOutput(p, p.syncGen, restarted)
	}
	effects.attention = p.ptyAttention
	effects.bell = p.ptyBell
	p.ptyAttention, p.ptyBell = false, false
	effects.responses = append([]byte(nil), p.ptyResponses...)
	effects.responses = filterUnsupportedKittyAnimationResponses(effects.responses)
	p.ptyResponses = p.ptyResponses[:0]
	effects.clipboards = append([]string(nil), p.ptyClipboards...)
	p.ptyClipboards = p.ptyClipboards[:0]
	p.mu.Unlock()
	effects.syncCleanup.finish()
	if owner != nil {
		d.noteAgentOutput(p)
	}
	d.applyPanePTYEffects(p, effects)
}

// filterUnsupportedKittyAnimationResponses keeps older icat releases from
// leaving vev's static-animation fallback replies in the shared PTY input
// queue. Current Kitty sends animation controls with q=2, but older releases
// requested error replies and then exited without consuming them. Transfer
// capability probes use ordinary image IDs and retain their ENOTSUP replies.
func filterUnsupportedKittyAnimationResponses(data []byte) []byte {
	if !bytes.Contains(data, []byte("i=0,I=")) || !bytes.Contains(data, []byte(";ENOTSUP")) {
		return data
	}
	out := make([]byte, 0, len(data))
	for len(data) != 0 {
		start := bytes.Index(data, []byte("\x1b_G"))
		if start < 0 {
			out = append(out, data...)
			break
		}
		out = append(out, data[:start]...)
		endOffset := bytes.Index(data[start+3:], []byte("\x1b\\"))
		if endOffset < 0 {
			out = append(out, data[start:]...)
			break
		}
		end := start + 3 + endOffset + 2
		record := data[start:end]
		body := record[3 : len(record)-2]
		if !bytes.Contains(body, []byte("i=0,I=")) || !bytes.HasSuffix(body, []byte(";ENOTSUP")) {
			out = append(out, record...)
		}
		data = data[end:]
	}
	return out
}

// applyPanePTYEffects emits only effects still bound to the owner generation
// that parsed them. Each owner-sensitive boundary revalidates independently so
// ownership publication can retire the remaining effects without rerouting
// bytes that belonged to the old owner.
func (d *Daemon) applyPanePTYEffects(p *pane, effects panePTYEffects) {
	owner := effects.lease.owner
	if owner == nil && p.prestarted && len(effects.responses) > 0 {
		// An unclaimed spare still answers its shell's startup queries; a
		// closed spare only fails the write.
		_, _ = p.pty.Write(effects.responses)
	}
	if owner == nil || owner.session == nil || owner.tab == nil {
		return
	}
	if effects.lease.Current() {
		markSnapshotDirty(owner.session)
	}
	if effects.bell && effects.lease.Current() && d.deferAgentBell(p) {
		effects.bell = false
	}
	if (effects.attention || effects.bell) && effects.lease.Current() {
		d.noteAttention(owner.session, owner.tab)
	}
	for _, b64 := range effects.clipboards {
		if effects.lease.Current() {
			d.forwardClipboardAsync(effects.lease, b64)
		}
	}
	if len(effects.responses) > 0 && effects.lease.Current() {
		if _, err := p.pty.Write(effects.responses); err != nil {
			if sessionName, current := paneEffectSessionName(effects.lease); current {
				d.log.Warn("pty response write failed", "err", err, "session", sessionName)
			}
		}
	}
	if effects.renderCoordinator == nil || !effects.lease.Current() {
		return
	}
	renderable := d.paneRenderable(owner.session, owner.tab, p)
	if !effects.lease.Current() {
		return
	}
	if effects.wasSyncing != effects.isSyncing {
		if effects.isSyncing {
			if renderable {
				effects.renderCoordinator.invalidate(renderInvalidation{class: invalidateOutput, producer: "render.go"})
			}
		} else if effects.syncEnded && renderable {
			effects.renderCoordinator.invalidate(renderInvalidation{class: invalidateUrgent, producer: "render.go"})
		}
	}
	if effects.completeSyncRead && renderable {
		effects.renderCoordinator.invalidate(renderInvalidation{class: invalidateUrgent, producer: "render.go"})
	} else if renderable && !effects.isSyncing && effects.wasSyncing == effects.isSyncing {
		effects.renderCoordinator.invalidate(renderInvalidation{class: invalidateOutput, producer: "render.go"})
	}
}

// paint draws the composed client frame (active tab plus status bar) and
// sends the resulting bytes. The renderer shadow is reset on explicit invalidations
// such as switch/create/close/rename/resize so the repaint is complete.
func (d *Daemon) observeRuntime(kind ports.RuntimeMarkKind, bytes uint64, valid bool) {
	if d != nil && d.runtimeObserver != nil {
		d.runtimeObserver.ObserveRuntime(ports.NewRuntimeMark("daemon", kind, bytes, valid))
	}
}

// runtimeMarkBatch captures immutable runtime marks during a render transaction.
// paint owns attachment sendMu while it captures, composes, and emits; JSONL
// observer I/O must therefore happen only after that ownership is released.
type runtimeMarkBatch struct {
	observer         ports.RuntimeObserver
	marks            []ports.RuntimeMark
	attachmentEffect *attachmentEffect
}

func (d *Daemon) newRuntimeMarkBatch() runtimeMarkBatch {
	if d == nil {
		return runtimeMarkBatch{}
	}
	return runtimeMarkBatch{observer: d.runtimeObserver}
}

func (b *runtimeMarkBatch) span(start, end ports.RuntimeMarkKind, bytes uint64) func(uint64, bool) {
	if b == nil || b.observer == nil {
		return func(uint64, bool) {}
	}
	correlation := ports.NewRuntimeCorrelation()
	b.marks = append(b.marks, ports.NewRuntimeMarkWithCorrelation("daemon", correlation, start, bytes, true))
	return func(endBytes uint64, valid bool) {
		b.marks = append(b.marks, ports.NewRuntimeMarkWithCorrelation("daemon", correlation, end, endBytes, valid))
	}
}

func (b *runtimeMarkBatch) flush() {
	if b == nil || b.observer == nil {
		return
	}
	for _, mark := range b.marks {
		b.observer.ObserveRuntime(mark)
	}
}

type paintResult uint8

const (
	paintRejected paintResult = iota
	paintEmitted
	paintBlockedCapacity
)

func (d *Daemon) paint(entry *session, ac *attachedClient, reset bool, lease *attachmentLease) paintResult {
	return d.paintWithActivationEffect(entry, ac, reset, lease, nil)
}

// activation owns the drained transition gate; only its explicit ticket may
// publish while ordinary input and render admission remain disabled.
func (d *Daemon) paintWithActivationEffect(entry *session, ac *attachedClient, reset bool, lease *attachmentLease, activation *attachmentEffect) paintResult {
	// Session-owned PTY preparation remains local; attachment rendering is
	// captured through session.captureRenderState.
	sess := entry
	local := sess != nil
	marks := d.newRuntimeMarkBatch()
	var paintEffect *attachmentEffect
	if activation != nil {
		paintEffect = activation
		marks.attachmentEffect = activation
	} else if ac.attachmentActivity() != attachmentActive {
		return paintRejected
	} else if lease != nil {
		token := captureAttachmentCapability(entry, ac, ac.transport())
		token.lease = lease
		ticket, admitted := ac.beginAttachmentEffect(token)
		if !admitted {
			return paintRejected
		}
		paintEffect = ticket
		marks.attachmentEffect = ticket
		defer ticket.End()
	}
	var tb *tab
	if local {
		tb = sess.tabForAttachment(ac)
		if tb == nil {
			return paintRejected
		}
	}

	ac.sendMu.Lock()
	result, afterUnlock := d.paintLocked(entry, ac, tb, reset, lease, paintEffect, &marks)
	ac.sendMu.Unlock()
	afterUnlock()
	return result
}

func noAfterUnlock() {}

// paintLocked is the complete capture/compose/publish transaction. It runs with
// ac.sendMu held and never releases it; paint is the sole owner of that lock.
// The returned function runs after sendMu is released, with no attachment,
// session, tab, or pane lock held.
func (d *Daemon) paintLocked(entry *session, ac *attachedClient, tb *tab, reset bool, lease *attachmentLease, paintEffect *attachmentEffect, marks *runtimeMarkBatch) (paintResult, func()) {
	sess := entry
	local := sess != nil
	if paintEffect != nil {
		if !paintEffect.current() {
			return paintRejected, noAfterUnlock
		}
	} else {
		// Direct/headless rendering has no Attachment effect and retains its
		// membership-only fixture path.
		entry.core().mu.Lock()
		_, owned := entry.core().attachments[ac]
		entry.core().mu.Unlock()
		if !owned || ac.currentAttachmentSession() != entry {
			return paintRejected, noAfterUnlock
		}
	}
	// Capacity is checked before any destructive capture. Refresh the atomic
	// readiness snapshot while sendMu is held so direct test/setup mutations of
	// the stream fields remain covered without making coordinator probes wait on
	// a blocked transport send.
	if ac.output != nil {
		ac.output.syncCapacityLocked()
	}
	// The coordinator is the normal gate, but this ownership check also protects
	// direct resize and test paint paths from consuming damage that cannot be
	// emitted.
	if ac.output != nil && ac.output.atCapacity() {
		// The coordinator owns the blocked interval; this guard only protects
		// direct test/resize paint calls from destructive capture.
		return paintBlockedCapacity, noAfterUnlock
	}
	var uiFence uint64
	if lease != nil {
		if rc := attachmentRenderCoordinator(entry); rc != nil {
			uiFence = rc.captureUIFence(lease)
		}
	}
	// Composition owns attachment sendMu; initialize its lazy overlay state
	// under that same ownership so concurrent fallback paints cannot observe a
	// partially published runtime.
	ac.initOverlays()
	frameCapture := ac.afterFrame.beginCapture()
	overlays := ac.overlays.SnapshotForRender()
	repaintAttachedClients := false
	var published bool
	var followUp frameFollowUp
	afterUnlock := func() {
		// Frame follow-up (notices, repaints, send-error cleanup) runs first,
		// then the captured sequence is emitted before any follow-up repaint can
		// introduce another boundary.
		if published {
			d.settleFrame(entry, ac, marks, followUp)
		}
		overlays.Unlock()
		marks.flush()
		if published && followUp.emitted {
			if d.publishMarkArrival(entry, ac, tb) {
				d.repaintForNotice(ac)
			}
		}
		ac.afterFrame.runReady()
		if repaintAttachedClients {
			d.pokeAttentionTicker()
			d.repaintAllAttachedClients()
		}
	}
	if local {
		d.refreshSessionFocusedTitles(sess)
	}
	// Contextual ranks are completely captured under paletteMu. Compose them
	// without reading the live MRU, whose order may have changed mid-interaction.
	statusFeedback := overlays.statusFeedback
	if statusFeedback == "" && overlays.resizeActive {
		statusFeedback = "resize: h/j/k/l or arrows · = equalize · q/esc/enter exit"
	}
	bars := d.barStateForAttachmentPaletteHintsFor(entry, ac, statusFeedback, overlays.paletteHints, overlays.paletteHistory)
	applied := ac.getAppliedTheme()
	if local {
		attentionVisible := pulseVisible(bars.attentionFrame)
		repaintAttachedClients = sess.ackAttention(tb, ac, attentionVisible)
		if repaintAttachedClients {
			d.notifyCatalogue()
		}
	}

	// One snapshot keeps palette and floating settings from the same reload.
	cfg := d.currentRuntimeConfig()
	paletteCfg, floatingCfg := cfg.palette, cfg.floating
	// Title refresh may inspect process state, so it remains before the capture
	// boundary and outside tab/pane ownership locks.
	if local {
		tb.mu.Lock()
		titleIDs := ac.render.capture.titleIDs[:0]
		if tb.tree != nil {
			titleIDs = appendStackPaneIDs(titleIDs, tb.tree.Root)
		}
		ac.render.capture.titleIDs = titleIDs
		floating := tb.floating.pane
		hasFloating := tb.floating.state == floatingVisible && floating != nil
		tb.mu.Unlock()
		for _, id := range titleIDs {
			d.refreshPaneTitle(sess, id, tb)
		}
		if hasFloating {
			d.refreshPaneDisplayTitle(sess, floating, false)
		}
	}

	capturedOverlays := capturedOverlayRenderState{
		copyActive: overlays.copyActive, copySearchActive: overlays.copySearchModel != nil,
		paletteActive: overlays.paletteActive, promptActive: overlays.promptActive,
		resizeActive: overlays.resizeActive, statusFeedback: statusFeedback,
	}
	endCapture := marks.span(ports.RuntimeCaptureStart, ports.RuntimeCaptureEnd, 0)
	state, ok := entry.captureRenderState(ac, renderCaptureRequest{
		bars:            bars,
		overlays:        capturedOverlays,
		floatingCfg:     floatingCfg,
		styles:          applied.Resolved.Styles,
		dim:             applied.Resolved.Dim,
		styleGeneration: applied.Generation,
		reset:           reset,
		lease:           lease,
		uiFence:         uiFence,
	})
	endCapture(0, ok)
	if !ok {
		return paintRejected, afterUnlock
	}
	// Done is not drawn for the tab this attachment shows, so the first
	// captured paint that may be seen acknowledges it for every attachment,
	// with the pane visibility its layout was captured under. The scheduler
	// clears it and repaints; paint mutates nothing.
	if gen := bars.status.activeAgentDoneGen; local && gen != 0 {
		sess.ackAgentDone(d, tb, ac, gen, state.paneVisibilitySeq)
	}
	if ac.renderStages.capture != nil {
		ac.renderStages.capture()
	}
	state.frameCapture = frameCapture
	captureOverlayLayers(state, overlays, paletteCfg)
	endCompose := marks.span(ports.RuntimeComposeStart, ports.RuntimeComposeEnd, 0)
	composed := composeFrame(*state, ac.render.cache, ac.render.spare)
	endCompose(0, true)
	if ac.renderStages.compose != nil {
		ac.renderStages.compose()
	}
	followUp, published = d.publishFrameLocked(entry, ac, state, composed, marks)
	return paintEmitted, afterUnlock
}

var fallbackChromePolicy = themeui.ChromePolicy{PaletteOff: true}

var fallbackChromeStyles = themeui.Resolve(themeui.TerminalColors{}, fallbackChromePolicy).Styles

var (
	fallbackANSI16Styles = themeui.ResolveForColor(themeui.TerminalColors{}, fallbackChromePolicy, terminalcap.ColorCapabilities{Mode: terminalcap.ANSI16}).Styles
	fallbackMonoStyles   = themeui.ResolveForColor(themeui.TerminalColors{}, fallbackChromePolicy, terminalcap.ColorCapabilities{Mode: terminalcap.Monochrome}).Styles
)

// fallbackStylesFor is the static pre-theme chrome for one attachment's mode.
func fallbackStylesFor(color terminalcap.ColorCapabilities) themeui.Styles {
	switch color.Mode {
	case terminalcap.ANSI16:
		return fallbackANSI16Styles
	case terminalcap.Monochrome:
		return fallbackMonoStyles
	default:
		return fallbackChromeStyles
	}
}

func resolveStyles(styles []themeui.Styles) themeui.Styles {
	if len(styles) > 0 {
		return styles[0]
	}
	return fallbackChromeStyles
}

type barCache struct {
	top    []renderer.Cell
	bottom []renderer.Cell
}

func (c *barCache) Reset() {
	c.top = nil
	c.bottom = nil
}

func offsetPlacement(pl layout.Placement, dx, dy int) layout.Placement {
	pl.Content.X += dx
	pl.Content.Y += dy
	pl.TitleBar.X += dx
	pl.TitleBar.Y += dy
	return pl
}

func blitPaneFrame(dst renderer.Frame, r domain.Rect, src renderer.Frame, dim bool, dimmer themeui.Dimmer) {
	startX, startY := max(r.X, 0), max(r.Y, 0)
	endX, endY := min(r.X+r.Width, dst.Width), min(r.Y+r.Height, dst.Height)
	for y := startY; y < endY; y++ {
		sy := y - r.Y
		if sy < 0 || sy >= src.Height {
			continue
		}
		for x := startX; x < endX; x++ {
			sx := x - r.X
			if sx < 0 || sx >= src.Width {
				continue
			}
			cell := src.At(sx, sy)
			if dim {
				cell.Style = dimmer.Dim(cell.Style)
			}
			dst.Set(x, y, cell)
		}
	}
}

// drawDividers paints each precomputed divider gap onto frame, offsetting by
// dy (composeFrame's content area starts one row below the top status bar).
// The dividers themselves come from layout.SolveWithDividers, computed once
// per capture alongside pane placements, rather than recomputed here.
func drawDividers(frame renderer.Frame, dividers []layout.Divider, dy int, style renderer.Style) {
	for _, d := range dividers {
		glyph := rune('│')
		if d.Dir == layout.Vertical {
			glyph = '─'
		}
		y0 := max(d.Rect.Y+dy, 0)
		y1 := min(d.Rect.Y+dy+d.Rect.Height, frame.Height)
		x0 := max(d.Rect.X, 0)
		x1 := min(d.Rect.X+d.Rect.Width, frame.Width)
		for y := y0; y < y1; y++ {
			for x := x0; x < x1; x++ {
				frame.Set(x, y, renderer.Cell{Rune: glyph, Style: style})
			}
		}
	}
}

func (c *barCache) capture(top, bottom []renderer.Cell) {
	c.top = cloneCells(c.top, top)
	c.bottom = cloneCells(c.bottom, bottom)
}

func cloneCells(dst, src []renderer.Cell) []renderer.Cell {
	if cap(dst) < len(src) {
		dst = make([]renderer.Cell, len(src))
	} else {
		dst = dst[:len(src)]
	}
	copy(dst, src)
	return dst
}

func sameCells(a, b []renderer.Cell) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Equal(b[i]) {
			return false
		}
	}
	return true
}

func offsetDamage(in []renderer.Damage) []renderer.Damage {
	return translateDamage(in, 0, 1)
}

func translateDamage(in []renderer.Damage, dx, dy int) []renderer.Damage {
	out := make([]renderer.Damage, len(in))
	for i, d := range in {
		out[i] = d
		if d.Kind != renderer.DamageFullRedraw {
			out[i].X += dx
			out[i].Y += dy
		}
	}
	return out
}

func translatePaneDamage(d renderer.Damage, content domain.Rect, area domain.Rect) []renderer.Damage {
	if d.Kind == renderer.DamageFullRedraw {
		return []renderer.Damage{d}
	}
	if d.Kind == renderer.DamageScrollUp && (content.X != 0 || content.Width != area.Width) {
		return []renderer.Damage{{Kind: renderer.DamageText, X: content.X, Y: content.Y, Width: content.Width, Height: content.Height}}
	}
	d.X += content.X
	d.Y += content.Y
	return []renderer.Damage{d}
}

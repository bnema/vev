// Package daemon holds vev's server-side session multiplexer use case: the
// accept loop, the ephemeral/named session registry, the per-tab PTY reader
// and VT screen, and the per-client debounced render coordinator.
package daemon

import (
	"errors"
	"os"
	"time"

	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	scopy "bnema.dev/vev/internal/usecase/copy"
)

// maxImagePushSize independently caps an accepted ImagePush payload,
// defending against an old or foreign client even though the client is
// expected to enforce the same cap before sending. Kept at 1 MiB so one
// ImagePush fits the datagram transport's fragmented payload ceiling.
const maxImagePushSize = 1 << 20 // 1 MiB

// Bracketed-paste markers used to wrap the injected clip path when the
// focused pane has DEC private mode 2004 enabled. Mirrors the client's
// pasteOpenMarker/pasteCloseMarker (internal/usecase/client), kept as a
// separate copy since the daemon has no dependency on the client package.
var (
	clipPasteOpenMarker  = []byte("\x1b[200~")
	clipPasteCloseMarker = []byte("\x1b[201~")
)

func (d *Daemon) handleSequencedImagePushForAttachment(effect *attachmentEffect, _ uint64, ip protocol.ImagePush) {
	if !effect.current() {
		return
	}
	d.handleImagePushForAttachment(effect, ip)
}

func (d *Daemon) handleImagePushForAttachment(effect *attachmentEffect, ip protocol.ImagePush) {
	if len(ip.Data) == 0 || len(ip.Data) > maxImagePushSize || !effect.current() {
		return
	}
	// A client-owned picker owns the user input for this attachment: a
	// clipboard path must not reach the session while it is open, exactly
	// like a keystroke. The client re-sends after the interaction closes.
	if effect.ac != nil && effect.ac.overlays != nil && effect.ac.overlays.pickerClientActive() {
		return
	}
	path, err := d.writeClipboardImageForAttachment(effect, ip)
	if err != nil {
		d.log.Error("writing clipboard image failed", "err", err)
		return
	}
	if !effect.current() {
		_ = os.Remove(path)
		return
	}
	d.injectClipboardPathForAttachment(effect, path)
}

// handleImagePush writes an ImagePush's bytes to a temp file and injects the
// file's path into the session's focused pane, as if typed/pasted there.
// Oversized or empty payloads are rejected without panicking. A write
// failure is logged and the push is dropped: the client has already
// consumed the Ctrl+V keystroke that triggered it, so there is nothing left
// to re-trigger from here.
func (d *Daemon) handleImagePush(sess *session, ip protocol.ImagePush) {
	if len(ip.Data) == 0 {
		return
	}
	if len(ip.Data) > maxImagePushSize {
		d.log.Warn("rejected oversized clipboard image push", "size", len(ip.Data), "cap", maxImagePushSize)
		return
	}
	path, err := d.writeClipboardImage(sess, ip)
	if err != nil {
		d.log.Error("writing clipboard image failed", "err", err)
		return
	}
	d.injectClipboardPath(sess, path)
}

// writeClipboardImage writes ip's bytes to a new 0600 temp file and records
// the path on sess for best-effort cleanup at session end (killSession).
func (d *Daemon) writeClipboardImage(sess *session, ip protocol.ImagePush) (string, error) {
	path, err := d.createClipboardImage(ip)
	if err != nil {
		return "", err
	}
	sess.mu.Lock()
	sess.clipFiles = append(sess.clipFiles, path)
	sess.mu.Unlock()
	return path, nil
}

func (d *Daemon) writeClipboardImageForAttachment(effect *attachmentEffect, ip protocol.ImagePush) (string, error) {
	path, err := d.createClipboardImage(ip)
	if err != nil {
		return "", err
	}
	sess := effect.sess
	if sess == nil {
		_ = os.Remove(path)
		return "", errAttachmentTransition
	}
	sess.mu.Lock()
	if !effect.currentSessionLocked() {
		sess.mu.Unlock()
		_ = os.Remove(path)
		return "", errAttachmentTransition
	}
	sess.clipFiles = append(sess.clipFiles, path)
	sess.mu.Unlock()
	return path, nil
}

func (d *Daemon) createClipboardImage(ip protocol.ImagePush) (string, error) {
	dir := d.tempDir
	if dir == "" {
		dir = os.TempDir()
	}
	f, err := os.CreateTemp(dir, "vev-clip-*."+clipboardExt(ip.Mime))
	if err != nil {
		return "", err
	}
	path := f.Name()
	if _, err := f.Write(ip.Data); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", err
	}
	return path, nil
}

// injectClipboardPath writes path's text into sess's focused pane, through
// the same PTY write path as ordinary input, wrapped in bracketed-paste
// markers iff the pane's Screen reports bracketed-paste mode enabled.
func (d *Daemon) injectClipboardPath(sess *session, path string) {
	d.injectClipboardPathToTarget(sess, path, nil)
}

func (d *Daemon) injectClipboardPathForAttachment(effect *attachmentEffect, path string) {
	sess := effect.sess
	if sess == nil || !effect.current() {
		return
	}
	d.injectClipboardPathToTarget(sess, path, effect)
}

func (d *Daemon) injectClipboardPathToTarget(sess *session, path string, effect *attachmentEffect) {
	var ac *attachedClient
	if effect != nil {
		ac = effect.ac
	}
	var tb *tab
	if ac != nil {
		tb = sess.tabForAttachment(ac)
	} else {
		tb = sess.firstTab()
	}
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
	bracketed := p.screen.BracketedPasteMode()
	p.mu.Unlock()

	data := []byte(path)
	if bracketed {
		wrapped := make([]byte, 0, len(clipPasteOpenMarker)+len(data)+len(clipPasteCloseMarker))
		wrapped = append(wrapped, clipPasteOpenMarker...)
		wrapped = append(wrapped, data...)
		wrapped = append(wrapped, clipPasteCloseMarker...)
		data = wrapped
	}
	if effect != nil && !effect.current() {
		return
	}
	// The injection point is the last gate: the interaction may have opened
	// between admission and here.
	if effect != nil && effect.ac != nil && effect.ac.overlays != nil && effect.ac.overlays.pickerClientActive() {
		return
	}
	d.writeToPane(sess, p, data)
}

// clipboardExt maps an ImagePush MIME type to a filename extension. Unknown
// types fall back to "bin" rather than rejecting the push: the daemon copies
// bytes as-is regardless (see the design doc's "no image conversion" scope
// decision).
func clipboardExt(mime string) string {
	switch mime {
	case "image/png":
		return "png"
	case "image/jpeg":
		return "jpg"
	case "image/webp":
		return "webp"
	case "image/gif":
		return "gif"
	default:
		return "bin"
	}
}

type clipboardForward struct {
	owner paneEffectLease
	token attachmentCapability
	seq   []byte
}

// clipboardExitWait bounds how long a pane whose program exited stays open for
// the copies that program made. A client that does not read must not keep it.
// One worker sends for the whole session, so a blocked client can still make
// another client lose a copy.
const clipboardExitWait = 500 * time.Millisecond

// clipboardSends counts the copies of a pane's current owner that are queued or
// being sent. pane.mu guards it. A new owner, or none, starts again from zero:
// the copies of the former owner are dropped, so nothing waits for them.
type clipboardSends struct {
	pending int
	changed chan struct{} // wakes awaitClipboardSends; nil without a waiter
}

func (s *clipboardSends) resetLocked() {
	s.pending = 0
	s.wakeLocked()
}

func (s *clipboardSends) wakeLocked() {
	if s.changed != nil {
		close(s.changed)
		s.changed = nil
	}
}

// beginClipboardSends counts n copies, unless owner is no longer current.
func beginClipboardSends(owner paneEffectLease, n int) bool {
	p := owner.pane
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.owner.Load() != owner.owner {
		return false
	}
	p.clipboardSends.pending += n
	return true
}

// finish ends one copy, sent or dropped. It takes pane.mu.
func (f clipboardForward) finish() {
	p := f.owner.pane
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.owner.Load() != f.owner.owner {
		return // already reset
	}
	p.clipboardSends.pending--
	if p.clipboardSends.pending == 0 {
		p.clipboardSends.wakeLocked()
	}
}

// awaitClipboardSends lets the copies made by an exited program reach the
// clients before its pane is torn down, for at most clipboardExitWait. While a
// resize is applied, the last output is only stored and can hold a copy, so the
// wait covers the end of the resize too. It returns at once otherwise, and stops
// waiting when the pane is killed or moved or the daemon shuts down. Only the
// PTY reader of p calls it, holding no lock.
func (d *Daemon) awaitClipboardSends(p *pane) {
	var stopped <-chan struct{}
	if p.ctx != nil {
		if p.ctx.Err() != nil {
			return
		}
		stopped = p.ctx.Done()
	}
	owner := p.ownerSnapshot()
	var timer ports.Timer
	for {
		p.mu.Lock()
		if owner == nil || p.owner.Load() != owner || (p.clipboardSends.pending == 0 && !p.resizeApplying) {
			p.mu.Unlock()
			return
		}
		changed := make(chan struct{})
		p.clipboardSends.changed = changed
		p.mu.Unlock()

		if timer == nil {
			timer = d.clock.NewTimer(clipboardExitWait)
			defer timer.Stop()
		}
		select {
		case <-changed:
		case <-stopped:
			return
		case <-timer.C():
			d.log.Warn("closing pane before its clipboard copies were sent", "pane", p.stableID)
			return
		}
	}
}

// forwardClipboardAsync re-emits an app-originated OSC 52 clipboard set
// request (already captured off the pane's screen while ptyReader held pane.mu,
// then handed here after that lock is released) to the session's attached
// client, if any. Invalid base64 or an oversized decoded payload is dropped
// silently, matching copy mode's own cap (scopy.OSC52MaxPayloadBytes). The
// caller must not hold pane.mu, tab.mu, or session.mu.
//
// Requests are queued on the session and drained by one worker so clipboard
// writes keep arrival order without making the PTY reader wait on client I/O.
func (d *Daemon) forwardClipboardAsync(owner paneEffectLease, b64 string) {
	seq := scopy.OSC52FromBase64(b64)
	if seq == nil || !owner.Current() {
		return
	}
	sess := owner.owner.session

	sess.mu.Lock()
	if sess.ctx != nil {
		select {
		case <-sess.ctx.Done():
			sess.mu.Unlock()
			return
		default:
		}
	}
	attachments := sess.snapshotAttachmentsLocked()
	sess.mu.Unlock()

	items := make([]clipboardForward, 0, len(attachments))
	for _, ac := range attachments {
		transport := ac.transport()
		token := sess.captureAttachmentCapability(ac, transport)
		if token.current() {
			items = append(items, clipboardForward{owner: owner, token: token, seq: seq})
		}
	}
	if len(items) == 0 || !beginClipboardSends(owner, len(items)) {
		return
	}
	sess.mu.Lock()
	sess.clipboardQueue = append(sess.clipboardQueue, items...)
	if !sess.clipboardWorkerRunning {
		sess.clipboardWorkerRunning = true
		go d.clipboardWorker(sess)
	}
	sess.mu.Unlock()
}

func (d *Daemon) boundedSendClipboardForward(item clipboardForward, ticket *attachmentEffect) (ports.ServerConnection, error) {
	token := item.token
	if token.ac == nil || ticket == nil || ticket.ended.Load() || token.transport.transport == nil {
		return token.transport.transport, errAttachmentTransition
	}
	expected := token.transport
	owned := expected.transport.Capabilities().OwnedSynchronousSend
	send := func() error {
		ac := token.ac
		ac.sendMu.Lock()
		defer ac.sendMu.Unlock()
		if ticket.ended.Load() || !ac.transportSnapshotCurrent(expected) {
			return errAttachmentTransition
		}
		if !beginClipboardOwnerSend(item.owner, ticket, expected) {
			return errAttachmentTransition
		}
		ac.output.lockView()
		defer ac.output.unlockView()
		output, err := ac.output.sideEffectLocked(item.seq, ac.echoAck.Load())
		if err == nil {
			if owned {
				err = expected.transport.SendOutputSynchronous(output)
			} else {
				err = expected.transport.SendOutput(output)
			}
		}
		if err == nil {
			ac.output.sideEffectSentLocked(output)
		}
		if err != nil {
			ticket.reportTransportFailure(expected)
		}
		ticket.endTransportSend()
		return err
	}
	if owned {
		return expected.transport, send()
	}
	return d.boundedSendWith(expected.transport, send)
}

// beginClipboardOwnerSend validates the source pane generation after sendMu
// admission and marks the transport interval while ownership publication is
// excluded. Publication therefore orders either before this check (the send is
// dropped) or after transport admission (the send belongs to the old owner).
func beginClipboardOwnerSend(lease paneEffectLease, ticket *attachmentEffect, expected transportSnapshot) bool {
	if lease.pane == nil || lease.owner == nil || lease.owner.session == nil || lease.owner.tab == nil {
		return false
	}
	owner := lease.owner
	if owner.floatingSlotGeneration != 0 {
		owner.tab.mu.Lock()
		defer owner.tab.mu.Unlock()
	}
	lease.pane.mu.Lock()
	defer lease.pane.mu.Unlock()
	if lease.pane.owner.Load() != owner {
		return false
	}
	if owner.floatingSlotGeneration != 0 &&
		(owner.tab.floating.pane != lease.pane || owner.tab.floating.generation != owner.floatingSlotGeneration ||
			(owner.tab.floating.state != floatingHidden && owner.tab.floating.state != floatingVisible)) {
		return false
	}
	return ticket.beginTransportSend(expected)
}

func (d *Daemon) clipboardWorker(sess *session) {
	for {
		item, ok := nextClipboardForward(sess)
		if !ok {
			return
		}
		if !item.owner.Current() {
			item.finish()
			continue
		}
		ticket, admitted := item.token.ac.beginAttachmentEffect(item.token)
		if !admitted {
			item.finish()
			continue
		}
		failed, err := d.boundedSendClipboardForward(item, ticket)
		if errors.Is(err, errSendTimedOut) {
			_ = item.token.ac.closeCapturedTransport(failed)
		}
		ticket.End()
		// The pane may be torn down as soon as its last copy is finished.
		detach := err != nil && item.owner.Current()
		item.finish()
		if detach {
			d.detachOnAttachmentSendError(item.token, failed)
		}
	}
}

func nextClipboardForward(sess *session) (clipboardForward, bool) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.ctx != nil {
		select {
		case <-sess.ctx.Done():
			for _, item := range sess.clipboardQueue {
				item.finish()
			}
			sess.clipboardQueue = nil
			sess.clipboardWorkerRunning = false
			return clipboardForward{}, false
		default:
		}
	}
	if len(sess.clipboardQueue) == 0 {
		sess.clipboardWorkerRunning = false
		return clipboardForward{}, false
	}
	item := sess.clipboardQueue[0]
	copy(sess.clipboardQueue, sess.clipboardQueue[1:])
	var zero clipboardForward
	sess.clipboardQueue[len(sess.clipboardQueue)-1] = zero
	sess.clipboardQueue = sess.clipboardQueue[:len(sess.clipboardQueue)-1]
	return item, true
}

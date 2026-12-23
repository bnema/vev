package daemon

import (
	"errors"
	"io"
	"net"
	"runtime"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/command"
)

const connectionSnapshotAttempts = 8

// currentAttachmentConnection retries the lock-free session-to-role snapshot when a
// handoff lands between those reads. The attachment gate still performs the final
// mutation admission after this function returns.
func (d *Daemon) currentAttachmentConnection(ac *attachedClient, tr ports.ServerConnection) (*session, attachmentCapability, bool) {
	for range connectionSnapshotAttempts {
		if !ac.currentTransportIs(tr) {
			break
		}
		sess := ac.currentAttachmentSession()
		if sess == nil {
			return nil, attachmentCapability{}, false
		}
		if d.afterConnectionSessionSnapshot != nil {
			d.afterConnectionSessionSnapshot(sess)
		}
		token := captureAttachmentCapability(sess, ac, tr)
		if token.ac == nil || ac.currentAttachmentSession() != sess {
			runtime.Gosched()
			continue
		}
		return sess, token, true
	}
	return nil, attachmentCapability{}, false
}

// runConnLoop is the per-connection input router: it pumps client messages
// until detach, EOF, or a transport error. The attachment generation is
// resolved after every Recv so a stale transport cannot execute a new frame.
func (d *Daemon) runConnLoop(ac *attachedClient) {
	tr := ac.transport()
	if tr == nil {
		return
	}
	for {
		if !ac.currentTransportIs(tr) || ac.currentAttachmentSession() == nil {
			return
		}
		message, err := tr.ReceiveClient()
		if err != nil {
			var failure *protocol.DecodeFailure
			if errors.As(err, &failure) {
				d.log.Warn("rejected client message",
					"category", failure.Category,
					"kind", failure.Kind,
					"type", failure.Type,
					"version", failure.Version,
					"request", failure.RequestID,
					"has_request", failure.HasRequestID,
				)
				continue
			}
			// A transport the daemon already swapped out or closed itself is
			// ordinary teardown, not a lost connection.
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && ac.currentTransportIs(tr) {
				if sess := ac.currentAttachmentSession(); sess != nil {
					d.log.Warn("client connection lost", "session", sess.nameSnapshot(), "err", err)
				}
			}
			for range connectionSnapshotAttempts {
				sess, _, ok := d.currentAttachmentConnection(ac, tr)
				if !ok {
					return
				}
				d.clientGone(sess, ac, tr, false)
				current := ac.currentAttachmentSession()
				if current == sess || !ac.currentTransportIs(tr) || current == nil {
					return
				}
			}
			return
		}
		_, token, ok := d.currentAttachmentConnection(ac, tr)
		if !ok {
			return
		}
		if d.handleAttachmentClientMessage(token, message) {
			return
		}
	}
}

// handleAttachmentClientMessage owns the attached-client protocol.
func (d *Daemon) handleAttachmentClientMessage(capability attachmentCapability, message protocol.ClientMessage) bool {
	if !capability.current() {
		return false
	}
	if d.afterAttachmentFrameDispatch != nil {
		d.afterAttachmentFrameDispatch(capability)
	}
	var transitionErr error
	switch request := message.(type) {
	case protocol.SuspendAttachment:
		transitionErr = d.suspendAttachment(capability, request)
	case protocol.ActivateAttachment:
		transitionErr = d.activateAttachment(capability.ac, capability.transport, request)
	default:
		if capability.ac.attachmentActivity() != attachmentActive {
			if _, ping := message.(protocol.Ping); ping {
				if d.boundedSendErr(capability.ac, protocol.Pong{}) != nil {
					d.clientGoneWithoutNotice(capability.sess, capability.ac, capability.transport.transport, true)
					return true
				}
			}
			if detach, ok := message.(protocol.Detach); ok {
				d.clientGoneWithoutNotice(capability.sess, capability.ac, capability.transport.transport, true)
				if detach.Closed {
					// Safe even if this call did not detach: the reap re-checks
					// emptiness under the architecture locks.
					d.reapAbandonedEphemeral(capability.sess)
				}
				return true
			}
			return false
		}
		return d.handleActiveAttachmentClientMessage(capability, message)
	}
	if transitionErr != nil {
		d.clientGoneWithoutNotice(capability.sess, capability.ac, capability.transport.transport, true)
		return true
	}
	return false
}

func (d *Daemon) handleActiveAttachmentClientMessage(capability attachmentCapability, message protocol.ClientMessage) bool {
	effect, admitted := capability.ac.beginAttachmentEffect(capability)
	if !admitted {
		return false
	}
	defer effect.End()
	if d.afterAttachmentEffectAdmitted != nil {
		d.afterAttachmentEffectAdmitted(effect.capability())
	}
	switch message := message.(type) {
	case protocol.Input:
		effect.uiActionID = message.ActionID
		d.handleSequencedInputForAttachment(effect, message.InputSeq, message.Data)
	case protocol.UIFence:
		if !d.registerAttachmentUIFence(effect, message.ActionID) {
			// Invalid/overflowing fences retire this exact attachment, not just
			// its carriage. Cleanup is asynchronous so even refusal cannot pin
			// dispatch behind a blocked render send.
			launchCleanup := d.reserveAttachmentSendErrorCleanup(effect.capability(), effect.transport.transport)
			effect.End()
			launchCleanup()
			return true
		}
	case protocol.Resize:
		if effect.current() {
			d.resizeAttachmentGeometryForLease(effect, message.Geometry())
		}
	case protocol.Theme:
		d.applyThemeForAttachment(effect, message)
	case protocol.ImagePush:
		d.handleSequencedImagePushForAttachment(effect, message.InputSeq, message)
	case protocol.ClientNotice:
		d.handleClientNoticeForAttachment(effect, message)
	case protocol.Detach:
		if effect.current() {
			sess := effect.capability().sess
			if d.clientGoneForAttachment(effect, true) && message.Closed {
				d.reapAbandonedEphemeral(sess)
			}
			return true
		}
	case protocol.Ack:
		d.ackOutput(effect, message.Epoch, message.State)
	case protocol.OutputResetRequest:
		d.resetOutput(effect)
	case protocol.SamePeerSwitchRequest:
		d.switchSamePeerForAttachment(effect, message)
	case protocol.SelectTab:
		d.selectTabForAttachment(effect, message)
	case protocol.TerminalFocus:
		d.applyTerminalFocusForAttachment(effect, message)
	case protocol.ModifierState:
		d.applyModifierStateForAttachment(effect, message)
	case protocol.RecentRouteSnapshot:
		previous := effect.ac.routeSnapshotCopy()
		if raisesRouteBell(previous, message) || d.raisesRouteAgent(previous, message) {
			d.pulseRestart.Store(true)
		}
		replayIdentity := effect.ac.setRouteSnapshot(message)
		d.refreshPalette(effect.ac)
		d.pokeAttentionTicker()
		d.invalidateRender(effect.sess, effect.ac, false, "client_frame_routing.go:route-snapshot")
		if !replayIdentity {
			break
		}
		if err := d.sendCommittedRouteIdentityForAttachment(effect); err != nil {
			d.detachOnAttachmentSendError(effect.capability(), effect.transport.transport)
		}
	case protocol.RouteAttentionSubscription:
		effect.ac.setRouteAttentionSubscription(message, effect.transport, d.clock.Now())
		d.reconcileRouteHistory(effect.ac, effect)
		d.invalidateRender(effect.sess, effect.ac, false, "client_frame_routing.go:route-attention")
	case protocol.SessionCreationFailure:
		notice := "couldn't create session"
		switch message.Code {
		case protocol.RouteFailureStaleSelection, protocol.RouteFailureNoSuchRoute:
			notice = "that destination is no longer available"
		case protocol.RouteFailureTargetChanged:
			notice = "the destination returned an unexpected session"
		case protocol.RouteFailureOriginUnavailable:
			notice = "couldn't restore the original session after creation failed"
		case protocol.RouteFailureUnavailable:
			notice = "the selected destination is unavailable"
		}
		d.notify(effect.sess, domain.NoticeWarn, domain.NoticeSessionUnavailable, notice, nil)
	case protocol.RouteNavigationFailure:
		notice := "route navigation failed"
		switch message.Code {
		case protocol.RouteFailureStaleSelection:
			notice = "that recent route is no longer available"
		case protocol.RouteFailureTargetChanged:
			notice = "that recent route changed before attach"
		case protocol.RouteFailureOriginUnavailable:
			notice = "the original route is no longer available"
		case protocol.RouteFailureUnavailable:
			notice = "the selected route is unavailable"
		case protocol.RouteFailureNoSuchRoute:
			notice = "that recent route no longer exists"
		}
		d.notify(effect.sess, domain.NoticeWarn, domain.NoticeSessionUnavailable, notice, nil)
	case protocol.CommandRequest:
		result := d.executeAttachedCommand(effect, message)
		resultEffect, ok := d.commandResultEffect(effect)
		if !ok {
			// A remote handoff or explicit detach deliberately retired the old
			// attachment; it must not be treated as a stale-result send error.
			return true
		}
		if err := resultEffect.sendControl(serverCommandResult(result)); err != nil {
			resultEffect.End()
			d.detachOnAttachmentSendError(resultEffect.capability(), resultEffect.transport.transport)
			return true
		}
		resultEffect.End()
	case protocol.NavigationInventoryPublication:
		overlays := effect.ac.overlays
		if overlays == nil {
			break
		}
		overlays.paletteMu.Lock()
		admitted := admitPaletteInventoryPublication(overlays, message)
		overlays.paletteMu.Unlock()
		if admitted {
			d.refreshPalette(effect.ac)
			d.invalidateRender(effect.sess, effect.ac, true, "client_frame_routing.go:inventory-publication")
		}
	case protocol.PickerClose:
		if effect.ac == nil || effect.ac.overlays == nil {
			break
		}
		if d.closePickerForAttachment(effect.ac, effect, message.InteractionID) {
			// The client retired the interaction: force the authoritative
			// full paint its release path waits for before normal input and
			// action completion resume.
			if sess := effect.ac.currentAttachmentSession(); sess != nil {
				d.invalidateRender(sess, effect.ac, true, "client_frame_routing.go:picker-close")
			}
		}
	case protocol.PickerSelection:
		effect.uiActionID = message.CauseActionID
		d.resolvePickerSelection(effect, message)
	case protocol.NavigationInventoryFailure:
		overlays := effect.ac.overlays
		if overlays == nil {
			break
		}
		overlays.paletteMu.Lock()
		// Failures correlate to the pending selection, which survives the
		// selection close; the next open clears it. Unmatched failures
		// from older interactions drop. An open palette for the same
		// interaction also shows contextual feedback; the durable notice
		// always records so a closed palette still surfaces the cause.
		matched := overlays.paletteInventorySelected != nil &&
			overlays.paletteInventorySelected.InteractionGeneration == message.InteractionGeneration &&
			overlays.paletteInventorySelected.SourceKey == message.SourceKey &&
			overlays.paletteInventorySelected.EntryKey == message.EntryKey
		if overlays.palette != nil && overlays.paletteInventoryOpen &&
			overlays.paletteInventoryInteraction == message.InteractionGeneration {
			overlays.paletteFeedback = inventoryFailureNotice(message.Code)
		}
		overlays.paletteMu.Unlock()
		if matched {
			d.notify(effect.sess, domain.NoticeError, domain.NoticeNavigationInventory, inventoryFailureNotice(message.Code), nil)
		}
		d.invalidateRender(effect.sess, effect.ac, true, "client_frame_routing.go:inventory-failure")
	case protocol.Ping:
		if err := effect.sendControl(serverPong()); err != nil {
			effect.End()
			d.detachOnAttachmentSendError(effect.capability(), effect.transport.transport)
			return true
		}
	}
	return false
}

// commandResultEffect renews admission after a local navigation transition
// ends the command's initiating effect. A retired Transport or Session means
// the command deliberately handed off or detached and has no result carriage.
func (d *Daemon) commandResultEffect(effect *attachmentEffect) (*attachmentEffect, bool) {
	if effect == nil || effect.ac == nil || !effect.ac.currentTransportIs(effect.transport.transport) {
		return nil, false
	}
	if effect.current() && effect.attachmentCapability.current() {
		return effect, true
	}
	sess := effect.ac.currentAttachmentSession()
	if sess == nil {
		return nil, false
	}
	capability := captureAttachmentCapability(sess, effect.ac, effect.transport.transport)
	if capability.ac == nil {
		return nil, false
	}
	return effect.ac.beginAttachmentEffect(capability)
}

func (d *Daemon) executeAttachedCommand(effect *attachmentEffect, request protocol.CommandRequest) protocol.CommandResult {
	// Every validation arm below answers with a definite failure; the
	// success arm replaces the outcome explicitly. A zero (unspecified)
	// outcome would be refused by the wire decoder on the client side.
	result := protocol.CommandResult{RequestID: request.RequestID, Outcome: protocol.CommandFailed}
	if request.Version != protocol.Version {
		result.Code = protocol.ErrInvalidCommandArgs
		result.Text = "unsupported command protocol version"
		return result
	}
	if !request.Attached {
		result.Code = protocol.ErrInvalidCommandArgs
		result.Text = "attached command flag is required"
		return result
	}
	if request.RequestID == 0 {
		result.Code = protocol.ErrInvalidCommandArgs
		result.Text = "command request id is required"
		return result
	}
	if request.Self {
		result.Code = protocol.ErrInvalidCommandArgs
		result.Text = "attached commands cannot target themselves"
		return result
	}
	if request.TargetSession != "" || request.TargetTab != "" || request.TargetPane != "" {
		result.Code = protocol.ErrInvalidCommandArgs
		result.Text = "attached commands cannot override their active session target"
		return result
	}
	sess := effect.sess
	if sess == nil || !effect.current() {
		result.Code = protocol.ErrNoSuchTarget
		result.Text = "attached session is no longer active"
		return result
	}
	cmd, ok := command.BySlug(request.Slug)
	if !ok {
		result.Code = protocol.ErrUnknownCommand
		result.Text = "unknown command: " + request.Slug
		return result
	}
	if !cmd.PaletteVisible {
		result.Code = protocol.ErrNotScriptable
		result.Text = request.Slug + " is not available in the palette"
		return result
	}
	if cmd.Run == nil {
		result.Code = protocol.ErrNotScriptable
		result.Text = request.Slug + " is not scriptable"
		return result
	}
	// The frame's attachment token is the target capability. No registry/name lookup is
	// performed, so the command cannot escape to another remote session.
	err := sess.runMutation(func() error {
		return cmd.Run(paletteExec{d: d, sess: sess, ac: effect.ac, effect: effect}, request.Args)
	})
	if err == nil {
		result.Outcome = protocol.CommandSucceeded
		return result
	}
	if errors.Is(err, command.ErrInvalidArguments) {
		result.Code = protocol.ErrInvalidCommandArgs
		result.Text = "usage: " + cmd.Usage
		return result
	}
	result.Code = protocol.ErrInternal
	result.Text = err.Error()
	return result
}

// resetOutput rebases only the exact attachment and transport admitted
// by the frame router. sendMu serializes the rebase with every output send;
// transport revalidation under that lock rejects a link replaced while waiting.
func (d *Daemon) resetOutput(effect *attachmentEffect) bool {
	if !effect.current() || effect.ac == nil {
		return false
	}
	ac := effect.ac
	ac.sendMu.Lock()
	if !effect.current() || ac.output == nil {
		ac.sendMu.Unlock()
		return false
	}
	ac.restartOutputLocked(false)
	ac.sendMu.Unlock()
	go d.paint(effect.sess, ac, true, effect.lease)
	return true
}

func (d *Daemon) ackOutput(effect *attachmentEffect, epoch, state uint64) bool {
	if !effect.current() || effect.ac == nil {
		return false
	}
	acknowledged := effect.ac.ackOutputState(epoch, state)
	if acknowledged {
		if rc := effect.sess.renderCoordinator(); rc != nil {
			rc.notifyAckForLease(effect.lease)
		}
	}
	return acknowledged
}

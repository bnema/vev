package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/ui"
)

// Real attachment worker.
//
// sessionAttachmentWorker drives the existing typed session protocol on the
// broker logical stream the supervisor opened for one resolved request. It
// sends Hello, awaits Welcome, then awaits and commits the initial full output
// publication. Welcome alone is never attachment: the worker marks attached
// only after the validated frame was written, flushed, and committed through
// the foreground's UI output transaction. After attachment it keeps consuming
// output until the stream ends.
//
// The worker owns no endpoint, route, raw mode, terminal writer, or second
// reader. It reaches the terminal only through the supervisor-granted
// AttachmentForeground. Input, geometry and lifecycle sends therefore retain
// the foreground token and stop when the grant is superseded.

// closedDetachTimeout bounds the final Detach{Closed} send when the client
// process is ending, so a slow broker never delays terminal shutdown.
const closedDetachTimeout = 300 * time.Millisecond

// ErrClientClosed is the cancellation cause composition uses when the client
// process is ending (SIGHUP/SIGTERM). The attachment then sends Detach{Closed}
// so the daemon can apply ephemeral.close-on-exit instead of parking.
var ErrClientClosed = errors.New("client: process closed")

var (
	// errAttachmentDeadline is the stable local sentinel of an expired
	// attachment budget. The supervisor wraps it in a typed timeout.
	errAttachmentDeadline = errors.New("client: attachment deadline elapsed")
	// errAttachmentNoStream reports a foreground granted without a stream.
	errAttachmentNoStream = errors.New("client: attachment stream is missing")
	// errAttachmentPublication reports a publication frame that violates the
	// output contract before it was written.
	errAttachmentPublication = errors.New("client: invalid initial publication")
)

// AttachmentIdentityError reports a server commitment that disagrees with the
// broker request resolved from the selected picker row.
type AttachmentIdentityError struct {
	Stage string
	Want  protocol.ExactSessionTarget
	Got   protocol.ExactSessionTarget
	Name  string
}

func (e *AttachmentIdentityError) Error() string {
	if e.Name != "" {
		return fmt.Sprintf("client: %s committed session name %q, want %q", e.Stage, e.Got.SessionName, e.Name)
	}
	return fmt.Sprintf("client: %s committed target %+v, want %+v", e.Stage, e.Got, e.Want)
}

// sessionAttachmentConfig supplies the typed-session inputs of one worker run.
// The request is the exact request the supervisor opened the stream with; the
// rest is client-local presentation data the worker mirrors into Hello.
type sessionAttachmentConfig struct {
	Request  ports.BrokerOpenStreamRequest
	ClientID [16]byte
	Geometry domain.Geometry
	TermEnv  string
	Cwd      string
	Color    terminalcap.ColorCapabilities
	// Glyphs is the resolved ui.glyphs set for the client-drawn move picker.
	Glyphs ui.GlyphSet
	// PID is this client's process ID; Hello carries it on local attaches.
	PID uint32
	// Capabilities are the outer terminal's probed capabilities, declared in
	// Hello.
	Capabilities       terminalCapabilities
	SessionEnvironment SessionEnvironment
	// BeforeAttached runs after the initial frame commits but before attached
	// presentation becomes observable. A failure keeps the run unattached.
	BeforeAttached func() error
	// Clock bounds the move picker's lone-escape window and the terminal input
	// timers (DECRQM ambiguity, paste framing, palette deadlines). A nil clock
	// uses the system clock.
	Clock ports.Clock
	// Theme retains terminal-reported colors across attachments. When set,
	// the worker queries the terminal palette and sends protocol.Theme; when
	// nil, replies are still stripped from input but no query is written.
	Theme *terminalThemeState
	// Clipboard reads images on remote attachments only.
	Clipboard ports.ClipboardReader
	// Tab is the exact tab a picker tab row committed; its zero value
	// attaches at session level.
	Tab attachmentTab
	// Tabs retains this client's committed tab per authority and session.
	Tabs *sessionTabMemory
	// EchoPredict selects predictive local echo on remote attachments.
	EchoPredict domain.EchoPredictMode
}

// sessionAttachmentWorker implements AttachmentWorker for one broker logical
// stream. It holds no stream or terminal of its own: everything arrives through
// Run's foreground for the duration of one run.
type sessionAttachmentWorker struct {
	cfg sessionAttachmentConfig
}

// newSessionAttachmentWorker builds the real typed-session attachment worker.
func newSessionAttachmentWorker(cfg sessionAttachmentConfig) (*sessionAttachmentWorker, error) {
	if err := cfg.SessionEnvironment.Validate(); err != nil {
		return nil, fmt.Errorf("client: invalid session environment: %w", err)
	}
	if !slices.Equal(cfg.Request.Env, cfg.SessionEnvironment.Env) {
		return nil, errors.New("client: session environment does not match request environment")
	}
	cfg.Request.Env = append([]string(nil), cfg.Request.Env...)
	cfg.SessionEnvironment = cfg.SessionEnvironment.Clone()
	if supervisorNil(cfg.Clock) {
		cfg.Clock = systemClock{}
	}
	return &sessionAttachmentWorker{cfg: cfg}, nil
}

// serverReceive is one server message or the terminal receive error.
type serverReceive struct {
	message protocol.ServerMessage
	err     error
}

// startServerReceive owns the single reader of the logical stream. It is
// bounded: it buffers one message and blocks on the next read, and the stream's
// Close contract unblocks the read. The returned stop channel releases the
// reader when the run ends, so a message the worker no longer reads can never
// pin it. The message channel closes after the terminal receive error.
func startServerReceive(stream ports.BrokerLogicalConnection) (<-chan serverReceive, chan struct{}) {
	out := make(chan serverReceive, 1)
	stop := make(chan struct{})
	go func() {
		defer close(out)
		for {
			message, err := stream.ReceiveServer()
			select {
			case out <- serverReceive{message: message, err: err}:
			case <-stop:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return out, stop
}

// Run drives Hello -> Welcome -> committed initial publication -> attached
// output until the stream ends or the context/deadline, the supervisor finalize
// signal, or the stream itself stops it. Every return path is a typed event;
// the supervisor stamps the granted token onto it.
func (w *sessionAttachmentWorker) Run(ctx context.Context, fg AttachmentForeground) AttachmentEvent {
	token := fg.Token()
	if ctx == nil {
		ctx = context.Background()
	}
	stream := fg.Stream()
	if supervisorNil(stream) {
		return AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: errAttachmentNoStream}
	}
	incoming, stopReceive := startServerReceive(stream)
	defer close(stopReceive)

	if err := w.sendHello(ctx, fg, stream); err != nil {
		return w.settle(ctx, fg, stream, token, err)
	}

	welcome, err := w.awaitServer(ctx, fg, incoming)
	if err != nil {
		return w.settle(ctx, fg, stream, token, err)
	}
	switch message := welcome.(type) {
	case protocol.Welcome:
		// Welcome is a promise, not attachment: the daemon still owes the
		// committed initial publication.
		if err := w.validateWelcome(message); err != nil {
			return AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: err}
		}
	case protocol.ErrorMsg:
		return AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: &ProtocolError{Code: message.Code, Text: message.Text}}
	default:
		return AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: fmt.Errorf("unexpected %T before welcome", welcome)}
	}

	state, initial, event := w.awaitInitialPublication(ctx, fg, stream, token, incoming)
	if event != nil {
		return *event
	}

	return w.pumpAttached(ctx, fg, stream, token, state, initial, incoming)
}

// awaitInitialPublication consumes server messages until the first valid full
// output frame is committed. It returns the output state to continue with and
// the committed frame, or a typed terminal event.
func (w *sessionAttachmentWorker) awaitInitialPublication(ctx context.Context, fg AttachmentForeground, stream ports.BrokerLogicalConnection, token AttachmentToken, incoming <-chan serverReceive) (outputApplyState, protocol.Output, *AttachmentEvent) {
	state := outputApplyState{}
	for {
		message, err := w.awaitServer(ctx, fg, incoming)
		if err != nil {
			event := w.settle(ctx, fg, stream, token, err)
			return state, protocol.Output{}, &event
		}
		switch typed := message.(type) {
		case protocol.Output:
			next, ok := state.next(typed)
			if !ok {
				event := AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: errAttachmentPublication}
				return state, protocol.Output{}, &event
			}
			if err := w.validatePublication(typed); err != nil {
				event := AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: err}
				return state, protocol.Output{}, &event
			}
			state = next
			w.noteCommitted(fg, state.context)
			// The frame transaction is the pre-attach publication: it commits the first
			// session bytes with the Connecting presentation and, through the foreground
			// shape rule, a public generation of zero. Attached is published only after
			// that write, flush, and commit succeeded.
			data := typed.Data
			if w.cfg.Capabilities.KittyGraphics {
				// The previous attachment's images are still on the terminal, and
				// its daemon's deletes are no longer read. One write with the first
				// frame: the old foreground is finalized, and every image this
				// daemon sends comes after.
				data = append([]byte(kittyDeleteAllImages), data...)
			}
			if err := fg.Output(state.uiContext(ports.UIContext{Generation: attachmentActionableGeneration(fg, token)}, ports.UIStatusConnecting), data); err != nil {
				event := AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: fmt.Errorf("publishing initial output: %w", err)}
				return state, protocol.Output{}, &event
			}
			if err := w.send(ctx, fg, stream, protocol.Ack{Epoch: state.epoch, State: state.state}); err != nil {
				event := w.settle(ctx, fg, stream, token, err)
				return state, protocol.Output{}, &event
			}
			// Attachment is the committed publication. Complete the deadline
			// boundary before presenting attached, so attached always implies the
			// handshake budget can no longer cancel the run.
			if w.cfg.BeforeAttached != nil {
				if err := w.cfg.BeforeAttached(); err != nil {
					event := AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: err}
					return state, protocol.Output{}, &event
				}
			}
			// A refused marker means the grant was revoked underneath us, so the
			// run ends as a failure.
			if !fg.MarkAttached() {
				event := AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: errAttachmentForegroundRevoked}
				return state, protocol.Output{}, &event
			}
			// The attached presentation is published last, once the committed frame and
			// the attached marker are in place. It carries the real action generation
			// with the same validated session identity and published boundary, and it
			// writes no bytes: the screen it commits is exactly the frame that just
			// drained.
			if err := fg.PublishAttached(state.uiContext(ports.UIContext{Generation: attachmentActionableGeneration(fg, token)}, ports.UIStatusAttached)); err != nil {
				event := AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: fmt.Errorf("publishing attached presentation: %w", err)}
				return state, protocol.Output{}, &event
			}
			return state, typed, nil
		case protocol.ErrorMsg:
			event := AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: &ProtocolError{Code: typed.Code, Text: typed.Text}}
			return state, protocol.Output{}, &event
		case protocol.Detached:
			// The daemon ended the attempt before publishing anything: it
			// never attached.
			event := AttachmentEvent{Token: token, Kind: AttachmentEventEnded}
			if typed.Reason == protocol.ReasonSessionKilled {
				event.Err = errSessionGone
			}
			return state, protocol.Output{}, &event
		default:
			// Everything else the daemon may publish before the initial frame
			// stays outside this slice's scope and is ignored.
		}
	}
}

// kittyDeleteAllImages deletes every image placed on the screen and frees its
// data (lowercase d=a would keep the data). Kitty scopes it to the current
// screen, so images on the user's main screen survive. q=2 suppresses replies.
const kittyDeleteAllImages = "\x1b_Ga=d,d=A,q=2\x1b\\"

type attachmentClientEvent struct {
	message protocol.ClientMessage
	input   *AttachmentInputEvent
	action  AttachmentLifecycleActionKind
}

// attachmentOverlay returns the optional overlay seam of fg, or nil.
func attachmentOverlay(fg AttachmentForeground) attachmentOverlayForeground {
	overlay, _ := fg.(attachmentOverlayForeground)
	return overlay
}

func (w *sessionAttachmentWorker) noteCommitted(fg AttachmentForeground, view protocol.ViewContext) {
	w.cfg.Tabs.remember(requestAuthority(w.cfg.Request), view.Route.Target, view.TabID)
	if overlay := attachmentOverlay(fg); overlay != nil {
		overlay.noteCommitted(view.Route.Target, view.TabID)
	}
}

var (
	errDetachToPicker = errors.New("client: detach to picker")
	errDetachAndExit  = errors.New("client: detach and exit")
	// errSessionGone marks the orderly end of an attachment whose session was
	// removed: its last shell exited, or it was killed.
	errSessionGone = errors.New("client: session gone")
)

// pendingDetached reads what is left of a stream whose write failed and returns
// the reason of the Detached message in it, if any. A lost stream has none.
func pendingDetached(stream ports.BrokerLogicalConnection, incoming <-chan serverReceive) (uint8, bool) {
	if stream.Err() != nil {
		return 0, false
	}
	// Closing keeps what was received and ends the reads after it.
	_ = stream.Close()
	for result := range incoming {
		if message, ok := result.message.(protocol.Detached); ok {
			return message.Reason, true
		}
	}
	return 0, false
}

// sessionGoneError is errSessionGone for a live attachment. switchingTo is the
// destination of an in-place switch the daemon had not completed on screen, if
// any: the removed session is then that one or the one last shown.
type sessionGoneError struct {
	switchingTo protocol.ExactSessionTarget
	// requested is the detach the user had asked for meanwhile, if any. It
	// decides where the client goes.
	requested error
}

func (e sessionGoneError) Error() string { return errSessionGone.Error() }
func (e sessionGoneError) Unwrap() []error {
	if e.requested == nil {
		return []error{errSessionGone}
	}
	return []error{errSessionGone, e.requested}
}

// pumpAttached publishes output and concurrently forwards the foreground's
// authorized input, latest geometry and explicit lifecycle decision.
func (w *sessionAttachmentWorker) pumpAttached(ctx context.Context, fg AttachmentForeground, raw ports.BrokerLogicalConnection, token AttachmentToken, state outputApplyState, initial protocol.Output, incoming <-chan serverReceive) (event AttachmentEvent) {
	pumpCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Every send while attached goes through the outbox so a stalled link
	// never blocks key handling, overlays, or painting.
	stream := newAttachmentOutbox(raw)
	defer stream.stop()
	outgoing := make(chan attachmentClientEvent)
	go pumpAttachmentInput(pumpCtx, fg, outgoing)
	go pumpAttachmentGeometry(pumpCtx, fg, outgoing)
	go pumpAttachmentLifecycle(pumpCtx, fg, outgoing)
	outputResetRequested := false
	overlay := attachmentOverlay(fg)
	var repaint <-chan struct{}
	var tabSelections <-chan domain.TabStableID
	var routeUpdates <-chan protocol.RecentRouteSnapshot
	var navigationReplies <-chan protocol.ClientMessage
	var inPlaceSwitches <-chan inPlaceSwitch
	if overlay != nil {
		repaint = overlay.overlayRepaint()
		tabSelections = overlay.tabSelections()
		routeUpdates = overlay.routeSnapshots()
		navigationReplies = overlay.navigationReplies()
		inPlaceSwitches = overlay.inPlaceSwitches()
	}
	var samePeerRequests uint64
	var samePeerSwitch *samePeerSwitchPending
	// requested is the end the user's detach leads to, once one was accepted.
	var requested *AttachmentEvent
	detached := func(reason uint8) AttachmentEvent {
		if requested != nil && reason != protocol.ReasonSessionKilled {
			return *requested
		}
		switch reason {
		case protocol.ReasonDetachToPicker:
			return attachmentLifecycleEnd(token, AttachmentDetachToPicker)
		case protocol.ReasonDetach:
			// The daemon confirmed the user's explicit detach request: the
			// client exits cleanly instead of falling back to the picker.
			return attachmentLifecycleEnd(token, AttachmentDetachAndExit)
		case protocol.ReasonSessionKilled:
			gone := sessionGoneError{}
			if samePeerSwitch != nil {
				gone.switchingTo = samePeerSwitch.target
			}
			if requested != nil {
				gone.requested = requested.Err
			}
			return AttachmentEvent{Token: token, Kind: AttachmentEventEnded, Err: gone}
		}
		return AttachmentEvent{Token: token, Kind: AttachmentEventEnded}
	}
	defer func() {
		// A write that failed because the daemon ended the stream must not
		// hide the reason it sent first.
		if stream.failure() == nil || ctx.Err() != nil {
			return
		}
		if reason, ok := pendingDetached(raw, incoming); ok {
			event = detached(reason)
			return
		}
		// The write failed and no loss was published, usually because the daemon
		// ended the stream without confirming the user's detach. The user still
		// leaves, as when a stalled link never takes the request (see
		// drainOutboxTimeout). A published loss is kept.
		if requested != nil && raw.Err() == nil && errors.Is(event.Err, stream.failure()) {
			event = *requested
		}
	}()
	// repaintOwed is set while a picker in-place switch replaced the closing
	// picker's repaint: if the source is kept after all, the worker still owes
	// the daemon that full repaint over the picker box.
	repaintOwed := false
	reportInPlace := func(seq uint64, outcome inPlaceOutcome) {
		if overlay != nil {
			overlay.reportInPlace(seq, outcome)
		}
	}
	// startSamePeer asks the daemon to move this attachment to target. seq is
	// the supervisor's choice, or zero for a daemon offer. A switch still in
	// flight is superseded: the newest navigation wins.
	newSamePeerRequest := func(target protocol.ExactSessionTarget, tab domain.TabStableID) (protocol.SamePeerSwitchRequest, bool) {
		request := protocol.SamePeerSwitchRequest{
			RequestID: samePeerRequests + 1, Target: target,
			PreferredTabID: w.cfg.Tabs.preferred(requestAuthority(w.cfg.Request), target, tab),
		}
		return request, request.Validate() == nil
	}
	startSamePeer := func(request protocol.SamePeerSwitchRequest, seq uint64) error {
		samePeerRequests = request.RequestID
		if seq != 0 {
			repaintOwed = true
		}
		if samePeerSwitch != nil {
			reportInPlace(samePeerSwitch.seq, inPlaceSuperseded)
		}
		samePeerSwitch = &samePeerSwitchPending{requestID: request.RequestID, target: request.Target, seq: seq}
		return w.send(ctx, fg, stream, request)
	}
	samePeerUI := attachmentSamePeerUI(fg)
	picker := &attachmentMovePicker{worker: w, fg: fg, overlay: overlay, stream: stream, size: w.cfg.Geometry.Size, move: newMovePickerOverlay(w.cfg.Color, w.cfg.Glyphs)}
	defer picker.stopEscape()
	echo := newAttachmentEcho(w, fg)
	defer echo.close()
	echo.seed(initial)
	input := newAttachmentInput(ctx, w, fg, stream, picker, echo)
	defer input.close()
	if err := input.start(ctx); err != nil {
		return w.settle(ctx, fg, stream, token, err)
	}
	// Hello declared the focus known at attach, for the first paint. The
	// reporter re-sends the current focus, which the daemon ignores when
	// unchanged, then every change. The pump records a focus report before it
	// delivers the input read with it, so flushing focus first keeps the
	// daemon's view in input order.
	focus := &focusReporter{state: attachmentTerminalFocus(fg)}
	sendFocus := func() error {
		if message, ok := focus.next(); ok {
			return w.send(ctx, fg, stream, message)
		}
		return nil
	}
	if err := sendFocus(); err != nil {
		return w.settle(ctx, fg, stream, token, err)
	}
	// A Ctrl held on its own shows the recent-session ranks.
	ctrl := newCtrlReporter(attachmentTerminalCtrl(fg), w.cfg.Clock)
	defer ctrl.stop()
	sendCtrl := func(message protocol.ModifierState, ok bool) error {
		if ok {
			return w.send(ctx, fg, stream, message)
		}
		return nil
	}
	// pending is the one undecided input delivery waiting on the outbox.
	var pending *pendingInputAck
	defer func() {
		if pending == nil {
			return
		}
		// Join the sender before deciding which input reached the carriage.
		// A written automation action remains OutcomeUnknown if teardown
		// prevents its UIFence receipt; acknowledging input is not proof
		// that the daemon processed the action.
		stream.join()
		if unsent := stream.unsentInput(pending.from, pending.mark); len(unsent) != 0 {
			fg.PreserveInput(unsent)
			return
		}
		fg.AckInput()
	}()
	// ackWritten commits pending once the outbox wrote it, then fences its
	// UI action after it.
	ackWritten := func() error {
		if pending == nil || stream.writtenCount() < pending.mark {
			return nil
		}
		actionID := pending.actionID
		pending = nil
		fg.AckInput()
		if actionID != 0 {
			return w.send(ctx, fg, stream, protocol.UIFence{ActionID: actionID})
		}
		return nil
	}
	// await makes the delivery just routed pending until the outbox wrote
	// every message accepted since from.
	await := func(from, actionID uint64) error {
		mark := stream.accepted()
		if mark == from {
			// Nothing was queued (an overlay consumed the keys), so there is
			// no write to wait for: an earlier stalled message must not hold
			// the overlay's next key.
			fg.AckInput()
			if actionID != 0 {
				return w.send(ctx, fg, stream, protocol.UIFence{ActionID: actionID})
			}
			return nil
		}
		pending = &pendingInputAck{from: from, mark: mark, actionID: actionID}
		return ackWritten()
	}
	for {
		// Failure also closes progress. Settle it before rearming that
		// channel, rather than spinning on an acknowledgement that cannot
		// advance.
		select {
		case <-stream.Failed():
			return w.settle(ctx, fg, stream, token, stream.failure())
		default:
		}
		var progress <-chan struct{}
		if pending != nil {
			progress = stream.Progress()
			if err := ackWritten(); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
			if pending == nil {
				progress = nil
			}
		}
		select {
		case <-focus.changed:
			if err := sendFocus(); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case <-ctrl.changed:
			if err := sendCtrl(ctrl.next()); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case <-ctrl.timerC():
			if err := sendCtrl(ctrl.due()); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case <-input.wake:
			if err := input.flush(ctx); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case <-input.markerC():
			if err := input.markerExpired(ctx, state); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case <-input.drain.c():
			if err := input.drainFired(ctx); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case <-input.completion.c():
			if err := input.completionFired(ctx); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case <-echo.tickC():
			if err := echo.ticked(); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case <-repaint:
			// An overlay released the terminal: the picker box is still on screen
			// and suppressed frames were never written, so ask the daemon for an
			// authoritative full repaint.
			if err := w.send(ctx, fg, stream, protocol.OutputResetRequest{}); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
			outputResetRequested = true
		case tab := <-tabSelections:
			// The picker overlay committed another tab of this session: switch
			// the attachment's view in place instead of reconnecting.
			if err := w.send(ctx, fg, stream, protocol.SelectTab{TabID: tab}); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case snapshot := <-routeUpdates:
			// The supervisor's route ledger changed: the serving daemon renders
			// the status-bar MRU, bells, and palette routes from it.
			if err := w.send(ctx, fg, stream, snapshot); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case reply := <-navigationReplies:
			if err := w.send(ctx, fg, stream, reply); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case next := <-inPlaceSwitches:
			// The supervisor committed another session on this daemon: ask it
			// to move this attachment there instead of reconnecting.
			request, ok := newSamePeerRequest(next.target, next.tab)
			if !ok {
				reportInPlace(next.seq, inPlaceRefused)
				continue
			}
			if err := startSamePeer(request, next.seq); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case <-picker.escape():
			picker.escapeFired()
			op, changed := picker.move.flush()
			if err := picker.applyOp(ctx, state, op, changed); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case result := <-incoming:
			if result.err != nil {
				return w.settle(ctx, fg, stream, token, result.err)
			}
			switch typed := result.message.(type) {
			case protocol.Output:
				next, ok := state.next(typed)
				if !ok {
					continue
				}
				state = next
				outputResetRequested = false
				if samePeerSwitch != nil && state.context.Route.Target == samePeerSwitch.target {
					// The in-place destination committed: its publication
					// settles the action that caused the switch.
					reportInPlace(samePeerSwitch.seq, inPlaceArrived)
					samePeerSwitch = nil
					repaintOwed = false
					if samePeerUI != nil {
						samePeerUI.uiSamePeerArrived()
					}
				}
				w.noteCommitted(fg, state.context)
				if err := echo.beforeOutput(typed); err != nil {
					return w.settle(ctx, fg, stream, token, err)
				}
				if err := fg.Output(state.uiContext(ports.UIContext{Generation: attachmentActionableGeneration(fg, token)}, ports.UIStatusAttached), typed.Data); err != nil {
					return AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: fmt.Errorf("publishing output: %w", err)}
				}
				// The guesses go on top of the frame just written.
				if err := echo.output(typed); err != nil {
					return w.settle(ctx, fg, stream, token, err)
				}
				if err := w.send(ctx, fg, stream, protocol.Ack{Epoch: state.epoch, State: state.state}); err != nil {
					return w.settle(ctx, fg, stream, token, err)
				}
			case protocol.UIViewUpdate:
				next, accepted, needsReset := state.nextView(typed)
				if needsReset && !outputResetRequested {
					if err := w.send(ctx, fg, stream, protocol.OutputResetRequest{}); err != nil {
						return w.settle(ctx, fg, stream, token, err)
					}
					outputResetRequested = true
				}
				if !accepted {
					continue
				}
				state = next
				w.noteCommitted(fg, state.context)
				if err := fg.Output(state.uiContext(ports.UIContext{Generation: attachmentActionableGeneration(fg, token)}, ports.UIStatusAttached), nil); err != nil {
					return AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: fmt.Errorf("publishing view update: %w", err)}
				}
			case protocol.UIReceipt:
				attachmentUIReceipt(fg, typed)
			case protocol.PickerOffer:
				if err := picker.offer(ctx, typed); err != nil {
					return w.settle(ctx, fg, stream, token, err)
				}
			case protocol.PickerSnapshot:
				if err := picker.snapshot(ctx, state, typed); err != nil {
					return w.settle(ctx, fg, stream, token, err)
				}
			case protocol.PickerClosed:
				picker.closed(typed.InteractionID)
			case protocol.AttachTarget:
				if typed.SamePeer && typed.ExactTarget != nil {
					// An endpoint-empty offer on this very connection: confirm
					// it and the daemon moves this attachment in place.
					request, ok := newSamePeerRequest(*typed.ExactTarget, typed.PreferredTabID)
					if !ok {
						continue
					}
					if samePeerUI != nil {
						samePeerUI.uiFollowSamePeer(typed.CauseActionID)
					}
					if err := startSamePeer(request, 0); err != nil {
						return w.settle(ctx, fg, stream, token, err)
					}
					continue
				}
				if overlay != nil {
					overlay.requestNavigation(typed)
				}
			case protocol.SamePeerSwitchFailure:
				// The daemon refused the confirmed switch and kept the source.
				if samePeerSwitch != nil && typed.RequestID == samePeerSwitch.requestID {
					if samePeerSwitch.seq != 0 {
						// The supervisor falls back to a fresh attachment; the
						// action it follows settles there.
						reportInPlace(samePeerSwitch.seq, inPlaceRefused)
					} else {
						if samePeerUI != nil {
							samePeerUI.uiSamePeerFailed()
						}
						if repaintOwed {
							// No swap follows: the source stays, under what is
							// left of the picker box.
							repaintOwed = false
							if err := w.send(ctx, fg, stream, protocol.OutputResetRequest{}); err != nil {
								return w.settle(ctx, fg, stream, token, err)
							}
							outputResetRequested = true
						}
					}
					samePeerSwitch = nil
				}
			case protocol.RouteNavigationAction, protocol.RouteCreateSessionAction:
				// The daemon asks the client to navigate: the supervisor
				// resolves it through the broker catalogue.
				if overlay != nil {
					overlay.requestNavigation(typed)
				}
			case protocol.ErrorMsg:
				return AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: &ProtocolError{Code: typed.Code, Text: typed.Text}}
			case protocol.Detached:
				return detached(typed.Reason)
			}
		case event := <-outgoing:
			if event.input != nil && event.input.Err != nil {
				fg.PreserveInput(event.input.Data)
				return w.settle(ctx, fg, stream, token, event.input.Err)
			}
			if event.input != nil {
				if err := sendFocus(); err != nil {
					fg.PreserveInput(event.input.Data)
					return w.settle(ctx, fg, stream, token, err)
				}
			}
			if event.input != nil && event.input.actionID == 0 {
				// A physical read: replies are stripped and ordinary bytes
				// reach the overlay or the session inside read.
				from := stream.accepted()
				if err := input.read(ctx, state, event.input.Data); err != nil {
					// Part of the read may already be delivered or held, so
					// it is committed rather than replayed.
					fg.AckInput()
					return w.settle(ctx, fg, stream, token, err)
				}
				if err := await(from, 0); err != nil {
					return w.settle(ctx, fg, stream, token, err)
				}
				continue
			}
			if event.input != nil {
				// A driver batch: bytes held for disambiguation go first.
				if err := input.flushHeld(ctx, state); err != nil {
					fg.PreserveInput(event.input.Data)
					return w.settle(ctx, fg, stream, token, err)
				}
				consumed, supervised, err := picker.consumeInput(ctx, state, *event.input)
				if err != nil {
					fg.PreserveInput(event.input.Data)
					return w.settle(ctx, fg, stream, token, err)
				}
				if consumed {
					// The overlay owned these bytes: nothing reaches the session.
					// A move-picker action still fences through the daemon so it
					// completes after the overlay applied it; the supervisor
					// settles a navigation-picker action itself.
					fg.AckInput()
					if event.input.actionID != 0 && !supervised {
						if err := w.send(ctx, fg, stream, protocol.UIFence{ActionID: event.input.actionID}); err != nil {
							return w.settle(ctx, fg, stream, token, err)
						}
					}
					continue
				}
				event.message = protocol.Input{InputSeq: input.nextSeq(), ActionID: event.input.actionID, Data: append([]byte(nil), event.input.Data...)}
			}
			if event.action != 0 {
				requested = new(attachmentLifecycleEnd(token, event.action))
			}
			if resize, ok := event.message.(protocol.Resize); ok {
				if err := echo.resized(resize.Size); err != nil {
					return w.settle(ctx, fg, stream, token, err)
				}
				if err := picker.resize(ctx, state, resize.Size); err != nil {
					return w.settle(ctx, fg, stream, token, err)
				}
			}
			from := stream.accepted()
			if err := w.send(ctx, fg, stream, event.message); err != nil {
				if event.input != nil {
					fg.PreserveInput(event.input.Data)
				}
				return w.settle(ctx, fg, stream, token, err)
			}
			if event.input != nil {
				// The delivery stays undecided until the outbox wrote it, so
				// a link failure preserves it for the next attempt exactly as
				// a failed synchronous send did. The pump hands out no newer
				// delivery meanwhile, which bounds queued input.
				if err := await(from, event.input.actionID); err != nil {
					return w.settle(ctx, fg, stream, token, err)
				}
				if message, ok := event.message.(protocol.Input); ok {
					if err := echo.input(message.InputSeq, message.Data); err != nil {
						return w.settle(ctx, fg, stream, token, err)
					}
				}
			}
			if event.action != 0 {
				// The lifecycle message must reach the daemon before the
				// supervisor closes the stream.
				if err := w.drainOutbox(ctx, fg, stream); err != nil {
					return w.settle(ctx, fg, stream, token, err)
				}
				return *requested
			}
		case <-progress:
			if err := ackWritten(); err != nil {
				return w.settle(ctx, fg, stream, token, err)
			}
		case <-stream.Failed():
			return w.settle(ctx, fg, stream, token, stream.failure())
		case <-ctx.Done():
			return w.settle(ctx, fg, stream, token, ctx.Err())
		case <-fg.Done():
			return w.settle(ctx, fg, stream, token, errAttachmentForegroundRevoked)
		}
	}
}

// pendingInputAck is an input delivery whose messages the outbox accepted but
// has not written yet: accepted messages numbered (from, mark].
type pendingInputAck struct {
	from     uint64
	mark     uint64
	actionID uint64
}

// attachmentLifecycleEnd gives local and daemon-triggered lifecycle actions
// the same settlement path: drain/revoke foreground before publishing picker.
func attachmentLifecycleEnd(token AttachmentToken, action AttachmentLifecycleActionKind) AttachmentEvent {
	err := errDetachToPicker
	if action == AttachmentDetachAndExit {
		err = errDetachAndExit
	}
	return AttachmentEvent{Token: token, Kind: AttachmentEventEnded, Err: err}
}

type attachmentUIForeground interface {
	actionableGeneration() uint64
	uiReceipt(protocol.UIReceipt)
}

func attachmentActionableGeneration(fg AttachmentForeground, token AttachmentToken) uint64 {
	if ui, ok := fg.(attachmentUIForeground); ok {
		return ui.actionableGeneration()
	}
	return token.Generation
}

func attachmentUIReceipt(fg AttachmentForeground, receipt protocol.UIReceipt) {
	if ui, ok := fg.(attachmentUIForeground); ok {
		ui.uiReceipt(receipt)
	}
}

// attachmentSamePeerForeground is the optional UI seam of an in-place
// same-peer switch: the attachment survives, so the driver action that caused
// the offer settles on the destination's first committed output.
type attachmentSamePeerForeground interface {
	uiFollowSamePeer(actionID uint64)
	uiSamePeerArrived()
	uiSamePeerFailed()
}

func attachmentSamePeerUI(fg AttachmentForeground) attachmentSamePeerForeground {
	ui, _ := fg.(attachmentSamePeerForeground)
	return ui
}

// samePeerSwitchPending is the one confirmed same-peer switch awaiting its
// destination output or the daemon's refusal.
type samePeerSwitchPending struct {
	requestID uint64
	target    protocol.ExactSessionTarget
	// seq is the supervisor's in-place choice this switch carries out, zero
	// for a daemon offer. A nonzero seq reports its outcome to the supervisor.
	seq uint64
}

// pumpAttachmentInput forwards each authorized delivery to the attached loop.
// The loop decides whether an overlay owns it or it becomes session Input, and
// sequences only the deliveries that actually reach the session.
func pumpAttachmentInput(ctx context.Context, fg AttachmentForeground, out chan<- attachmentClientEvent) {
	for {
		event, ok := fg.Input(ctx)
		if !ok {
			return
		}
		if event.Err != nil {
			select {
			case out <- attachmentClientEvent{input: &event}:
			case <-ctx.Done():
				fg.PreserveInput(event.Data)
			}
			return
		}
		copyEvent := event
		select {
		case out <- attachmentClientEvent{input: &copyEvent}:
		case <-ctx.Done():
			fg.PreserveInput(event.Data)
			return
		}
	}
}

func pumpAttachmentGeometry(ctx context.Context, fg AttachmentForeground, out chan<- attachmentClientEvent) {
	for {
		geometry, ok := fg.Resize(ctx)
		if !ok {
			return
		}
		geometry = geometry.NormalizePixels()
		select {
		case out <- attachmentClientEvent{message: protocol.Resize{Size: geometry.Size, PixelWidth: geometry.PixelWidth, PixelHeight: geometry.PixelHeight}}:
		case <-ctx.Done():
			return
		}
	}
}

func pumpAttachmentLifecycle(ctx context.Context, fg AttachmentForeground, out chan<- attachmentClientEvent) {
	action, ok := fg.Lifecycle(ctx)
	if !ok {
		return
	}
	select {
	case out <- attachmentClientEvent{message: protocol.Detach{}, action: action}:
	case <-ctx.Done():
		return
	}
}

func (w *sessionAttachmentWorker) validateWelcome(welcome protocol.Welcome) error {
	if welcome.CommittedIdentity != nil {
		return w.validateIdentity("welcome", welcome.CommittedIdentity.Target)
	}
	if (w.cfg.Request.Admission == ports.BrokerAdmissionCreateNamed || w.cfg.Request.Admission == ports.BrokerAdmissionAttachNamed) && welcome.SessionName != w.cfg.Request.Name {
		return &AttachmentIdentityError{Stage: "welcome", Got: protocol.ExactSessionTarget{SessionName: welcome.SessionName}, Name: w.cfg.Request.Name}
	}
	return nil
}

func (w *sessionAttachmentWorker) validatePublication(output protocol.Output) error {
	if output.Context == nil {
		return errAttachmentPublication
	}
	return w.validateIdentity("initial publication", output.Context.Route.Target)
}

func (w *sessionAttachmentWorker) validateIdentity(stage string, got protocol.ExactSessionTarget) error {
	request := w.cfg.Request
	switch request.Admission {
	case ports.BrokerAdmissionExact:
		if got != request.Target {
			return &AttachmentIdentityError{Stage: stage, Want: request.Target, Got: got}
		}
	case ports.BrokerAdmissionCreateNamed, ports.BrokerAdmissionAttachNamed:
		if got.SessionName != request.Name {
			return &AttachmentIdentityError{Stage: stage, Got: got, Name: request.Name}
		}
	}
	return nil
}

// sendHello sends the typed Hello derived from the exact opened request.
func (w *sessionAttachmentWorker) sendHello(ctx context.Context, fg AttachmentForeground, stream ports.BrokerLogicalConnection) error {
	hello := w.hello(stream)
	hello.TerminalFocus = attachmentTerminalFocus(fg).Focus()
	return w.send(ctx, fg, stream, hello)
}

// hello builds the Hello the daemon expects for exactly one opened request. No
// endpoint, route, or resume token is invented: an exact request attaches, a
// named request creates, and an ephemeral request is ephemeral.
func (w *sessionAttachmentWorker) hello(stream ports.BrokerLogicalConnection) protocol.Hello {
	request := w.cfg.Request
	geometry := w.cfg.Geometry.NormalizePixels()
	var environmentPolicy protocol.EnvironmentPolicy
	var cwd string
	var env []string
	switch w.cfg.SessionEnvironment.Provenance {
	case SessionEnvironmentLocalCLI, SessionEnvironmentLocalPicker:
		environmentPolicy = protocol.EnvironmentPolicyClientOwned
		cwd = w.cfg.SessionEnvironment.Cwd
		env = append([]string(nil), request.Env...)
	case SessionEnvironmentRemote:
		environmentPolicy = protocol.EnvironmentPolicyDaemonOwned
	default:
		environmentPolicy = protocol.EnvironmentPolicyDaemonOwned
	}
	hello := protocol.Hello{
		Version:     protocol.Version,
		Intent:      protocol.IntentAttach,
		ClientID:    w.cfg.ClientID,
		Size:        geometry.Size,
		PixelWidth:  geometry.PixelWidth,
		PixelHeight: geometry.PixelHeight,
		TermEnv:     w.cfg.TermEnv,
		Cwd:         cwd,
		Color:       w.cfg.Color,
		// A remote attach reaches the terminal through this client, so both
		// declarations describe this client's outer terminal.
		KittyDirectGraphics: w.cfg.Capabilities.KittyGraphics,
		KittyKeyboard:       w.cfg.Capabilities.KittyKeyboard,
		MaxOutputInFlight:   requestedOutputWindow(stream),
		Env:                 env,
		EnvironmentPolicy:   environmentPolicy,
		Remote:              !request.Local,
	}
	if request.Local {
		hello.ClientPID = w.cfg.PID
	}
	switch request.Admission {
	case ports.BrokerAdmissionExact:
		target := request.Target
		hello.Intent = protocol.IntentAttach
		hello.ExactTarget = &target
		// protocol.ValidateHello requires Name to equal the exact target's
		// session name, and the daemon's exact-target routing compares it too, so
		// the name is carried rather than left empty. It is copied from the
		// request's own validated target, never invented.
		hello.Name = target.SessionName
		switch {
		case w.cfg.Tab.stopped != nil && !request.Local:
			// A stopped remote tab is restored through its exact selector.
			selector := *w.cfg.Tab.stopped
			hello.SessionTarget = &selector
		default:
			hello.PreferredTabID = w.cfg.Tabs.preferred(requestAuthority(request), target, w.cfg.Tab.preferred)
		}
	case ports.BrokerAdmissionCreateNamed:
		hello.Intent = protocol.IntentNew
		hello.Name = request.Name
	case ports.BrokerAdmissionAttachNamed:
		// The daemon resolves the name, restoring it if needed.
		hello.Intent = protocol.IntentAttach
		hello.Name = request.Name
	case ports.BrokerAdmissionCreateEphemeral:
		hello.Intent = protocol.IntentEphemeral
	}
	return hello
}

// send sends one client message while the run is still live. If cancellation
// wins a blocked send, closing the stream interrupts the carriage and the
// worker joins the send before returning, so no per-send goroutine is leaked.
func (w *sessionAttachmentWorker) send(ctx context.Context, fg AttachmentForeground, stream ports.BrokerLogicalConnection, message protocol.ClientMessage) error {
	if outbox, ok := stream.(*attachmentOutbox); ok {
		// Enqueue returns at once unless the outbox is full, and then still
		// honours cancellation, so no helper goroutine is needed.
		err := outbox.enqueue(ctx, fg.Done(), message)
		if errors.Is(err, errAttachmentForegroundRevoked) || (ctx.Err() != nil && errors.Is(err, ctx.Err())) {
			_ = outbox.Close()
		}
		return err
	}
	sent := make(chan error, 1)
	go func() { sent <- stream.SendClient(message) }()
	select {
	case err := <-sent:
		return err
	case <-ctx.Done():
		_ = stream.Close()
		<-sent
		return ctx.Err()
	case <-fg.Done():
		_ = stream.Close()
		<-sent
		return errAttachmentForegroundRevoked
	}
}

// drainOutboxTimeout bounds how long a lifecycle exit waits for queued
// messages on a stalled link. Past it the client leaves anyway; the daemon
// parks the attachment when the detach never arrives.
const drainOutboxTimeout = 2 * time.Second

// drainOutbox waits until every queued message was written, the bound
// elapses, or the run ends.
func (w *sessionAttachmentWorker) drainOutbox(ctx context.Context, fg AttachmentForeground, outbox *attachmentOutbox) error {
	timer := w.cfg.Clock.NewTimer(drainOutboxTimeout)
	defer stopSupervisorTimer(timer)
	select {
	case <-timer.C():
		return nil
	case <-outbox.Idle():
		return outbox.failure()
	case <-outbox.Failed():
		return outbox.failure()
	case <-ctx.Done():
		_ = outbox.Close()
		return ctx.Err()
	case <-fg.Done():
		_ = outbox.Close()
		return errAttachmentForegroundRevoked
	}
}

// awaitServer waits for the next server message while the run is live.
func (w *sessionAttachmentWorker) awaitServer(ctx context.Context, fg AttachmentForeground, incoming <-chan serverReceive) (protocol.ServerMessage, error) {
	select {
	case result := <-incoming:
		if result.err != nil {
			return nil, result.err
		}
		return result.message, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-fg.Done():
		return nil, errAttachmentForegroundRevoked
	}
}

// settle classifies a stopping cause into the correct typed event. A cancelled
// context is the supervisor's own deadline/teardown, a published stream cause
// is a loss, a bare EOF is an orderly end, and anything else is a protocol or
// application failure on the stream.
func (w *sessionAttachmentWorker) settle(ctx context.Context, fg AttachmentForeground, stream ports.BrokerLogicalConnection, token AttachmentToken, err error) AttachmentEvent {
	if ctxErr := ctx.Err(); ctxErr != nil {
		if errors.Is(context.Cause(ctx), ErrClientClosed) {
			w.sendClosed(stream)
		}
		return AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: errors.Join(ctxErr, err)}
	}
	if cause := streamErr(stream); cause != nil {
		return AttachmentEvent{Token: token, Kind: AttachmentEventLost, Err: cause}
	}
	if errors.Is(err, io.EOF) {
		return AttachmentEvent{Token: token, Kind: AttachmentEventEnded, Err: err}
	}
	if err != nil {
		return AttachmentEvent{Token: token, Kind: AttachmentEventFailed, Err: err}
	}
	return AttachmentEvent{Token: token, Kind: AttachmentEventEnded}
}

// sendClosed makes a best-effort, bounded attempt to tell the daemon that this
// client process is ending. It bypasses send's cancellation because the run
// context is already done; the daemon parks the attachment if it never arrives.
func (w *sessionAttachmentWorker) sendClosed(stream ports.BrokerLogicalConnection) {
	if supervisorNil(stream) {
		return
	}
	if outbox, ok := stream.(*attachmentOutbox); ok {
		// Bypass the queue: the run is ending and its sender stops with it.
		outbox.stop()
		stream = outbox.BrokerLogicalConnection
	}
	sent := make(chan error, 1)
	go func() { sent <- stream.SendClient(protocol.Detach{Closed: true}) }()
	timer := w.cfg.Clock.NewTimer(closedDetachTimeout)
	defer stopSupervisorTimer(timer)
	select {
	case <-sent:
	case <-timer.C():
	}
}

// streamErr reads the logical stream's stable terminal cause without treating a
// nil stream as a failure.
func streamErr(stream ports.BrokerLogicalConnection) error {
	if supervisorNil(stream) {
		return nil
	}
	return stream.Err()
}

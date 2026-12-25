// Package daemon holds vev's server-side session multiplexer use case.
//
// Lock ordering: never acquire sendMu or session/daemon locks while holding a
// pane lock. Coordinator callbacks and timer methods run without coordinator.mu;
// see the lock-specific comments on attachedClient and renderCoordinator.
// Attachment lifecycle gates order after daemon, session, routing, coordinator,
// and pane locks: a daemon or session owner may briefly take one
// lifecycle.mu to observe committed activity (see
// sessionInteractivelyAttachedLocked), but must never freeze, drain, or wait on
// a gate while holding any architecture lock. Freeze/drain always runs with
// every architecture lock released.
//
// session.liveMu serializes repointing a session's live sockets (see
// live_sockets.go). It is held across filesystem I/O and takes only session.mu
// inside it, so it must never be acquired while holding d.mu, a session, tab, or
// pane lock. Creating a session links its sockets under d.mu without liveMu:
// the session is not yet published.
//
// Daemon-level gate order is moveLifecycleMu before d.mu: reserveMoveLifecycles
// holds moveLifecycleMu while taking d.mu to reserve the KillAll purge-gate
// counter, and releaseMoveAdmissionLocked does the same while releasing it.
// closeMoveLifecycles deliberately drops moveLifecycleMu before taking d.mu, so
// no path holds d.mu and then waits on moveLifecycleMu. Consequently
// moveLifecycleReservation.Release must never be called with d.mu held: it takes
// moveLifecycleMu first, releases both the move-gate and purge-gate reservations
// in that order, and only then drops moveLifecycleMu.
//
// Snapshot worker locks (snapshotWorker in snapshot_worker_state.go):
// snapshotWorker.mu (d.snapshots.mu) is a leaf with respect to d.mu and the
// session (mu), tab, and pane locks: no path acquires any of them while holding
// it, and the capture, queue, and worker code never takes d.mu. The only nested
// acquisition is a session's snapshotMu inside it (enqueueFinalSnapshotCapture
// finishes a replaced capture), so snapshotMu holders must release snapshotMu
// before taking snapshotWorker.mu, as finishSnapshotCapture does. That nested
// finishSnapshotCapture(replaced, false) cannot re-enter snapshotWorker.mu:
// final-queue captures are never normalWorkerAdmitted, and succeeded=false
// suppresses the forced-successor scheduling path.
// snapshotWorker.noticeMu guards the active persistence-failure signature; it
// is a leaf and is never held together with snapshotWorker.mu. Restoration
// takes d.mu only outside snapshotWorker.mu.
//
// paletteHistory.mu guards the daemon-wide recent-command list. It is a leaf:
// it is only held to copy or rewrite that slice, never while calling out.
//
// purgeAllMu serializes whole KillAll purges (purgeAllSessions). It is the
// outermost daemon-level lock on that path: the owner takes d.mu (briefly, to
// open and close the purge admission gate) and later per-session teardown locks
// while holding it. No path acquires purgeAllMu while holding d.mu,
// moveLifecycleMu, a session lock, or a pane lock. It is not an admission gate;
// admission is the d.mu-guarded purgeAdmission* state.
//
// attnMu guards the animation tick and pulse settlement. It is a leaf:
// callers never acquire other locks while holding it.
//
// Agent activity (agent_activity.go) adds no lock. The scheduler goroutine
// owns every pane and tab activity record and is the only writer of each
// tab's immutable agentState snapshot and of the per-lifecycle session index
// (agentActivityScheduler.sessions), which status composition, the picker,
// and the animator Load. The PTY read path, pane teardown, config reload,
// session naming, and paint acknowledgements reach it through atomic flags
// and non-blocking channel sends. The scheduler is the only writer of each
// pane's agentOwned flag, which the PTY effects path Loads to defer terminal
// BELs from panes with an identified agent by setting the pane's pendingBell;
// the scheduler alone clears pendingBell when it resolves the bell. The
// scheduler takes pane.mu only to copy screen rows; d.mu, session.mu, tab.mu,
// or an attachment's routeMu only to read sessions, lifecycles, attachments,
// pane lists, which panes a tab draws, or route entries, one at a time, except
// through noteAttention (session.mu → viewMu, as on the PTY path); and never
// paints itself: it requests repaints and pokes the animator, as
// noteAttention does.
//
// Naming rule for the Locked suffix: on a Daemon method (or a free function
// taking a Daemon-owned structure) a ...Locked suffix means the caller holds
// d.mu. On a method of any other type, it means the caller holds that
// receiver's own mutex (session.mu, tab.mu, pane.mu, and so on). Whenever a
// ...Locked function instead requires a different lock (for example
// overlayRuntime.copyMu, snapshotWorker.mu, moveLifecycleMu, or
// barScriptState.mu), its doc comment names that lock explicitly.
package daemon

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/keys"
	"bnema.dev/vev/internal/usecase/mouse"
	themeui "bnema.dev/vev/internal/usecase/theme"
)

type transportSnapshot struct {
	transport   ports.ServerConnection
	incarnation uint64
}

// appliedTheme is the single immutable chrome snapshot consumed by rendering.
// Resolved derives from the client's report (attachedClient.clientTheme) and the
// configured policy. Generation changes whenever either one does.
type appliedTheme struct {
	Resolved   themeui.ResolvedTheme
	Generation uint64
}

type attachedClient struct {
	tr ports.ServerConnection
	// detachedNotice is set when a teardown removed this attachment and still
	// owes its client a Detached message; it closes once that was sent. Guarded
	// by linkMu.
	detachedNotice         chan struct{}
	transportIncarnation   uint64
	output                 *attachmentOutput
	overlays               *overlayRuntime
	overlayOnce            sync.Once
	clientID               [16]byte
	terminalCapabilities   terminalcap.Capabilities
	navigationCapabilities protocol.NavigationCapabilities
	// lifecycle is the sole authority for attachment capability publication,
	// effect admission, transition freeze/drain, and connection generation.
	lifecycle     attachmentLifecycle
	resumeCapable bool
	resumeToken   uint64
	// resumeClaimToken is non-zero only between a parked resume claim and its
	// successful Welcome. It lets a failed pre-claim handshake restore the old
	// credential instead of consuming it.
	resumeClaimToken uint64
	parked           bool
	// echoAck is the newest client InputSeq applied at least echoAckDelay ago;
	// echo owns its updates.
	echoAck atomic.Uint64
	echo    echoAckTracker
	// focus holds the domain.TerminalFocus the client last reported. It is an
	// atomic so any daemon path reads it without taking a lock; see
	// terminalFocus.
	focus atomic.Uint32
	// ctrlHeld is whether the client last reported Ctrl held on its own; the
	// status bar then shows recent-session ranks.
	ctrlHeld atomic.Bool
	// clientPID is the local client process from Hello, 0 when remote. It is
	// atomic because a resume replaces it while bar scripts read it.
	clientPID atomic.Uint32
	// clientEnv is the immutable client-owned environment from the latest
	// Hello, or nil when the daemon owns the environment (remote). A resume
	// replaces it, so a remote resume of a local attachment clears it. Session
	// handoffs refresh the target from it. Atomic because a resume replaces it
	// while handoffs read it.
	clientEnv atomic.Pointer[[]string]
	// prepareFailureFallback prevents a direct fallback paint from recursively
	// reporting the same failed prepare through its notice repaint. It is only
	// needed while no render coordinator is installed.
	prepareFailureFallback atomic.Bool
	// render is the attachment's composition state. Only touched under sendMu.
	render attachmentRenderState
	// sizeMu lets shared-geometry snapshots read attachment windows without
	// waiting behind a blocked transport send.
	sizeMu   sync.RWMutex
	geometry domain.Geometry // controlling-terminal geometry for this Attachment
	keys     *keys.Router
	// view is attachment-local navigation state. It is never inferred from a
	// session-wide active tab, so multiple attachments can observe different
	// tabs and panes without changing shared session ownership.
	viewMu sync.Mutex
	view   attachmentView
	// markArrivalPending is guarded by viewMu; publication records arrivals, paint consumes them.
	markArrivalPending         bool
	sess                       Guarded[*session]
	mouseScan                  mouse.Scanner
	themeMu                    sync.Mutex
	clientTheme                themeui.TerminalColors
	appliedTheme               appliedTheme
	renderStages               renderStageHooks // optional render and handoff observability hooks
	linkMu                     sync.Mutex
	sendMu                     sync.Mutex
	afterFrame                 afterFrameQueue
	routeMu                    sync.RWMutex
	routeSnapshot              protocol.RecentRouteSnapshot
	pendingRouteIdentity       bool
	drawnHistory               drawnRouteHistory // guarded by routeMu
	samePeerOfferMu            sync.Mutex
	samePeerOffer              *protocol.ExactSessionTarget
	routeAttentionSubscription protocol.RouteAttentionSubscription
	routeSubscriptionTransport transportSnapshot
	routeObservationAfter      map[protocol.RouteAttentionTarget]time.Time
	// routeCreatedCore is the session this attachment has just created, set
	// before the attachment is published to it so that publishing it does not
	// count as an adoption. d.mu guards it.
	routeCreatedCore *sessionCore
	// routeCreatedSession marks a session created by this attachment's route.
	// A handshake that never commits Welcome must tear down that exact empty
	// session, while an attachment routed to an existing session must not.
	routeCreatedSession bool
	// routeSessionPurge distinguishes a brand-new session from a restored
	// stopped session when failed-handshake cleanup removes the live instance.
	routeSessionPurge bool
	// beforeAttachmentCapabilityValidation is a deterministic lifecycle-race Seam
	// used only by package tests.
	beforeAttachmentCapabilityValidation func()
}

type cursorOut struct {
	valid    bool
	hidden   bool
	row      int
	col      int
	style    int
	hasStyle bool
}

// pendingByteTimer is retained for overlay input timers. Resize timing belongs
// exclusively to renderCoordinator.
type pendingByteTimer struct {
	timer ports.Timer
	done  chan struct{}
}

func (p *pendingByteTimer) retain(clock ports.Clock, delay time.Duration, onFire func(ports.Timer)) {
	p.timer = clock.NewTimer(delay)
	p.done = make(chan struct{})
	go func(timer ports.Timer, done <-chan struct{}) {
		select {
		case <-timer.C():
		case <-done:
			return
		}
		onFire(timer)
	}(p.timer, p.done)
}

func (p *pendingByteTimer) stop() {
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
	if p.done != nil {
		close(p.done)
		p.done = nil
	}
}

func (ac *attachedClient) initOverlays() {
	ac.overlayOnce.Do(func() { ac.overlays = newOverlayRuntime(ac) })
}

func (ac *attachedClient) sizeSnapshot() domain.Size {
	if ac == nil {
		return domain.Size{}
	}
	ac.sizeMu.RLock()
	defer ac.sizeMu.RUnlock()
	return ac.geometry.Size
}

func (ac *attachedClient) setSize(size domain.Size) {
	if ac == nil {
		return
	}
	ac.sizeMu.Lock()
	ac.geometry.Size = size
	ac.geometry = ac.geometry.NormalizePixels()
	ac.sizeMu.Unlock()
}

func (ac *attachedClient) geometrySnapshot() domain.Geometry {
	if ac == nil {
		return domain.Geometry{}
	}
	ac.sizeMu.RLock()
	defer ac.sizeMu.RUnlock()
	if ac.geometry.Valid() {
		return ac.geometry
	}
	// Pixels only describe a valid cell size; never hand them out without one.
	return domain.Geometry{Size: ac.geometry.Size}
}

func (ac *attachedClient) setGeometry(geometry domain.Geometry) {
	if ac == nil {
		return
	}
	geometry = geometry.NormalizePixels()
	ac.sizeMu.Lock()
	ac.geometry = geometry
	ac.sizeMu.Unlock()
}

// currentSession returns the attachment's owning local session.
func (ac *attachedClient) currentSession() *session {
	if ac == nil {
		return nil
	}
	return ac.sess.Get()
}

// currentAttachmentSession is the explicit ownership-boundary alias used by
// transition and rendering paths.
func (ac *attachedClient) currentAttachmentSession() *session {
	return ac.currentSession()
}

func (ac *attachedClient) setSession(sess *session) {
	previous := ac.sess.Get()
	ac.sess.Set(sess)
	if previous != sess || sess == nil {
		ac.clearDrawnHistory()
		ac.viewMu.Lock()
		ac.markArrivalPending = sess != nil
		ac.viewMu.Unlock()
	}
}

// pruneCaptureFrames releases the capture scratch and the snapshots of panes
// that have left their owner.
// Callers must not hold daemon, session, tab, or pane locks.
func (ac *attachedClient) pruneCaptureFrames(panes ...*pane) {
	if ac == nil || len(panes) == 0 {
		return
	}
	ac.sendMu.Lock()
	ac.render.forgetPanes(panes...)
	ac.sendMu.Unlock()
}

// clearCaptureFrames releases the capture scratch and all pane snapshots when
// the attachment no longer owns a session.
func (ac *attachedClient) clearCaptureFrames() {
	if ac == nil {
		return
	}
	ac.sendMu.Lock()
	ac.render.forgetAllPanes()
	ac.render.releaseCapture()
	ac.sendMu.Unlock()
}

func (ac *attachedClient) getAppliedTheme() appliedTheme {
	ac.themeMu.Lock()
	defer ac.themeMu.Unlock()
	applied := ac.appliedTheme
	if applied.Generation == 0 {
		// An unattached client has no terminal report yet. Reuse the static
		// neutral cache rather than resolving from a render path.
		applied.Resolved = themeui.ResolvedTheme{Styles: fallbackStylesFor(ac.terminalCapabilities.Color)}
	}
	return applied
}

func (ac *attachedClient) getClientTheme() themeui.TerminalColors {
	ac.themeMu.Lock()
	defer ac.themeMu.Unlock()
	return ac.clientTheme
}

func (ac *attachedClient) setAppliedTheme(next appliedTheme) {
	ac.themeMu.Lock()
	next.Generation = ac.appliedTheme.Generation + 1
	ac.appliedTheme = next
	ac.themeMu.Unlock()
}

func (ac *attachedClient) setClientTheme(t themeui.TerminalColors) {
	ac.themeMu.Lock()
	ac.clientTheme = t
	ac.themeMu.Unlock()
}

func (ac *attachedClient) transport() ports.ServerConnection {
	ac.linkMu.Lock()
	defer ac.linkMu.Unlock()
	return ac.tr
}

func (ac *attachedClient) replaceTransport(tr ports.ServerConnection) {
	ac.linkMu.Lock()
	ac.tr = tr
	ac.transportIncarnation++
	ac.linkMu.Unlock()
}

// revokeTransport removes tr only if it is still this attachment's current
// link. It returns the revoked transport, so asynchronous retirement can
// close exactly that link without touching a later connection incarnation.
func (ac *attachedClient) revokeTransport(tr ports.ServerConnection) ports.ServerConnection {
	if tr == nil {
		return nil
	}
	ac.linkMu.Lock()
	if ac.tr != tr {
		ac.linkMu.Unlock()
		return nil
	}
	ac.tr = nil
	ac.transportIncarnation++
	ac.linkMu.Unlock()
	return tr
}

// transportSnapshot binds a send to one concrete link lifetime. Callers must
// revalidate it after acquiring sendMu before writing to that link.
func (ac *attachedClient) transportSnapshot() transportSnapshot {
	ac.linkMu.Lock()
	defer ac.linkMu.Unlock()
	return transportSnapshot{transport: ac.tr, incarnation: ac.transportIncarnation}
}

func (ac *attachedClient) transportSnapshotCurrent(expected transportSnapshot) bool {
	ac.linkMu.Lock()
	defer ac.linkMu.Unlock()
	return ac.tr == expected.transport && ac.transportIncarnation == expected.incarnation
}

// expectDetachedNotice records that a teardown will notify this attachment
// through notifyDetachedSnapshotAsync. Call it before clearing the session.
func (ac *attachedClient) expectDetachedNotice() {
	ac.linkMu.Lock()
	defer ac.linkMu.Unlock()
	if ac.detachedNotice == nil {
		ac.detachedNotice = make(chan struct{})
	}
}

func (ac *attachedClient) finishDetachedNotice() {
	ac.linkMu.Lock()
	defer ac.linkMu.Unlock()
	if ac.detachedNotice != nil {
		close(ac.detachedNotice)
		ac.detachedNotice = nil
	}
}

// awaitDetachedNotice waits for an owed Detached message. The connection loop
// may leave as soon as the session is gone, and closing the transport then
// would hide from the client why it ended.
func (ac *attachedClient) awaitDetachedNotice() {
	ac.linkMu.Lock()
	notice := ac.detachedNotice
	ac.linkMu.Unlock()
	if notice != nil {
		<-notice
	}
}

func (ac *attachedClient) closeCapturedTransport(tr ports.ServerConnection) error {
	if tr == nil {
		return nil
	}
	return tr.Close()
}

func (ac *attachedClient) transportIs(tr ports.ServerConnection) bool {
	ac.linkMu.Lock()
	defer ac.linkMu.Unlock()
	return ac.tr == tr
}

func (ac *attachedClient) currentTransportIs(tr ports.ServerConnection) bool {
	return tr != nil && ac.transportIs(tr)
}

// setRouteSnapshot records a client-owned route view and reports whether a
// rename identity was deferred until that first usable publication.
func (ac *attachedClient) setRouteSnapshot(snapshot protocol.RecentRouteSnapshot) bool {
	snapshot.Entries = append([]protocol.RecentRouteEntry(nil), snapshot.Entries...)
	ac.routeMu.Lock()
	ac.routeSnapshot = snapshot
	replayPendingIdentity := snapshot.Generation != 0 && ac.pendingRouteIdentity
	if replayPendingIdentity {
		ac.pendingRouteIdentity = false
	}
	ac.routeMu.Unlock()
	return replayPendingIdentity
}

// deferRouteIdentityUntilSnapshot records a rename that happens before the
// client has published its route ledger. It returns false once a snapshot is
// already available and the identity may be sent immediately.
func (ac *attachedClient) deferRouteIdentityUntilSnapshot() bool {
	ac.routeMu.Lock()
	defer ac.routeMu.Unlock()
	if ac.routeSnapshot.Generation != 0 {
		return false
	}
	ac.pendingRouteIdentity = true
	return true
}

func (ac *attachedClient) routeSnapshotCopy() protocol.RecentRouteSnapshot {
	ac.routeMu.RLock()
	defer ac.routeMu.RUnlock()
	snapshot := ac.routeSnapshot
	snapshot.Entries = append([]protocol.RecentRouteEntry(nil), snapshot.Entries...)
	return snapshot
}

func (ac *attachedClient) setRouteAttentionSubscription(subscription protocol.RouteAttentionSubscription, expected transportSnapshot, now time.Time) {
	subscription.Targets = append([]protocol.RouteAttentionTarget(nil), subscription.Targets...)
	ac.routeMu.Lock()
	defer ac.routeMu.Unlock()
	after := make(map[protocol.RouteAttentionTarget]time.Time, len(subscription.Targets))
	for _, target := range subscription.Targets {
		admitted := now
		// Preserve the causal observation fence across unchanged republishes;
		// a new connection must establish a fresh post-Welcome subscription.
		if prior, ok := ac.routeObservationAfter[target]; ok && ac.routeSubscriptionTransport == expected {
			admitted = prior
		}
		after[target] = admitted
	}
	ac.routeObservationAfter = after
	ac.routeSubscriptionTransport = expected
	ac.routeAttentionSubscription = subscription
}

func (ac *attachedClient) routeAttentionTarget(ref protocol.RouteRef) (protocol.RouteAttentionTarget, bool) {
	ac.routeMu.RLock()
	defer ac.routeMu.RUnlock()
	for _, target := range ac.routeAttentionSubscription.Targets {
		if target.Ref == ref {
			return target, true
		}
	}
	return protocol.RouteAttentionTarget{}, false
}

// ackOutputState applies one cumulative output ACK under the send boundary and
// reports whether it advanced the paint window.
func (ac *attachedClient) ackOutputState(epoch, state uint64) bool {
	ac.sendMu.Lock()
	defer ac.sendMu.Unlock()
	return ac.output != nil && ac.output.ack(epoch, state)
}

// rebaseOutput resets only this attachment's output representations. Callers
// hold sendMu (or the activation barrier).
func (ac *attachedClient) rebaseOutput() {
	if ac == nil || ac.output == nil {
		return
	}
	ac.output.rebaseAttachment()
}

// restartOutputLocked starts a new output epoch and drops the composition it
// would otherwise diff against, so the next paint is a complete frame.
// dropPanes also drops per-pane capture snapshots, which is required when the
// panes may belong to another session or a different window size. Caller
// holds sendMu.
func (ac *attachedClient) restartOutputLocked(dropPanes bool) {
	ac.rebaseOutput()
	ac.render.forgetComposition()
	if dropPanes {
		ac.render.forgetAllPanes()
	}
}

// publishWindowLocked publishes a new window height to the attachment view and
// restarts output for it. Caller holds sendMu.
func (ac *attachedClient) publishWindowLocked(rows int, dropPanes bool) {
	view := ac.viewSnapshot()
	view.windowRows = rows
	view.windowSet = true
	view.windowTop = 0
	view.revision++
	ac.publishView(view)
	ac.restartOutputLocked(dropPanes)
}

var errTransportReplaced = errors.New("client transport was replaced")

// sendExpectedTransport writes only when expected is still the attachment's
// current transport incarnation. It preserves sendMu -> linkMu lock ordering.
func (ac *attachedClient) sendExpectedTransport(expected transportSnapshot, message protocol.ServerMessage) error {
	ac.sendMu.Lock()
	defer ac.sendMu.Unlock()
	if !ac.transportSnapshotCurrent(expected) {
		return errTransportReplaced
	}
	if expected.transport == nil {
		return errors.New("client transport is nil")
	}
	return expected.transport.SendServer(message)
}

// beginExpectedTransportSendLocked validates that expected is still the
// attachment's current transport incarnation and admits ticket's interruptible
// transport send. The caller must already hold ac.sendMu and, on success, owns
// both the send and its matching ticket.endTransportSend.
func (ac *attachedClient) beginExpectedTransportSendLocked(expected transportSnapshot, ticket *attachmentEffect) error {
	if expected.transport == nil || !ac.transportSnapshotCurrent(expected) {
		return errTransportReplaced
	}
	if ticket != nil && (ticket.ended.Load() || !ticket.beginTransportSend(expected)) {
		return errAttachmentTransition
	}
	return nil
}

func (ac *attachedClient) sendExpectedTransportForAttachment(expected transportSnapshot, message protocol.ServerMessage, ticket *attachmentEffect) error {
	ac.sendMu.Lock()
	defer ac.sendMu.Unlock()
	// A attachment-bound send requires a live ticket, and reports every rejection,
	// including a replaced transport, as a lost attachment transition.
	if ticket == nil {
		return errAttachmentTransition
	}
	if err := ac.beginExpectedTransportSendLocked(expected, ticket); err != nil {
		return errAttachmentTransition
	}
	err := expected.transport.SendServer(message)
	if err != nil {
		ticket.reportTransportFailure(expected)
	}
	ticket.endTransportSend()
	return err
}

// boundedSend sends f to ac with a deadline watchdog: if the send (including
// waiting on sendMu behind a wedged paint) does not complete within
// detachNotifyTimeout, the transport is force-closed, failing the in-flight
// write. Detach/kill/shutdown paths use this so they are never gated on a
// client that has stopped draining its socket.
func (d *Daemon) boundedSend(ac *attachedClient, message protocol.ServerMessage) {
	_ = d.boundedSendErr(ac, message)
}

func (d *Daemon) boundedSendErr(ac *attachedClient, message protocol.ServerMessage) error {
	expected := ac.transportSnapshot()
	if expected.transport == nil {
		return errors.New("client transport is nil")
	}
	tr, err := d.boundedSendWith(expected.transport, func() error {
		return ac.sendExpectedTransport(expected, message)
	})
	if err != nil && errors.Is(err, errSendTimedOut) {
		_ = ac.closeCapturedTransport(tr)
	}
	return err
}

func (d *Daemon) boundedSendOutputErr(ac *attachedClient, b []byte) error {
	_, err := d.boundedSendOutputErrTransport(ac, b)
	return err
}

func (d *Daemon) boundedSendOutputErrTransport(ac *attachedClient, b []byte) (ports.ServerConnection, error) {
	expected := ac.transportSnapshot()
	if expected.transport == nil {
		return nil, errors.New("client transport is nil")
	}
	if expected.transport.Capabilities().OwnedSynchronousSend {
		ac.sendMu.Lock()
		defer ac.sendMu.Unlock()
		if !ac.transportSnapshotCurrent(expected) {
			return expected.transport, errTransportReplaced
		}
		ac.output.lockView()
		defer ac.output.unlockView()
		output, err := ac.output.sideEffectLocked(b, ac.echoAck.Load())
		if err == nil {
			err = expected.transport.SendOutputSynchronous(output)
		}
		if err == nil {
			ac.output.sideEffectSentLocked(output)
		}
		return expected.transport, err
	}
	return d.boundedSendWith(expected.transport, func() error {
		ac.sendMu.Lock()
		defer ac.sendMu.Unlock()
		if !ac.transportSnapshotCurrent(expected) {
			return errTransportReplaced
		}
		ac.output.lockView()
		defer ac.output.unlockView()
		output, err := ac.output.sideEffectLocked(b, ac.echoAck.Load())
		if err != nil {
			return err
		}
		if err := expected.transport.SendOutput(output); err != nil {
			return err
		}
		ac.output.sideEffectSentLocked(output)
		return nil
	})
}

var errSendTimedOut = errors.New("send timed out")

func (d *Daemon) boundedSendWith(tr ports.ServerConnection, send func() error) (ports.ServerConnection, error) {
	return d.boundedSendWithTimeout(detachNotifyTimeout, tr, send)
}

func (d *Daemon) boundedSendWithTimeout(timeout time.Duration, tr ports.ServerConnection, send func() error) (ports.ServerConnection, error) {
	timer := d.clock.NewTimer(timeout)
	result := make(chan error, 1)
	go func() {
		result <- send()
	}()
	select {
	case err := <-result:
		timer.Stop()
		return tr, err
	case <-timer.C():
		select {
		case err := <-result:
			return tr, err
		default:
		}
		d.log.Warn("bounded send timed out; force closing client transport")
		return tr, errSendTimedOut
	}
}

type detachedAttachmentSnapshot struct {
	ac        *attachedClient
	transport transportSnapshot
}

// notifyDetachedSnapshotAsync sends and closes only the transport incarnation
// captured by atomic session teardown. It cannot touch a later link installed
// on the same attachedClient object.
func (d *Daemon) notifyDetachedSnapshotAsync(snapshot detachedAttachmentSnapshot, reason uint8) {
	if snapshot.ac == nil {
		return
	}
	if snapshot.transport.transport == nil {
		snapshot.ac.finishDetachedNotice()
		return
	}
	done := make(chan struct{})
	d.mu.Lock()
	// Prune completed entries so the slice stays bounded by the number of
	// notifications actually in flight.
	kept := d.notifies[:0]
	for _, c := range d.notifies {
		select {
		case <-c:
		default:
			kept = append(kept, c)
		}
	}
	d.notifies = append(kept, done)
	d.mu.Unlock()

	go func() {
		defer close(done)
		defer snapshot.ac.finishDetachedNotice()
		_, _ = d.boundedSendWith(snapshot.transport.transport, func() error {
			return snapshot.ac.sendExpectedTransport(snapshot.transport, serverDetached(reason))
		})
		revoked := snapshot.ac.revokeTransport(snapshot.transport.transport)
		if revoked == nil {
			revoked = snapshot.transport.transport
		}
		_ = snapshot.ac.closeCapturedTransport(revoked)
		d.log.Info("client detached", "reason", reason)
	}()
}

// waitNotifies blocks until every Detached notification in flight at the time
// of the call has completed. Each is deadline-bounded (boundedSend), so this
// wait is bounded too.
func (d *Daemon) waitNotifies() {
	for _, c := range d.notifiesSnapshot() {
		<-c
	}
}

func (d *Daemon) notifiesSnapshot() []chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	snapshot := make([]chan struct{}, len(d.notifies))
	copy(snapshot, d.notifies)
	return snapshot
}

type attachClientOptions struct {
	clientID               [16]byte
	kittyKeyboard          bool
	resumeCapable          bool
	maxOutputInFlight      uint8
	terminalCapabilities   terminalcap.Capabilities
	capabilitiesSet        bool
	navigationCapabilities protocol.NavigationCapabilities
	terminalFocus          domain.TerminalFocus
	clientPID              uint32
	clientEnv              []string
}

func (d *Daemon) attachClient(sess *session, tr ports.ServerConnection, sz domain.Size, opts attachClientOptions) (*attachedClient, error) {
	d.mu.Lock()
	ac := d.prepareAttachedClientLocked(sess, tr, domain.Geometry{Size: sz}, opts)
	d.mu.Unlock()
	result, err := d.transitionAttachment(attachmentTransitionRequest{
		target: sess,
		next:   ac,

		expectedTransport: ac.transportSnapshot(),
		ready:             false,
	})
	if err != nil {
		d.discardAttachmentOutput(ac)
		if tr != nil {
			_ = tr.Close()
		}
		return nil, err
	}
	d.finishAttachedClient(sess, ac, opts)
	d.deferAttachmentTransitionCleanups(result)
	return ac, nil
}

// colorDowngradeNotice reports the toast shown when a declared (not forced)
// terminal renders with fewer than TrueColor colors. A forced mode is a user
// choice and never warrants a notice.
func colorDowngradeNotice(color terminalcap.ColorCapabilities) (string, bool) {
	if color.Source != terminalcap.SourceDeclared {
		return "", false
	}
	switch color.Mode {
	case terminalcap.ANSI256:
		return "Terminal supports 256 colors; vev UI colors are reduced.", true
	case terminalcap.ANSI16:
		return "Terminal supports 16 colors; vev UI colors are reduced.", true
	case terminalcap.Monochrome:
		return "Terminal has no color support; vev UI uses bold and reverse.", true
	default:
		return "", false
	}
}

// publishColorDowngradeNotice toasts ac when its terminal declared a reduced
// color mode (see colorDowngradeNotice).
func (d *Daemon) publishColorDowngradeNotice(sess *session, ac *attachedClient) {
	message, ok := colorDowngradeNotice(ac.terminalCapabilities.Color)
	if !ok {
		return
	}
	d.publishToast(ac, domain.Notification{
		Code:      domain.NoticeUser,
		Severity:  domain.NoticeWarn,
		Message:   message,
		Time:      d.clock.Now(),
		Count:     1,
		SessionID: sess.id,
	})
}

func (d *Daemon) finishAttachedClient(sess *session, ac *attachedClient, opts attachClientOptions) {
	d.touchMRU(sess)
	d.log.Info("client attached", "session", sess.name, "resume", opts.resumeCapable)
	d.publishColorDowngradeNotice(sess, ac)
	d.applyHostTheme(sess, ac, themeui.TerminalColors{}, true)
	if !ac.terminalCapabilities.SupportsKittyGraphics() && sessionHasKittyGraphics(sess) {
		d.warnUnsupportedGraphics(ac)
	}
}

// prepareAttachedClientLocked allocates one detached attachment. Caller holds
// d.mu only to allocate its resume token; attachment publication happens later after
// the caller releases every architecture lock.
func (d *Daemon) prepareAttachedClientLocked(sess *session, tr ports.ServerConnection, geometry domain.Geometry, opts attachClientOptions) *attachedClient {
	resumeToken := uint64(0)
	if opts.resumeCapable {
		resumeToken = d.nextResumeTokenLocked()
	}
	if !opts.capabilitiesSet {
		// The zero value is TrueColor: manually constructed attachments keep
		// the historical renderer behavior.
		opts.terminalCapabilities = terminalcap.Capabilities{}
	}
	output := newOutputStateStreamForCapabilities(opts.terminalCapabilities, opts.maxOutputInFlight)
	geometry = geometry.NormalizePixels()
	var graphicsOutput *graphicsOutputState
	if opts.terminalCapabilities.SupportsKittyGraphics() {
		if namespace, fence := d.reserveGraphicsNamespaceLeaseLocked(graphicsNamespaceKey(sess, opts.clientID)); namespace != 0 {
			graphicsOutput = newGraphicsOutputStateWithLease(namespace, fence)
		} else {
			// Namespace leases that may have emitted are never reused without a
			// terminal ACK. The bounded pool therefore fails closed to the normal
			// text renderer instead of risking another attachment's objects.
			opts.terminalCapabilities.KittyGraphics = false
		}
	}
	output.graphicsOutput = graphicsOutput
	ac := &attachedClient{
		tr:                     tr,
		output:                 output,
		geometry:               geometry,
		view:                   attachmentView{windowRows: geometry.Rows, windowSet: true},
		clientID:               opts.clientID,
		terminalCapabilities:   opts.terminalCapabilities,
		navigationCapabilities: opts.navigationCapabilities,
		resumeCapable:          opts.resumeCapable,
		resumeToken:            resumeToken,
	}
	ac.setTerminalFocus(opts.terminalFocus)
	ac.clientPID.Store(opts.clientPID)
	ac.setClientEnvironment(opts.clientEnv)
	output.attachment = ac
	ac.initOverlays()
	ac.keys = keys.NewRouter(d.clock, daemonKeyHandler{d: d, ac: ac}, &d.bindings)
	ac.keys.SetKittyKeyboard(opts.kittyKeyboard)
	return ac
}

// attachCoordinator installs the coordinator lease for an attachment. Session
// membership remains independent, so installing one attachment never displaces
// another.
func (d *Daemon) attachCoordinator(sess *session, old, current *attachedClient, ready bool) *renderCoordinator {
	rc, cleanup := d.attachCoordinatorDeferred(sess, old, current, ready)
	cleanup.finish()
	return rc
}

func (d *Daemon) attachCoordinatorDeferred(sess *session, _ *attachedClient, current *attachedClient, ready bool) (*renderCoordinator, renderLifecycleCleanup) {
	rc := d.ensureRenderCoordinator(sess)
	if current != nil {
		rc.attachWithReadiness(current, ready)
	}
	return rc, renderLifecycleCleanup{}
}

// ensureRenderCoordinator publishes the session's single coordinator without
// binding an attachment lease. Centralized attachment transitions bind the
// lease later while their ordered session locks are still held.
func (d *Daemon) ensureRenderCoordinator(sess *session) *renderCoordinator {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return d.ensureRenderCoordinatorPrelocked(sess)
}

// ensureRenderCoordinatorPrelocked is the non-reentrant coordinator setup seam
// for transactions that already hold sess.mu.
func (d *Daemon) ensureRenderCoordinatorPrelocked(sess *session) *renderCoordinator {
	return d.ensureAttachmentRenderCoordinatorPrelocked(sess)
}

// ensureAttachmentRenderCoordinatorPrelocked publishes the coordinator for an
// exact session. The caller holds entry.core().mu.
func (d *Daemon) ensureAttachmentRenderCoordinatorPrelocked(entry *session) *renderCoordinator {
	if rc := attachmentRenderCoordinator(entry); rc != nil {
		return rc
	}
	var rc *renderCoordinator
	rc = newRenderCoordinator(renderCoordinatorOptions{
		clock:    d.clock,
		observer: d.runtimeObserver,
		wake: func(w renderWake) {
			if !rc.wakeCurrent(w) {
				return
			}
			// The session snapshot is deterministic. Each paint revalidates the
			// attachment's membership and transport fence after that snapshot, so
			// a detached peer cannot stop remaining attachments receiving output.
			attachments := entry.snapshotAttachments()
			for _, attachment := range attachments {
				if !rc.wakeCurrent(w) {
					return
				}
				lease := w.attachmentLeases[attachment]
				if lease == nil || !rc.leaseCurrent(lease, true) {
					continue
				}
				// Pane damage is session-shared; every fan-out attachment needs a
				// fresh capture because any peer may acknowledge the damage first.
				// Each attachment owns its send lock, so a blocked peer cannot stall
				// this fan-out or the PTY reader. A handshake-targeted wake is the
				// one synchronous exception: its first paint must finish before the
				// handshake deadline is released.
				fanoutReset := w.reset || len(attachments) > 1
				paint := func() {
					if d.paint(entry, attachment, fanoutReset, lease) == paintBlockedCapacity {
						rc.retryCapacity(w, lease)
					}
				}
				if w.lease != nil && w.lease.attachment == attachment {
					paint()
				} else if len(attachments) > 1 {
					go paint()
				} else {
					paint()
				}
			}
		},
		ackReadyFor: func(attached *attachedClient) bool {
			// attachmentOutput publishes capacity atomically. Do not take
			// attached.sendMu here: a slow transport may be holding it for an
			// in-flight Send, and that peer must not gate healthy attachments.
			return attached == nil || attached.output == nil || !attached.output.atCapacity()
		},
	})
	installAttachmentRenderCoordinator(entry, rc)
	return rc
}

// resetScreenDefaultColors clears the known default foreground/background
// colors on every tab in sess. Called once a client has been detached, this
// makes child OSC 10/11 queries go back to being swallowed (Known=false)
// instead of being answered with the departed client's colors, which the
// next client (with a different terminal theme) may never have reported.
// Mirrors attachClient's reset loop: snapshot sess.tabs under sess.mu,
// release it, then take each tb.mu in turn — never holding sess.mu and
// tb.mu together. Guarded against a race with a newer attachment: if the
// session has gained an attachment by the time sess.mu is taken, that
// attachment has already run its attach-time reset, so this call must leave
// the tabs alone rather than clobbering freshly applied colors.
func (d *Daemon) resetScreenDefaultColors(sess *session) {
	d.applyHostTheme(sess, nil, themeui.TerminalColors{}, true)
}

// firstPaintForTransition is the only active post-transition paint entry
// point. It rejects a stale attachment capability before rebasing output and carries
// the exact coordinator lease through every resize and render effect.
func (d *Daemon) firstPaintForTransition(capability attachmentCapability) bool {
	if !capability.current() {
		return false
	}
	effect, admitted := capability.ac.beginAttachmentEffect(capability)
	if !admitted {
		return false
	}
	defer effect.End()
	if d.afterAttachmentEffectAdmitted != nil {
		d.afterAttachmentEffectAdmitted(effect.capability())
	}
	if effect.rebase {
		if d.beforeFirstPaintSendWait != nil {
			d.beforeFirstPaintSendWait(effect.capability())
		}
		effect.ac.sendMu.Lock()
		if effect.ac.renderStages.handoffRebase != nil {
			effect.ac.renderStages.handoffRebase()
		}
		effect.ac.rebaseOutput()
		// Captures belong to the old session even when pane-local IDs happen
		// to be reused by the destination.
		effect.ac.render.forgetAllPanes()
		effect.ac.render.releaseCapture()
		effect.ac.sendMu.Unlock()
	}
	if effect.sess == nil {
		return false
	}
	d.firstPaintWithLease(effect.sess, effect.ac, effect.lease, true)
	return true
}

// firstPaint guarantees the freshly attached client sees the full screen. The
// shared session geometry is reconciled to the latest attachment claim before
// each attachment gets its own outer-window paint.
func (d *Daemon) firstPaint(sess *session, ac *attachedClient) {
	d.firstPaintWithLease(sess, ac, nil, false)
}

func (d *Daemon) firstPaintWithLease(sess *session, ac *attachedClient, lease *attachmentLease, asyncGeometry bool) {
	// Global notices raised while nothing was attached surface on this client.
	// Drained before the early return below so a session without an active tab
	// cannot swallow the queue.
	d.drainPendingForFirstPaint(sess, ac)
	tb := sess.tabForAttachment(ac)
	if tb == nil {
		return
	}
	if asyncGeometry {
		// PTY.Resize is an external, non-cancelable operation. Do not hold the
		// handshake on it; the first frame can use retained geometry and the
		// shared invalidation will repaint every attachment after the claim wins.
		sess.geometry.reconcileAndInvalidateAsync(d, sess, "client.go")
	} else {
		sess.geometry.reconcileAndInvalidate(d, sess, nil, "client.go")
	}
	d.refreshBarScriptsIfDue(sess, d.clock.Now(), true)
	// Floating activation may perform its own pane-local warmup after the shared
	// session geometry has been reconciled above.
	d.ensureFloatingWarm(sess, tb)
	if lease == nil {
		d.invalidateRenderNow(sess, ac, true, "client.go")
	} else if rc := sess.renderCoordinator(); rc != nil && rc.invalidateForLease(ac, lease, renderInvalidation{class: invalidateUrgent, reset: true, producer: "client.go"}) {
		rc.fireCurrentForLease(lease)
	}
}

// detachIfCurrent clears the client iff ac is the current one, reporting

func themeFromMessage(msg protocol.Theme) themeui.TerminalColors {
	return themeui.TerminalColors{
		Foreground:   msg.Foreground,
		Background:   msg.Background,
		Palette:      msg.Palette,
		PaletteKnown: msg.PaletteKnown,
		HasFG:        msg.HasForeground,
		HasBG:        msg.HasBackground,
		Known:        msg.HasForeground && msg.HasBackground,
		SchemeKnown:  msg.SchemeKnown,
		Light:        msg.Light,
	}
}

func (d *Daemon) applyTheme(sess *session, ac *attachedClient, msg protocol.Theme) {
	clientTheme := themeFromMessage(msg)
	ac.setClientTheme(clientTheme)

	if !d.applyHostTheme(sess, ac, clientTheme, false) {
		return
	}
	d.invalidateRender(sess, ac, true, "client.go")
}

func (d *Daemon) applyThemeForAttachment(effect *attachmentEffect, msg protocol.Theme) {
	if !effect.current() {
		return
	}
	clientTheme := themeFromMessage(msg)
	effect.ac.setClientTheme(clientTheme)
	sess := effect.sess
	if sess == nil || !effect.current() || !d.applyHostTheme(sess, effect.ac, clientTheme, false) {
		return
	}
	if !effect.current() {
		return
	}
	rc := sess.renderCoordinator()
	if effect.lease == nil || rc == nil {
		d.invalidateRender(sess, effect.ac, true, "client.go")
		return
	}
	rc.invalidateForLease(effect.ac, effect.lease, renderInvalidation{class: invalidateUrgent, reset: true, producer: "client.go"})
}

func (d *Daemon) resize(sess *session, ac *attachedClient, sz domain.Size) {
	sess.geometry.requestResize(d, sess, ac, sz, false)
}

// resizeAttachmentForLease updates the sender's window/view, then makes that
// attachment the latest shared tab/PTY geometry claimant. Callers hold the
// attachment effect admission; output state is rebased before any redraw so
// every subsequent frame starts a new epoch.
func (d *Daemon) resizeAttachmentForLease(effect *attachmentEffect, size domain.Size) bool {
	geometry := domain.Geometry{Size: size}
	if effect != nil && effect.ac != nil {
		// Direct size-only callers do not have a fresh pixel pair. Preserve the
		// attachment's last complete pair instead of downgrading its claim to
		// cell-only geometry.
		geometry = effect.ac.geometrySnapshot()
		geometry.Size = size
	}
	return d.resizeAttachmentGeometryForLease(effect, geometry)
}

func (d *Daemon) resizeAttachmentGeometryForLease(effect *attachmentEffect, geometry domain.Geometry) bool {
	geometry = geometry.NormalizePixels()
	if !effect.current() || effect.ac == nil || !geometry.Valid() {
		return false
	}
	ac := effect.ac
	ac.sendMu.Lock()
	if !effect.current() || !ac.transportSnapshotCurrent(effect.transport) {
		ac.sendMu.Unlock()
		return false
	}
	previous := ac.geometrySnapshot()
	sameSize := previous.Size == geometry.Size
	sameGeometry := previous == geometry
	if !sameGeometry {
		ac.setGeometry(geometry)
	}
	if !sameSize {
		ac.publishWindowLocked(geometry.Rows, false)
	}
	ac.sendMu.Unlock()

	if !sameSize && ac.overlays != nil && ac.overlays.pickerClientActive() {
		// A client-owned interaction renders from its own size: a resize
		// bumps the snapshot revision so the client never repaints against a
		// stale size epoch.
		d.refreshPickerSnapshot(ac)
	}

	sess := effect.sess
	if sess == nil {
		return false
	}
	// Shared PTY/layout geometry follows the latest accepted attachment claim.
	// When this resize changes canonical geometry, the shared invalidation fans
	// out a fresh frame to every attachment; otherwise only this attachment
	// needs a viewport redraw.
	if sess.geometry.reconcileAndInvalidate(d, sess, ac, "client.go") {
		return true
	}
	if sameGeometry {
		return false
	}
	rc := sess.renderCoordinator()
	if rc == nil {
		return false
	}
	// Rendering is attachment-scoped. Schedule it through the coordinator so
	// rapid resize frames coalesce under the attachment lease and deadline.
	return rc.scheduleResizeForLease(geometry.Size, ac, effect.lease, func(uint64) {
		go d.paint(sess, ac, true, effect.lease)
	}) != 0
}

// handleClientNotice maps the closed client-event enum to daemon-owned notice
// content. routingMu makes ownership validation and toast mutation one atomic
// attachment-routing operation: attachment publication also takes routingMu
// before changing membership. Never retain sess.mu while touching notice or overlay
// state, and retain the routingMu -> sess.mu order used by attachment paths.
func (d *Daemon) handleClientNotice(sess *session, ac *attachedClient, notice protocol.ClientNotice) {
	if sess == nil || ac == nil {
		return
	}
	tr := ac.transport()
	token := sess.captureAttachmentCapability(ac, tr)
	if token.lease == nil {
		// Direct test/headless callers retain pointer-based routing. Production
		// client frames always carry the exact lease through the attachment path below.
		d.handleClientNoticeDirect(sess, ac, notice)
		return
	}
	effect, admitted := ac.beginAttachmentEffect(token)
	if !admitted {
		return
	}
	defer effect.End()
	d.handleClientNoticeForAttachment(effect, notice)
}

func (d *Daemon) handleClientNoticeForAttachment(effect *attachmentEffect, notice protocol.ClientNotice) {
	d.notices.routingMu.Lock()
	if !effect.current() {
		d.notices.routingMu.Unlock()
		return
	}
	if d.notices.beforeClientNoticeMutation != nil {
		d.notices.beforeClientNoticeMutation()
	}
	if !effect.current() {
		d.notices.routingMu.Unlock()
		return
	}
	if effect.sess == nil {
		d.notices.routingMu.Unlock()
		return
	}
	repaint := d.mutateClientNotice(effect.sess, effect.ac, notice)
	d.notices.routingMu.Unlock()
	if repaint && effect.current() {
		d.repaintForNotice(effect.ac)
	}
}

func (d *Daemon) handleClientNoticeDirect(sess *session, ac *attachedClient, notice protocol.ClientNotice) {
	d.notices.routingMu.Lock()
	sess.mu.Lock()
	_, current := sess.attachments[ac]
	sess.mu.Unlock()
	if !current {
		d.notices.routingMu.Unlock()
		return
	}
	if d.notices.beforeClientNoticeMutation != nil {
		d.notices.beforeClientNoticeMutation()
	}
	repaint := d.mutateClientNotice(sess, ac, notice)
	d.notices.routingMu.Unlock()
	if repaint {
		d.repaintForNotice(ac)
	}
}

func (d *Daemon) mutateClientNotice(sess *session, ac *attachedClient, notice protocol.ClientNotice) bool {
	switch notice.Action {
	case protocol.ClientNoticeClipboardFallback:
		return d.recordClientNotice(sess, ac, domain.NoticeError, domain.NoticeClipboard, "image paste failed; sent Ctrl+V")
	case protocol.ClientNoticeClipboardTooLarge:
		return d.recordClientNotice(sess, ac, domain.NoticeWarn, domain.NoticeClipboardTooLarge, "image too large to paste")
	case protocol.ClientNoticeLinkDegraded:
		return d.recordClientNotice(sess, ac, domain.NoticeWarn, domain.NoticeConnection, "connection degraded")
	case protocol.ClientNoticeLinkConnected:
		return d.dismissToastWithoutRepaint(ac, domain.NoticeConnection, sess.id)
	default:
		return false
	}
}

// recordClientNotice mutates notice history and the selected attachment while
// routingMu keeps another connection from changing that selection. Rendering is left
// to the caller after it releases routingMu.
func (d *Daemon) recordClientNotice(sess *session, ac *attachedClient, sev domain.NoticeSeverity, code domain.NoticeCode, message string) bool {
	n := d.notices.record(domain.Notification{
		Code:      code,
		Severity:  sev,
		Message:   message,
		Time:      d.clock.Now(),
		SessionID: sess.id,
	})
	return d.publishToast(ac, n)
}

// resizeForFirstPaint retains attach's synchronous geometry guarantee. The
// returned value reports whether the synchronous request was accepted.
func (d *Daemon) resizeForFirstPaint(sess *session, ac *attachedClient, sz domain.Size) bool {
	return sess.geometry.requestResize(d, sess, ac, sz, true)
}

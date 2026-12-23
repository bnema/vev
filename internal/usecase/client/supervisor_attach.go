package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
)

// Committed attachment orchestration.
//
// After the picker resolves a committed selection to one exact
// ports.BrokerOpenStreamRequest, the supervisor opens that logical stream on
// the broker and hands the typed connection to the real attachment worker
// through its existing foreground grant. The supervisor still owns the
// terminal, raw mode, the single input lifetime, and the close authority over
// the stream; the picker never opens, writes, or retargets a session.
//
// One absolute deadline bounds the whole attachment: stream open, the session
// preamble, Hello/Welcome, and the committed initial publication. It is never
// restarted and never extended. When the admitted stream exposes an accepted
// absolute deadline (ports.HandshakeDeadlineProvider) the earlier of the two is
// kept, so queue time spent before the stream reached this client is consumed
// rather than repaid with a second budget; an already-elapsed deadline fails the
// attachment immediately. The deadline is driven by ports.Clock/ports.Timer,
// never the wall clock and never a sleep.

// attachmentTimeoutError is the one typed failure a deadline ends an attachment
// with. The cause stays local for errors.Is/As and is never display text.
func attachmentTimeoutError(cause error) error {
	return ports.BrokerError{Code: ports.BrokerErrorTimeout, Text: "attachment timed out", Cause: cause}
}

// errResumeForegroundBusy ends a resume whose reattach could not claim the
// terminal foreground.
var errResumeForegroundBusy = ports.BrokerError{Code: ports.BrokerErrorUnavailable, Text: "resume could not claim the terminal"}

// attachmentDeadline owns the one absolute deadline of a whole attachment. It
// is safe for concurrent use: its timer goroutine expires it while the
// supervisor's run goroutine may adopt a later deadline after the stream opens.
type attachmentDeadline struct {
	clock    ports.Clock
	ctx      context.Context
	cancel   context.CancelFunc
	timedOut chan struct{}

	mu         sync.Mutex
	deadline   time.Time
	timer      ports.Timer
	stop       chan struct{}
	done       chan struct{}
	expired    atomic.Bool
	expireOnce sync.Once
	// finishOnce makes finish idempotent across the deferred teardown and any
	// early failure path.
	finishOnce sync.Once
}

// startAttachmentDeadline arms the pre-open budget of one attachment. The
// returned deadline already bounds the OpenStream call; adopt may fold the
// stream's own accepted absolute deadline into it, but the earlier deadline
// always stays in force.
func startAttachmentDeadline(parent context.Context, clock ports.Clock) *attachmentDeadline {
	if parent == nil {
		parent = context.Background()
	}
	if supervisorNil(clock) {
		clock = systemClock{}
	}
	ctx, cancel := context.WithCancel(parent)
	deadline := &attachmentDeadline{
		clock:    clock,
		ctx:      ctx,
		cancel:   cancel,
		timedOut: make(chan struct{}),
	}
	deadline.mu.Lock()
	deadline.deadline = clock.Now().Add(protocol.HandshakeTimeout)
	deadline.armLocked(protocol.HandshakeTimeout)
	deadline.mu.Unlock()
	return deadline
}

// armLocked starts a fresh timer for exactly duration. Callers hold d.mu and
// must have stopped any previous timer. It never derives duration from
// protocol.HandshakeTimeout itself, so folding in an absolute deadline can only
// shrink the remaining budget, never restart it.
func (d *attachmentDeadline) armLocked(duration time.Duration) {
	if duration <= 0 {
		d.expire()
		return
	}
	timer := d.clock.NewTimer(duration)
	if supervisorNil(timer) {
		timer = systemClock{}.NewTimer(duration)
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	d.timer = timer
	d.stop = stop
	d.done = done
	go func() {
		defer close(done)
		select {
		case <-timer.C():
			d.expire()
		case <-stop:
		}
	}()
}

// stopTimerLocked stops and joins the current timer goroutine. Callers hold
// d.mu. It is a no-op when no timer is armed.
func (d *attachmentDeadline) stopTimerLocked() {
	if d.timer == nil {
		return
	}
	close(d.stop)
	<-d.done
	d.timer.Stop()
	d.timer, d.stop, d.done = nil, nil, nil
}

// expire closes the timeout signal and cancels the attachment context exactly
// once without taking d.mu. Timer retirement may join a goroutine that has
// already selected the timer channel, so expiry must never need that mutex.
func (d *attachmentDeadline) expire() {
	d.expireOnce.Do(func() {
		d.expired.Store(true)
		close(d.timedOut)
		d.cancel()
	})
}

// adopt folds the admitted stream's accepted absolute deadline into the one
// attachment deadline, keeping the EARLIER of the two. It reports
// errAttachmentDeadline when the effective deadline already elapsed (including
// during stream open), which fails the attachment instead of starting a second
// budget. A stream without the optional seam keeps the pre-open deadline
// unchanged.
//
// Adoption never extends the deadline. The accepted deadline is anchored
// before this client's attempt began, so it is normally later than the client's
// own budget once the stream is admitted; adopting it verbatim would repay the
// open stage with a second full budget and let the whole attachment outlive the
// one absolute deadline. Keeping the earlier value still consumes the time
// already spent before this client saw the stream, because that anchor is
// earlier.
func (d *attachmentDeadline) adopt(stream ports.BrokerLogicalConnection) error {
	provider, ok := stream.(ports.HandshakeDeadlineProvider)
	if !ok {
		return nil
	}
	accepted := provider.HandshakeDeadline()
	if accepted.IsZero() {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stopTimerLocked()
	// Expiry is lock-free and may win while the old timer is being joined.
	// The post-join flag is authoritative; never re-arm a cancelled context.
	if d.expired.Load() {
		return errAttachmentDeadline
	}
	if accepted.Before(d.deadline) {
		d.deadline = accepted
	}
	remaining := d.deadline.Sub(d.clock.Now())
	if remaining <= 0 {
		d.expire()
		return errAttachmentDeadline
	}
	if d.expired.Load() {
		return errAttachmentDeadline
	}
	d.armLocked(remaining)
	return nil
}

// Context bounds every stage of the attachment (stream open, preamble,
// Hello/Welcome, initial publication) with the one absolute deadline.
func (d *attachmentDeadline) Context() context.Context { return d.ctx }

// TimedOut reports whether the absolute deadline fired.
func (d *attachmentDeadline) TimedOut() bool {
	select {
	case <-d.timedOut:
		return true
	default:
		return false
	}
}

// cause maps an open-stream failure to the typed timeout when the deadline
// fired, so an expired budget is never reported as an ordinary unavailability.
func (d *attachmentDeadline) cause(err error) error {
	if d.TimedOut() {
		return attachmentTimeoutError(errors.Join(errAttachmentDeadline, err))
	}
	return normalizeUnavailable(err)
}

// disarm stops the deadline without cancelling the worker context. It is safe
// to race with expiry and with the deferred finish.
func (d *attachmentDeadline) disarm() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.stopTimerLocked()
	d.mu.Unlock()
}

// finish stops the deadline timer and cancels the attachment context. It is
// idempotent and is the caller's deferred teardown for one attachment.
func (d *attachmentDeadline) finish() {
	if d == nil {
		return
	}
	d.finishOnce.Do(func() {
		d.mu.Lock()
		d.stopTimerLocked()
		d.mu.Unlock()
		d.cancel()
	})
}

// attachmentSettlement is one worker run's outcome as observed by the
// supervisor: whether the supervisor adopted the event or retired the run.
type attachmentSettlement struct {
	event   AttachmentEvent
	adopted bool
}

// attachmentOutcomeKind is what one attachment attempt tells the resume loop
// to do next.
type attachmentOutcomeKind uint8

const (
	// attachmentEnded returns to the picker; any failure is already presented.
	attachmentEnded attachmentOutcomeKind = iota
	// attachmentTerminated ends the whole run (cancellation, terminal EOF, or
	// detach-and-exit); cause is the run's termination error, possibly nil.
	attachmentTerminated
	// attachmentSwap attaches to target, which the picker overlay or a daemon
	// navigation committed while this attachment was live, or which is the
	// previous session after the attached one ended.
	attachmentSwap
	// attachmentResume reconnects to target after a live attachment was lost
	// with cause.
	attachmentResume
	// attachmentRetry repeats a resume attempt that hit the transport-class
	// failure cause before attaching.
	attachmentRetry
)

// attachmentOutcome is the complete result of one attachment attempt.
type attachmentOutcome struct {
	kind   attachmentOutcomeKind
	target pickerAttachmentTarget
	cause  error
}

func attachmentEndedOutcome() attachmentOutcome { return attachmentOutcome{kind: attachmentEnded} }

func attachmentTerminatedOutcome(err error) attachmentOutcome {
	return attachmentOutcome{kind: attachmentTerminated, cause: err}
}

// resolveCommittedStreamRequest turns exactly one committed catalogue key into
// the exact broker stream request the user committed. The stream ID is
// allocated by the broker service — the single allocator on its own connection
// — and is consumed even when resolution refuses, matching the never-reused
// contract.
func (s *Supervisor) resolveInitialStreamRequest(service ports.BrokerNavigator, snapshot ports.BrokerSnapshot, navigation InitialNavigation) (ports.BrokerOpenStreamRequest, error) {
	// The intent is resolved against the very snapshot the resolver saw, so the
	// authority the resolver translated its target into and the authority the
	// request is resolved from can never diverge.
	request, err := navigation.Resolve(snapshot.Clone())
	if err != nil {
		return ports.BrokerOpenStreamRequest{}, classifyInitialNavigationFailure(err)
	}
	stream, err := service.NextStreamID()
	if err != nil {
		return ports.BrokerOpenStreamRequest{}, err
	}
	// The gabarit deliberately leaves the connection and stream identity zero:
	// the supervisor, not the resolver and not the intention, owns them, and the
	// environment is never read from the broker process.
	request.Connection = service.ConnectionID()
	request.Stream = stream
	return request, nil
}

// classifyInitialNavigationFailure turns a resolver or validation failure into
// the bounded selection-unavailable notice a composition can display. A typed
// catalogue refusal keeps its own classification; anything else is reported as
// a bounded no-selection refusal rather than as a destination failure, because
// no destination was ever dialed.
func classifyInitialNavigationFailure(err error) error {
	var catalogueErr pickerCatalogueError
	if errors.As(err, &catalogueErr) {
		return err
	}
	return pickerCatalogueError{Code: pickerCatalogueNoSelection, Text: "initial navigation could not be resolved"}
}

func (s *Supervisor) resolveCommittedStreamRequest(service ports.BrokerNavigator, key string) (ports.BrokerOpenStreamRequest, attachmentTab, error) {
	stream, err := service.NextStreamID()
	if err != nil {
		return ports.BrokerOpenStreamRequest{}, attachmentTab{}, err
	}
	return s.cfg.Picker.ResolveCommit(key, pickerResolveBase{
		Connection: service.ConnectionID(),
		Stream:     stream,
	})
}

// pickerAttachmentTarget is one resolved attachment: the exact broker stream
// request and the tab its Hello selects.
type pickerAttachmentTarget struct {
	request ports.BrokerOpenStreamRequest
	tab     attachmentTab
	// returning marks a target the supervisor opens because the attached
	// session ended: keys typed until it is on screen are dropped, and a
	// failure to open it moves on to earlier.
	returning bool
	// earlier lists the visited sessions left to try, most recent first.
	earlier []routeLedgerTarget
}

// pendingInPlace is one in-place switch the supervisor is waiting on: its
// choice number and the target to reconnect to if the daemon refuses.
type pendingInPlace struct {
	seq    uint64
	target pickerAttachmentTarget
}

// newAttachmentWorker builds the real typed-session worker for one admitted
// request. The worker receives no endpoint, route, or raw-mode authority: it
// only drives the typed session protocol on the stream the supervisor opened.
func (s *Supervisor) newAttachmentWorker(request ports.BrokerOpenStreamRequest, tab attachmentTab, beforeAttached func() error, sessionEnv SessionEnvironment) (AttachmentWorker, error) {
	geometry, ok := s.attachments.latestGeometry()
	if !ok {
		var err error
		geometry, err = s.cfg.Terminal.Geometry()
		if err != nil {
			return nil, fmt.Errorf("reading terminal geometry: %w", err)
		}
	}
	environment := s.cfg.AttachmentEnvironment
	worker, err := newSessionAttachmentWorker(sessionAttachmentConfig{
		Request:            request,
		ClientID:           s.clientID,
		Geometry:           geometry,
		TermEnv:            environment.TermEnv,
		Cwd:                environment.Cwd,
		Color:              environment.Color,
		Glyphs:             environment.Glyphs,
		PID:                environment.PID,
		Capabilities:       s.capabilities,
		SessionEnvironment: sessionEnv,
		BeforeAttached:     beforeAttached,
		Clock:              s.cfg.Clock,
		Theme:              &s.theme,
		Clipboard:          s.cfg.Clipboard,
		Tab:                tab,
		Tabs:               &s.tabs,
		EchoPredict:        environment.EchoPredict,
	})
	if err != nil {
		return nil, err
	}
	return worker, nil
}

// takeInitialNavigation consumes the one-shot intent exactly once. Consumption
// is recorded before the resolver runs and before any stream is opened, so a
// refusal, a cancellation, a timeout, or a reconnection can never re-arm it: a
// later ready cycle observes the intent already consumed. Before the first
// committed publication this method is never reached, so a reconnection that
// precedes readiness cannot consume the intent either.
//
// The resolver runs on a defensive copy of the committed publication and is
// consulted at most once for the whole run. A resolved picker is a success
// without an operation.
func (s *Supervisor) takeInitialNavigation(snapshot ports.BrokerSnapshot) (InitialNavigation, bool, error) {
	// The resolver is a translation of a CLI target into identity, so it is only
	// consulted against a snapshot that satisfies its own contract. A malformed
	// publication consumes the intent and reports a bounded refusal instead of
	// handing an unvalidated authority to the resolver or the request.
	if err := snapshot.Validate(); err != nil {
		return InitialNavigation{}, true, fmt.Errorf("initial navigation snapshot: %w", err)
	}
	s.mu.Lock()
	if s.navigationConsumed {
		s.mu.Unlock()
		return InitialNavigation{}, false, nil
	}
	s.navigationConsumed = true
	navigation := s.navigation
	resolver := s.cfg.ResolveInitialNavigation
	s.mu.Unlock()

	if resolver != nil {
		resolved, err := resolver(snapshot.Clone())
		if errors.Is(err, ErrInitialNavigationNotObserved) {
			// Not a refusal: the target's daemon has not been observed yet.
			// The intent stays armed for a later publication.
			s.mu.Lock()
			s.navigationConsumed = false
			s.mu.Unlock()
			return InitialNavigation{}, false, err
		}
		if err != nil {
			return InitialNavigation{}, true, err
		}
		navigation = resolved
	}
	if navigation.Kind == InitialNavigationPicker {
		return InitialNavigation{}, true, nil
	}
	if err := navigation.Validate(); err != nil {
		return InitialNavigation{}, true, err
	}
	return navigation, true, nil
}

// ErrInitialNavigationNotObserved is returned by an InitialNavigationResolver
// whose decision depends on a daemon inventory the committed publication does
// not carry yet (for example attach-or-create before the host's first
// observation). The supervisor keeps the intent armed and resolves it again on
// later publications, bounded by initialNavigationObservationBudget.
var ErrInitialNavigationNotObserved = errors.New("initial navigation target is not observed yet")

// InitialNavigationNotObserved is the resolver's ErrInitialNavigationNotObserved
// naming the configured endpoint whose fresh observation it needs; the
// supervisor asks the broker to reconcile that endpoint once per wait.
// Fallback, when it is not the picker, is the navigation to take if the budget
// expires before the endpoint is observed (a remote host whose observation
// fails can still serve a stream); the destination daemon stays the final
// authority over it.
type InitialNavigationNotObserved struct {
	Endpoint string
	Fallback InitialNavigation
}

func (e InitialNavigationNotObserved) Error() string {
	return ErrInitialNavigationNotObserved.Error() + ": " + e.Endpoint
}

func (e InitialNavigationNotObserved) Is(target error) bool {
	return target == ErrInitialNavigationNotObserved
}

// initialNavigationObservationBudget bounds how long an initial navigation
// waits for its target's first observation; it stays inside the 15-second
// handshake budget.
const initialNavigationObservationBudget = 10 * time.Second

// initialNavigationTake is one consumption attempt of the armed initial
// navigation against the committed publication that decided it.
type initialNavigationTake struct {
	snapshot   ports.BrokerSnapshot
	navigation InitialNavigation
	consumed   bool
	err        error
	terminated bool
	termErr    error
}

// awaitInitialNavigationObservation re-resolves the armed initial navigation
// on each committed publication until the resolver can decide, the budget
// expires (the resolver's fallback, or a bounded refusal without one), or the
// run ends. The returned snapshot is the publication the decision was made on,
// so the stream request resolves against the same authority.
func (s *Supervisor) awaitInitialNavigationObservation(ctx context.Context, input *terminalInputLifetime, service ports.BrokerNavigator, pending InitialNavigationNotObserved) initialNavigationTake {
	timer := s.cfg.Clock.NewTimer(initialNavigationObservationBudget)
	defer timer.Stop()
	for {
		select {
		case <-s.nav.brokerChanged():
			snapshot := service.Snapshot()
			navigation, consumed, err := s.takeInitialNavigation(snapshot)
			if errors.Is(err, ErrInitialNavigationNotObserved) {
				_ = errors.As(err, &pending)
				continue
			}
			return initialNavigationTake{snapshot: snapshot, navigation: navigation, consumed: consumed, err: err}
		case <-timer.C():
			s.mu.Lock()
			s.navigationConsumed = true
			s.mu.Unlock()
			if pending.Fallback.Kind != InitialNavigationPicker {
				return initialNavigationTake{snapshot: service.Snapshot(), navigation: pending.Fallback, consumed: true}
			}
			return initialNavigationTake{consumed: true, err: ErrInitialNavigationNotObserved}
		case <-service.Done():
			// The ready loop observes the loss; the intent stays armed for the
			// next adopted connection.
			return initialNavigationTake{}
		case <-ctx.Done():
			return initialNavigationTake{terminated: true, termErr: ctx.Err()}
		case err := <-input.EOF():
			return initialNavigationTake{terminated: true, termErr: terminalReadCause(err)}
		}
	}
}

// runCommittedAttachment admits one committed selection end to end: resolve,
// open the exact stream under the one absolute deadline, run the real
// attachment worker through the supervisor's foreground grant, and return to
// the picker. It reports terminated=true only when the run itself must end
// (process cancellation or terminal EOF); every attachment outcome returns to
// the picker in the same process.
func (s *Supervisor) runInitialNavigation(ctx context.Context, input *terminalInputLifetime, service ports.BrokerNavigator) (bool, error) {
	// The intent is consumed against the first committed publication of the
	// adopted connection; the resolver and the request resolution share that one
	// read.
	snapshot := service.Snapshot()
	navigation, consumed, err := s.takeInitialNavigation(snapshot)
	if errors.Is(err, ErrInitialNavigationNotObserved) {
		var pending InitialNavigationNotObserved
		if errors.As(err, &pending) && pending.Endpoint != "" {
			service.RequestReconcile(pending.Endpoint)
		}
		take := s.awaitInitialNavigationObservation(ctx, input, service, pending)
		if take.terminated {
			return true, take.termErr
		}
		snapshot, navigation, consumed, err = take.snapshot, take.navigation, take.consumed, take.err
	}
	if !consumed {
		return false, nil
	}
	if err != nil {
		s.reportAttachmentFailure(classifyInitialNavigationFailure(err))
		return false, nil
	}
	if navigation.Kind == InitialNavigationPicker {
		// Picker is a success without an operation: no stream is opened, and the
		// intent stays consumed so a later reconnect cannot replay it.
		return false, nil
	}
	request, err := s.resolveInitialStreamRequest(service, snapshot, navigation)
	if err != nil {
		s.reportAttachmentFailure(err)
		return false, nil
	}
	// The picker was hidden behind Connecting while this navigation was
	// pending: keys typed then must not replay as a selection or a close
	// after the attachment returns to it.
	if s.cfg.Picker != nil {
		s.cfg.Picker.TakeOp()
	}
	s.picker.pendingKey = ""
	return s.runResolvedAttachment(ctx, input, service, pickerAttachmentTarget{request: request}, SessionEnvironmentLocalCLI)
}

func (s *Supervisor) runCommittedAttachment(ctx context.Context, input *terminalInputLifetime, service ports.BrokerNavigator, key string) (bool, error) {
	if s.cfg.Picker == nil {
		return false, nil
	}
	request, tab, err := s.resolveCommittedStreamRequest(service, key)
	if err != nil {
		// A refused selection is a typed presentation notice; it never opens a
		// stream or becomes a session write.
		s.reportAttachmentFailure(err)
		return false, nil
	}
	return s.runResolvedAttachment(ctx, input, service, pickerAttachmentTarget{request: request, tab: tab}, SessionEnvironmentLocalPicker)
}

func (s *Supervisor) runResolvedAttachment(ctx context.Context, input *terminalInputLifetime, service ports.BrokerNavigator, target pickerAttachmentTarget, localProvenance SessionEnvironmentProvenance) (terminated bool, termErr error) {
	picker := s.cfg.Picker
	if picker == nil {
		return false, nil
	}
	picker.SetOwnsInput(false)
	input.releasePicker()
	defer func() {
		input.setDiscarding(false)
		// A terminated run never returns to the picker: handing it input back
		// during teardown would let a retired picker consume keys.
		if terminated {
			return
		}
		// No attachment draws next, so its first frame cannot remove the images
		// the last one left, and the picker does not clear the screen.
		s.deleteKittyImages()
		// Whoever owned the terminal since the last picker frame, the next
		// frame must draw the whole box again.
		s.invalidatePickerPresentation()
		// Back on the plain picker there is no attachment to start on.
		s.setPickerCurrent(pickerCurrent{})
		// Publications folded into routes while attached never reached the
		// picker catalogue.
		picker.ApplySnapshot(service.Snapshot())
		picker.SetOwnsInput(true)
		if input != nil && input.pump != nil {
			input.pump.dropUnclaimed()
		}
		input.acquirePicker()
	}()
	// budget.resuming is true while the loop reconnects a lost attachment:
	// attempts then return transport-class failures as attachmentRetry instead
	// of presenting them, so a retry stays on Connecting.
	var budget attachmentResumeBudget
	for {
		attemptStart := s.cfg.Clock.Now()
		outcome := s.attachResolved(ctx, input, service, target, localProvenance, budget.resuming)
		switch outcome.kind {
		case attachmentTerminated:
			return true, outcome.cause
		case attachmentEnded:
			// The attempt already presented a final outcome (session gone,
			// ended, refused).
			return false, nil
		case attachmentSwap:
			// Another target replaces the attachment, chosen by the user, a
			// daemon navigation, or the end of the attached session. It goes
			// through Connecting exactly like any committed selection.
			budget = attachmentResumeBudget{}
			// Keys typed before a returning target is on screen were meant for
			// the session that ended.
			input.setDiscarding(outcome.target.returning)
			// Keys kept for the previous session must not run in the next one;
			// only a resume of the same target replays them.
			if input != nil && input.pump != nil {
				input.pump.dropUnclaimed()
			}
			next, ok := s.withFreshStream(service, outcome.target)
			if !ok {
				return false, nil
			}
			target, localProvenance = next, SessionEnvironmentLocalPicker
			continue
		case attachmentRetry:
			// A resume attempt hit a transport-class failure before
			// attaching (the route or destination is still down): try the
			// same target again.
			outcome.target = target
		}
		now := s.cfg.Clock.Now()
		attempt, ok := budget.spend(outcome.kind, now.Sub(attemptStart), now)
		if !ok {
			s.logger.Warn("client_attachment_resume_exhausted", "endpoint", outcome.target.request.Endpoint, "session", outcome.target.request.Target.SessionName, "attempts", attempt-1, "error", outcome.cause)
			s.transition(supervisorEvent{kind: supervisorAttachEnded, err: outcome.cause})
			s.notifyLifecycle(LifecycleNoticeDestinationFailed)
			s.notifyAttachment(outcome.cause)
			return false, nil
		}
		if terminated, termErr, stop := s.waitResume(ctx, input, service, attempt); terminated || stop {
			return terminated, termErr
		}
		next, ok := s.withFreshStream(service, outcome.target)
		if !ok {
			return false, nil
		}
		s.logger.Info("client_attachment_resume", "endpoint", next.request.Endpoint, "session", next.request.Target.SessionName, "attempt", attempt)
		target = next
	}
}

// attachmentResumeBudget bounds how often one lost attachment reconnects.
type attachmentResumeBudget struct {
	used     int
	resuming bool
	// flaps counts attachments lost before they became stable. They prove
	// the route works but the session drops, so they are capped by count
	// regardless of the outage window.
	flaps int
	// since is when the current outage began; zero before the first spend.
	since time.Time
}

// spend records one resume after an attempt of the given kind that ran for
// up. A live attachment that stayed up for resumeStableAttachment starts a
// fresh budget; one that drops right after attaching keeps counting, so a
// flapping session gives up.
// It returns the 1-based resume attempt, and false once the budget is
// exhausted: more than maxAttachmentResumes flaps, or more than
// maxAttachmentResumes attempts once resumeOutageWindow has passed since the
// outage began. A route that stays down therefore keeps resuming for the
// whole window, while a session that keeps dropping right after it attaches
// gives up quickly.
func (b *attachmentResumeBudget) spend(kind attachmentOutcomeKind, up time.Duration, now time.Time) (int, bool) {
	if kind == attachmentResume {
		if up >= resumeStableAttachment {
			b.used = 0
			b.flaps = 0
		} else {
			b.flaps++
		}
	}
	if b.used == 0 {
		b.since = now
	}
	b.used++
	b.resuming = true
	if b.flaps > maxAttachmentResumes {
		return b.used, false
	}
	return b.used, b.used <= maxAttachmentResumes || now.Sub(b.since) < resumeOutageWindow
}

// withFreshStream gives target a newly allocated stream identity. It is
// allocated right before the open, never earlier: streams opened meanwhile
// (route publications) may have moved the connection's anti-replay window past
// an identity reserved at commit. A refusal is presented.
func (s *Supervisor) withFreshStream(service ports.BrokerNavigator, target pickerAttachmentTarget) (pickerAttachmentTarget, bool) {
	stream, err := service.NextStreamID()
	if err != nil {
		s.reportAttachmentFailure(err)
		return pickerAttachmentTarget{}, false
	}
	target.request.Stream = stream
	return target, true
}

// attachResolved runs one resolved attachment attempt end to end: open the
// exact stream under one absolute deadline, admit the worker through the
// foreground grant, settle it, and classify the result. resuming marks an
// attempt of the resume loop, whose transport-class failures are returned as
// attachmentRetry instead of presented.
func (s *Supervisor) attachResolved(ctx context.Context, input *terminalInputLifetime, service ports.BrokerNavigator, target pickerAttachmentTarget, localProvenance SessionEnvironmentProvenance, resuming bool) attachmentOutcome {
	request := target.request
	fail := func(err error, opened bool) attachmentOutcome {
		if outcome, ok := s.returnFurther(ctx, input, service, target, err, opened); ok {
			return outcome
		}
		return s.attemptFailed(err, resuming)
	}
	// A live local session usually commits within the notice delay; a
	// remote handshake, a resume, or a restore may not, and nothing can paint
	// once the foreground owns the terminal, so their notice shows at once.
	slow := resuming || !request.Local || target.tab.stopped != nil ||
		(request.Admission == ports.BrokerAdmissionExact && !catalogueSessionLive(service.Snapshot(), request))
	s.transition(supervisorEvent{kind: supervisorAttachBegin, slow: slow})
	deadline := startAttachmentDeadline(ctx, s.cfg.Clock)
	defer deadline.finish()

	sessionEnv := s.cfg.SessionEnvironment.Clone()
	if request.Local {
		sessionEnv.Provenance = localProvenance
	} else {
		sessionEnv.Provenance = SessionEnvironmentRemote
		sessionEnv.Env = nil
		sessionEnv.Cwd = ""
	}
	if err := sessionEnv.Validate(); err != nil {
		return s.attemptFailed(err, resuming)
	}
	request.Env = append([]string(nil), sessionEnv.Env...)

	s.logger.Debug("client_stream_open_begin", "local", request.Local, "endpoint", request.Endpoint, "admission", request.Admission, "generation", s.State().Generation)
	openCtx := deadline.Context()
	var keys *resumeWatch
	var cancelOpen context.CancelFunc
	var watchDone chan struct{}
	if resuming {
		keys = input.watchResume(s.cfg.Clock, s.logger)
		openCtx, cancelOpen = context.WithCancel(openCtx)
		watchDone = make(chan struct{})
		go func() {
			defer close(watchDone)
			select {
			case <-keys.cancelled:
				cancelOpen()
			case <-openCtx.Done():
			}
		}()
	}
	var terminalEOF <-chan error
	if target.returning {
		// Nobody waits for an automatic return once the terminal is gone.
		terminalEOF = input.EOF()
	}
	stream, err := s.openStreamTicking(openCtx, terminalEOF, service, request)
	if keys != nil {
		keys.release()
		cancelOpen()
		<-watchDone
		select {
		case <-keys.cancelled:
			s.logger.Info("client_attachment_resume_cancelled", "phase", "stream_open")
			if !supervisorNil(stream) {
				_ = stream.Close()
			}
			s.transition(supervisorEvent{kind: supervisorAttachEnded})
			return attachmentEndedOutcome()
		default:
		}
	}
	var closed terminalClosedError
	if errors.As(err, &closed) {
		return attachmentTerminatedOutcome(terminalReadCause(closed.cause))
	}
	if err != nil {
		s.logger.Warn("client_stream_open_failed", "local", request.Local, "endpoint", request.Endpoint, "code", brokerErrorCode(err), "error", err, "cause", errors.Unwrap(err))
		return fail(deadline.cause(err), false)
	}
	if supervisorNil(stream) {
		return fail(ports.BrokerError{Code: ports.BrokerErrorUnavailable, Text: "broker returned no stream"}, false)
	}
	if err := deadline.adopt(stream); err != nil {
		// The accepted absolute deadline already elapsed before this client
		// saw the stream. Fail the attachment instead of restarting a budget.
		_ = stream.Close()
		return fail(attachmentTimeoutError(err), true)
	}

	worker, err := s.newAttachmentWorker(request, target.tab, func() error {
		deadline.disarm()
		if deadline.expired.Load() {
			return errAttachmentDeadline
		}
		// The session is on screen: keys typed from now on are for it.
		input.setDiscarding(false)
		return nil
	}, sessionEnv)
	if err != nil {
		_ = stream.Close()
		return s.attemptFailed(err, resuming)
	}

	token := AttachmentToken{Generation: s.State().Generation, Attempt: s.nextAttachment.Add(1)}
	s.logger.Debug("client_stream_opened", "local", request.Local, "endpoint", request.Endpoint, "generation", token.Generation, "attempt", token.Attempt)
	run, ok := s.attachments.Begin(deadline.Context(), token, worker, stream)
	if !ok {
		// Another foreground owns the terminal, or the shared reader is
		// claimed. Begin never closes the stream, so the supervisor does.
		_ = stream.Close()
		if resuming {
			// A resume must say why it stopped instead of dropping silently
			// to the picker, so the busy error is presented, never retried.
			s.reportAttachmentFailure(errResumeForegroundBusy)
			return attachmentEndedOutcome()
		}
		s.transition(supervisorEvent{kind: supervisorAttachEnded})
		return attachmentEndedOutcome()
	}
	if input != nil {
		// The attachment owns input again: keys typed from now on reach the
		// session, so the outage's overflow ends here, not at stream open.
		input.resumeOverflowed.Store(false)
	}
	target.request = request
	return s.settleAttachment(ctx, input, service, deadline, run, target, resuming)
}

// openStreamTicking opens one stream while advancing the Connecting spinner,
// so a slow open still shows its delayed notice. No foreground owns the
// terminal before Begin, so painting here never overwrites session output.
// OpenStream honors ctx, so the wait always ends. A terminal end on eof, when
// not nil, cancels the open and returns terminalClosedError.
func (s *Supervisor) openStreamTicking(ctx context.Context, eof <-chan error, service ports.BrokerNavigator, request ports.BrokerOpenStreamRequest) (ports.BrokerLogicalConnection, error) {
	type opened struct {
		stream ports.BrokerLogicalConnection
		err    error
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan opened, 1)
	go func() {
		stream, err := service.OpenStream(ctx, request)
		result <- opened{stream: stream, err: err}
	}()
	for {
		select {
		case r := <-result:
			return r.stream, r.err
		case cause := <-eof:
			cancel()
			if r := <-result; !supervisorNil(r.stream) {
				_ = r.stream.Close()
			}
			return nil, terminalClosedError{cause: cause}
		case <-s.spinnerTick():
			s.cfg.Spinner.AdvanceSpinner(s.State())
		}
	}
}

// terminalClosedError reports that the terminal ended while a stream was
// opening; cause is the read error.
type terminalClosedError struct{ cause error }

func (e terminalClosedError) Error() string { return "client: terminal closed" }

// settleAttachment joins one admitted attachment while watching the parent
// context, terminal EOF, and broker-connection loss. The deadline is the only
// other stop: when it fires before the worker settled, the attachment ends as
// a typed timeout without claiming attachment.
func (s *Supervisor) settleAttachment(ctx context.Context, input *terminalInputLifetime, service ports.BrokerNavigator, deadline *attachmentDeadline, run *attachmentRun, attached pickerAttachmentTarget, resuming bool) attachmentOutcome {
	request := attached.request
	settled := make(chan attachmentSettlement, 1)
	go func() {
		event, adopted := run.Wait(deadline.Context())
		settled <- attachmentSettlement{event: event, adopted: adopted}
	}()

	overlay := &attachmentPickerOverlay{sup: s, run: run, service: service, request: request}
	defer overlay.drop()

	var result attachmentSettlement
	var brokerLost bool
	var terminated bool
	var termErr error
	notices := noticeWake{clock: s.cfg.Clock}
	defer notices.stop()
	spin := spinnerWake{clock: s.cfg.Clock}
	defer spin.stop()
settlement:
	for {
		// Begin has admitted the foreground, which can write before MarkAttached
		// and before the initial publication. Keep presentation invalidation
		// buffered for the next picker state unless the picker overlay owns the
		// terminal; consuming it otherwise could overlay session output with a
		// second terminal writer.
		// Only the shown overlay animates: otherwise, and once a swap detaches
		// the attachment, no timer is left armed.
		var shown pickerHost
		if overlay.active && !overlay.swapping {
			shown = s.cfg.Picker
		}
		select {
		case <-spin.arm(shown):
			spin.stop()
			s.advancePickerSpinner()
			s.renderCurrent()
		case result = <-settled:
			break settlement
		case <-s.attachments.NavigationRequests():
			overlay.enter()
		case <-s.nav.brokerChanged():
			if overlay.active {
				overlay.applyPublication()
			}
			s.publishRoutes(service, run, request)
		case <-s.attachments.RouteDemands():
			s.publishRoutes(service, run, request)
		case message := <-s.attachments.Navigations():
			if !overlay.swapping {
				s.settleDaemonNavigation(service, overlay, message)
			}
		case <-overlay.previewChanged():
			overlay.publishPreview()
		case <-overlay.ops():
			overlay.takeOp()
		case consumed := <-s.attachments.OverlayActions():
			overlay.settleAction(consumed)
		case result := <-s.attachments.InPlaceResults():
			overlay.inPlaceSettled(result)
		case <-overlay.invalidation():
			overlay.resize()
		case <-notices.arm(s.cfg.Picker):
			// Only the shown overlay repaints: while Connecting, the
			// attachment may already own the terminal.
			if overlay.active {
				s.renderCurrent()
			}
		case outcome := <-s.picker.kills.results():
			s.settlePickerKillQuiet(service, outcome)
			if overlay.active {
				s.renderCurrent()
			}
		// Both content channels are nil unless the overlay is shown:
		// overlay.drop retires the debounce and joins the running search.
		case <-s.picker.content.wake():
			s.startPickerContent(service)
			s.renderCurrent()
		case answer := <-s.picker.content.answers():
			s.finishPickerContent(answer)
		case <-service.Done():
			brokerLost = true
			// The broker connection is gone; the supervisor cancels the run and
			// lets the ready loop observe the loss and retire the connection.
			run.Cancel()
			result = <-settled
			break settlement
		case <-ctx.Done():
			run.Cancel()
			result = <-settled
			terminated, termErr = true, ctx.Err()
			break settlement
		case err := <-input.EOF():
			run.Cancel()
			result = <-settled
			terminated, termErr = true, terminalReadCause(err)
			break settlement
		}
	}

	// Parent cancellation wins over a settlement that raced it: the attachment
	// context derives from ctx, so cancellation can settle the run before the
	// ctx.Done case is selected.
	if !terminated {
		if cause := ctx.Err(); cause != nil {
			terminated, termErr = true, cause
		}
	}

	// The attachment settled, so its foreground (and overlay slot) is gone.
	pickerOpen := overlay.active
	overlay.drop()
	s.recordVisits(run, request)
	select {
	case superseded := <-s.attachments.InPlaceResults():
		// The worker settled before the supervisor took its last outcome.
		s.nav.dropSuperseded(superseded)
	default:
	}
	ended, gone := s.recordEnd(run, request, result)
	if !terminated && !brokerLost {
		s.takeSettledNavigation(service, run.token, request)
	}
	// The overlay or a daemon navigation may have committed another target
	// while this attachment was live; this attempt consumes it either way.
	swap := s.nav.takeSwap()
	// An in-place switch still in flight ended with its attachment; the paths
	// below decide what comes next.
	inPlace := s.nav.pendingInPlace
	s.nav.clearInPlace()
	if terminated {
		return attachmentTerminatedOutcome(termErr)
	}
	if swap != nil && !brokerLost {
		// The overlay committed another target and this attachment detached
		// for it: go straight to Connecting for the swap, never through the
		// plain picker.
		return attachmentOutcome{kind: attachmentSwap, target: *swap}
	}
	if deadline.TimedOut() && !result.adopted {
		timeout := attachmentTimeoutError(errAttachmentDeadline)
		if outcome, ok := s.resumeRetry(timeout, resuming); ok {
			return outcome
		}
		if outcome, ok := s.returnFurther(ctx, input, service, attached, timeout, true); ok {
			return outcome
		}
		s.transition(supervisorEvent{kind: supervisorAttachEnded, err: timeout})
		s.notifyAttachment(timeout)
		return attachmentEndedOutcome()
	}
	if errors.Is(result.event.Err, errDetachAndExit) {
		s.logger.Info("client_stream_closed", "local", request.Local, "endpoint", request.Endpoint, "lifecycle", request.Target.LifecycleID.String(), "session", request.Target.SessionName, "reason", "explicit_detach")
		s.transition(supervisorEvent{kind: supervisorAttachEnded})
		s.notifyLifecycle(LifecycleNoticeDetachAndExit)
		return attachmentTerminatedOutcome(nil)
	}
	if errors.Is(result.event.Err, errDetachToPicker) {
		s.logger.Info("client_stream_closed", "local", request.Local, "endpoint", request.Endpoint, "lifecycle", request.Target.LifecycleID.String(), "session", request.Target.SessionName, "reason", "detach_to_picker")
		s.transition(supervisorEvent{kind: supervisorAttachEnded})
		s.notifyLifecycle(LifecycleNoticeDetachToPicker)
		return attachmentEndedOutcome()
	}
	if gone && !brokerLost {
		s.logger.Info("client_stream_closed", "local", request.Local, "endpoint", request.Endpoint, "lifecycle", ended.shown.LifecycleID.String(), "session", ended.shown.SessionName, "reason", "session_gone")
		next, ok := s.afterSessionEnded(service, requestAuthority(request), ended, inPlace, pickerOpen)
		if !ok {
			s.transition(supervisorEvent{kind: supervisorAttachEnded})
		}
		s.notifyLifecycle(LifecycleNoticeSessionEnded)
		if !ok {
			return attachmentEndedOutcome()
		}
		return attachmentOutcome{kind: attachmentSwap, target: next}
	}
	if result.adopted && !brokerLost && !run.fg.Attached() {
		if outcome, ok := s.returnFurther(ctx, input, service, attached, result.event.Err, true); ok {
			return outcome
		}
	}
	if result.adopted && result.event.Kind == AttachmentEventLost && run.fg.Attached() {
		// The stream carrying a live attachment was lost while the broker stayed
		// up. The daemon parks the session for resume, so reconnect to the exact
		// session and tab that were showing instead of dropping to the picker.
		if resume, ok := resumeTarget(request, run.fg); ok {
			s.logger.Warn("client_stream_closed", "local", request.Local, "endpoint", request.Endpoint, "lifecycle", request.Target.LifecycleID.String(), "session", request.Target.SessionName, "reason", result.event.Kind.String(), "error", result.event.Err, "cause", errors.Unwrap(result.event.Err), "resume", true)
			return attachmentOutcome{kind: attachmentResume, target: resume, cause: result.event.Err}
		}
	}
	if result.adopted && (result.event.Kind == AttachmentEventLost || result.event.Kind == AttachmentEventFailed) {
		s.logger.Warn("client_stream_closed", "local", request.Local, "endpoint", request.Endpoint, "lifecycle", request.Target.LifecycleID.String(), "session", request.Target.SessionName, "reason", result.event.Kind.String(), "error", result.event.Err, "cause", errors.Unwrap(result.event.Err))
		// A resume attempt whose stream was lost before attaching is still a
		// transport failure: retry instead of presenting it.
		if result.event.Kind == AttachmentEventLost && resuming {
			return attachmentOutcome{kind: attachmentRetry, cause: result.event.Err}
		}
		s.transition(supervisorEvent{kind: supervisorAttachEnded, err: result.event.Err})
		s.notifyLifecycle(LifecycleNoticeDestinationFailed)
		s.notifyAttachment(result.event.Err)
		return attachmentEndedOutcome()
	}
	// An orderly end, or a run the supervisor retired for a broker loss,
	// returns to the picker with no attachment failure reported. A stream that
	// failed after attachment was lost/failed above, so it can never leave the
	// attached presentation showing.
	s.transition(supervisorEvent{kind: supervisorAttachEnded})
	if !brokerLost {
		s.logger.Info("client_stream_closed", "local", request.Local, "endpoint", request.Endpoint, "lifecycle", request.Target.LifecycleID.String(), "session", request.Target.SessionName, "reason", result.event.Kind.String())
		s.notifyLifecycle(LifecycleNoticeSessionEnded)
	}
	return attachmentEndedOutcome()
}

// sessionEnd describes the removal of an attached session.
type sessionEnd struct {
	// shown is the session last on screen.
	shown protocol.ExactSessionTarget
	// switchingTo is the unfinished in-place destination, or zero. When set,
	// either session may be the removed one.
	switchingTo protocol.ExactSessionTarget
}

// recordEnd reports whether the settled attachment ended because its session
// was removed. Whatever comes next, a session known to be gone leaves the
// history, since the catalogue may still list it.
func (s *Supervisor) recordEnd(run *attachmentRun, request ports.BrokerOpenStreamRequest, result attachmentSettlement) (sessionEnd, bool) {
	var gone sessionGoneError
	if !result.adopted || !errors.As(result.event.Err, &gone) {
		return sessionEnd{}, false
	}
	shown, _, known := run.fg.committedSnapshot()
	if !known {
		return sessionEnd{}, false
	}
	end := sessionEnd{shown: shown, switchingTo: gone.switchingTo}
	if pending := s.nav.pendingInPlace; pending != nil && pending.target.request.Target != shown {
		end.switchingTo = pending.target.request.Target
	}
	authority := requestAuthority(request)
	source := routeID{authority: authority, lifecycle: shown.LifecycleID}
	if end.switchingTo == (protocol.ExactSessionTarget{}) {
		s.nav.ledger().forget(source)
	} else {
		s.nav.unproven = unprovenEnd{source: source, destination: routeID{authority: authority, lifecycle: end.switchingTo.LifecycleID}}
	}
	return end, true
}

// afterSessionEnded picks where the client goes once the attached session is
// gone: the session it was already switching to in place, else the previously
// visited one, like the back-session command. It reports false for the picker:
// there is no such session, or the picker is open and the user is already
// choosing.
func (s *Supervisor) afterSessionEnded(service ports.BrokerNavigator, authority routeAuthority, end sessionEnd, inPlace *pendingInPlace, pickerOpen bool) (pickerAttachmentTarget, bool) {
	if pickerOpen {
		s.cfg.UI.failNavigation()
		return pickerAttachmentTarget{}, false
	}
	snapshot := service.Snapshot()
	candidates := s.nav.ledger().visited(snapshot)
	if end.switchingTo != (protocol.ExactSessionTarget{}) {
		candidates = slices.DeleteFunc(candidates, func(routed routeLedgerTarget) bool {
			return routed.authority == authority && routed.target == end.switchingTo
		})
		if inPlace != nil && inPlace.target.request.Target == end.switchingTo {
			// The picked tab travels with the choice.
			next := inPlace.target
			next.returning, next.earlier = true, candidates
			return next, true
		}
		candidates = slices.Insert(candidates, 0, routeLedgerTarget{authority: authority, target: end.switchingTo})
	}
	next, ok := s.returnTo(service, snapshot, candidates)
	if !ok || next.request.Target != end.switchingTo || requestAuthority(next.request) != authority {
		s.cfg.UI.failNavigation()
	}
	return next, ok
}

// maxAttachmentResumes is the minimum number of resume attempts before the
// client may give up on a lost attachment. Giving up also requires the outage
// to have lasted resumeOutageWindow, so a flaky mobile link keeps resuming
// instead of dropping to the picker after a few seconds.
const maxAttachmentResumes = 5

// resumeOutageWindow is how long one outage keeps resuming. It matches the
// daemon's park window for a detached remote attachment: past it the session
// view is gone anyway.
const resumeOutageWindow = 15 * time.Minute

// resumeStableAttachment is how long a resumed attachment must stay up before
// its next loss gets a fresh resume budget.
const resumeStableAttachment = 30 * time.Second

// resumeTarget builds the exact reattach request for a lost attachment: the
// session and tab it last committed, over the same local or remote route. A
// foreground that never committed a session has nothing to resume.
func resumeTarget(request ports.BrokerOpenStreamRequest, fg *attachmentForeground) (pickerAttachmentTarget, bool) {
	target, tab, known := fg.committedSnapshot()
	if !known || target.Validate() != nil {
		return pickerAttachmentTarget{}, false
	}
	resume := request
	resume.Admission = ports.BrokerAdmissionExact
	resume.Target = target
	resume.Name = ""
	return pickerAttachmentTarget{request: resume, tab: attachmentTab{preferred: tab}}, true
}

// waitResume presents Connecting and waits one backoff interval before the
// next resume attempt. It settles early on cancellation or terminal EOF
// (terminated), or with stop on broker loss, which leaves the ready loop to
// observe and retire the connection, or when the user cancels the resume
// with Ctrl-C or Esc, which returns to the picker. Other keys typed during
// the outage are kept and replayed into the session once it resumes.
func (s *Supervisor) waitResume(ctx context.Context, input *terminalInputLifetime, service ports.BrokerNavigator, attempt int) (terminated bool, termErr error, stop bool) {
	s.transition(supervisorEvent{kind: supervisorAttachBegin, slow: true})
	delay := supervisorBackoffDelay(uint64(attempt), s.cfg.Jitter)
	timer := s.cfg.Clock.NewTimer(delay)
	defer stopSupervisorTimer(timer)
	keys := input.watchResume(s.cfg.Clock, s.logger)
	defer keys.release()
	for {
		select {
		case <-keys.cancelled:
			// The user gave up on the outage: back to the picker, quietly.
			s.logger.Info("client_attachment_resume_cancelled", "attempt", attempt)
			s.transition(supervisorEvent{kind: supervisorAttachEnded})
			return false, nil, true
		case <-timer.C():
			// Release resolves an Esc typed just before the backoff ended,
			// which may still cancel.
			keys.release()
			select {
			case <-keys.cancelled:
				s.logger.Info("client_attachment_resume_cancelled", "attempt", attempt)
				s.transition(supervisorEvent{kind: supervisorAttachEnded})
				return false, nil, true
			default:
			}
			return false, nil, false
		case <-ctx.Done():
			return true, ctx.Err(), false
		case err := <-input.EOF():
			return true, terminalReadCause(err), false
		case <-service.Done():
			s.transition(supervisorEvent{kind: supervisorAttachEnded})
			return false, nil, true
		case <-s.presentationInvalidation():
			s.renderResizeInvalidation()
		case <-s.spinnerTick():
			s.cfg.Spinner.AdvanceSpinner(s.State())
		}
	}
}

// resumeRetry turns a transport-class failure of a resume attempt into an
// attachmentRetry outcome, so runResolvedAttachment retries while Connecting
// stays up. Any other failure, or a failure outside a resume, is not retried.
func (s *Supervisor) resumeRetry(err error, resuming bool) (attachmentOutcome, bool) {
	if !resuming || !resumableFailure(err) {
		return attachmentOutcome{}, false
	}
	s.logger.Info("client_attachment_resume_failed", "code", brokerErrorCode(err), "error", err, "cause", errors.Unwrap(err))
	return attachmentOutcome{kind: attachmentRetry, cause: err}, true
}

// attemptFailed ends one attachment attempt that failed before settlement:
// a resume retries a transport-class failure, anything else is presented.
func (s *Supervisor) attemptFailed(err error, resuming bool) attachmentOutcome {
	if outcome, ok := s.resumeRetry(err, resuming); ok {
		return outcome
	}
	s.reportAttachmentFailure(err)
	return attachmentEndedOutcome()
}

// resumableFailure reports whether a resume attempt failed for a transport
// reason worth retrying. Refusals, protocol failures, and an ambiguous outcome
// are final.
func resumableFailure(err error) bool {
	var lost ports.BrokerStreamLost
	if errors.As(err, &lost) {
		return true
	}
	var typed ports.BrokerError
	if !errors.As(err, &typed) {
		return false
	}
	switch typed.Code {
	case ports.BrokerErrorUnavailable, ports.BrokerErrorTimeout, ports.BrokerErrorAttachmentLost:
		return true
	default:
		return false
	}
}

// reportAttachmentFailure returns to the picker with a typed, visible failure.
func (s *Supervisor) reportAttachmentFailure(err error) {
	s.transition(supervisorEvent{kind: supervisorAttachEnded, err: err})
	// Classification order matters: a local refusal never dialed a destination,
	// so it must not be reported as one, and only a genuinely unknown outcome
	// gets its own notice.
	var catalogueErr pickerCatalogueError
	var brokerErr ports.BrokerError
	switch {
	case errors.As(err, &catalogueErr):
		s.notifyLifecycle(LifecycleNoticeSelectionUnavailable)
	case errors.As(err, &brokerErr) && brokerErr.Code == ports.BrokerErrorOutcomeUnknown:
		s.notifyLifecycle(LifecycleNoticeOutcomeUnknown)
	default:
		s.notifyLifecycle(LifecycleNoticeDestinationFailed)
	}
	s.notifyAttachment(err)
}

// notifyAttachment publishes the typed failure to the optional observer.
func (s *Supervisor) notifyAttachment(err error) {
	if s.cfg.Notify == nil || err == nil {
		return
	}
	s.cfg.Notify(s.State(), err)
}

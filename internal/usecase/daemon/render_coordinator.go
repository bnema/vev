package daemon

import (
	"runtime"
	"sync"
	"time"

	"bnema.dev/vev/internal/ports"
)

type renderCoordinator struct {
	mu   sync.Mutex
	opts renderCoordinatorOptions

	// Coalesced pending state: latest wins, reset stays sticky, and at most
	// one deadline wake may be armed at a time (cap-1).
	pending       bool
	pendingReset  bool
	pendingUrgent bool
	// queueMarked spans the coordinator's actual pending interval, from first
	// enqueue until fire consumes the coalesced work.
	queueMarked      bool
	queueCorrelation ports.RuntimeCorrelation
	// pendingPreview is accounted separately from the attachment wake:
	// viewers may consume a coalesced target snapshot while output is
	// still ACK-blocked.
	pendingPreview bool
	// ackDeferred records that at least one attachment's render wake was
	// blocked by output-window capacity. ACK notifications use ackDeferredFor
	// to flush only the acknowledging attachment's work.
	ackDeferred    bool
	ackDeferredFor map[*attachedClient]bool
	// pendingGeneration identifies the latest coalesced session mutation.
	// delivered records which attachment incarnations have consumed it, so a
	// blocked peer can catch up without replaying the wake to healthy peers.
	pendingGeneration uint64
	delivered         map[*attachedClient]uint64
	// pendingShared is set by session-owned producers. Attachment-owned
	// invalidations retain only their exact target lease here.
	pendingShared  bool
	pendingTargets map[*attachedClient]*attachmentLease
	// ackBlocked retains the first rejected ACK-capacity probe until the
	// matching consume or lifecycle closure releases that exact interval.
	ackBlocked *ackBlockedSpan
	// deadlineDue closes the handoff between a timer worker receiving its tick
	// and fire observing unavailable ACK capacity.
	deadlineDue bool
	coalesced   int
	// outputPressure carries recent bulk-burst pressure between completed
	// batches. It selects a bounded 8–16ms deadline without letting a busy
	// batch perpetually reset its own timer.
	outputPressure int

	// previewWakes tracks preview subscriptions by observer, so one watcher
	// cannot replace another's live preview.
	previewWakes map[previewObserver]previewSubscription

	// attachments and leases are coordinator-owned lifecycle snapshots. Shared
	// render work is not tied to any one attachment; leases only fence callbacks
	// for the attachment that captured them.
	attachments map[*attachedClient]struct{}
	leases      map[*attachedClient]*attachmentLease
	torndown    bool

	resize resizeRequestMetadata
	// Each lane owns one complete immutable worker token at a time.
	resizeLane timerLane
	retryLane  timerLane
	metrics    renderCoordinatorBurstMetrics
	// normalLane owns render invalidation deadlines. The supervisor is only
	// waited by the session owner after terminal teardown has rejected future
	// registrations.
	normalLane timerLane
	armed      bool
	supervisor timerSupervisor
	// syncBatches is keyed by the stable pane owner. Each pane owns an
	// independent watchdog; composition remains gated until every batch ends.
	syncBatches map[*pane]*syncBatch
	// syncRegistryVersion changes for every batch identity mutation. fire
	// snapshots it before evaluating visibility and retries if a producer
	// publishes or completes a batch during that unlocked evaluation.
	syncRegistryVersion uint64
}

// newRenderCoordinator constructs a coordinator bound to opts. It starts no
// goroutine; deadline scheduling is armed lazily by invalidate.
func newRenderCoordinator(opts renderCoordinatorOptions) *renderCoordinator {
	return &renderCoordinator{opts: opts}
}

// detachNormalTimerLocked removes the complete current token. The caller may
// stop it only after dropping c.mu and must never wait for its worker.
func (c *renderCoordinator) detachNormalTimerLocked() *timerToken {
	return c.normalLane.detachLocked()
}

type syncBatch struct {
	generation uint64
	// renderable is evaluated outside c.mu: tab/session visibility locks may be
	// acquired by this predicate.
	renderable func() bool
	force      func()
	lane       timerLane
	hold       syncHoldTimes
	// due is the hold deadline the watchdog timer is currently armed for.
	due time.Time
	// shortened wakes the watchdog when the deadline moves before due.
	shortened chan struct{}
}

// syncHoldTimes dates one held synchronized update. It follows the pane across
// owners, so a move neither restarts nor shortens the hold.
type syncHoldTimes struct {
	started, lastOutput time.Time
	// restarted records that a read ended the held update and began another:
	// output no longer belongs to the update that started the hold.
	restarted bool
}

func (h syncHoldTimes) deadline() time.Time {
	if h.restarted {
		return h.started.Add(syncIdleTimeout)
	}
	idle := h.lastOutput.Add(syncIdleTimeout)
	if ceiling := h.started.Add(maxSyncUpdateDuration); ceiling.Before(idle) {
		return ceiling
	}
	return idle
}

func detachSyncBatchLocked(batch *syncBatch) *timerToken { return batch.lane.detachLocked() }

func (c *renderCoordinator) detachSyncTimersLocked() []*timerToken {
	workers := make([]*timerToken, 0, len(c.syncBatches))
	for pane, batch := range c.syncBatches {
		workers = append(workers, detachSyncBatchLocked(batch))
		delete(c.syncBatches, pane)
		c.syncRegistryVersion++
	}
	return workers
}

// invalidate publishes a coordinator-owned producer transition. Callers that
// carry an attachment identity must use invalidateForAttachment instead.
func (c *renderCoordinator) invalidate(inv renderInvalidation) bool {
	return c.invalidateForAttachment(nil, inv)
}

// invalidateForAttachment publishes only while source is still registered.
// This check shares c.mu with attachment lifecycle changes, making a stale
// timer callback unable to enqueue work for a newer attachment incarnation.
// A nil source represents an internal pane/session invalidation.
func (c *renderCoordinator) invalidateForAttachment(source *attachedClient, inv renderInvalidation) bool {
	return c.invalidateForAttachmentAtResizeEpoch(source, 0, inv)
}

// invalidateForLease publishes an attachment-owned transition only for the
// exact lifecycle incarnation that captured it.
func (c *renderCoordinator) invalidateForLease(source *attachedClient, lease *attachmentLease, inv renderInvalidation) bool {
	return c.invalidateForLeaseAtResizeEpoch(source, lease, 0, inv)
}

// invalidateForAttachmentAtResizeEpoch additionally requires epoch to remain
// current when nonzero, so a completed resize cannot publish after a newer
// request supersedes it.
func (c *renderCoordinator) invalidateForAttachmentAtResizeEpoch(source *attachedClient, epoch uint64, inv renderInvalidation) bool {
	return c.invalidateForLeaseAtResizeEpoch(source, nil, epoch, inv)
}

// renderInvalidationReservation is the in-memory half of an invalidation.
// finish performs observer, timer, and callback work after ownership fences are
// released.
type renderInvalidationReservation struct {
	coordinator      *renderCoordinator
	invalidation     renderInvalidation
	onInvalidate     func(renderInvalidation)
	queueStart       bool
	queueCorrelation ports.RuntimeCorrelation
	observer         ports.RuntimeObserver
	old              *timerToken
	arm              bool
	generation       uint64
	delay            time.Duration
	clock            ports.Clock
}

// reserveInvalidationForLeaseAtResizeEpoch publishes only coordinator memory.
// It is safe inside a short pane-owner fence and performs no timer or observer
// calls.
func (c *renderCoordinator) reserveInvalidationForLeaseAtResizeEpoch(source *attachedClient, lease *attachmentLease, epoch uint64, inv renderInvalidation) (*renderInvalidationReservation, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reserveInvalidationForLeaseAtResizeEpochLocked(source, lease, epoch, inv)
}

func (c *renderCoordinator) reserveInvalidationForLeaseAtResizeEpochLocked(source *attachedClient, lease *attachmentLease, epoch uint64, inv renderInvalidation) (*renderInvalidationReservation, bool) {
	if c.torndown || (lease != nil && (!c.leaseCurrentLocked(lease, true) || lease.attachment != source)) ||
		(source != nil && !c.attachmentRegisteredLocked(source)) ||
		(epoch != 0 && (c.resize.epoch != epoch || c.resize.source != source || (lease != nil && c.resize.lease != lease))) {
		return nil, false
	}
	reservation := &renderInvalidationReservation{coordinator: c, invalidation: inv, onInvalidate: c.opts.onInvalidate}
	c.metrics.invalidations.Add(1)
	c.pendingGeneration++
	if c.pendingGeneration == 0 {
		c.pendingGeneration = 1
	}
	wasPending, wasUrgent, wasPreviewPending := c.pending, c.pendingUrgent, c.pendingPreview
	if !wasPending {
		c.ackDeferred = false
		c.ackDeferredFor = nil
		c.deadlineDue = false
		if c.opts.observer != nil {
			c.queueMarked = true
			c.queueCorrelation = ports.NewRuntimeCorrelation()
			reservation.queueCorrelation = c.queueCorrelation
			reservation.queueStart = true
		}
	}
	c.pending = true
	if source == nil {
		c.pendingShared = true
		c.pendingTargets = nil
	} else if !c.pendingShared {
		if c.pendingTargets == nil {
			c.pendingTargets = make(map[*attachedClient]*attachmentLease)
		}
		targetLease := lease
		if targetLease == nil {
			targetLease = c.leases[source]
		}
		if targetLease != nil {
			c.pendingTargets[source] = targetLease
		}
	}
	c.pendingReset = c.pendingReset || inv.reset
	c.pendingUrgent = c.pendingUrgent || inv.class == invalidateUrgent
	c.pendingPreview = c.pendingPreview || len(c.previewWakes) != 0
	c.coalesced++
	reservation.arm = !wasPending || !c.armed || (!wasUrgent && c.pendingUrgent) || (!wasPreviewPending && c.pendingPreview) || c.deadlineDue
	if reservation.arm {
		_, reservation.old = c.normalLane.replaceLocked()
	}
	reservation.generation = c.normalLane.generation
	reservation.delay = minOutputRenderDeadline + time.Duration(c.outputPressure)*time.Millisecond
	if c.pendingUrgent {
		reservation.delay = urgentRenderDeadline
	}
	reservation.clock = c.opts.clock
	reservation.observer = c.opts.observer
	c.armed = c.armed || reservation.arm
	return reservation, true
}

func (r *renderInvalidationReservation) finish() {
	if r == nil || r.coordinator == nil {
		return
	}
	c := r.coordinator
	if r.queueStart && r.observer != nil {
		r.observer.ObserveRuntime(ports.NewRuntimeMarkWithCorrelation("daemon", r.queueCorrelation, ports.RuntimeQueueEnqueued, 0, true))
	}
	stopDetachedTimer(r.old)
	if !r.arm || r.clock == nil {
		if r.onInvalidate != nil {
			r.onInvalidate(r.invalidation)
		}
		return
	}
	timer := r.clock.NewTimer(r.delay)
	timerC := timer.C()
	c.mu.Lock()
	valid := !c.torndown && c.pending && c.normalLane.generation == r.generation
	var token *timerToken
	if valid && timerC != nil {
		token = c.normalLane.publishLocked(r.generation, timer)
		valid = token != nil
		if valid {
			c.supervisor.startLocked(token, timerC, func() {
				c.markDeadlineDue(token)
				c.fireFromTimer(token, false, true)
			})
		}
	}
	c.mu.Unlock()
	if !valid {
		timer.Stop()
	} else if timerC == nil {
		timer.Stop()
		c.fire(r.generation, false, true)
	}
	if r.onInvalidate != nil {
		r.onInvalidate(r.invalidation)
	}
	if valid && timerC != nil {
		runtime.Gosched()
	}
}

// invalidateForLeaseAtResizeEpoch is the attachment-callback variant: it
// rejects a callback whose source pointer still matches but whose lifecycle
// lease has been revoked.
func (c *renderCoordinator) invalidateForLeaseAtResizeEpoch(source *attachedClient, lease *attachmentLease, epoch uint64, inv renderInvalidation) bool {
	reservation, ok := c.reserveInvalidationForLeaseAtResizeEpoch(source, lease, epoch, inv)
	if !ok {
		return false
	}
	reservation.finish()
	return true
}

// notifyAck reports that the client acknowledged an output state, releasing
// at most one attachment's blocked wake. It never bypasses an unexpired normal
// or urgent deadline.
func (c *renderCoordinator) notifyAck() { c.notifyAckForLease(nil) }

// notifyAckForLease prevents an acknowledgement captured by an obsolete active
// frame from flushing another attachment's render queue. A nil lease is
// reserved for coordinator-owned/direct test callers.
func (c *renderCoordinator) notifyAckForLease(lease *attachmentLease) {
	c.mu.Lock()
	if lease != nil {
		if !c.leaseCurrentLocked(lease, true) || !c.ackDeferredFor[lease.attachment] {
			c.mu.Unlock()
			return
		}
	} else if !c.ackDeferred && !c.deadlineDue {
		c.mu.Unlock()
		return
	}
	if !c.pending {
		c.mu.Unlock()
		return
	}
	gen := c.normalLane.generation
	blocked := c.ackBlocked
	c.ackBlocked = nil
	c.mu.Unlock()
	if blocked != nil {
		blocked.finish(true)
	}
	c.fire(gen, false, false)
}

// retryCapacity restores only the attachment whose wake failed the final
// capacity check. Readiness is an atomic observation, so paint may discover
// backpressure after fire has marked the wake delivered. Requeueing the exact
// wake generation keeps that stale result from clearing shared work and avoids
// making a healthy peer wait for the blocked attachment.
func (c *renderCoordinator) retryCapacity(w renderWake, lease *attachmentLease) {
	if lease == nil || w.generation == 0 {
		return
	}
	var queueStart bool
	c.mu.Lock()
	if !c.leaseCurrentLocked(lease, true) || c.pendingGeneration < w.generation {
		c.mu.Unlock()
		return
	}
	// A newer wake already attempted this lease; its callback owns any
	// capacity retry. An older callback may still widen a newer targeted wake
	// to include this lease when that newer wake never reached it.
	if c.pendingGeneration > w.generation && lease.deliveredGeneration == c.pendingGeneration {
		c.mu.Unlock()
		return
	}
	if !c.pending {
		c.pending = true
		c.pendingReset = w.reset
		c.pendingUrgent = w.urgent
		c.pendingShared = false
		c.pendingTargets = map[*attachedClient]*attachmentLease{lease.attachment: lease}
		c.coalesced = max(1, w.coalesced)
		c.deadlineDue = false
		c.armed = false
		if c.opts.observer != nil && !c.queueMarked {
			c.queueMarked = true
			c.queueCorrelation = ports.NewRuntimeCorrelation()
			queueStart = true
		}
	} else {
		c.pendingReset = c.pendingReset || w.reset
		c.pendingUrgent = c.pendingUrgent || w.urgent
		if !c.pendingShared {
			if c.pendingTargets == nil {
				c.pendingTargets = make(map[*attachedClient]*attachmentLease)
			}
			c.pendingTargets[lease.attachment] = lease
		}
	}
	if c.delivered != nil {
		delete(c.delivered, lease.attachment)
	}
	if c.ackDeferredFor == nil {
		c.ackDeferredFor = make(map[*attachedClient]bool)
	}
	c.ackDeferredFor[lease.attachment] = true
	c.ackDeferred = true
	generation := c.pendingGeneration
	queueCorrelation := c.queueCorrelation
	observer := c.opts.observer
	c.supervisor.startTaskLocked(func() { c.retryPendingGeneration(generation) })
	c.mu.Unlock()
	if queueStart && observer != nil {
		observer.ObserveRuntime(ports.NewRuntimeMarkWithCorrelation("daemon", queueCorrelation, ports.RuntimeQueueEnqueued, 0, true))
	}
}

func (c *renderCoordinator) retryPendingGeneration(generation uint64) {
	c.mu.Lock()
	if c.torndown || !c.pending || c.pendingGeneration != generation {
		c.mu.Unlock()
		return
	}
	gen, token := c.normalLane.generation, c.normalLane.token
	c.mu.Unlock()
	c.fireWithTimerToken(token, gen, false, false)
}

// noteSyncBegin records a synchronized-output batch for its stable pane and
// arms that pane's watchdog. Overlapping pane batches are independent.
// markDeadlineDue records a received timer tick before the worker probes ACK
// readiness, so a concurrent ACK cannot miss an already-expired deadline.
func (c *renderCoordinator) markDeadlineDue(token *timerToken) {
	c.mu.Lock()
	if c.fireValidLocked(token, token.generation, false) {
		c.deadlineDue = true
	}
	c.mu.Unlock()
}

func (c *renderCoordinator) noteSyncBegin(p *pane, gen uint64, force ...func()) {
	var renderable func() bool
	if c.opts.syncRenderable != nil {
		renderable = func() bool { return c.opts.syncRenderable(p) }
	}
	c.noteSyncBeginWithRenderability(p, gen, renderable, force...)
}

// syncTimerCleanup carries detached timer work across an enclosing pane or
// coordinator critical section. finish never waits for a worker.
type syncTimerCleanup struct{ tokens []*timerToken }

func (cleanup *syncTimerCleanup) add(token *timerToken) {
	if token != nil {
		cleanup.tokens = append(cleanup.tokens, token)
	}
}

func (cleanup *syncTimerCleanup) append(other syncTimerCleanup) {
	cleanup.tokens = append(cleanup.tokens, other.tokens...)
}

func (cleanup syncTimerCleanup) finish() {
	for _, token := range cleanup.tokens {
		stopDetachedTimer(token)
	}
}

// noteSyncBeginWithRenderability records lifecycle unconditionally while the
// supplied predicate decides dynamically whether this batch gates composition.
func (c *renderCoordinator) noteSyncBeginWithRenderability(p *pane, gen uint64, renderable func() bool, force ...func()) {
	c.beginSyncBatchWithRenderability(p, gen, renderable, force...).finish()
}

// beginSyncBatchWithRenderability publishes a batch and returns every timer
// detached while doing so. Callers that already own pane.mu defer finish until
// after releasing the parsing fence.
func (c *renderCoordinator) beginSyncBatchWithRenderability(p *pane, gen uint64, renderable func() bool, force ...func()) syncTimerCleanup {
	return c.resumeSyncBatch(p, gen, syncHoldTimes{}, renderable, force...)
}

// resumeSyncBatch is beginSyncBatchWithRenderability for an update that is
// already held since hold.started; a zero hold starts now.
func (c *renderCoordinator) resumeSyncBatch(p *pane, gen uint64, hold syncHoldTimes, renderable func() bool, force ...func()) syncTimerCleanup {
	var now time.Time
	if c.opts.clock != nil {
		now = c.opts.clock.Now()
	}
	if hold == (syncHoldTimes{}) {
		hold = syncHoldTimes{started: now, lastOutput: now}
	}
	var cleanup syncTimerCleanup
	c.mu.Lock()
	if c.torndown {
		c.mu.Unlock()
		return cleanup
	}
	if c.syncBatches == nil {
		c.syncBatches = make(map[*pane]*syncBatch)
	}
	if previous := c.syncBatches[p]; previous != nil {
		cleanup.add(detachSyncBatchLocked(previous))
	}
	batch := &syncBatch{generation: gen, renderable: renderable, hold: hold, due: hold.deadline(), shortened: make(chan struct{}, 1)}
	delay := batch.due.Sub(now)
	if len(force) != 0 {
		batch.force = force[0]
	}
	c.syncBatches[p] = batch
	c.syncRegistryVersion++
	clock := c.opts.clock
	c.mu.Unlock()
	if clock == nil {
		return cleanup
	}

	// Both timer operations are external. A reentrant callback may replace or
	// remove batch; identity validation below rejects this stale timer.
	timer := clock.NewTimer(delay)
	timerC := timer.C()
	c.mu.Lock()
	valid := !c.torndown && c.syncBatches[p] == batch && batch.generation == gen && batch.lane.generation == 0
	var token *timerToken
	if valid && timerC != nil {
		batch.lane.generation = gen
		token = batch.lane.publishLocked(gen, timer)
		valid = token != nil
		if valid {
			c.supervisor.startTaskLocked(func() {
				defer close(token.done)
				if c.awaitSyncDeadline(p, batch, token, timerC) {
					c.runSyncWatchdog(p, batch, token)
				}
			})
		}
	}
	c.mu.Unlock()
	if !valid || timerC == nil {
		cleanup.add(&timerToken{timer: timer})
	}
	return cleanup
}

// noteSyncOutput records output received inside a held update; restarted
// reports that it ended an update and left another open. It calls no Timer
// method: only the watchdog rearms its timer.
func (c *renderCoordinator) noteSyncOutput(p *pane, gen uint64, restarted bool) {
	if c.opts.clock == nil {
		return
	}
	now := c.opts.clock.Now()
	c.mu.Lock()
	if batch := c.syncBatches[p]; batch != nil && batch.generation == gen {
		batch.hold.lastOutput = now
		batch.hold.restarted = batch.hold.restarted || restarted
		if batch.hold.deadline().Before(batch.due) {
			select {
			case batch.shortened <- struct{}{}:
			default:
			}
		}
	}
	c.mu.Unlock()
}

// detachSyncBatchGeneration removes only the exact pane generation. It returns
// timer cleanup to the caller so no Timer method runs under an enclosing pane
// or coordinator lock, and the removed batch's hold times (zero if none).
func (c *renderCoordinator) detachSyncBatchGeneration(p *pane, gen uint64) (syncTimerCleanup, syncHoldTimes) {
	var cleanup syncTimerCleanup
	var hold syncHoldTimes
	c.mu.Lock()
	batch := c.syncBatches[p]
	if batch != nil && batch.generation == gen {
		delete(c.syncBatches, p)
		c.syncRegistryVersion++
		cleanup.add(detachSyncBatchLocked(batch))
		hold = batch.hold
	}
	c.mu.Unlock()
	return cleanup, hold
}

// awaitSyncDeadline waits until the hold deadline, rearming the watchdog as
// output postpones or shortens it. It reports false once the batch is obsolete.
func (c *renderCoordinator) awaitSyncDeadline(p *pane, batch *syncBatch, token *timerToken, timerC <-chan time.Time) bool {
	rearmed := false
	for {
		expired := false
		select {
		case <-timerC:
			expired = true
		case <-batch.shortened:
		case <-token.cancel:
			// Detach stops the timer, possibly before a Reset below.
			if rearmed {
				token.timer.Stop()
			}
			return false
		}
		c.mu.Lock()
		valid := !c.torndown && c.syncBatches[p] == batch && batch.generation == token.generation && batch.lane.token == token
		due := batch.hold.deadline()
		postponed := due.After(batch.due)
		batch.due = due
		c.mu.Unlock()
		if !valid {
			return false
		}
		if expired && !postponed {
			return true
		}
		remaining := due.Sub(c.opts.clock.Now())
		if remaining <= 0 {
			return true
		}
		token.timer.Reset(remaining)
		rearmed = true
	}
}

func (c *renderCoordinator) runSyncWatchdog(p *pane, batch *syncBatch, token *timerToken) {
	// Keep the batch registered while force runs. A concurrent render must
	// continue to observe the synchronized-output gate until the VT has
	// authoritatively closed the batch.
	if batch.force != nil {
		batch.force()
	}

	// force may synchronously end this batch, replace it with a newer
	// generation, or tear down the coordinator. Remove only the exact
	// snapshot that expired, then publish one urgent completion wake.
	c.mu.Lock()
	current := c.syncBatches[p]
	valid := !c.torndown && current == batch && current.generation == token.generation && current.lane.token == token
	var stopped *timerToken
	if valid {
		delete(c.syncBatches, p)
		c.syncRegistryVersion++
		stopped = detachSyncBatchLocked(batch)
		if len(c.syncBatches) == 0 && c.pending {
			c.pendingUrgent = true
		}
	}
	c.mu.Unlock()
	if valid {
		stopDetachedTimer(stopped)
		// Reevaluate the aggregate gate only after forcing this pane.
		c.fireCurrent(true)
	}
}

// noteSyncEnd records completion for exactly one pane batch. It only flushes
// after the aggregate gate opens.
func (c *renderCoordinator) noteSyncEnd(p *pane, gen uint64) {
	// Visibility may acquire session/tab locks, so evaluate it outside c.mu.
	c.mu.Lock()
	batch := c.syncBatches[p]
	if batch == nil || batch.generation != gen {
		c.mu.Unlock()
		return
	}
	renderable := batch.renderable
	c.mu.Unlock()
	wasRenderable := renderable == nil || renderable()
	if c.removeSyncEnd(p, gen, wasRenderable) {
		c.fireCurrent(false)
	}
}

// removeSyncEnd removes a batch without invoking a predicate or callback. PTY
// processing calls it while pane.mu is still held, so a deadline can never
// compose the post-Write partial screen between mutation and publication.
// The caller must invoke fireCurrent only after releasing pane.mu.
func (c *renderCoordinator) removeSyncEnd(p *pane, gen uint64, renderable bool) bool {
	c.mu.Lock()
	batch := c.syncBatches[p]
	if batch == nil || batch.generation != gen {
		c.mu.Unlock()
		return false
	}
	delete(c.syncBatches, p)
	c.syncRegistryVersion++
	worker := detachSyncBatchLocked(batch)
	if renderable && len(c.syncBatches) == 0 && c.pending {
		c.pendingUrgent = true
	}
	c.mu.Unlock()
	stopDetachedTimer(worker)
	return renderable
}

// noteSyncPaneRemoved releases a pane watchdog when pane lifecycle ends.
func (c *renderCoordinator) noteSyncPaneRemoved(p *pane) {
	c.mu.Lock()
	var worker *timerToken
	if batch := c.syncBatches[p]; batch != nil {
		delete(c.syncBatches, p)
		c.syncRegistryVersion++
		worker = detachSyncBatchLocked(batch)
	}
	c.mu.Unlock()
	stopDetachedTimer(worker)
}

// previewObserver identifies one preview subscription by pointer identity.
// The coordinator never calls into it; it only keys the subscription, so any
// pointer owned by the watcher (for example its watch state) qualifies.
type previewObserver any

type previewSubscription struct {
	generation uint64
	fn         func(renderWake)
}

// subscribePreviewFor installs the preview observer's wake callback. fn runs
// without coordinator locks on every coalesced wake and must never block. A
// newer generation wins, so a delayed subscription cannot replace it.
func (c *renderCoordinator) subscribePreviewFor(observer previewObserver, generation uint64, fn func(renderWake)) bool {
	if observer == nil || fn == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.torndown {
		return false
	}
	if current, ok := c.previewWakes[observer]; ok && current.generation > generation {
		return false
	}
	if c.previewWakes == nil {
		c.previewWakes = make(map[previewObserver]previewSubscription)
	}
	c.previewWakes[observer] = previewSubscription{generation: generation, fn: fn}
	return true
}

// teardownPreviewFor removes observer's subscription only when it still
// belongs to generation. A delayed teardown cannot clear a newer subscription.
func (c *renderCoordinator) teardownPreviewFor(observer previewObserver, generation uint64) {
	c.mu.Lock()
	if current, ok := c.previewWakes[observer]; ok && current.generation == generation {
		delete(c.previewWakes, observer)
	}
	c.mu.Unlock()
}

// hasPreviewSubscribers reports whether any presentation is currently
// previewing this coordinator's tab. A headless tab stays renderable while a
// preview subscriber watches it.
func (c *renderCoordinator) hasPreviewSubscribers() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.previewWakes) != 0
}

func (c *renderCoordinator) attachmentRegisteredLocked(ac *attachedClient) bool {
	if ac == nil {
		return false
	}
	_, ok := c.attachments[ac]
	return ok
}

func (c *renderCoordinator) installLeaseLocked(ac *attachedClient, ready bool) *attachmentLease {
	if ac == nil {
		return nil
	}
	if c.attachments == nil {
		c.attachments = make(map[*attachedClient]struct{})
	}
	if c.leases == nil {
		c.leases = make(map[*attachedClient]*attachmentLease)
	}
	c.attachments[ac] = struct{}{}
	if lease := c.leases[ac]; lease != nil && lease.active {
		lease.ready = ready
		return lease
	}
	lease := &attachmentLease{attachment: ac, ready: ready, active: true}
	c.leases[ac] = lease
	if c.delivered != nil {
		delete(c.delivered, ac)
	}
	if c.ackDeferredFor != nil {
		delete(c.ackDeferredFor, ac)
	}
	return lease
}

// attachmentLease returns the exact currently published lease for ac. Welcome
// continuations capture this before their transport write and revalidate it at
// every side-effect boundary.
func (c *renderCoordinator) attachmentLease(ac *attachedClient) *attachmentLease {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.torndown {
		return nil
	}
	lease := c.leases[ac]
	if lease == nil || !lease.active {
		return nil
	}
	return lease
}

func (c *renderCoordinator) leaseCurrent(lease *attachmentLease, ready bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leaseCurrentLocked(lease, ready)
}

// leaseCurrentLocked is a short, non-reentrant effect admission check. It
// must not be used to retain c.mu across input routing, transport operations,
// or other arbitrary handler work.
func (c *renderCoordinator) leaseCurrentLocked(lease *attachmentLease, ready bool) bool {
	return !c.torndown && lease != nil && lease.active &&
		c.leases[lease.attachment] == lease && (!ready || lease.ready)
}

// attach binds an already-handshaken internal attachment. Route/resume use
// attachWithReadiness(..., false) until their Welcome frame is accepted.
func (c *renderCoordinator) attach(ac *attachedClient) { c.attachWithReadiness(ac, true) }

func (c *renderCoordinator) attachWithReadiness(ac *attachedClient, ready bool) *attachmentLease {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.attachWithReadinessLocked(ac, ready)
}

// attachWithReadinessLocked publishes one attachment while the coordinator
// lock is already held by an ordered transition publication.
func (c *renderCoordinator) attachWithReadinessLocked(ac *attachedClient, ready bool) *attachmentLease {
	if c.torndown {
		return nil
	}
	return c.installLeaseLocked(ac, ready)
}

// rebindAttachmentWithReadinessLocked retires the previous lease before
// publishing a new one for the same attachment object. A queued wake carries
// the old lease pointer, so reusing it would let that wake paint a rebound
// transport.
func (c *renderCoordinator) rebindAttachmentWithReadinessLocked(ac *attachedClient, ready bool) *attachmentLease {
	if c.torndown {
		return nil
	}
	if lease := c.leases[ac]; lease != nil {
		lease.cancelUIFenceLocked()
		lease.active = false
		delete(c.leases, ac)
	}
	return c.installLeaseLocked(ac, ready)
}

// markAttachmentReady completes only the captured attachment incarnation.
func (c *renderCoordinator) markAttachmentReady(lease *attachmentLease) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.leaseCurrentLocked(lease, false) {
		return false
	}
	lease.ready = true
	return true
}

// wakeCurrent validates an attachment-specific wake. Shared wakes have no
// lease and remain valid while the coordinator is live; their paint callback
// rechecks each attachment's connection fence.
func (c *renderCoordinator) wakeCurrent(w renderWake) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.torndown && (w.lease == nil || c.leaseCurrentLocked(w.lease, true))
}

type renderLifecycleCleanup struct {
	tokens []*timerToken
	// previews wake every torn-down preview observer once, so a watcher
	// revalidates its target instead of waiting for its revalidation timer.
	previews         []func(renderWake)
	observer         ports.RuntimeObserver
	queueCorrelation ports.RuntimeCorrelation
	queueMarked      bool
	ackBlocked       *ackBlockedSpan
}

func (cleanup renderLifecycleCleanup) finish() {
	for _, token := range cleanup.tokens {
		stopDetachedTimer(token)
	}
	for _, fn := range cleanup.previews {
		fn(renderWake{})
	}
	if cleanup.queueMarked && cleanup.observer != nil {
		cleanup.observer.ObserveRuntime(ports.NewRuntimeMarkWithCorrelation("daemon", cleanup.queueCorrelation, ports.RuntimeQueueDequeued, 0, false))
	}
	if cleanup.ackBlocked != nil {
		cleanup.ackBlocked.finish(false)
	}
}

// beginDetach invalidates pending work. It never waits for detached workers.
func (c *renderCoordinator) beginDetach(ac *attachedClient) renderLifecycleCleanup {
	c.mu.Lock()
	cleanup := c.beginDetachLocked(ac)
	c.mu.Unlock()
	return cleanup
}

// beginDetachLocked is the prelocked lifecycle seam used when registry,
// current-session, and lease publication must share one commit boundary.
func (c *renderCoordinator) beginDetachLocked(ac *attachedClient) renderLifecycleCleanup {
	if ac == nil || !c.attachmentRegisteredLocked(ac) {
		return renderLifecycleCleanup{}
	}
	delete(c.attachments, ac)
	if lease := c.leases[ac]; lease != nil {
		lease.cancelUIFenceLocked()
		lease.active = false
		delete(c.leases, ac)
	}
	delete(c.delivered, ac)
	delete(c.ackDeferredFor, ac)
	// Shared pending output belongs to the session, not the detached
	// attachment. Keep it alive while another attachment remains registered.
	if len(c.attachments) != 0 {
		var cleanup renderLifecycleCleanup
		if c.resize.source == ac {
			_, resizeTimer := c.resizeLane.replaceLocked()
			_, retryTimer := c.retryLane.replaceLocked()
			cleanup.tokens = []*timerToken{resizeTimer, retryTimer}
		}
		return cleanup
	}
	return c.resetAttachmentLifecycleLocked()
}

func (c *renderCoordinator) resetAttachmentLifecycleLocked() renderLifecycleCleanup {
	c.pending = false
	c.pendingReset = false
	c.pendingUrgent = false
	c.ackDeferred = false
	c.ackDeferredFor = nil
	c.delivered = nil
	c.pendingPreview = false
	c.pendingShared = false
	c.pendingTargets = nil
	c.coalesced = 0
	_, timer := c.normalLane.replaceLocked()
	c.armed = false
	_, resizeTimer := c.resizeLane.replaceLocked()
	_, retryTimer := c.retryLane.replaceLocked()
	cleanup := renderLifecycleCleanup{
		tokens:           []*timerToken{timer, resizeTimer, retryTimer},
		observer:         c.opts.observer,
		queueCorrelation: c.queueCorrelation,
		queueMarked:      c.queueMarked,
		ackBlocked:       c.ackBlocked,
	}
	c.queueMarked, c.ackBlocked = false, nil
	return cleanup
}

// noteDetach is for callers that hold no outer lifecycle locks.
func (c *renderCoordinator) noteDetach(ac *attachedClient) {
	c.beginDetach(ac).finish()
}

// beginSessionTeardown is terminal phase one. It rejects future worker
// registration and atomically detaches every complete lane token.
func (c *renderCoordinator) beginSessionTeardown() renderLifecycleCleanup {
	c.mu.Lock()
	if c.torndown {
		c.mu.Unlock()
		return renderLifecycleCleanup{}
	}
	c.torndown = true
	for ac, lease := range c.leases {
		lease.cancelUIFenceLocked()
		lease.active = false
		delete(c.attachments, ac)
	}
	c.leases = nil
	c.attachments = nil
	previews := make([]func(renderWake), 0, len(c.previewWakes))
	for _, subscription := range c.previewWakes {
		previews = append(previews, subscription.fn)
	}
	c.previewWakes = nil
	c.pending = false
	_, resizeTimer := c.resizeLane.replaceLocked()
	_, retryTimer := c.retryLane.replaceLocked()
	c.ackDeferred = false
	c.ackDeferredFor = nil
	c.delivered = nil
	c.pendingPreview = false
	c.pendingShared = false
	c.pendingTargets = nil
	_, timer := c.normalLane.replaceLocked()
	c.armed = false
	workers := c.detachSyncTimersLocked()
	observer, queueCorrelation, queueMarked := c.opts.observer, c.queueCorrelation, c.queueMarked
	ackBlocked := c.ackBlocked
	c.queueMarked, c.ackBlocked = false, nil
	c.mu.Unlock()
	return renderLifecycleCleanup{
		tokens:           append([]*timerToken{timer, resizeTimer, retryTimer}, workers...),
		previews:         previews,
		observer:         observer,
		queueCorrelation: queueCorrelation,
		queueMarked:      queueMarked,
		ackBlocked:       ackBlocked,
	}
}

// waitForTimerWorkers is terminal phase two. Only the session owner invokes it,
// after beginSessionTeardown has made future supervisor registration impossible.
func (c *renderCoordinator) waitForTimerWorkers() { c.supervisor.wait() }

// invalidateRender is the sole producer fan-in. In tests and transitional
// headless paths without an attached coordinator it retains the old private
// compositor; attached sessions always schedule through their coordinator.
func (d *Daemon) invalidateRender(entry *session, ac *attachedClient, reset bool, producer string) {
	if rc := attachmentRenderCoordinator(entry); rc != nil {
		invalidation := renderInvalidation{class: invalidateUrgent, reset: reset, producer: producer}
		if rc.invalidateForAttachment(ac, invalidation) {
			return
		}
		// Additional attachments do not borrow another attachment's lease.
		// Their shared mutation still schedules the session wake, whose fanout
		// paints every live attachment with its own output state.
		if ac != nil && attachmentRegistered(entry, ac) && ac.currentAttachmentSession() == entry {
			if rc.invalidate(invalidation) {
				return
			}
			d.paint(entry, ac, reset, nil)
		}
		return
	}
	if ac != nil {
		d.paint(entry, ac, reset, nil)
	}
}

// invalidateRenderNow publishes through the coordinator but immediately
// flushes the wake when the client can accept state. Attach uses this path so
// the required first full frame never depends on a debounce timer.
func (d *Daemon) invalidateRenderNow(entry *session, ac *attachedClient, reset bool, producer string) {
	if rc := attachmentRenderCoordinator(entry); rc != nil {
		if rc.invalidateForAttachment(ac, renderInvalidation{class: invalidateUrgent, reset: reset, producer: producer}) {
			rc.fireCurrent(false)
			return
		}
		if ac != nil && attachmentRegistered(entry, ac) && ac.currentAttachmentSession() == entry {
			d.paint(entry, ac, reset, nil)
		}
		return
	}
	if ac != nil {
		d.paint(entry, ac, reset, nil)
	}
}

func (c *renderCoordinator) fire(gen uint64, watchdog, deadline bool) {
	c.mu.Lock()
	if !watchdog && c.normalLane.generation != gen {
		c.mu.Unlock()
		return
	}
	token := c.normalLane.token
	c.mu.Unlock()
	c.fireWithTimerToken(token, gen, watchdog, deadline)
}

// fireCurrentForLease makes the selected attachment's wake synchronous. The
// handshake must not finish before that attachment's first output is emitted,
// while other attachments remain independently asynchronous.
func (c *renderCoordinator) fireCurrentForLease(lease *attachmentLease) {
	c.mu.Lock()
	gen := c.normalLane.generation
	token := c.normalLane.token
	c.mu.Unlock()
	c.fireWithTimerTokenAndLease(token, gen, false, false, lease)
}

// fireFromTimer consumes a normal deadline using its exact immutable token.
func (c *renderCoordinator) fireFromTimer(token *timerToken, watchdog, deadline bool) {
	c.fireWithTimerToken(token, token.generation, watchdog, deadline)
}

func (c *renderCoordinator) fireWithTimerToken(token *timerToken, gen uint64, watchdog, deadline bool) {
	c.fireWithTimerTokenAndLease(token, gen, watchdog, deadline, nil)
}

func (c *renderCoordinator) attachmentAckReady(ac *attachedClient) bool {
	if c.opts.ackReadyFor != nil {
		return c.opts.ackReadyFor(ac)
	}
	return true
}

func (c *renderCoordinator) fireWithTimerTokenAndLease(token *timerToken, gen uint64, watchdog, deadline bool, syncLease *attachmentLease) {
	// Readiness probes enter each attachment's send path, which may in turn
	// read coordinator metadata. Never hold c.mu across those callbacks.
	c.mu.Lock()
	if !c.fireValidLocked(token, gen, watchdog) {
		c.mu.Unlock()
		return
	}
	if c.pendingGeneration == 0 {
		c.pendingGeneration = 1
	}
	// lease.ready is guarded by c.mu (markAttachmentReady writes it), so only
	// leases already ready under the lock are probed after unlocking.
	probe := make(map[*attachedClient]*attachmentLease, len(c.leases))
	for ac, lease := range c.leases {
		if lease != nil && lease.active && lease.ready {
			probe[ac] = lease
		}
	}
	c.mu.Unlock()

	ready := make(map[*attachmentLease]bool, len(probe))
	for ac, lease := range probe {
		// Welcome holds attachment.sendMu while its transport Send is in
		// flight. Do not probe an incarnation before it is ready.
		ready[lease] = c.attachmentAckReady(ac)
	}

	// The readiness callback can detach, replace, or publish a sync batch.
	// syncGateOpenLocked retries predicate evaluation on every registry change
	// and returns holding c.mu, so pending consumption has no intervening gap.
	c.mu.Lock()
	if !c.fireValidLocked(token, gen, watchdog) {
		c.mu.Unlock()
		return
	}
	if !c.syncGateOpenLocked() {
		c.mu.Unlock()
		return
	}
	if !c.fireValidLocked(token, gen, watchdog) {
		c.mu.Unlock()
		return
	}

	// Re-snapshot after every external readiness probe. A replacement may have
	// retired one of the leases we probed while the callback was unlocked.
	leases := make(map[*attachedClient]*attachmentLease, len(c.leases))
	for ac, lease := range c.leases {
		if lease != nil && lease.active {
			leases[ac] = lease
		}
	}
	var attachmentLeases map[*attachedClient]*attachmentLease
	if len(leases) != 0 {
		attachmentLeases = make(map[*attachedClient]*attachmentLease, len(leases))
	}
	blockedByAck := false
	allDelivered := true
	if len(leases) != 0 {
		for ac, lease := range leases {
			if !c.pendingShared && len(c.pendingTargets) != 0 {
				targetLease, targeted := c.pendingTargets[ac]
				if !targeted || targetLease != lease {
					continue
				}
			}
			if c.delivered[ac] == c.pendingGeneration {
				continue
			}
			allDelivered = false
			if !lease.ready {
				continue
			}
			canReady, probed := ready[lease]
			if !probed {
				continue
			}
			if canReady {
				attachmentLeases[ac] = lease
				if c.ackDeferredFor != nil {
					delete(c.ackDeferredFor, ac)
				}
				continue
			}
			blockedByAck = true
			if c.ackDeferredFor == nil {
				c.ackDeferredFor = make(map[*attachedClient]bool)
			}
			c.ackDeferredFor[ac] = true
		}
	}
	// Without any attachment lease (headless sessions and coordinator-only
	// callers) nothing gates output, so a shared invalidation renders directly.
	leaselessOutput := len(leases) == 0 && (c.pendingShared || len(c.pendingTargets) == 0)
	outputReady := len(attachmentLeases) != 0 || leaselessOutput
	if len(leases) != 0 {
		for ac, lease := range leases {
			if !c.pendingShared && len(c.pendingTargets) != 0 {
				targetLease, targeted := c.pendingTargets[ac]
				if !targeted || targetLease != lease {
					continue
				}
			}
			if c.delivered[ac] != c.pendingGeneration {
				allDelivered = false
				break
			}
		}
	}
	if leaselessOutput {
		allDelivered = true
	}
	wakeGeneration := uint64(0)
	if len(leases) != 0 {
		wakeGeneration = c.pendingGeneration
	}
	w := renderWake{reset: c.pendingReset, urgent: c.pendingUrgent, coalesced: c.coalesced, generation: wakeGeneration, attachmentLeases: attachmentLeases, watchdog: watchdog}
	if syncLease != nil {
		if selected, ok := attachmentLeases[syncLease.attachment]; ok && selected == syncLease {
			w.lease = syncLease
		}
	}
	previews := c.takePendingPreviewsLocked()
	worker := c.detachNormalTimerLocked()
	c.armed = false

	var ackStart *ackBlockedSpan
	if blockedByAck && deadline && c.ackBlocked == nil && c.opts.observer != nil {
		// Install the span while coordinator state is owned. Its Start
		// publication runs unlocked, and its own handoff defers End until that
		// call has returned.
		ackStart = newACKBlockedSpan(c.opts.observer)
		c.ackBlocked = ackStart
	}
	c.ackDeferred = len(c.ackDeferredFor) != 0
	if !outputReady && !allDelivered {
		c.mu.Unlock()
		stopDetachedTimer(worker)
		if ackStart != nil {
			ackStart.publishStart()
		}
		c.notifyPreviews(w, previews)
		return
	}

	if outputReady {
		for ac, lease := range attachmentLeases {
			if c.delivered == nil {
				c.delivered = make(map[*attachedClient]uint64)
			}
			c.delivered[ac] = c.pendingGeneration
			lease.deliveredGeneration = c.pendingGeneration
		}
	}
	if len(leases) != 0 {
		allDelivered = true
		for ac, lease := range leases {
			if !c.pendingShared && len(c.pendingTargets) != 0 {
				targetLease, targeted := c.pendingTargets[ac]
				if !targeted || targetLease != lease {
					continue
				}
			}
			if c.delivered[ac] != c.pendingGeneration {
				allDelivered = false
				break
			}
		}
	}
	complete := allDelivered || (len(leases) == 0 && outputReady)
	if complete {
		c.pending, c.pendingReset, c.pendingUrgent, c.ackDeferred, c.deadlineDue, c.coalesced, c.armed = false, false, false, false, false, 0, false
		c.ackDeferredFor = nil
		c.delivered = nil
		c.pendingShared = false
		c.pendingTargets = nil
	}
	if outputReady {
		c.metrics.wakes.Add(1)
		c.metrics.coalesced.Add(uint64(w.coalesced))
		if !w.urgent {
			if w.coalesced > 1 {
				c.outputPressure += w.coalesced - 1
				if c.outputPressure > int((maxOutputRenderDeadline-minOutputRenderDeadline)/time.Millisecond) {
					c.outputPressure = int((maxOutputRenderDeadline - minOutputRenderDeadline) / time.Millisecond)
				}
			} else if c.outputPressure > 0 {
				c.outputPressure--
			}
		}
	}
	observer, queueCorrelation, queueMarked := c.opts.observer, c.queueCorrelation, c.queueMarked
	ackBlocked := c.ackBlocked
	if complete {
		c.queueMarked, c.ackBlocked = false, nil
	}
	wake := c.opts.wake
	c.mu.Unlock()
	stopDetachedTimer(worker)
	if ackStart != nil {
		ackStart.publishStart()
	}
	if complete && queueMarked && observer != nil {
		observer.ObserveRuntime(ports.NewRuntimeMarkWithCorrelation("daemon", queueCorrelation, ports.RuntimeQueueDequeued, 0, true))
	}
	if complete && ackBlocked != nil {
		ackBlocked.finish(true)
	}
	if outputReady && wake != nil {
		wake(w)
	}
	c.notifyPreviews(w, previews)
}

func (c *renderCoordinator) fireValidLocked(token *timerToken, gen uint64, watchdog bool) bool {
	if c.torndown || !c.pending || watchdog {
		return !c.torndown && c.pending
	}
	return c.normalLane.generation == gen && (token == nil || c.normalLane.token == token)
}

// syncGateOpen evaluates pane visibility without c.mu, then reacquires and
// validates the complete batch identity set before accepting that result.
// syncGateOpen evaluates visibility outside c.mu and returns with c.mu held
// only when the registry version still matches the snapshot. The caller must
// consume pending state before unlocking, eliminating the gate-to-consume gap.
func (c *renderCoordinator) syncGateOpenLocked() bool {
	for {
		version := c.syncRegistryVersion
		batches := make([]*syncBatch, 0, len(c.syncBatches))
		for _, batch := range c.syncBatches {
			batches = append(batches, batch)
		}
		c.mu.Unlock()

		gated := false
		for _, batch := range batches {
			if batch.renderable == nil || batch.renderable() {
				gated = true
				break
			}
		}
		if hook := c.opts.afterSyncGateEvaluated; hook != nil {
			hook()
		}

		c.mu.Lock()
		if version == c.syncRegistryVersion {
			return !gated
		}
	}
}

// takePendingPreviewsLocked snapshots and consumes picker preview delivery
// for this target generation. Preview callbacks are never ACK-gated.
func (c *renderCoordinator) takePendingPreviewsLocked() []func(renderWake) {
	if !c.pendingPreview {
		return nil
	}
	c.pendingPreview = false
	previews := make([]func(renderWake), 0, len(c.previewWakes))
	for _, subscription := range c.previewWakes {
		previews = append(previews, subscription.fn)
	}
	return previews
}

func (c *renderCoordinator) notifyPreviews(w renderWake, previews []func(renderWake)) {
	for _, fn := range previews {
		fn(w)
	}
}

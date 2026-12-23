package broker

import (
	"context"
	"errors"
	"time"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
)

// Watched observation.
//
// While a client is subscribed, a successfully probed daemon is followed over
// one long-lived catalogue watch instead of being probed on the demand
// cadence. The probe stays the only path that establishes authority and
// decides availability: a watch only refreshes a confirmed observation. Once a
// watch delivered, it replaces the scheduled probes of its daemon; explicit
// demand still probes. When it ends, for whatever reason, no failure is
// recorded: a probe is scheduled one demand cadence after the last success,
// and its result restarts the watch. A stream that keeps closing therefore
// costs one probe and one watch per cadence. A probe that contradicts a watch,
// by not reaching the daemon or by finding another identity or incarnation,
// retires it.

// watchSilenceLimit ends a watch that stopped delivering: the daemon resends
// its catalogue every keepalive.
const watchSilenceLimit = 3 * protocol.CatalogueWatchKeepalive

var errWatchInvalidUpdate = errors.New("broker: catalogue watch delivered an unpublishable observation")

// watchKey names the watched daemon: the local one, or one endpoint.
type watchKey struct {
	local    bool
	endpoint string
}

// daemonWatch is one live watch. Its token fences its updates.
type daemonWatch struct {
	token  uint64
	cancel context.CancelFunc
	// delivering is set by the first update; until then the daemon is still
	// probed on its schedule.
	delivering bool
	// silentAt is when the watch is given up without a further update. The
	// first one may take as long as a probe, which covers a fresh dial.
	silentAt time.Time
}

// watcherForLocked returns the run function of a watch on key, or nil when
// that daemon is only polled. Callers must hold r.mu.
func (r *Registry) watcherForLocked(key watchKey) func(context.Context, func(ports.BrokerDaemonObservation)) error {
	if key.local {
		if r.local == nil || nilDependency(r.local.Watcher) {
			return nil
		}
		return r.local.Watcher.WatchLocal
	}
	host, ok := r.hosts[key.endpoint]
	if !ok || nilDependency(r.watcher) {
		return nil
	}
	registration, watcher := host.Registration, r.watcher
	return func(ctx context.Context, publish func(ports.BrokerDaemonObservation)) error {
		return watcher.WatchHost(ctx, registration, publish)
	}
}

// wantWatchLocked records that a probe confirmed key reachable; the next
// dispatch starts its watch. Callers must hold r.mu.
func (r *Registry) wantWatchLocked(key watchKey) {
	if r.demand > 0 {
		r.wanted[key] = true
	}
}

// startWatchesLocked starts the wanted watches. Callers must hold r.mu.
func (r *Registry) startWatchesLocked(ctx context.Context, now time.Time, results chan<- probeResult) {
	for key := range r.wanted {
		delete(r.wanted, key)
		if r.watches[key] != nil || r.demand == 0 {
			continue
		}
		run := r.watcherForLocked(key)
		if run == nil {
			continue
		}
		r.attempts++
		token := r.attempts
		watchCtx, cancel := context.WithCancel(ctx)
		r.watches[key] = &daemonWatch{token: token, cancel: cancel, silentAt: now.Add(max(r.probeTimeout, watchSilenceLimit))}
		interval := remoteWatchInterval
		if key.local {
			interval = localWatchInterval
		}
		r.watching.Add(1)
		go func() {
			defer r.watching.Done()
			send := func(result probeResult) {
				result.local, result.endpoint = key.local, key.endpoint
				result.watch, result.attempt, result.at = true, token, r.clock.Now()
				select {
				case results <- result:
				case <-watchCtx.Done():
				}
			}
			// next is when the following update may be delivered. A watcher
			// publishes sequentially.
			var next time.Time
			err := run(watchCtx, func(observation ports.BrokerDaemonObservation) {
				if !r.waitUntil(watchCtx, next) {
					return
				}
				send(probeResult{snapshot: observation})
				next = r.clock.Now().Add(interval)
			})
			if err == nil {
				err = errors.New("broker: catalogue watch ended")
			}
			send(probeResult{err: err})
		}()
	}
}

// waitUntil blocks until at on the registry clock and reports false when ctx
// ends first. A watch update waits here for the minimum interval the daemon was
// asked to keep, so a peer that ignores it is held back by its own unread
// stream. Callers must not hold r.mu.
func (r *Registry) waitUntil(ctx context.Context, at time.Time) bool {
	delay := at.Sub(r.clock.Now())
	if delay <= 0 {
		return true
	}
	timer := r.clock.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C():
		return true
	case <-ctx.Done():
		return false
	}
}

// stopWatchLocked retires the watch of key, if any. Callers must hold r.mu.
func (r *Registry) stopWatchLocked(key watchKey) {
	delete(r.wanted, key)
	if watch := r.watches[key]; watch != nil {
		watch.cancel()
		delete(r.watches, key)
	}
}

// stopAllWatchesLocked retires every watch. Callers must hold r.mu.
func (r *Registry) stopAllWatchesLocked() {
	clear(r.wanted)
	for key := range r.watches {
		r.stopWatchLocked(key)
	}
}

// deliveringLocked reports whether key is followed by a watch that delivered,
// so it needs no scheduled probe. Callers must hold r.mu.
func (r *Registry) deliveringLocked(key watchKey) bool {
	watch := r.watches[key]
	return watch != nil && watch.delivering
}

// endWatchLocked retires a watch that stopped on its own and schedules the
// probe that decides what became of the daemon. Callers must hold r.mu.
func (r *Registry) endWatchLocked(key watchKey, reason error) {
	token := r.watches[key].token
	r.stopWatchLocked(key)
	r.log.Debug("broker_watch_ended", "local", key.local, "endpoint", key.endpoint, "err", reason)
	// An explicit probe that found the daemon absent or failing meanwhile
	// scheduled its own, slower, retry.
	if key.local {
		if r.localHost.Availability == domain.RemoteAvailabilityReachable {
			r.localHost.NextDue = r.localHost.LastSuccess.Add(r.jitter(r.demandFreshForLocal, localProbeKey, token))
		}
		return
	}
	if host, ok := r.hosts[key.endpoint]; ok && host.Availability == domain.RemoteAvailabilityReachable {
		host.NextDue = host.LastSuccess.Add(r.jitter(r.demandFreshForRemote, key.endpoint, token))
		r.hosts[key.endpoint] = host
	}
}

// expireWatchesLocked ends every watch that stayed silent too long. Callers
// must hold r.mu.
func (r *Registry) expireWatchesLocked(now time.Time) {
	for key, watch := range r.watches {
		if !now.Before(watch.silentAt) {
			r.endWatchLocked(key, errors.New("broker: catalogue watch went silent"))
		}
	}
}

// applyWatchLocked adopts one watch update or end. A retired watch has no
// record left under its token, so its late results are dropped. Callers must
// hold r.mu.
func (r *Registry) applyWatchLocked(result probeResult) {
	key := watchKey{local: result.local, endpoint: result.endpoint}
	watch := r.watches[key]
	if watch == nil || watch.token != result.attempt || r.revisionExhaustedLocked() {
		return
	}
	if result.err != nil {
		r.endWatchLocked(key, result.err)
		return
	}
	if result.snapshot.Availability != domain.RemoteAvailabilityReachable {
		r.endWatchLocked(key, errWatchInvalidUpdate)
		return
	}
	current := r.localHost
	if !key.local {
		current = r.hosts[key.endpoint]
	}
	observed, err := adoptObservation(key.local, result, current)
	if err != nil {
		r.endWatchLocked(key, errors.Join(errWatchInvalidUpdate, err))
		return
	}
	// An explicit probe in flight stays visible until its own result.
	observed.Checking = current.Checking
	attempt := r.localAttempt
	if !key.local {
		attempt = r.inflight[key.endpoint]
	}
	if attempt != nil {
		attempt.pushed = true
	}
	watch.delivering = true
	watch.silentAt = result.at.Add(watchSilenceLimit)
	observed.NextDue = watch.silentAt
	if key.local {
		r.localHost = observed
	} else {
		r.hosts[key.endpoint] = observed
	}
	r.publishLocked(true)
}

// keepPushed reconciles a successful probe with a watch update that arrived
// after the probe was dispatched. For the same daemon process the pushed state
// is kept with the probe's success times. It is normally the newer one; an
// update held back by the minimum interval may predate the probe, and the
// daemon's next push then corrects it. Another identity or incarnation is the
// probe's to decide.
func keepPushed(current, probed ports.BrokerDaemonObservation) ports.BrokerDaemonObservation {
	if !sameDaemon(current, probed) {
		return probed
	}
	kept := current
	kept.Checking = false
	if probed.LastSuccess.After(kept.LastSuccess) {
		kept.LastSuccess = probed.LastSuccess
	}
	kept.LastAttempt = kept.LastSuccess
	return kept
}

// sameDaemon reports whether two observations are of one daemon process.
func sameDaemon(a, b ports.BrokerDaemonObservation) bool {
	return a.Identity == b.Identity && a.Incarnation == b.Incarnation
}

// adoptObservation turns a confirmed reachable result into the publishable
// observation of the daemon whose live projection is current. NextDue is left
// to the caller.
//
// Configured authority comes only from the registry's own projection: a result
// supplies observed state, never endpoint, registration, policy, display
// origin, or rank. The stamped observation must be fully valid: partial
// identity, or an inventory without a known catalogue, is an invalid response,
// never a published observation. A remote one must also satisfy the durable
// rule the store applies, so nothing is published as if it had persisted.
func adoptObservation(local bool, result probeResult, current ports.BrokerDaemonObservation) (ports.BrokerDaemonObservation, error) {
	stamp := stampObservationAuthority
	validate := ports.ValidateDurableHostProjection
	if local {
		stamp, validate = stampLocalAuthority, validateLocalObservation
	}
	observed := stamp(result.snapshot.Clone(), current)
	observed.Checking = false
	observed.LastAttempt = result.at
	observed.LastSuccess = result.at
	observed.ConsecutiveFailures = 0
	observed.LastFailure = domain.RemoteFailure{}
	observed.FailureEpisode = current.FailureEpisode
	if err := observed.Validate(); err != nil {
		return ports.BrokerDaemonObservation{}, err
	}
	if err := validate(observed); err != nil {
		return ports.BrokerDaemonObservation{}, err
	}
	return observed, nil
}

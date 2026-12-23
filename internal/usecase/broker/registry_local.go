package broker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
)

// Broker-owned local observation.
//
// The broker's own machine daemon is not a configured host: it has no
// endpoint, no registration, and no durable membership. It is observed through
// the same probe lifecycle as a remote host, but its configured authority
// (display origin and policy) is supplied by the composition and its entry is
// always published first, at index zero, and never persisted. Observing the
// local daemon only reads: the probe dials the broker-owned local route, and
// the shared observation implementation behind it opens exactly one
// BrokerStreamObservation stream, asks for the daemon's own catalogue through
// the existing typed control protocol, and validates the answer. It therefore
// never attaches, never claims a geometry, never requests an admission, never
// creates a session or process, and never starts a stopped daemon.

// localProbeKey seeds the deterministic jitter for the local probe schedule.
// It is a fixed token, so local retry and refresh jitter is reproducible and
// independent of the configured remotes. A remote endpoint spelled "local"
// shares the seed, which affects only the jitter spread and never identity.
const localProbeKey = "local"

// LocalProbe observes the broker's own machine daemon without attaching to it
// or starting a stopped daemon. It reports only observed state: the observed
// daemon identity, incarnation, protocol version, capabilities, availability,
// failure, freshness, and session inventory. Configured authority (the local
// flag, display origin, policy, and rank) is stamped by the registry and never
// trusted from the probe; unknown identity, version, or inventory is zero and
// is never invented. The returned observation must satisfy
// ports.BrokerDaemonObservation.Validate once the registry stamps authority.
//
// ProbeLocal must honor cancellation: the registry cancels the attempt context
// when the run settles, and a probe that ignores cancellation delays shutdown.
type LocalProbe interface {
	ProbeLocal(ctx context.Context) (ports.BrokerDaemonObservation, error)
}

// LocalObservation configures observation of the broker's own machine daemon.
// The display origin and policy are configured authority: the registry stamps
// them onto every local publication and never reads them from a probe. The
// probe is the sole observed-state source.
type LocalObservation struct {
	// DisplayOrigin is the presentation hint published for the local entry. It
	// is a display value only and never routing authority.
	DisplayOrigin string
	// Policy is the exact connection policy of the local binding.
	Policy ports.BrokerPolicy
	// Probe observes the local daemon. It is required.
	Probe LocalProbe
	// Watcher, when non-nil, follows a reachable local daemon while a client
	// is subscribed (see RegistryConfig.Watcher).
	Watcher ports.BrokerLocalWatcher
}

// validate refuses a local observation the registry could not publish or fence.
func (l *LocalObservation) validate() error {
	if l == nil {
		return nil
	}
	if nilDependency(l.Probe) {
		return errors.New("broker: local observation has no probe")
	}
	if err := l.Policy.Validate(); err != nil {
		return fmt.Errorf("broker: local observation authority: %w", err)
	}
	if l.DisplayOrigin == "" || ports.SanitizeBrokerDisplayText(l.DisplayOrigin) != l.DisplayOrigin {
		return errors.New("broker: local observation has an invalid display origin")
	}
	return nil
}

// dispatchLocalLocked admits at most one local probe attempt when its schedule
// says it is due, or immediately when localPending marks explicit demand for a
// re-probe ahead of schedule. Callers must hold r.mu. It reports whether an
// attempt started with a visible Checking state, so dispatch publishes it
// exactly once; a routine refresh of a reachable daemon stays silent.
func (r *Registry) dispatchLocalLocked(ctx context.Context, now time.Time, results chan<- probeResult) bool {
	if r.local == nil || r.localAttempt != nil {
		return false
	}
	explicit := r.localPending
	if !explicit && (r.demand == 0 || r.deliveringLocked(watchKey{local: true}) || !r.localHost.NextDue.IsZero() && now.Before(r.localHost.NextDue)) {
		return false
	}
	r.localPending = false
	r.attempts++
	attempt := r.attempts
	probeCtx, cancel := context.WithCancel(ctx)
	r.localAttempt = &probeAttempt{token: attempt, cancel: cancel}
	visible := visibleCheck(r.localHost, explicit)
	r.localHost.Checking = visible
	r.localHost.LastAttempt = now
	deadline := r.clock.NewTimer(r.probeTimeout)
	go func(attempt uint64, probeCtx context.Context) {
		snapshot, err := observeBounded(probeCtx, deadline, r.local.Probe.ProbeLocal)
		result := probeResult{local: true, attempt: attempt, snapshot: snapshot, err: err, at: r.clock.Now()}
		select {
		case results <- result:
		case <-probeCtx.Done():
			// The attempt was retired (run settled), so its completion is
			// already fenced: dropping it keeps a settled registry from
			// queueing a result the run loop would only discard.
		}
	}(attempt, probeCtx)
	return visible
}

// applyLocal adopts one completed local probe. Callers must hold r.mu, exactly
// as Registry.apply requires. A stale attempt touches nothing. A confirmed
// reachable result publishes the observed state with configured authority
// stamped on top. An explicit unknown result with no error - the local daemon
// has not published its identity yet, so observing it is not even attempted -
// publishes the configured authority with the unknown availability and zero
// observed identity, and reschedules the next attempt without recording a
// failure. Every other outcome publishes a typed failure and keeps the
// last-known identity and inventory, so an unreachable local daemon never
// reports an invented identity and its availability is never zero.
func (r *Registry) applyLocal(result probeResult) {
	if r.local == nil {
		return
	}
	attempt := r.localAttempt
	if attempt == nil || attempt.token != result.attempt {
		return
	}
	r.localAttempt = nil
	// The probe has returned, so releasing its derived context here only frees
	// the attempt's resources; the record is gone before any new attempt can
	// start.
	attempt.cancel()

	current := r.localHost
	current.Checking = false
	current.LastAttempt = result.at
	key := watchKey{local: true}

	// An explicit unknown result with no error means the local daemon has not
	// published its identity yet, so observing it was not even attempted. That
	// is not a failure: publish the configured authority with the explicit
	// unknown availability, keep zero observed identity, and reschedule on the
	// retry cadence so the first identity is observed promptly instead of
	// waiting out a healthy refresh interval.
	if result.err == nil && result.snapshot.Availability == domain.RemoteAvailabilityUnknown {
		r.stopWatchLocked(key)
		current.Availability = domain.RemoteAvailabilityUnknown
		current.LastFailure = domain.RemoteFailure{}
		current.NextDue = result.at.Add(r.jitter(r.retryDelay(1), localProbeKey, result.attempt))
		r.localHost = current
		r.publishLocked(true)
		return
	}

	kind, availability, failed := observationOutcome(result)
	if !failed {
		observed, err := adoptObservation(true, result, current)
		if err != nil {
			r.log.Debug("broker: local observation is invalid", "err", err)
			kind, availability, failed = domain.RemoteFailureInvalidResponse, domain.RemoteAvailabilityInvalidResponse, true
		} else {
			if attempt.pushed {
				observed = keepPushed(current, observed)
			}
			observed.NextDue = result.at.Add(r.jitter(r.freshForLocked(true), localProbeKey, result.attempt))
			reachable := observed.Availability == domain.RemoteAvailabilityReachable
			if !reachable || !sameDaemon(current, observed) {
				r.stopWatchLocked(key)
			}
			if watch := r.watches[key]; watch != nil && watch.delivering {
				observed.NextDue = watch.silentAt
			}
			r.localHost = observed
			if reachable {
				r.wantWatchLocked(key)
			}
			r.publishLocked(true)
			return
		}
	}
	r.stopWatchLocked(key)
	// Every non-reachable outcome is a typed failure on the capped retry
	// cadence: the observed identity, last-known inventory, and failure episode
	// counter stay authoritative.
	current.Availability = availability
	if current.ConsecutiveFailures == 0 {
		current.FailureEpisode++
	}
	current.ConsecutiveFailures++
	current.LastFailure = domain.RemoteFailure{Kind: kind, Err: result.err}
	delay := r.retryDelay(current.ConsecutiveFailures)
	if r.demand > 0 {
		delay = demandRetryDelay(r.demandFreshForLocal, current.ConsecutiveFailures)
	}
	current.NextDue = result.at.Add(r.jitter(delay, localProbeKey, result.attempt))
	r.localHost = current
	r.publishLocked(true)
}

// stampLocalAuthority copies the configured local authority onto a fresh probe
// result. Probe results supply observed state only, so their local flag,
// endpoint, registration, display origin, policy, and rank fields are discarded
// wholesale: a hostile probe can never promote itself to local authority or
// borrow a remote endpoint.
func stampLocalAuthority(observation, authority ports.BrokerDaemonObservation) ports.BrokerDaemonObservation {
	observation.Local = true
	observation.Endpoint = ""
	observation.Registration = domain.RemoteRegistration{}
	observation.DisplayOrigin = authority.DisplayOrigin
	observation.Policy = authority.Policy
	observation.Rank = authority.Rank
	return observation
}

// validateLocalObservation re-checks the catalogue shape of a local session
// inventory. The durable projection rule cannot apply to a local observation
// (the local daemon is never durable and has no registration incarnation), so
// the catalogue itself is validated directly against the current schema.
func validateLocalObservation(observation ports.BrokerDaemonObservation) error {
	if len(observation.Sessions) == 0 {
		return nil
	}
	return catalogue.ValidateRemoteCatalog(catalogue.RemoteCatalog{
		ProtocolVersion: protocol.Version,
		SchemaVersion:   catalogue.RemoteCatalogSchemaVersion,
		Sessions:        observation.Sessions,
	})
}

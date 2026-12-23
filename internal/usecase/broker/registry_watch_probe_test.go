package broker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
)

// identified is a reachable observation of one daemon process.
func identified(identity ports.BrokerDaemonIdentity, incarnation byte, agent domain.AgentActivity) ports.BrokerDaemonObservation {
	observation := watched(agent, false)
	observation.Identity = identity
	observation.Incarnation = ports.BrokerDaemonIncarnation{incarnation}
	observation.ProtocolVersion = protocol.Version
	return observation
}

// watchedDaemon is one watched daemon, local or remote, with its watch
// established and an explicit probe left to answer.
type watchedDaemon struct {
	clock    *manualClock
	registry *Registry
	watch    watchCall
	// requestProbe dispatches an explicit probe and returns its answer.
	requestProbe func() func(ports.BrokerDaemonObservation, error)
	// scheduledProbe answers the probe the schedule has dispatched.
	scheduledProbe func(ports.BrokerDaemonObservation)
	watches        chan watchCall
	observed       func() ports.BrokerDaemonObservation
}

var watchedDaemonKinds = []struct {
	name string
	new  func(*testing.T, ports.BrokerDaemonObservation) watchedDaemon
	// interval is the minimum update spacing asked of the daemon.
	interval time.Duration
	// cadence is the demand cadence, which a first failure retries on.
	cadence time.Duration
}{
	{name: "local", new: newWatchedLocal, interval: localWatchInterval, cadence: defaultDemandFreshForLocal},
	{name: "remote", new: newWatchedRemote, interval: remoteWatchInterval, cadence: defaultDemandFreshForRemote},
}

func newWatchedRemote(t *testing.T, first ports.BrokerDaemonObservation) watchedDaemon {
	t.Helper()
	h := newWatchHarness(t)
	h.answerProbe(first, nil)
	call := h.watch()
	call.publish(first)
	synctest.Wait()
	return watchedDaemon{
		clock: h.clock, registry: h.registry, watch: call, watches: h.watches, observed: h.host,
		scheduledProbe: func(observation ports.BrokerDaemonObservation) { h.answerProbe(observation, nil) },
		requestProbe: func() func(ports.BrokerDaemonObservation, error) {
			h.registry.RequestProbe(watchEndpoint)
			probe := receiveCall(t, h.probe)
			return func(observation ports.BrokerDaemonObservation, err error) {
				probe.result <- probeAnswer{snapshot: observation, err: err}
				synctest.Wait()
			}
		},
	}
}

func newWatchedLocal(t *testing.T, first ports.BrokerDaemonObservation) watchedDaemon {
	t.Helper()
	clock := newManualClock(t, time.Unix(100, 0))
	local := newScriptedLocalProbe(t, 1)
	registry := newLocalTestRegistry(t, newTestStore(), newTestProbe(1), local.mock, clock)
	watches := make(chan watchCall, 8)
	watcher := portsmocks.NewMockBrokerLocalWatcher(t)
	watcher.EXPECT().WatchLocal(mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, publish func(ports.BrokerDaemonObservation)) error {
			return runWatch(watches, ctx, publish)
		})
	registry.local.Watcher = watcher
	startRegistry(t, registry)
	receiveLocalCall(t, local).result <- localProbeAnswer{snapshot: first}
	synctest.Wait()
	call := <-watches
	call.publish(first)
	synctest.Wait()
	return watchedDaemon{
		clock: clock, registry: registry, watch: call, watches: watches,
		scheduledProbe: func(observation ports.BrokerDaemonObservation) {
			receiveLocalCall(t, local).result <- localProbeAnswer{snapshot: observation}
			synctest.Wait()
		},
		observed: func() ports.BrokerDaemonObservation {
			synctest.Wait()
			return registry.Snapshot().Daemons[0]
		},
		requestProbe: func() func(ports.BrokerDaemonObservation, error) {
			registry.RequestProbe("")
			probe := receiveLocalCall(t, local)
			return func(observation ports.BrokerDaemonObservation, err error) {
				probe.result <- localProbeAnswer{snapshot: observation, err: err}
				synctest.Wait()
			}
		},
	}
}

func TestStaleProbeKeepsNewerPush(t *testing.T) {
	for _, kind := range watchedDaemonKinds {
		t.Run(kind.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := kind.new(t, watched(domain.AgentActivityNone, false))
				d.clock.Advance(time.Second)
				requested := d.clock.Now()
				answer := d.requestProbe()
				d.clock.Advance(time.Second)
				d.watch.publish(watched(domain.AgentActivityBlocked, true))
				synctest.Wait()
				d.clock.Advance(time.Second)
				answer(watched(domain.AgentActivityWorking, false), nil)

				got := d.observed()
				require.False(t, got.Checking)
				require.Equal(t, domain.AgentActivityBlocked, got.Sessions[0].Tabs[0].Agent)
				require.True(t, got.Sessions[0].Tabs[0].Attention)
				require.True(t, got.LastSuccess.After(requested))
				require.Equal(t, d.clock.Now(), got.LastSuccess)
				require.Equal(t, d.clock.Now(), got.LastAttempt)

				// Without a push in between, the probe's inventory is adopted.
				d.clock.Advance(time.Second)
				d.requestProbe()(watched(domain.AgentActivityWorking, false), nil)
				require.Equal(t, domain.AgentActivityWorking, d.observed().Sessions[0].Tabs[0].Agent)
			})
		})
	}
}

func TestContradictingProbeRetiresWatch(t *testing.T) {
	first := identified("daemon", 1, domain.AgentActivityNone)
	tests := []struct {
		name   string
		answer ports.BrokerDaemonObservation
		err    error
		// local and remote are the published availability.
		local, remote domain.RemoteAvailability
	}{
		{name: "failure", err: errors.New("refused"), local: domain.RemoteAvailabilityUnreachable, remote: domain.RemoteAvailabilityUnreachable},
		{name: "no daemon", answer: ports.BrokerDaemonObservation{Availability: domain.RemoteAvailabilityNoDaemon}, local: domain.RemoteAvailabilityNoDaemon, remote: domain.RemoteAvailabilityNoDaemon},
		// Without an error, unknown means "not yet published" locally and an
		// unconfirmed reachability remotely.
		{name: "unknown", answer: ports.BrokerDaemonObservation{Availability: domain.RemoteAvailabilityUnknown}, local: domain.RemoteAvailabilityUnknown, remote: domain.RemoteAvailabilityUnreachable},
		{name: "invalid", answer: ports.BrokerDaemonObservation{Availability: domain.RemoteAvailabilityReachable, Identity: "daemon"}, local: domain.RemoteAvailabilityInvalidResponse, remote: domain.RemoteAvailabilityInvalidResponse},
		{name: "another identity", answer: identified("other", 1, domain.AgentActivityNone), local: domain.RemoteAvailabilityReachable, remote: domain.RemoteAvailabilityReachable},
		{name: "another incarnation", answer: identified("daemon", 2, domain.AgentActivityNone), local: domain.RemoteAvailabilityReachable, remote: domain.RemoteAvailabilityReachable},
	}
	for _, kind := range watchedDaemonKinds {
		for _, tt := range tests {
			t.Run(kind.name+"/"+tt.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					want := tt.remote
					if kind.name == "local" {
						want = tt.local
					}
					d := kind.new(t, first)
					d.clock.Advance(time.Second)
					d.requestProbe()(tt.answer, tt.err)
					require.Error(t, d.watch.ctx.Err())
					got := d.observed()
					require.Equal(t, want, got.Availability)
					if got.ConsecutiveFailures == 1 {
						require.InDelta(t, kind.cadence, got.NextDue.Sub(d.clock.Now()), float64(kind.cadence)/10, "a watched daemon is retried on the demand cadence")
					}

					// The retired watch's late push is dropped.
					revision := d.registry.Snapshot().Revision
					d.watch.publish(identified("daemon", 1, domain.AgentActivityBlocked))
					synctest.Wait()
					require.Equal(t, revision, d.registry.Snapshot().Revision)

					next := first
					if want == domain.RemoteAvailabilityReachable {
						next = tt.answer
					} else {
						// The probe's own retry schedule stands.
						require.Empty(t, d.watches)
						d.clock.Advance(got.NextDue.Sub(d.clock.Now()))
						d.scheduledProbe(next)
					}
					synctest.Wait()
					require.Len(t, d.watches, 1, "a successful probe starts a new watch")
					require.NoError(t, (<-d.watches).ctx.Err())
					require.Equal(t, next.Incarnation, d.observed().Incarnation)
				})
			})
		}
	}
}

func TestWatchUpdatesAreSpaced(t *testing.T) {
	for _, kind := range watchedDaemonKinds {
		t.Run(kind.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := kind.new(t, watched(domain.AgentActivityNone, false))
				publish := func(agent domain.AgentActivity) chan struct{} {
					done := make(chan struct{})
					go func() {
						defer close(done)
						d.watch.publish(watched(agent, false))
					}()
					synctest.Wait()
					return done
				}
				agent := func() domain.AgentActivity { return d.observed().Sessions[0].Tabs[0].Agent }
				synctest.Wait()
				timers := d.clock.activeTimers()

				// An update inside the interval holds the reader back.
				done := publish(domain.AgentActivityWorking)
				d.clock.Advance(kind.interval - time.Nanosecond)
				require.False(t, isClosed(done))
				require.Equal(t, domain.AgentActivityNone, agent())
				d.clock.Advance(time.Nanosecond)
				require.True(t, isClosed(done))
				require.Equal(t, domain.AgentActivityWorking, agent())
				require.Equal(t, timers, d.clock.activeTimers())

				// After a quiet period it is immediate.
				d.clock.Advance(kind.interval)
				require.True(t, isClosed(publish(domain.AgentActivityBlocked)))
				require.Equal(t, domain.AgentActivityBlocked, agent())

				// Retiring the watch releases a waiting update, which is dropped.
				done = publish(domain.AgentActivityDone)
				require.False(t, isClosed(done))
				d.registry.SetDemand(false)
				synctest.Wait()
				require.True(t, isClosed(done))
				require.Equal(t, domain.AgentActivityBlocked, agent())
				require.Equal(t, timers, d.clock.activeTimers())
			})
		})
	}
}

func isClosed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

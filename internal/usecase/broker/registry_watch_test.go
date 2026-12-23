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
	"bnema.dev/vev/internal/protocol/catalogue"
)

const watchEndpoint = "example.test"

type watchCall struct {
	ctx     context.Context
	publish func(ports.BrokerDaemonObservation)
	end     chan error
}

// runWatch is one scripted watch: it lives until the test ends it or the
// registry retires it.
func runWatch(calls chan watchCall, ctx context.Context, publish func(ports.BrokerDaemonObservation)) error {
	call := watchCall{ctx: ctx, publish: publish, end: make(chan error, 1)}
	calls <- call
	select {
	case err := <-call.end:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

type watchHarness struct {
	t        *testing.T
	clock    *manualClock
	probe    *testProbe
	store    *testStore
	registry *Registry
	watches  chan watchCall
	stop     context.CancelFunc
	ran      chan struct{}
}

// newWatchHarness runs a subscribed registry over one remote host.
func newWatchHarness(t *testing.T) *watchHarness {
	t.Helper()
	h := &watchHarness{t: t, clock: newManualClock(t, time.Unix(100, 0)), probe: newTestProbe(1), store: newTestStore(), watches: make(chan watchCall, 8), ran: make(chan struct{})}
	h.registry = newTestRegistry(t, 1, h.store, h.probe, h.clock)
	watcher := portsmocks.NewMockBrokerHostWatcher(t)
	watcher.EXPECT().WatchHost(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ domain.RemoteRegistration, publish func(ports.BrokerDaemonObservation)) error {
			return runWatch(h.watches, ctx, publish)
		}).Maybe()
	h.registry.watcher = watcher
	require.NoError(t, h.registry.setHosts(hostRecords(registration(t, watchEndpoint, 1))))
	h.registry.SetDemand(true)
	ctx, cancel := context.WithCancel(context.Background())
	h.stop = cancel
	go func() { defer close(h.ran); h.registry.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-h.ran })
	return h
}

func watched(agent domain.AgentActivity, attention bool) ports.BrokerDaemonObservation {
	session := hostSession("work")
	session.Tabs = []catalogue.RemoteCatalogTab{{ID: "tab-1", Agent: agent, Attention: attention}}
	return ports.BrokerDaemonObservation{
		Availability:   domain.RemoteAvailabilityReachable,
		InventoryKnown: true,
		Sessions:       []catalogue.RemoteCatalogSession{session},
	}
}

func (h *watchHarness) answerProbe(observation ports.BrokerDaemonObservation, err error) {
	h.t.Helper()
	receiveCall(h.t, h.probe).result <- probeAnswer{snapshot: observation, err: err}
	synctest.Wait()
}

func (h *watchHarness) watch() watchCall {
	h.t.Helper()
	synctest.Wait()
	select {
	case call := <-h.watches:
		return call
	default:
		h.t.Fatal("no watch was started")
		return watchCall{}
	}
}

// established probes the host and delivers the watch's first update.
func (h *watchHarness) established() watchCall {
	h.t.Helper()
	h.answerProbe(watched(domain.AgentActivityNone, false), nil)
	call := h.watch()
	call.publish(watched(domain.AgentActivityNone, false))
	synctest.Wait()
	return call
}

func (h *watchHarness) host() ports.BrokerDaemonObservation {
	h.t.Helper()
	synctest.Wait()
	host, ok := h.registry.Snapshot().Find(watchEndpoint)
	require.True(h.t, ok)
	return host
}

func (h *watchHarness) requireNoProbe() {
	h.t.Helper()
	synctest.Wait()
	require.Empty(h.t, h.probe.calls, "unexpected probe")
}

func TestWatchReplacesDemandProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newWatchHarness(t)
		call := h.established()
		writes := h.store.writeCount()

		tests := []struct {
			name      string
			agent     domain.AgentActivity
			attention bool
		}{
			{name: "agent", agent: domain.AgentActivityWorking},
			{name: "bell", agent: domain.AgentActivityWorking, attention: true},
			{name: "keepalive", agent: domain.AgentActivityWorking, attention: true},
			{name: "keepalive again", agent: domain.AgentActivityWorking, attention: true},
		}
		for _, tt := range tests {
			// Far past the demand cadence, without a single probe.
			h.clock.Advance(3 * time.Second)
			h.requireNoProbe()
			revision := h.registry.Snapshot().Revision
			call.publish(watched(tt.agent, tt.attention))
			host := h.host()
			require.Greater(t, h.registry.Snapshot().Revision, revision, tt.name)
			require.Equal(t, h.clock.Now(), host.LastSuccess, tt.name)
			require.Equal(t, tt.agent, host.Sessions[0].Tabs[0].Agent, tt.name)
			require.Equal(t, tt.attention, host.Sessions[0].Tabs[0].Attention, tt.name)
		}
		require.Equal(t, writes, h.store.writeCount(), "activity, bells and keepalives are not durable")
		require.Empty(t, h.watches, "one watch per host")
	})
}

func TestWatchEndFallsBackToProbeAtCadence(t *testing.T) {
	invalid := watched(domain.AgentActivityNone, false)
	invalid.InventoryKnown = false
	tests := []struct {
		name string
		end  func(watchCall)
		// after is the delay from the last update to the probe.
		after time.Duration
	}{
		{name: "stream error", after: 2 * time.Second, end: func(c watchCall) { c.end <- errors.New("closed") }},
		{name: "stream ends cleanly", after: 2 * time.Second, end: func(c watchCall) { c.end <- nil }},
		{name: "invalid update", after: 2 * time.Second, end: func(c watchCall) { c.publish(invalid) }},
		{name: "unreachable update", after: 2 * time.Second, end: func(c watchCall) {
			c.publish(ports.BrokerDaemonObservation{Availability: domain.RemoteAvailabilityNoDaemon})
		}},
		{name: "silence", after: watchSilenceLimit, end: func(watchCall) {}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newWatchHarness(t)
				call := h.established()
				last := h.host().LastSuccess
				tt.end(call)
				h.clock.Advance(tt.after - time.Millisecond)
				h.requireNoProbe()
				host := h.host()
				require.Equal(t, domain.RemoteAvailabilityReachable, host.Availability, "a watch end is not a failure")
				require.Zero(t, host.ConsecutiveFailures)
				require.Equal(t, last, host.LastSuccess)

				h.clock.Advance(time.Millisecond)
				require.Error(t, call.ctx.Err())
				h.answerProbe(watched(domain.AgentActivityNone, false), nil)
				next := h.watch()
				require.NoError(t, next.ctx.Err())
			})
		})
	}
}

func TestWatchFlappingStreamKeepsCadence(t *testing.T) {
	tests := []struct {
		name     string
		delivers bool
	}{
		{name: "closes before an update"},
		{name: "closes after an update", delivers: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newWatchHarness(t)
				h.answerProbe(watched(domain.AgentActivityNone, false), nil)
				for range 3 {
					call := h.watch()
					if tt.delivers {
						call.publish(watched(domain.AgentActivityNone, false))
					}
					call.end <- errors.New("closed")
					h.clock.Advance(2*time.Second - time.Millisecond)
					h.requireNoProbe()
					require.Empty(t, h.watches, "no immediate retry")
					h.clock.Advance(time.Millisecond)
					h.answerProbe(watched(domain.AgentActivityNone, false), nil)
				}
			})
		})
	}
}

func TestWatchDeadHostIsDetected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newWatchHarness(t)
		call := h.established()
		call.end <- errors.New("closed")
		h.clock.Advance(2 * time.Second)
		h.answerProbe(ports.BrokerDaemonObservation{}, errors.New("down"))
		require.Equal(t, domain.RemoteAvailabilityUnreachable, h.host().Availability)
		require.Empty(t, h.watches, "an unreachable host is not watched")
	})
}

func TestWatchCancellation(t *testing.T) {
	tests := []struct {
		name   string
		cancel func(*watchHarness)
	}{
		{name: "demand drops to zero", cancel: func(h *watchHarness) { h.registry.SetDemand(false) }},
		{name: "host removed", cancel: func(h *watchHarness) { require.NoError(h.t, h.registry.setHosts(nil)) }},
		{name: "registration replaced", cancel: func(h *watchHarness) {
			require.NoError(h.t, h.registry.setHosts(hostRecords(registration(h.t, watchEndpoint, 2))))
		}},
		{name: "policy changed", cancel: func(h *watchHarness) {
			records := hostRecords(registration(h.t, watchEndpoint, 1))
			records[0].Policy.Trust = "other"
			require.NoError(h.t, h.registry.setHosts(records))
		}},
		{name: "registry settles", cancel: func(h *watchHarness) { h.stop(); <-h.ran }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newWatchHarness(t)
				call := h.established()
				tt.cancel(h)
				synctest.Wait()
				require.Error(t, call.ctx.Err())

				// A late update from the retired watch changes nothing.
				revision := h.registry.Snapshot().Revision
				call.publish(watched(domain.AgentActivityBlocked, true))
				synctest.Wait()
				require.Equal(t, revision, h.registry.Snapshot().Revision)
				for _, daemon := range h.registry.Snapshot().Daemons {
					for _, session := range daemon.Sessions {
						require.Equal(t, domain.AgentActivityNone, session.Tabs[0].Agent)
					}
				}
			})
		})
	}
}

func TestWatchSurvivesExplicitProbe(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "succeeds"},
		{name: "fails", err: errors.New("refused")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newWatchHarness(t)
				call := h.established()
				h.clock.Advance(time.Second)
				h.registry.RequestProbe(watchEndpoint)
				probe := receiveCall(t, h.probe)
				// An update during the probe leaves it visibly in flight.
				call.publish(watched(domain.AgentActivityDone, false))
				require.True(t, h.host().Checking)
				probe.result <- probeAnswer{snapshot: watched(domain.AgentActivityDone, false), err: tt.err}
				host := h.host()
				require.False(t, host.Checking)
				require.NoError(t, call.ctx.Err())
				require.Empty(t, h.watches, "no second watch")
				if tt.err == nil {
					require.Equal(t, h.clock.Now(), host.LastSuccess)
					h.clock.Advance(3 * time.Second)
					h.requireNoProbe()
					return
				}
				call.publish(watched(domain.AgentActivityDone, false))
				require.Equal(t, domain.RemoteAvailabilityReachable, h.host().Availability)
			})
		})
	}
}

func TestWatchLocalDaemon(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := newManualClock(t, time.Unix(100, 0))
		local := newScriptedLocalProbe(t, 1)
		registry := newLocalTestRegistry(t, newTestStore(), newTestProbe(1), local.mock, clock)
		watches := make(chan watchCall, 2)
		watcher := portsmocks.NewMockBrokerLocalWatcher(t)
		watcher.EXPECT().WatchLocal(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, publish func(ports.BrokerDaemonObservation)) error {
				return runWatch(watches, ctx, publish)
			})
		registry.local.Watcher = watcher
		startRegistry(t, registry)

		receiveLocalCall(t, local).result <- localProbeAnswer{snapshot: watched(domain.AgentActivityNone, false)}
		synctest.Wait()
		call := <-watches
		call.publish(watched(domain.AgentActivityBlocked, false))
		synctest.Wait()
		published := registry.Snapshot().Daemons[0]
		require.True(t, published.Local)
		require.Equal(t, domain.AgentActivityBlocked, published.Sessions[0].Tabs[0].Agent)

		clock.Advance(3 * time.Second)
		require.Empty(t, local.calls, "no local probe while watched")
		call.end <- errors.New("closed")
		synctest.Wait()
		receiveLocalCall(t, local)
	})
}

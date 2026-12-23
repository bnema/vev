package broker

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
)

// watchedDaemon is one watched daemon, local or remote, with its watch
// established and an explicit probe left to answer.
type watchedDaemon struct {
	clock    *manualClock
	registry *Registry
	watch    watchCall
	// requestProbe dispatches an explicit probe and returns its answer.
	requestProbe func() func(ports.BrokerDaemonObservation, error)
	observed     func() ports.BrokerDaemonObservation
}

var watchedDaemonKinds = []struct {
	name string
	new  func(*testing.T, ports.BrokerDaemonObservation) watchedDaemon
}{
	{name: "local", new: newWatchedLocal},
	{name: "remote", new: newWatchedRemote},
}

func newWatchedRemote(t *testing.T, first ports.BrokerDaemonObservation) watchedDaemon {
	t.Helper()
	h := newWatchHarness(t)
	h.answerProbe(first, nil)
	call := h.watch()
	call.publish(first)
	synctest.Wait()
	return watchedDaemon{
		clock: h.clock, registry: h.registry, watch: call, observed: h.host,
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
	registry.SetDemand(true)
	startRegistry(t, registry)
	receiveLocalCall(t, local).result <- localProbeAnswer{snapshot: first}
	synctest.Wait()
	call := <-watches
	call.publish(first)
	synctest.Wait()
	return watchedDaemon{
		clock: clock, registry: registry, watch: call,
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

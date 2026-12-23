package broker

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol/catalogue"
)

// TestRegistryPublishesAgentOnlyChange proves an observation differing only in
// tab agent activity reaches subscribers, without rewriting the durable store.
func TestRegistryPublishesAgentOnlyChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := newManualClock(t, time.Unix(100, 0))
		probe := newTestProbe(1)
		store := newTestStore()
		registry := newTestRegistry(t, 1, store, probe, clock)
		registry.demandFreshForRemote = time.Second
		reg := registration(t, "example.test", 1)
		require.NoError(t, registry.setHosts(hostRecords(reg)))
		startRegistry(t, registry)
		subscription := registry.Subscribe()
		defer subscription.Close()

		answer := func(agent domain.AgentActivity) {
			t.Helper()
			synctest.Wait()
			var call probeCall
			select {
			case call = <-probe.calls:
			default:
				clock.Advance(registry.demandFreshForRemote)
				call = receiveCall(t, probe)
			}
			// Drop wake-ups that precede this result.
			select {
			case <-subscription.Changed():
			default:
			}
			session := hostSession("work")
			session.Tabs = []catalogue.RemoteCatalogTab{{ID: "tab-1", Agent: agent}}
			call.result <- probeAnswer{snapshot: ports.BrokerDaemonObservation{
				Availability:   domain.RemoteAvailabilityReachable,
				InventoryKnown: true,
				Sessions:       []catalogue.RemoteCatalogSession{session},
			}}
			synctest.Wait()
		}
		published := func() (ports.BrokerRevision, domain.AgentActivity) {
			t.Helper()
			snapshot := registry.Snapshot()
			host, ok := snapshot.Find(reg.Endpoint)
			require.True(t, ok)
			require.Len(t, host.Sessions, 1)
			return snapshot.Revision, host.Sessions[0].Tabs[0].Agent
		}

		answer(domain.AgentActivityWorking)
		revision, agent := published()
		require.Equal(t, domain.AgentActivityWorking, agent)
		writes := store.writeCount()

		answer(domain.AgentActivityBlocked)
		next, agent := published()
		require.Equal(t, domain.AgentActivityBlocked, agent)
		require.Greater(t, next, revision)
		select {
		case <-subscription.Changed():
		default:
			t.Fatal("subscriber was not woken")
		}
		require.Equal(t, writes, store.writeCount(), "activity is not durable")
	})
}

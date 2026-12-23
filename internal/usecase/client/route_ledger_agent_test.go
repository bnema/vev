package client

import (
	"testing"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol/catalogue"
)

func routeTestAgents(state catalogue.RemoteCatalogSessionState, agents ...domain.AgentActivity) catalogue.RemoteCatalogSession {
	tabs := make([]bool, len(agents))
	session := routeTestLive("work", 1, 1, tabs...)
	session.State = state
	for i, agent := range agents {
		session.Tabs[i].Agent = agent
	}
	return session
}

func TestRouteLedgerAgent(t *testing.T) {
	const (
		none    = domain.AgentActivityNone
		working = domain.AgentActivityWorking
		done    = domain.AgentActivityDone
		blocked = domain.AgentActivityBlocked
		up      = catalogue.RemoteCatalogSessionUp
	)
	tests := []struct {
		name        string
		state       catalogue.RemoteCatalogSessionState
		first, next []domain.AgentActivity
		want        domain.AgentActivity
		changed     bool
	}{
		{name: "no tabs", state: up, want: none},
		{name: "working starts", state: up, first: []domain.AgentActivity{none}, next: []domain.AgentActivity{working}, want: working, changed: true},
		{name: "done beats working", state: up, first: []domain.AgentActivity{working, none}, next: []domain.AgentActivity{working, done}, want: done, changed: true},
		{name: "blocked beats done", state: up, first: []domain.AgentActivity{done}, next: []domain.AgentActivity{blocked, done}, want: blocked, changed: true},
		{name: "same aggregate", state: up, first: []domain.AgentActivity{done, none}, next: []domain.AgentActivity{done, working}, want: done},
		{name: "stopped session", state: catalogue.RemoteCatalogSessionDown, first: []domain.AgentActivity{none}, next: []domain.AgentActivity{blocked}, want: none},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ledger := newRouteLedger()
			build := func(agents []domain.AgentActivity) (domain.AgentActivity, uint64, bool) {
				snapshot, changed := ledger.build(routeTestSnapshot(routeTestRemoteHost(routeTestAgents(tt.state, agents...))), routeActive{})
				require.Len(t, snapshot.Entries, 1)
				return snapshot.Entries[0].Agent, snapshot.Generation, changed
			}
			_, generation, _ := build(tt.first)
			agent, next, changed := build(tt.next)
			require.Equal(t, tt.want, agent)
			require.Equal(t, tt.changed, changed)
			if tt.changed {
				require.Equal(t, generation+1, next)
			} else {
				require.Equal(t, generation, next)
			}
		})
	}
}

func TestRouteLedgerAgentNeedsReachableDaemon(t *testing.T) {
	tests := []struct {
		name         string
		availability domain.RemoteAvailability
		want         domain.AgentActivity
	}{
		{name: "reachable", availability: domain.RemoteAvailabilityReachable, want: domain.AgentActivityWorking},
		{name: "unreachable", availability: domain.RemoteAvailabilityUnreachable},
		{name: "unknown", availability: domain.RemoteAvailabilityUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			session := routeTestAgents(catalogue.RemoteCatalogSessionUp, domain.AgentActivityWorking)
			session.Tabs[0].Attention = true
			host := routeTestRemoteHost(session)
			host.Availability = tt.availability

			snapshot, _ := newRouteLedger().build(routeTestSnapshot(host), routeActive{})

			require.Len(t, snapshot.Entries, 1)
			require.Equal(t, tt.want, snapshot.Entries[0].Agent)
			require.True(t, snapshot.Entries[0].Attention, "a bell survives the outage")
		})
	}
}

package client

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
)

func TestPickerCatalogueAgentActivity(t *testing.T) {
	const (
		none    = domain.AgentActivityNone
		working = domain.AgentActivityWorking
		done    = domain.AgentActivityDone
		blocked = domain.AgentActivityBlocked
	)
	tests := []struct {
		name       string
		remote     bool
		state      catalogue.RemoteCatalogSessionState
		mutate     func(*ports.BrokerDaemonObservation)
		tabs       []domain.AgentActivity
		wantHeader domain.AgentActivity
		wantTabs   []domain.AgentActivity
	}{
		{name: "quiet", state: catalogue_Up, tabs: []domain.AgentActivity{none}, wantHeader: none, wantTabs: []domain.AgentActivity{none}},
		{name: "working tab", state: catalogue_Up, tabs: []domain.AgentActivity{none, working}, wantHeader: working, wantTabs: []domain.AgentActivity{none, working}},
		{name: "done over working", state: catalogue_Up, tabs: []domain.AgentActivity{done, working}, wantHeader: done, wantTabs: []domain.AgentActivity{done, working}},
		{name: "blocked over done", state: catalogue_Up, tabs: []domain.AgentActivity{done, blocked, working}, wantHeader: blocked, wantTabs: []domain.AgentActivity{done, blocked, working}},
		{name: "remote host", remote: true, state: catalogue_Up, tabs: []domain.AgentActivity{working, done}, wantHeader: done, wantTabs: []domain.AgentActivity{working, done}},
		{name: "stopped", state: catalogue.RemoteCatalogSessionDown, tabs: []domain.AgentActivity{working}, wantHeader: none, wantTabs: []domain.AgentActivity{none}},
		{name: "broken", state: catalogue_Broken, tabs: []domain.AgentActivity{done}, wantHeader: none, wantTabs: []domain.AgentActivity{none}},
		{name: "stale host", remote: true, state: catalogue_Up, mutate: func(o *ports.BrokerDaemonObservation) { o.LastSuccess = o.LastSuccess.Add(-2 * pickerTestFreshness) }, tabs: []domain.AgentActivity{working}, wantHeader: none, wantTabs: []domain.AgentActivity{none}},
		{name: "unreachable host", remote: true, state: catalogue_Up, mutate: func(o *ports.BrokerDaemonObservation) { o.Availability = domain.RemoteAvailabilityUnreachable }, tabs: []domain.AgentActivity{blocked}, wantHeader: none, wantTabs: []domain.AgentActivity{none}},
		{name: "incompatible host", remote: true, state: catalogue_Up, mutate: func(o *ports.BrokerDaemonObservation) { o.ProtocolVersion = protocol.Version + 1 }, tabs: []domain.AgentActivity{done}, wantHeader: none, wantTabs: []domain.AgentActivity{none}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, clock := pickerTestCatalogue(t)
				session := pickerTestSession("alpha", 1, tt.state)
				session.Tabs = nil
				for i, agent := range tt.tabs {
					session.Tabs = append(session.Tabs, catalogue.RemoteCatalogTab{ID: string(rune('a' + i)), Index: uint16(i), Agent: agent})
				}
				observation := pickerTestLocalObservation(clock.port.Now(), session)
				if tt.remote {
					observation = pickerTestRemoteObservation("user@arch", 1, 1, clock.port.Now(), session)
				}
				if tt.mutate != nil {
					tt.mutate(&observation)
				}
				require.True(t, c.Apply(ports.BrokerSnapshot{Epoch: 7, Revision: 1, Daemons: []ports.BrokerDaemonObservation{observation}}))

				var header domain.AgentActivity
				var tabs []domain.AgentActivity
				for _, line := range c.Lines() {
					switch line.Kind {
					case protocol.PickerLineSession:
						header = line.Agent
					case protocol.PickerLineTab:
						tabs = append(tabs, line.Agent)
					}
				}
				require.Equal(t, tt.wantHeader, header)
				require.Equal(t, tt.wantTabs, tabs)
			})
		})
	}
}

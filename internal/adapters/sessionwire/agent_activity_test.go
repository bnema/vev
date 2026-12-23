package sessionwire

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/wire"
)

func agentPickerSnapshot(agent domain.AgentActivity) protocol.PickerSnapshot {
	projection := protocol.PickerProjection{Lines: []protocol.PickerLine{{
		Key: "work", Kind: protocol.PickerLineSession, Label: "work", Agent: agent,
	}}}
	return protocol.PickerSnapshot{
		InteractionID: 1, SourceID: "serving", SourceRevision: 1, Status: protocol.PickerSourceOK,
		Recent: projection, Grouped: projection,
	}
}

func TestProtoAgentActivityWire(t *testing.T) {
	tests := []struct {
		name  string
		agent domain.AgentActivity
		route []byte
		line  []byte
	}{
		{name: "none", agent: domain.AgentActivityNone, route: []byte{}, line: []byte{}},
		{name: "working", agent: domain.AgentActivityWorking, route: []byte{0x60, 0x01}, line: []byte{0x68, 0x01}},
		{name: "done", agent: domain.AgentActivityDone, route: []byte{0x60, 0x02}, line: []byte{0x68, 0x02}},
		{name: "blocked", agent: domain.AgentActivityBlocked, route: []byte{0x60, 0x03}, line: []byte{0x68, 0x03}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			route, err := proto.Marshal(&wire.RecentRouteEntry{Agent: uint32(tt.agent)})
			require.NoError(t, err)
			require.Equal(t, tt.route, append([]byte{}, route...))
			line, err := proto.Marshal(&wire.PickerLine{Agent: uint32(tt.agent)})
			require.NoError(t, err)
			require.Equal(t, tt.line, append([]byte{}, line...))

			routes := routeHostsTestSnapshot()
			routes.Entries[0].Agent = tt.agent
			routeMessage, err := recentRouteSnapshotToWire(routes)
			require.NoError(t, err)
			gotRoutes, err := recentRouteSnapshotFromWire(routeMessage)
			require.NoError(t, err)
			require.Equal(t, routes, gotRoutes)

			pickerMessage, err := pickerSnapshotToWire(agentPickerSnapshot(tt.agent))
			require.NoError(t, err)
			gotPicker, err := pickerSnapshotFromWire(pickerMessage)
			require.NoError(t, err)
			require.Equal(t, tt.agent, gotPicker.Recent.Lines[0].Agent)
			require.Equal(t, tt.agent, gotPicker.Grouped.Lines[0].Agent)

			envelope, err := encodeProtoClient(routes)
			require.NoError(t, err)
			raw, err := proto.Marshal(envelope)
			require.NoError(t, err)
			require.NoError(t, wire.ScanEnvelope(&wire.ClientEnvelope{}, raw))
			require.Error(t, wire.ScanEnvelope(&wire.ClientEnvelope{}, raw[:len(raw)-1]))
			require.Error(t, wire.ScanEnvelope(&wire.ClientEnvelope{}, append(append([]byte(nil), raw...), 0xFF)))
		})
	}
}

func TestProtoAgentActivityRejectsOutOfRange(t *testing.T) {
	tests := []struct {
		name  string
		agent uint32
	}{
		{name: "next value", agent: uint32(domain.AgentActivityBlocked) + 1},
		{name: "truncates to a valid byte", agent: 257},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			routes, err := recentRouteSnapshotToWire(routeHostsTestSnapshot())
			require.NoError(t, err)
			routes.Entries[0].Agent = tt.agent
			_, err = recentRouteSnapshotFromWire(routes)
			require.Error(t, err)

			picker, err := pickerSnapshotToWire(agentPickerSnapshot(domain.AgentActivityNone))
			require.NoError(t, err)
			picker.Recent.Lines[0].Agent = tt.agent
			_, err = pickerSnapshotFromWire(picker)
			require.ErrorIs(t, err, protocol.ErrInvalidNavigation)
		})
	}
}

func TestProtoAgentActivityRejectsInvalidSemanticValue(t *testing.T) {
	invalid := domain.AgentActivityBlocked + 1
	routes := routeHostsTestSnapshot()
	routes.Entries[0].Agent = invalid
	_, err := recentRouteSnapshotToWire(routes)
	require.ErrorIs(t, err, protocol.ErrInvalidRouteWire)
	_, err = pickerSnapshotToWire(agentPickerSnapshot(invalid))
	require.ErrorIs(t, err, protocol.ErrInvalidNavigation)
}

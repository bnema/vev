package brokerwire

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol/wire"
)

func TestBrokerCatalogTabAgent(t *testing.T) {
	tests := []struct {
		name  string
		agent domain.AgentActivity
		bytes []byte
	}{
		{name: "none", agent: domain.AgentActivityNone, bytes: []byte{}},
		{name: "working", agent: domain.AgentActivityWorking, bytes: []byte{0x30, 0x01}},
		{name: "done", agent: domain.AgentActivityDone, bytes: []byte{0x30, 0x02}},
		{name: "blocked", agent: domain.AgentActivityBlocked, bytes: []byte{0x30, 0x03}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			field, err := proto.Marshal(&wire.BrokerCatalogTab{Agent: uint32(tt.agent)})
			require.NoError(t, err)
			require.Equal(t, tt.bytes, append([]byte{}, field...))

			session := testCatalogSession()
			session.Tabs[0].Agent = tt.agent
			message := SnapshotPart{
				Epoch: 7, Connection: testConnectionID(0x11), Generation: 2, Revision: 5, Index: 2,
				Part: SnapshotSessionPart{HostIndex: 1, Session: session},
			}
			raw := mustEncodeServer(t, message)
			decoded, err := DecodeServer(raw, testEnvelopeCeiling, testChunkCeiling)
			require.NoError(t, err)
			require.Equal(t, message, decoded)
			for size := range len(raw) {
				_, err := DecodeServer(raw[:size], testEnvelopeCeiling, testChunkCeiling)
				require.Error(t, err, "prefix[:%d] accepted", size)
			}
			_, err = DecodeServer(append(append([]byte(nil), raw...), 0xFF), testEnvelopeCeiling, testChunkCeiling)
			require.Error(t, err)
		})
	}
}

func TestBrokerCatalogTabAgentOutOfRange(t *testing.T) {
	tests := []struct {
		name  string
		agent uint32
	}{
		{name: "next value", agent: uint32(domain.AgentActivityBlocked) + 1},
		{name: "truncates to a valid byte", agent: 257},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := catalogTabFromWire(&wire.BrokerCatalogTab{Id: "tab-1", Agent: tt.agent})
			require.ErrorIs(t, err, errConvertRange)
		})
	}
	session := testCatalogSession()
	session.Tabs[0].Agent = domain.AgentActivityBlocked + 1
	_, err := EncodeServer(SnapshotPart{
		Epoch: 7, Connection: testConnectionID(0x11), Generation: 2, Revision: 5, Index: 2,
		Part: SnapshotSessionPart{HostIndex: 1, Session: session},
	}, testEnvelopeCeiling, testChunkCeiling)
	require.ErrorIs(t, err, ErrInvalidMessage)
}

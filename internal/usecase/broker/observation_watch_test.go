package broker

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
)

func TestLocalDaemonWatch(t *testing.T) {
	const identity ports.BrokerDaemonIdentity = "daemon"
	policy := observationPolicy()
	tests := []struct {
		name   string
		pooled bool
		// message ends the stream after one good update; nil waits for
		// cancellation.
		message protocol.ServerMessage
		err     error
	}{
		{name: "own transport, cancelled"},
		{name: "pooled transport, cancelled", pooled: true},
		{name: "stream fails", err: io.EOF},
		{name: "invalid document", message: protocol.CatalogueUpdate{Catalog: []byte("{}")}},
		{name: "unexpected message", message: protocol.Pong{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				physical := portsmocks.NewMockBrokerPhysicalConnection(t)
				physical.EXPECT().Identity().Return(identity)
				physical.EXPECT().Incarnation().Return(ports.BrokerDaemonIncarnation{1})
				physical.EXPECT().Policy().Return(policy)
				physical.EXPECT().Done().Return(make(chan struct{})).Maybe()
				logical := portsmocks.NewMockBrokerEnvelopeStream(t)
				closed := make(chan struct{})
				var once sync.Once
				logical.EXPECT().Close().RunAndReturn(func() error { once.Do(func() { close(closed) }); return nil })
				physical.EXPECT().OpenStream(mock.Anything, mock.Anything).Return(logical, nil)
				codec := portsmocks.NewMockSessionCodec(t)
				typed := portsmocks.NewMockClientConnection(t)
				codec.EXPECT().Client(logical).Return(typed)
				typed.EXPECT().SendClient(protocol.CatalogueWatch{MinInterval: 100 * time.Millisecond}).Return(nil)
				typed.EXPECT().ReceiveServer().Return(protocol.CatalogueUpdate{Catalog: []byte(observationCatalogue(t))}, nil).Once()
				typed.EXPECT().ReceiveServer().RunAndReturn(func() (protocol.ServerMessage, error) {
					if tt.message != nil || tt.err != nil {
						return tt.message, tt.err
					}
					<-closed
					return nil, errors.New("stream closed")
				}).Once()

				connector := portsmocks.NewMockBrokerEndpointConnector(t)
				probe, err := NewLocalDaemonProbe(7, "local-address", policy, connector, codec, func() (ports.BrokerDaemonIdentity, error) { return identity, nil })
				require.NoError(t, err)
				if tt.pooled {
					// No Connect expectation, and the borrowed transport stays open.
					physical.EXPECT().Close().Return(nil).Maybe()
					pool, poolErr := NewPool(7, portsmocks.NewMockBrokerRouteAuthority(t), portsmocks.NewMockBrokerIdentityBinder(t), connector, newManualClock(t, time.Unix(0, 0)).mock, PoolLimits{Physical: 1, Clients: 1, Streams: 1, StreamsPerClient: 1, Warm: 1})
					require.NoError(t, poolErr)
					t.Cleanup(func() { require.NoError(t, pool.Close()) })
					require.True(t, pool.AdoptPhysical(physical, policy))
					probe.SharePool(pool)
				} else {
					connector.EXPECT().Connect(mock.Anything, mock.Anything).Return(physical, nil)
					physical.EXPECT().Close().Return(nil).Once()
				}

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				published := make(chan ports.BrokerDaemonObservation, 2)
				done := make(chan error, 1)
				go func() {
					done <- probe.WatchLocal(ctx, func(o ports.BrokerDaemonObservation) { published <- o })
				}()
				observation := <-published
				require.Equal(t, identity, observation.Identity)
				require.True(t, observation.InventoryKnown)
				if tt.message == nil && tt.err == nil {
					synctest.Wait()
					require.Empty(t, done, "the watch stays open")
					cancel()
					require.ErrorIs(t, <-done, context.Canceled)
				} else {
					require.Error(t, <-done)
				}
				<-closed
				require.Empty(t, published)
			})
		})
	}
}

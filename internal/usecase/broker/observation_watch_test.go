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

	"bnema.dev/vev/internal/domain"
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
				// released is closed with the physical transport, at most once.
				released := make(chan struct{})
				physical.EXPECT().Close().RunAndReturn(func() error { close(released); return nil }).Once()
				var pool *Pool
				if tt.pooled {
					// No Connect expectation: the watch borrows the pool's transport.
					var poolErr error
					pool, poolErr = NewPool(7, portsmocks.NewMockBrokerRouteAuthority(t), portsmocks.NewMockBrokerIdentityBinder(t), connector, newManualClock(t, time.Unix(0, 0)).mock, PoolLimits{Physical: 1, Clients: 1, Streams: 1, StreamsPerClient: 1, Warm: 1})
					require.NoError(t, poolErr)
					t.Cleanup(func() { require.NoError(t, pool.Close()) })
					require.True(t, pool.AdoptPhysical(physical, policy))
					probe.SharePool(pool)
				} else {
					connector.EXPECT().Connect(mock.Anything, mock.Anything).Return(physical, nil)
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
				synctest.Wait()
				if tt.pooled {
					require.False(t, isClosed(released), "a borrowed transport outlives the watch")
					require.NoError(t, pool.Close())
					synctest.Wait()
				}
				require.True(t, isClosed(released))
			})
		})
	}
}

func TestRemoteHostWatch(t *testing.T) {
	const identity ports.BrokerDaemonIdentity = "remote-daemon"
	registration := domain.RemoteRegistration{Endpoint: "user@example.test", Incarnation: [16]byte{1}, Generation: 2}
	stale := registration
	stale.Generation = 1
	unknown := registration
	unknown.Endpoint = "user@other.test"
	policy := observationPolicy()
	otherPolicy := policy
	otherPolicy.Trust = "other"
	tests := []struct {
		name         string
		registration domain.RemoteRegistration
		unbound      bool
		// dialedIdentity and dialedPolicy describe the transport the watch dials.
		dialedIdentity ports.BrokerDaemonIdentity
		dialedPolicy   ports.BrokerPolicy
		wantErr        string
	}{
		{name: "bound host streams updates", registration: registration, dialedIdentity: identity, dialedPolicy: policy},
		{name: "unbound identity", registration: registration, unbound: true, wantErr: "requires a bound identity"},
		{name: "stale registration", registration: stale, wantErr: "unknown or stale probe registration"},
		{name: "unknown registration", registration: unknown, wantErr: "unknown or stale probe registration"},
		{name: "identity mismatch", registration: registration, dialedIdentity: "impostor", dialedPolicy: policy, wantErr: "binding mismatch"},
		{name: "policy mismatch", registration: registration, dialedIdentity: identity, dialedPolicy: otherPolicy, wantErr: "binding mismatch"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				routes := portsmocks.NewMockBrokerRouteAuthority(t)
				connector := portsmocks.NewMockBrokerEndpointConnector(t)
				codec := portsmocks.NewMockSessionCodec(t)
				// A refusal before the dial leaves the connector without expectations.
				if tt.registration.Equal(registration) {
					bound := ports.BrokerExpectedIdentity{}
					if !tt.unbound {
						bound = ports.BrokerExpectedIdentity{Identity: identity, Bound: true}
					}
					routes.EXPECT().ResolveDialTarget(mock.Anything, mock.Anything).Return(ports.BrokerDialTarget{
						Fence: ports.BrokerEndpointFence{Registration: registration}, Policy: policy, Address: "opaque",
						StartMode: ports.BrokerDaemonExistingOnly, ExpectedIdentity: bound,
					}, nil)
				}
				if tt.dialedIdentity != "" {
					physical := portsmocks.NewMockBrokerPhysicalConnection(t)
					connector.EXPECT().Connect(mock.Anything, mock.Anything).Return(physical, nil)
					physical.EXPECT().Identity().Return(tt.dialedIdentity)
					physical.EXPECT().Policy().Return(tt.dialedPolicy).Maybe()
					physical.EXPECT().Close().Return(nil).Once()
					if tt.wantErr == "" {
						logical := portsmocks.NewMockBrokerEnvelopeStream(t)
						typed := portsmocks.NewMockClientConnection(t)
						physical.EXPECT().Incarnation().Return(ports.BrokerDaemonIncarnation{1})
						physical.EXPECT().OpenStream(mock.Anything, mock.Anything).Return(logical, nil)
						logical.EXPECT().Close().Return(nil).Once()
						codec.EXPECT().Client(logical).Return(typed)
						typed.EXPECT().SendClient(protocol.CatalogueWatch{MinInterval: 250 * time.Millisecond}).Return(nil)
						typed.EXPECT().ReceiveServer().Return(protocol.CatalogueUpdate{Catalog: []byte(observationCatalogue(t))}, nil).Twice()
						typed.EXPECT().ReceiveServer().Return(nil, io.EOF).Once()
					}
				}
				probe := &RemoteProbe{
					Epoch: 7, Routes: routes, Connector: connector, Codec: codec,
					Hosts: observationHosts(t, ports.BrokerHostRecord{Registration: registration, Policy: policy}),
				}

				var published []ports.BrokerDaemonObservation
				err := probe.WatchHost(context.Background(), tt.registration, func(o ports.BrokerDaemonObservation) {
					published = append(published, o)
				})
				if tt.wantErr != "" {
					require.ErrorContains(t, err, tt.wantErr)
					require.Empty(t, published)
					return
				}
				require.ErrorIs(t, err, io.EOF)
				require.Len(t, published, 2)
				for _, observation := range published {
					require.Equal(t, identity, observation.Identity)
					require.Equal(t, domain.RemoteAvailabilityReachable, observation.Availability)
					require.True(t, observation.InventoryKnown)
				}
			})
		})
	}
}

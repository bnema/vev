package broker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	renderer "bnema.dev/libnefer/vt"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
)

// previewWatchConn is one scripted daemon watch stream. The test pushes each
// server step; ReceiveServer blocks until a step arrives or the stream closes,
// exactly like a live daemon connection.
type previewWatchConn struct {
	typed  *portsmocks.MockClientConnection
	raw    *portsmocks.MockBrokerEnvelopeStream
	stream ports.BrokerStreamID
	sent   chan protocol.ClientMessage
	steps  chan previewStep
	done   chan struct{}
	once   sync.Once
}

type previewStep struct {
	message protocol.ServerMessage
	err     error
}

func newPreviewWatchConn(t testing.TB, stream ports.BrokerStreamID) *previewWatchConn {
	c := &previewWatchConn{stream: stream, sent: make(chan protocol.ClientMessage, 4), steps: make(chan previewStep, 8), done: make(chan struct{})}
	// Streams may be opened by teardown goroutines after cleanup starts. Every
	// expectation is optional, so bind failures without registering a cleanup
	// that could race with construction.
	c.typed = &portsmocks.MockClientConnection{}
	c.typed.Test(t)
	c.typed.EXPECT().SendClient(mock.Anything).RunAndReturn(c.sendClient).Maybe()
	c.typed.EXPECT().ReceiveServer().RunAndReturn(c.receiveServer).Maybe()
	c.typed.EXPECT().Capabilities().Return(protocol.ConnectionCapabilities{OutputDataLimit: protocol.MaxOutputDataLen}).Maybe()
	c.typed.EXPECT().LinkState().Return(ports.LinkStateConnected).Maybe()
	c.typed.EXPECT().LinkEvents().Return(nil).Maybe()
	c.typed.EXPECT().Close().RunAndReturn(c.close).Maybe()
	c.raw = &portsmocks.MockBrokerEnvelopeStream{}
	c.raw.Test(t)
	c.raw.EXPECT().Done().Return((<-chan struct{})(c.done)).Maybe()
	c.raw.EXPECT().Err().Return(nil).Maybe()
	c.raw.EXPECT().Close().RunAndReturn(c.close).Maybe()
	c.raw.EXPECT().SendEnvelope(mock.Anything).Return(nil).Maybe()
	c.raw.EXPECT().RecvEnvelope().RunAndReturn(func() ([]byte, error) { <-c.done; return nil, errors.New("closed") }).Maybe()
	return c
}

func (c *previewWatchConn) sendClient(message protocol.ClientMessage) error {
	select {
	case <-c.done:
		return errors.New("closed")
	case c.sent <- message:
		return nil
	}
}

func (c *previewWatchConn) receiveServer() (protocol.ServerMessage, error) {
	select {
	case <-c.done:
		return nil, errors.New("closed")
	case step := <-c.steps:
		return step.message, step.err
	}
}

func (c *previewWatchConn) close() error {
	c.once.Do(func() { close(c.done) })
	return nil
}

func (c *previewWatchConn) push(message protocol.ServerMessage) {
	c.steps <- previewStep{message: message}
}

func (c *previewWatchConn) fail(err error) { c.steps <- previewStep{err: err} }

// previewTestConnector dials one scripted physical whose every logical open
// yields a fresh watch stream, published on opened for the test to drive.
type previewTestConnector struct {
	mu       sync.Mutex
	streams  []*previewWatchConn
	t        testing.TB
	opened   chan *previewWatchConn
	scripted *fakePhysical
}

func (c *previewTestConnector) connect(_ context.Context, e ports.BrokerDialTarget) (ports.BrokerPhysicalConnection, error) {
	if c.scripted == nil {
		c.scripted = &fakePhysical{endpoint: e, done: make(chan struct{}), open: func(_ context.Context, r ports.BrokerOpenStreamRequest) (ports.BrokerEnvelopeStream, error) {
			conn := newPreviewWatchConn(c.t, r.Stream)
			c.mu.Lock()
			c.streams = append(c.streams, conn)
			c.mu.Unlock()
			c.opened <- conn
			return conn.raw, nil
		}}
	}
	return mockPhysical(c.t, c.scripted), nil
}

func previewTarget(lifecycle byte, tab string) domain.RemoteSessionTarget {
	return domain.RemoteSessionTarget{
		Endpoint: ports.BrokerPreviewLocalEndpoint, DisplayOrigin: "local",
		LifecycleID: domain.SessionLifecycleID{lifecycle}, SessionName: "work", LiveTabID: domain.TabStableID(tab),
	}
}

func previewRequestFor(service ports.BrokerCoreService, generation ports.BrokerPreviewGeneration, target domain.RemoteSessionTarget) ports.BrokerPreviewRequest {
	return ports.BrokerPreviewRequest{
		Epoch: 1, Connection: service.ConnectionID(), Generation: generation,
		Route:   ports.BrokerPreviewRoute{Local: true, Policy: poolPolicy()},
		Preview: protocol.RemotePreviewRequest{Version: protocol.RemotePreviewSchemaVersion, Target: target, Width: 80, Height: 24},
	}
}

func previewAnswer(lifecycle byte, tab string, width, height int) protocol.RemotePreview {
	return protocol.RemotePreview{Version: protocol.RemotePreviewSchemaVersion, Status: protocol.RemotePreviewOK, LifecycleID: domain.SessionLifecycleID{lifecycle}, TabID: domain.TabStableID(tab), Revision: 7, Width: uint16(width), Height: uint16(height), Cells: make([]renderer.Cell, width*height)}
}

type previewFixture struct {
	t         *testing.T
	service   ports.BrokerCoreService
	sub       ports.BrokerPreviewSubscription
	connector *previewTestConnector
	clock     *manualClock
}

// newPreviewFixture subscribes one generation-1 local preview for target on a
// fresh authority driven by a manual clock.
func newPreviewFixture(t *testing.T, target domain.RemoteSessionTarget) *previewFixture {
	t.Helper()
	connector := &previewTestConnector{t: t, opened: make(chan *previewWatchConn, 8)}
	clock := newManualClock(t, time.Unix(0, 0))
	registry, err := NewRegistryWithConfig(1, hostStoreFixture(t, newTestStore()), mockProbe(t, nil), clock.mock, nil, RegistryConfig{ObservationDisabled: true})
	require.NoError(t, err)
	t.Cleanup(func() { registry.store.close() })
	authority, _, _, _ := composeTestAuthority(t, 1, registry, connector.connect, clock)
	codec := portsmocks.NewMockSessionCodec(t)
	codec.EXPECT().Client(mock.MatchedBy(func(ports.BrokerEnvelopeStream) bool { return true })).RunAndReturn(func(stream ports.BrokerEnvelopeStream) ports.ClientConnection {
		if pooled, ok := stream.(*pooledStream); ok {
			stream = pooled.BrokerEnvelopeStream
		}
		connector.mu.Lock()
		defer connector.mu.Unlock()
		for _, conn := range connector.streams {
			if conn.raw == stream {
				return conn.typed
			}
		}
		panic("unknown preview stream")
	}).Maybe()
	authority.codec = codec
	service, err := authority.AdmitClient(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	sub, err := service.SubscribePreview(previewRequestFor(service, 1, target))
	require.NoError(t, err)
	t.Cleanup(sub.Close)
	// testify formats every mock argument by reflection, including the live
	// pooled stream handed to codec.Client. Let the watch settle before the
	// caller, or cleanup, can cancel and close that stream under it.
	synctest.Wait()
	return &previewFixture{t: t, service: service, sub: sub, connector: connector, clock: clock}
}

// awaitOpen returns the next opened watch stream and the watch it received.
func (f *previewFixture) awaitOpen() (*previewWatchConn, protocol.RemotePreviewWatch) {
	f.t.Helper()
	var conn *previewWatchConn
	synctest.Wait()
	select {
	case conn = <-f.connector.opened:
	default:
		f.t.Fatal("the preview did not open a watch stream")
	}
	synctest.Wait()
	select {
	case message := <-conn.sent:
		watch, ok := message.(protocol.RemotePreviewWatch)
		require.True(f.t, ok, "the first message must be a watch, got %T", message)
		return conn, watch
	default:
		f.t.Fatal("the preview did not send its watch")
		return nil, protocol.RemotePreviewWatch{}
	}
}

func (f *previewFixture) awaitPublication() ports.BrokerPreviewPublication {
	f.t.Helper()
	synctest.Wait()
	select {
	case <-f.sub.Changed():
		return f.sub.Latest()
	default:
		f.t.Fatal("the preview subscription did not publish")
		return ports.BrokerPreviewPublication{}
	}
}

// advanceUntilOpen advances the expected reopen delay after the failure settles.
func (f *previewFixture) advanceUntilOpen(delay time.Duration) {
	f.t.Helper()
	synctest.Wait()
	f.clock.Advance(delay)
	require.NotEmpty(f.t, f.connector.opened)
}

func awaitClosed(t *testing.T, conn *previewWatchConn) {
	t.Helper()
	synctest.Wait()
	select {
	case <-conn.done:
	default:
		t.Fatal("the watch stream was not closed")
	}
}

func TestServicePreviewStreamIDsDoNotConsumeClientIDs(t *testing.T) {
	for _, previewFirst := range []bool{false, true} {
		name := "client first"
		if previewFirst {
			name = "preview first"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newPreviewFixture(t, previewTarget(0x11, "tab-alpha"))
				service := f.service.(*Service)
				openClient := func(want ports.BrokerStreamID) {
					t.Helper()
					id, err := service.NextStreamID()
					require.NoError(t, err)
					require.Equal(t, want, id)
					stream, err := service.OpenEnvelopeStream(context.Background(), poolRequest(service.ConnectionID(), uint64(id)))
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, stream.Close()) })
				}
				if !previewFirst {
					openClient(1)
				}
				for range 3 {
					req, err := service.previewStreamRequest(ports.BrokerPreviewRoute{Local: true, Policy: poolPolicy()})
					require.NoError(t, err)
					stream, err := service.pool.OpenStream(context.Background(), req)
					require.NoError(t, err)
					require.NoError(t, stream.Close())
				}
				if previewFirst {
					openClient(1)
				} else {
					openClient(2)
				}

			})
		})
	}
}

func TestServicePreviewKeepsOneStreamAcrossFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target := previewTarget(0x11, "tab-alpha")
		f := newPreviewFixture(t, target)
		conn, watch := f.awaitOpen()
		require.Equal(t, previewLocalInterval, watch.MinInterval, "the broker picks the local rate")
		require.Equal(t, target, watch.Request.Target)
		require.NoError(t, protocol.ValidateRemotePreviewWatch(watch))

		for revision := range uint64(3) {
			frame := previewAnswer(0x11, "tab-alpha", 2, 1)
			frame.Revision = revision + 1
			conn.push(frame)
			publication := f.awaitPublication()
			require.NoError(t, publication.Err)
			require.Equal(t, frame.Revision, publication.Preview.Revision)
		}
		require.Empty(t, f.connector.opened, "every frame arrives on the one watch stream")

	})
}

func TestServicePreviewFirstFrameDeadlinePublishesUnavailableAndKeepsWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newPreviewFixture(t, previewTarget(0x11, "tab-alpha"))
		conn, _ := f.awaitOpen()
		requireQuiescent(t, func() bool {
			f.clock.Advance(previewFirstFrameLimit)
			return len(f.sub.Changed()) > 0
		}, 5*time.Second, time.Millisecond)
		publication := f.awaitPublication()
		var brokerErr ports.BrokerError
		require.ErrorAs(t, publication.Err, &brokerErr)
		require.Equal(t, ports.BrokerErrorUnavailable, brokerErr.Code)

		conn.push(previewAnswer(0x11, "tab-alpha", 2, 1))
		require.NoError(t, f.awaitPublication().Err, "a slow stream still delivers once it answers")
		require.Empty(t, f.connector.opened)

	})
}

func TestServicePreviewFailureReopensWithBackoff(t *testing.T) {
	cases := []struct {
		name string
		fail func(*previewWatchConn)
	}{
		{name: "stream error", fail: func(c *previewWatchConn) { c.fail(errors.New("stream lost")) }},
		{name: "foreign target", fail: func(c *previewWatchConn) { c.push(previewAnswer(0x22, "tab-alpha", 2, 1)) }},
		{name: "foreign tab", fail: func(c *previewWatchConn) { c.push(previewAnswer(0x11, "tab-beta", 2, 1)) }},
		{name: "oversized crop", fail: func(c *previewWatchConn) { c.push(previewAnswer(0x11, "tab-alpha", 81, 1)) }},
		{name: "wrong message", fail: func(c *previewWatchConn) { c.push(protocol.Pong{}) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newPreviewFixture(t, previewTarget(0x11, "tab-alpha"))
				first, _ := f.awaitOpen()
				tc.fail(first)
				publication := f.awaitPublication()
				require.Error(t, publication.Err)
				require.Equal(t, protocol.RemotePreview{}, publication.Preview, "a failure never publishes foreign content")
				awaitClosed(t, first)

				f.advanceUntilOpen(previewReopenMin)
				second, _ := f.awaitOpen()
				require.NotEqual(t, first.stream, second.stream, "a reopen allocates a new stream identity")
				second.push(previewAnswer(0x11, "tab-alpha", 2, 1))
				require.NoError(t, f.awaitPublication().Err)

			})
		})
	}
}

func TestServicePreviewBackoffDoublesUntilCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newPreviewFixture(t, previewTarget(0x11, "tab-alpha"))
		conn, _ := f.awaitOpen()
		want := []time.Duration{previewReopenMin, 2 * previewReopenMin, 4 * previewReopenMin}
		for _, delay := range want {
			conn.fail(errors.New("stream lost"))
			f.awaitPublication()
			awaitClosed(t, conn)
			start := f.clock.Now()
			f.advanceUntilOpen(delay)
			require.GreaterOrEqual(t, f.clock.Now().Sub(start), delay)
			conn, _ = f.awaitOpen()
		}

	})
}

func TestServicePreviewNoSuchTargetStopsRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newPreviewFixture(t, previewTarget(0x11, "tab-alpha"))
		conn, _ := f.awaitOpen()
		conn.push(protocol.RemotePreview{Version: protocol.RemotePreviewSchemaVersion, Status: protocol.RemotePreviewNoSuchTarget})
		publication := f.awaitPublication()
		require.NoError(t, publication.Err)
		require.Equal(t, protocol.RemotePreviewNoSuchTarget, publication.Preview.Status)
		awaitClosed(t, conn)
		f.clock.Advance(previewReopenMax)
		synctest.Wait()
		require.Empty(t, f.connector.opened, "a dead target is never reopened")

	})
}

func TestServicePreviewCloseClosesTheStream(t *testing.T) {
	cases := []struct {
		name  string
		close func(*previewFixture)
	}{
		{name: "subscription close", close: func(f *previewFixture) { f.sub.Close() }},
		{name: "replacement", close: func(f *previewFixture) {
			replacement, err := f.service.SubscribePreview(previewRequestFor(f.service, 2, previewTarget(0x11, "tab-alpha")))
			require.NoError(f.t, err)
			f.t.Cleanup(replacement.Close)
		}},
		{name: "service close", close: func(f *previewFixture) { require.NoError(f.t, f.service.Close()) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newPreviewFixture(t, previewTarget(0x11, "tab-alpha"))
				conn, _ := f.awaitOpen()
				conn.push(previewAnswer(0x11, "tab-alpha", 2, 1))
				f.awaitPublication()
				tc.close(f)
				awaitClosed(t, conn)
				require.NotPanics(t, func() { _ = f.sub.Latest() }, "Latest stays observable after Close")

			})
		})
	}
}

func TestServicePreviewRouteValidation(t *testing.T) {
	registration := domain.RemoteRegistration{Endpoint: "dev@host:22", Incarnation: [16]byte{1}, Generation: 1}
	remoteTarget := previewTarget(0x11, "tab-alpha")
	remoteTarget.Endpoint = "dev@host:22"
	cases := []struct {
		name   string
		mutate func(*ports.BrokerPreviewRequest)
	}{
		{name: "local route for remote target", mutate: func(r *ports.BrokerPreviewRequest) { r.Preview.Target = remoteTarget }},
		{name: "remote route for local target", mutate: func(r *ports.BrokerPreviewRequest) {
			r.Route = ports.BrokerPreviewRoute{Endpoint: registration.Endpoint, Registration: registration, Policy: poolPolicy()}
		}},
		{name: "remote route for another host", mutate: func(r *ports.BrokerPreviewRequest) {
			other := remoteTarget
			other.Endpoint = "other@host:22"
			r.Route = ports.BrokerPreviewRoute{Endpoint: registration.Endpoint, Registration: registration, Policy: poolPolicy()}
			r.Preview.Target = other
		}},
		{name: "remote route without registration", mutate: func(r *ports.BrokerPreviewRequest) {
			r.Route = ports.BrokerPreviewRoute{Endpoint: registration.Endpoint, Policy: poolPolicy()}
			r.Preview.Target = remoteTarget
		}},
		{name: "local route with registration", mutate: func(r *ports.BrokerPreviewRequest) { r.Route.Registration = registration }},
		{name: "zero generation", mutate: func(r *ports.BrokerPreviewRequest) { r.Generation = 0 }},
		{name: "invalid viewport", mutate: func(r *ports.BrokerPreviewRequest) { r.Preview.Width = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newPreviewFixture(t, previewTarget(0x11, "tab-alpha"))
				f.awaitOpen()
				request := previewRequestFor(f.service, 5, previewTarget(0x11, "tab-alpha"))
				tc.mutate(&request)
				_, err := f.service.SubscribePreview(request)
				require.ErrorIs(t, err, ports.BrokerAdmissionInvalid)

			})
		})
	}
	synctest.Test(t, func(t *testing.T) {
		f := newPreviewFixture(t, previewTarget(0x11, "tab-alpha"))
		f.awaitOpen()
		stale := previewRequestFor(f.service, 1, previewTarget(0x11, "tab-alpha"))
		_, err := f.service.SubscribePreview(stale)
		require.ErrorIs(t, err, ports.BrokerAdmissionStale, "a generation is never reused")
	})
}

func mockPreviewConnector(t testing.TB, c *previewTestConnector) *portsmocks.MockBrokerEndpointConnector {
	m := portsmocks.NewMockBrokerEndpointConnector(t)
	m.EXPECT().Connect(mock.Anything, mock.Anything).RunAndReturn(c.connect).Maybe()
	return m
}

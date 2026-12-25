// Integration coverage for the real private QUIC daemonmux carriage (P3.2e).
//
// These tests exercise the daemonmux multiplexer over an actual loopback QUIC
// connection authenticated by quic.NewServer's ephemeral certificate plus
// one-time token/nonce and dialed by quic.Dial, not over the
// in-memory carrier used by the unit tests or the Unix socket of P3.2d. One
// QUIC connection is one physical daemonmux connection: every logical stream
// rides its single bidirectional stream, and no logical attachment is ever
// mapped to a native QUIC stream.
//
// The full daemon path (EndpointConnector -> ServerSupervisor ->
// AggregateListener -> typed Listener) is exercised for the two-then-hundred
// admissions and physical-failure tests, and the raw pump path is exercised for
// the blocked-consumer and reset-isolation checks so the stream accounting is
// asserted directly.
package daemonmux

import (
	"context"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/quic"
	"bnema.dev/libnefer/mux/ssh"
	"bnema.dev/libnefer/mux/sshquic"

	"bnema.dev/vev/internal/adapters/carriage"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/wire"
)

// quicCarriageDeadline bounds every real loopback QUIC mux carriage wait. QUIC
// pays a TLS handshake and a pinned dial per physical carriage, so the parity
// waits stay deliberately generous.
const quicCarriageDeadline = 10 * time.Second

// quicCarriageEndpoint mints one ephemeral bootstrap endpoint and returns it
// with its readiness record and the dial address composed from loopback plus
// the readiness port. The one-time token and nonce stay in the readiness
// record: daemonmux only ever sees the host-independent address.
func quicCarriageEndpoint(t *testing.T) (*quic.Server, quic.Readiness, string) {
	t.Helper()
	server, readiness, err := quic.NewServer(carriage.QUICConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })
	return server, readiness, net.JoinHostPort("127.0.0.1", strconv.Itoa(readiness.Port))
}

// quicDialer returns a RawCarrierDialer that establishes the real QUIC mux
// carriage through quic.Dial - exact ephemeral certificate pin plus
// single-use token/nonce - and hands the raw bounded transport to the connector
// unmodified.
func quicDialer(readiness quic.Readiness) RawCarrierDialer {
	return func(ctx context.Context, target ports.BrokerDialTarget) (RawFramedTransport, error) {
		conn, err := quic.Dial(ctx, target.Address, readiness, carriage.QUICConfig(), quicCarriageDeadline)
		if err != nil {
			return nil, err
		}
		return carriage.NewTransport(conn), nil
	}
}

// quicDialCarriage establishes the broker end of one real QUIC mux carriage.
func quicDialCarriage(t *testing.T, ctx context.Context, addr string, readiness quic.Readiness) RawFramedTransport {
	t.Helper()
	raw, err := quicDialer(readiness)(ctx, ports.BrokerDialTarget{Address: addr})
	require.NoError(t, err)
	t.Cleanup(func() { _ = raw.Close() })
	return raw
}

// serveQUIC adopts every carriage the bootstrap endpoint admits into the test
// supervisor until the endpoint closes. There is exactly one: the credential is
// one-time.
func (s *superviseServer) serveQUIC(t *testing.T, server *quic.Server) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		for {
			conn, err := server.Accept(ctx)
			if err != nil {
				return
			}
			s.adopt(ctx, carriage.NewTransport(conn))
		}
	}()
}

// serveQUICCapturing adopts the bootstrap endpoint's one authenticated carriage
// and publishes the accepted daemon carriage, so a test can fail that physical
// connection deterministically.
func (s *superviseServer) serveQUICCapturing(t *testing.T, server *quic.Server) <-chan RawFramedTransport {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	captured := make(chan RawFramedTransport, 1)
	go func() {
		conn, err := server.Accept(ctx)
		if err != nil {
			return
		}
		raw := carriage.NewTransport(conn)
		captured <- raw
		s.adopt(ctx, raw)
	}()
	return captured
}

// awaitQUICAccepted waits for the aggregate to deliver count typed admissions.
func (s *superviseServer) awaitQUICAccepted(t *testing.T, count int) {
	t.Helper()
	s.awaitAccepted(t, count)
}

// quicDaemonPump builds a daemon-side pump over the daemon end of a real QUIC
// mux carriage and returns the raw broker end for direct frame injection, so a
// test can drive deterministic inbound traffic over the actual QUIC stream.
// real I/O: real QUIC mux carriage over UDP.
func quicDaemonPump(t *testing.T) (*Pump, RawFramedTransport, admissions) {
	t.Helper()
	server, readiness, addr := quicCarriageEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), quicCarriageDeadline)
	t.Cleanup(cancel)

	type acceptOutcome struct {
		conn *quic.Conn
		err  error
	}
	accepted := make(chan acceptOutcome, 1)
	go func() {
		conn, err := server.Accept(ctx)
		accepted <- acceptOutcome{conn: conn, err: err}
	}()

	client := quicDialCarriage(t, ctx, addr, readiness)

	var daemon RawFramedTransport
	select {
	case outcome := <-accepted:
		require.NoError(t, outcome.err)
		require.NotNil(t, outcome.conn)
		daemon = carriage.NewTransport(outcome.conn)
		t.Cleanup(func() { _ = daemon.Close() })
	case <-time.After(quicCarriageDeadline):
		t.Fatal("Accept did not return")
	}

	carrier, err := NewPreambleCarrier(daemon)
	require.NoError(t, err)
	require.NoError(t, carrier.Negotiate(DefaultMuxCeilings()))
	pump, admitted := newObservedPump(t, carrier)
	return pump, client, admitted
}

// injectQUICClientFrame writes one client frame over the real QUIC carriage.
func injectQUICClientFrame(t *testing.T, client RawFramedTransport, message ClientMessage) {
	t.Helper()
	require.NoError(t, client.Send(wire.Envelope{Payload: mustEncodeClient(t, message)}))
}

// nextQUICServerFrame reads one daemon frame from the real QUIC carriage.
func nextQUICServerFrame(t *testing.T, client RawFramedTransport) []byte {
	t.Helper()
	envelope, err := client.RecvBounded(testEnvelopeCeiling)
	require.NoError(t, err)
	return envelope.Payload
}

// TestQUICCarriageSupervisorTwoThenHundredTypedAdmissions drives the full daemon
// path over one real QUIC physical connection: EndpointConnector dials the
// authenticated carriage, ServerSupervisor adopts it, the AggregateListener
// delivers independent typed daemon admissions, and every stream's traffic is
// isolated. Only one physical connection, one physical child, and one QUIC
// stream exist for all 102 streams.
// real I/O: UDP sockets and QUIC carriage
func TestQUICCarriageSupervisorTwoThenHundredTypedAdmissions(t *testing.T) {
	binding := mustServerBinding(t)
	policy := binding.Policy()
	server, readiness, addr := quicCarriageEndpoint(t)

	daemon := newSuperviseServer(t, binding, DefaultMuxCeilings(), 0, nil)
	daemon.serve()
	daemon.serveQUIC(t, server)

	connector, err := NewEndpointConnector(quicDialer(readiness), DefaultMuxCeilings())
	require.NoError(t, err)
	physical, err := connector.Connect(context.Background(), muxEndpoint(binding.Identity(), policy, addr))
	require.NoError(t, err)
	t.Cleanup(func() { _ = physical.Close() })
	require.NoError(t, daemon.awaitAdoption(t))

	// Two independent typed admissions over the one physical carriage.
	first, err := openTyped(t, physical, context.Background(), muxOpenRequest(1, policy))
	require.NoError(t, err)
	t.Cleanup(func() { _ = first.Close() })
	second, err := openTyped(t, physical, context.Background(), muxOpenRequest(2, policy))
	require.NoError(t, err)
	t.Cleanup(func() { _ = second.Close() })
	daemon.awaitQUICAccepted(t, 2)
	for _, stream := range []ports.BrokerLogicalConnection{first, second} {
		require.NoError(t, stream.SendClient(protocol.Ping{}))
		message, err := stream.ReceiveServer()
		require.NoError(t, err)
		require.Equal(t, protocol.Pong{}, message)
	}

	// One hundred more independently admitted typed streams, opened
	// concurrently over the same physical carriage.
	const extra = 100
	connections := make([]ports.BrokerLogicalConnection, extra)
	openErrs := make([]error, extra)
	var wg sync.WaitGroup
	for i := 0; i < extra; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			connections[i], openErrs[i] = openTyped(t, physical, context.Background(), muxOpenRequest(uint64(3+i), policy))
		}(i)
	}
	wg.Wait()
	for i, openErr := range openErrs {
		require.NoError(t, openErr, "stream %d", i+3)
	}
	for i, connection := range connections {
		require.NotNil(t, connection, "stream %d", i+3)
		t.Cleanup(func() { _ = connection.Close() })
	}

	daemon.awaitQUICAccepted(t, 2+extra)
	for i, connection := range connections {
		require.NoError(t, connection.SendClient(protocol.Ping{}), "stream %d", i+3)
		message, err := connection.ReceiveServer()
		require.NoError(t, err, "stream %d", i+3)
		require.Equal(t, protocol.Pong{}, message)
	}

	// All 102 streams share exactly one physical child and one physical QUIC
	// connection, and the daemon engine accounts for every admitted stream.
	require.Equal(t, 1, daemon.supervisor.Children(), "all streams must share one physical QUIC connection")
	pump := daemon.soleChildPump(t)
	require.Equal(t, 2+extra, pump.Engine().Live(), "daemon engine must account for every round-tripped stream")

	all := make([]ports.BrokerLogicalConnection, 0, 2+extra)
	all = append(all, first, second)
	all = append(all, connections...)
	for _, connection := range all {
		require.NoError(t, connection.Close())
	}
	for id := PhysicalStreamID(1); id <= PhysicalStreamID(2+extra); id++ {
		requireStreamState(t, pump, id, StreamTerminal)
	}
	require.Zero(t, pump.Engine().Live())
	require.False(t, channelClosed(physical.Done()), "closing every stream must leave the physical carriage open")
}

// TestQUICCarriageBlockedConsumerSiblingProgress proves, over a real QUIC
// carriage, that a logical consumer which never drains one stream's inbound
// queue neither blocks the reader nor a sibling: the stalled stream is reset by
// its own bound while the sibling keeps receiving.
// real I/O: UDP sockets and QUIC carriage
func TestQUICCarriageBlockedConsumerSiblingProgress(t *testing.T) {
	pump, client, admitted := quicDaemonPump(t)

	const siblings = 2
	for i := 1; i <= siblings; i++ {
		injectQUICClientFrame(t, client, openFor(PhysicalStreamID(i)))
	}
	awaitAdmitted(t, admitted, siblings)
	for i := 1; i <= siblings; i++ {
		require.NoError(t, pump.Engine().Opened(Opened{Ref: testRef(PhysicalStreamID(i))}))
	}

	// A peer ignores flow control and fills stream 1's whole window while the
	// consumer never Takes it.
	chunk, full := floodWindow(pump.Ceilings())
	for i := 0; i < full; i++ {
		injectQUICClientFrame(t, client, Data{Physical: 1, Data: chunk})
	}
	awaitStatus(t, pump, 1, func(status StreamStatus) bool { return status.QueuedChunks == full }, "inbound window never filled")

	// One more chunk exceeds the granted window; a sibling chunk still lands,
	// so neither the reader nor the sibling was blocked.
	injectQUICClientFrame(t, client, Data{Physical: 1, Data: chunk})
	injectQUICClientFrame(t, client, Data{Physical: 2, Data: []byte("sibling")})

	taken := awaitTake(t, pump, 2)
	require.Equal(t, []byte("sibling"), taken)

	stalled := mustStatus(t, pump.Engine(), 1)
	require.Equal(t, StreamTerminal, stalled.State)
	require.ErrorIs(t, stalled.Err, ErrStreamQueueFull)
	require.Equal(t, domain.RemoteFailureInvalidResponse, stalled.FailureKind)
	require.Equal(t, StreamOpen, mustStatus(t, pump.Engine(), 2).State)
	require.False(t, pump.Engine().Closed())
	require.False(t, channelClosed(pump.Done()))

	reset := decodeReset(t, nextQUICServerFrame(t, client), DirectionServer)
	require.Equal(t, PhysicalStreamID(1), reset.Physical)
	require.Equal(t, domain.RemoteFailureInvalidResponse, reset.Error.FailureKind)
}

// TestQUICCarriageResetIsolation proves, over a real QUIC carriage, that one
// stream-local refusal schedules exactly one Reset for its own stream and
// leaves the physical connection and every sibling healthy.
// real I/O: UDP sockets and QUIC carriage
func TestQUICCarriageResetIsolation(t *testing.T) {
	pump, client, admitted := quicDaemonPump(t)

	for _, id := range []PhysicalStreamID{1, 2, 3} {
		injectQUICClientFrame(t, client, openFor(id))
	}
	awaitAdmitted(t, admitted, 3)
	for _, id := range []PhysicalStreamID{2, 3} {
		require.NoError(t, pump.Engine().Opened(Opened{Ref: testRef(id)}))
	}

	// Stream 1 is still opening: inbound data is a stream-local state refusal.
	injectQUICClientFrame(t, client, Data{Physical: 1, Data: []byte("early")})
	awaitStatus(t, pump, 1, func(status StreamStatus) bool { return status.State == StreamTerminal }, "early data never terminalized the stream")
	settled := mustStatus(t, pump.Engine(), 1)
	require.ErrorContains(t, settled.Err, "invalid stream state")
	require.Equal(t, domain.RemoteFailureInvalidResponse, settled.FailureKind)

	injectQUICClientFrame(t, client, Data{Physical: 2, Data: []byte("sibling")})
	taken := awaitTake(t, pump, 2)
	require.Equal(t, []byte("sibling"), taken)

	reset := decodeReset(t, nextQUICServerFrame(t, client), DirectionServer)
	require.Equal(t, PhysicalStreamID(1), reset.Physical)
	require.True(t, reset.HasError)
	require.Equal(t, domain.RemoteFailureInvalidResponse, reset.Error.FailureKind)
	require.False(t, pump.Engine().Closed())
	require.False(t, channelClosed(pump.Done()))
}

// TestQUICCarriagePhysicalFailureFansOutAndIsIsolated proves a lost QUIC
// physical carriage publishes its terminal outcome before fanning out to every
// logical stream it carried, while a sibling physical QUIC connection on the
// same supervisor is untouched and a fresh stream on the lost physical is
// refused.
// real I/O: UDP sockets and QUIC carriage
func TestQUICCarriagePhysicalFailureFansOutAndIsIsolated(t *testing.T) {
	binding := mustServerBinding(t)
	policy := binding.Policy()
	serverA, readinessA, addrA := quicCarriageEndpoint(t)
	serverB, readinessB, addrB := quicCarriageEndpoint(t)

	daemon := newSuperviseServer(t, binding, DefaultMuxCeilings(), 0, nil)
	reaped := daemon.notifyReaped()
	daemon.serve()
	carriageA := daemon.serveQUICCapturing(t, serverA)
	daemon.serveQUIC(t, serverB)

	connectorA, err := NewEndpointConnector(quicDialer(readinessA), DefaultMuxCeilings())
	require.NoError(t, err)
	physicalA, err := connectorA.Connect(context.Background(), muxEndpoint(binding.Identity(), policy, addrA))
	require.NoError(t, err)
	t.Cleanup(func() { _ = physicalA.Close() })

	connectorB, err := NewEndpointConnector(quicDialer(readinessB), DefaultMuxCeilings())
	require.NoError(t, err)
	physicalB, err := connectorB.Connect(context.Background(), muxEndpoint(binding.Identity(), policy, addrB))
	require.NoError(t, err)
	t.Cleanup(func() { _ = physicalB.Close() })

	require.NoError(t, daemon.awaitAdoption(t))
	require.NoError(t, daemon.awaitAdoption(t))
	require.Equal(t, 2, daemon.supervisor.Children())

	lost := make([]ports.BrokerLogicalConnection, 3)
	for i := range lost {
		lost[i], err = openTyped(t, physicalA, context.Background(), muxOpenRequest(uint64(i+1), policy))
		require.NoError(t, err, "stream %d", i+1)
		t.Cleanup(func() { _ = lost[i].Close() })
	}
	survivor, err := openTyped(t, physicalB, context.Background(), muxOpenRequest(1, policy))
	require.NoError(t, err)
	t.Cleanup(func() { _ = survivor.Close() })
	daemon.awaitQUICAccepted(t, 4)

	// The physical terminal outcome is ordered before its logical fan-out.
	ordered := make(chan bool, 1)
	go func() {
		select {
		case <-lost[0].Done():
		case <-time.After(quicCarriageDeadline):
			ordered <- false
			return
		}
		select {
		case <-physicalA.Done():
			ordered <- true
		case <-time.After(quicCarriageDeadline):
			ordered <- false
		}
	}()

	// Lose the daemon end of physical A's QUIC carriage entirely.
	rawA := <-carriageA
	require.NoError(t, rawA.Close())

	require.True(t, <-ordered, "the logical Done fired before the physical Done")
	require.True(t, channelClosed(physicalA.Done()))
	require.Error(t, physicalA.Err())
	require.NotEqual(t, domain.RemoteFailureNone, physicalA.FailureKind())
	// The physical outcome fans out to every logical stream it carried. Each
	// stream publishes on its own watcher goroutine, so the fan-out is
	// asynchronous even though it can never precede the physical Done.
	for i, stream := range lost {
		awaitClosed(t, stream.Done(), quicCarriageDeadline, "lost stream %d never received the physical failure", i+1)
		require.Error(t, stream.Err(), "lost stream %d", i+1)
	}

	// The sibling physical QUIC connection is unaffected.
	require.False(t, channelClosed(physicalB.Done()))
	require.False(t, channelClosed(survivor.Done()))
	require.NoError(t, survivor.SendClient(protocol.Ping{}))
	message, err := survivor.ReceiveServer()
	require.NoError(t, err)
	require.Equal(t, protocol.Pong{}, message)
	awaitClosed(t, reaped, quicCarriageDeadline, "the lost QUIC physical child was never reaped")
	require.Equal(t, 1, daemon.supervisor.Children())

	// The lost physical refuses a fresh stream.
	_, err = openTyped(t, physicalA, context.Background(), muxOpenRequest(9, policy))
	require.Error(t, err)
}

// TestQUICCarriageSetupContextDetachedFromPhysicalLifetime proves the setup
// context covers only setup: once EndpointConnector.Connect returned over a real
// QUIC carriage, cancelling the setup context never stops the pooled physical
// connection, which Close alone owns.
// real I/O: UDP sockets and QUIC carriage
func TestQUICCarriageSetupContextDetachedFromPhysicalLifetime(t *testing.T) {
	binding := mustServerBinding(t)
	server, readiness, addr := quicCarriageEndpoint(t)

	daemon := newSuperviseServer(t, binding, DefaultMuxCeilings(), 0, nil)
	daemon.serve()
	daemon.serveQUIC(t, server)

	connector, err := NewEndpointConnector(quicDialer(readiness), DefaultMuxCeilings())
	require.NoError(t, err)
	setupCtx, cancel := context.WithCancel(context.Background())
	physical, err := connector.Connect(setupCtx, muxEndpoint(binding.Identity(), binding.Policy(), addr))
	require.NoError(t, err)
	require.NoError(t, daemon.awaitAdoption(t))
	t.Cleanup(func() { _ = physical.Close() })

	cancel()
	require.False(t, channelClosed(physical.Done()))
	logical, err := openTyped(t, physical, context.Background(), muxOpenRequest(1, binding.Policy()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = logical.Close() })
	daemon.awaitQUICAccepted(t, 1)
	require.NoError(t, logical.SendClient(protocol.Ping{}))
	message, err := logical.ReceiveServer()
	require.NoError(t, err)
	require.Equal(t, protocol.Pong{}, message)
	require.False(t, channelClosed(physical.Done()))
}

// TestQUICCarriageCanceledSetupAdmitsNothing proves one setup context covers
// bootstrap, dial, auth, and the mux handshake: a canceled setup admits no
// physical connection, no child, and no stream.
// real I/O: UDP sockets and QUIC carriage
func TestQUICCarriageCanceledSetupAdmitsNothing(t *testing.T) {
	binding := mustServerBinding(t)
	server, readiness, addr := quicCarriageEndpoint(t)

	daemon := newSuperviseServer(t, binding, DefaultMuxCeilings(), 0, nil)
	daemon.serveQUIC(t, server)

	connector, err := NewEndpointConnector(quicDialer(readiness), DefaultMuxCeilings())
	require.NoError(t, err)
	setupCtx, cancel := context.WithCancel(context.Background())
	cancel()
	physical, err := connector.Connect(setupCtx, muxEndpoint(binding.Identity(), binding.Policy(), addr))
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, physical)
	require.Zero(t, daemon.supervisor.Children())
	require.Zero(t, daemon.acceptedCount())
}

// TestQUICCarriageSetupTimeoutEndsAStuckBootstrap proves a remote command that
// prints its readiness and never exits cannot hold a dial that has no deadline of
// its own, and that the command is ended.
// real I/O: a real subprocess and a QUIC UDP socket
func TestQUICCarriageSetupTimeoutEndsAStuckBootstrap(t *testing.T) {
	binding := mustServerBinding(t)
	_, readiness, _ := quicCarriageEndpoint(t)
	line, err := quic.EncodeReadiness(readiness)
	require.NoError(t, err)
	pidPath := filepath.Join(t.TempDir(), "ssh.pid")
	command := ssh.Command{Path: "sh", Args: []string{"-c", `echo $$ >"$1"; printf '%s\n' "$2"; exec sleep 60`, "sh", pidPath, string(line)}}

	connector, err := NewEndpointConnector(func(ctx context.Context, _ ports.BrokerDialTarget) (RawFramedTransport, error) {
		conn, err := sshquic.Dial(ctx, sshquic.Options{Command: command, Host: "127.0.0.1", QUIC: carriage.QUICConfig()})
		if err != nil {
			return nil, err
		}
		return carriage.NewTransport(conn), nil
	}, DefaultMuxCeilings())
	require.NoError(t, err)
	connector.setupTimeout = 2 * time.Second // time for the command to start on a busy machine

	// This deadline only ends a failing test.
	ctx, cancel := context.WithTimeout(context.Background(), quicCarriageDeadline)
	defer cancel()
	start := time.Now()
	physical, err := connector.Connect(ctx, muxEndpoint(binding.Identity(), binding.Policy(), "ssh://stuck"))
	require.Nil(t, physical)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), quicCarriageDeadline/2, "the setup timeout must end a stuck bootstrap")
	require.True(t, sshMuxProcessGone(sshMuxReadPID(t, pidPath)), "the stuck command must be reaped")
}

// TestQUICCarriageSetupDeadlineBoundsTheMuxHandshake proves the setup deadline
// covers the daemonmux physical handshake over a real QUIC carriage: a daemon
// that never answers the preamble fails the whole Connect within the setup
// deadline and publishes no physical connection.
// real I/O: UDP sockets and QUIC carriage
func TestQUICCarriageSetupDeadlineBoundsTheMuxHandshake(t *testing.T) {
	binding := mustServerBinding(t)
	_, readiness, addr := quicCarriageEndpoint(t)

	connector, err := NewEndpointConnector(quicDialer(readiness), DefaultMuxCeilings())
	require.NoError(t, err)
	setupCtx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	physical, err := connector.Connect(setupCtx, muxEndpoint(binding.Identity(), binding.Policy(), addr))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, physical)
}

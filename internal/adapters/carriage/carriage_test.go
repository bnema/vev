package carriage

import (
	"context"
	"io"
	"net"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/frame"
	"bnema.dev/libnefer/mux/quic"
	"bnema.dev/libnefer/mux/ssh"

	"bnema.dev/vev/internal/protocol/wire"
	"bnema.dev/vev/internal/testutil/replaytest"
)

var (
	_ Conn = (*ssh.Conn)(nil)
	_ Conn = (*quic.Conn)(nil)
)

// carriages connect both ends of each carriage.
var carriages = []struct {
	name string
	pair func(t *testing.T) (client, server wire.BoundedTransport)
}{
	{"ssh", sshPair},
	{"quic", quicPair},
}

func sshPair(t *testing.T) (client, server wire.BoundedTransport) {
	t.Helper()
	clientRead, serverWrite := io.Pipe()
	serverRead, clientWrite := io.Pipe()
	client = NewTransport(ssh.NewConn(clientRead, clientWrite, nil))
	server = NewTransport(ssh.NewConn(serverRead, serverWrite, nil))
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	return client, server
}

// quicPair connects through real loopback UDP sockets.
func quicPair(t *testing.T) (client, server wire.BoundedTransport) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	listener, readiness, err := quic.NewServer(QUICConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	var accepted *quic.Conn
	var acceptErr error
	var wg sync.WaitGroup
	wg.Go(func() { accepted, acceptErr = listener.Accept(ctx) })
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(readiness.Port))
	dialed, err := quic.Dial(ctx, addr, readiness, QUICConfig(), 0)
	wg.Wait()
	require.NoError(t, err)
	require.NoError(t, acceptErr)
	client, server = NewTransport(dialed), NewTransport(accepted)
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	return client, server
}

// Peers of other versions depend on these values: they must not change.
func TestContractValues(t *testing.T) {
	require.Equal(t, quic.Config{Protocol: "vev/1", ServerName: "vev-bootstrap"}, QUICConfig())
	require.Equal(t, 73, ExitNoDaemon)
}

// real I/O: in-memory pipes, and QUIC over real UDP sockets.
func TestTransportReplay(t *testing.T) {
	for _, carriage := range carriages {
		t.Run(carriage.name, func(t *testing.T) {
			replaytest.Run(t, func(t *testing.T, envelopes []wire.Envelope) []wire.Envelope {
				sender, receiver := carriage.pair(t)
				var wg sync.WaitGroup
				wg.Go(func() {
					for _, envelope := range envelopes {
						if err := sender.Send(envelope); err != nil {
							t.Errorf("Send: %v", err)
							return
						}
					}
				})
				got := make([]wire.Envelope, 0, len(envelopes))
				for range envelopes {
					envelope, err := receiver.Recv()
					if err != nil {
						t.Errorf("Recv: %v", err)
						_ = receiver.Close()
						break
					}
					got = append(got, envelope)
				}
				wg.Wait()
				return got
			})
		})
	}
}

// The limit reaches the library, which refuses the message on its length alone.
// The message is larger than what a pipe or QUIC buffers, so its Send cannot end
// unless the receiver reads the body.
// real I/O: in-memory pipes, and QUIC over real UDP sockets.
func TestRecvBoundedRefusesBeforeTheBody(t *testing.T) {
	for _, carriage := range carriages {
		t.Run(carriage.name, func(t *testing.T) {
			sender, receiver := carriage.pair(t)
			sent := make(chan error, 2)
			go func() {
				sent <- sender.Send(wire.Envelope{Payload: []byte("fits")})
				sent <- sender.Send(wire.Envelope{Payload: make([]byte, frame.AbsoluteLimit)})
			}()
			envelope, err := receiver.RecvBounded(4)
			require.NoError(t, err)
			require.Equal(t, []byte("fits"), envelope.Payload)
			require.NoError(t, <-sent)

			envelope, err = receiver.RecvBounded(frame.AbsoluteLimit - 1)
			require.ErrorIs(t, err, frame.ErrTooLarge)
			require.Nil(t, envelope.Payload)
			require.Empty(t, sent, "the body must stay unread")

			require.NoError(t, sender.Close())
			require.Error(t, <-sent)
		})
	}
}

// real I/O: in-memory pipes, and QUIC over real UDP sockets.
func TestTransportErrors(t *testing.T) {
	for _, carriage := range carriages {
		t.Run(carriage.name, func(t *testing.T) {
			sender, receiver := carriage.pair(t)
			require.ErrorIs(t, sender.Send(wire.Envelope{}), frame.ErrZeroLength)
			require.ErrorIs(t, sender.Send(wire.Envelope{Payload: []byte{}}), frame.ErrZeroLength)
			require.ErrorIs(t, sender.Send(wire.Envelope{Payload: make([]byte, frame.AbsoluteLimit+1)}), frame.ErrTooLarge)

			require.NoError(t, sender.Close())
			require.NoError(t, sender.Close())
			require.Error(t, sender.Send(wire.Envelope{Payload: []byte("late")}))
			for _, end := range []wire.BoundedTransport{sender, receiver} {
				envelope, err := end.Recv()
				require.ErrorIs(t, err, io.EOF)
				require.Nil(t, envelope.Payload)
				_, err = end.RecvBounded(1)
				require.ErrorIs(t, err, io.EOF)
			}
		})
	}
}

// The caller can reuse a payload once Send returns, and keeps what it received.
// real I/O: in-memory pipes, and QUIC over real UDP sockets.
func TestTransportPayloadOwnership(t *testing.T) {
	for _, carriage := range carriages {
		t.Run(carriage.name, func(t *testing.T) {
			sender, receiver := carriage.pair(t)
			sent := make(chan error, 1)
			go func() {
				payload := []byte("first")
				err := sender.Send(wire.Envelope{Payload: payload})
				copy(payload, "other")
				if err == nil {
					err = sender.Send(wire.Envelope{Payload: payload})
				}
				sent <- err
			}()
			first, err := receiver.Recv()
			require.NoError(t, err)
			second, err := receiver.Recv()
			require.NoError(t, err)
			require.NoError(t, <-sent)
			require.Equal(t, "first", string(first.Payload))
			require.Equal(t, "other", string(second.Payload))
		})
	}
}

// The exit code tells a missing daemon from another failure.
// real I/O: a real child process.
func TestHelperExitStaysMatchable(t *testing.T) {
	command := ssh.Command{Path: "sh", Args: []string{"-c", "exit " + strconv.Itoa(ExitNoDaemon)}}
	conn, err := ssh.Dial(context.Background(), command, ssh.Options{})
	require.NoError(t, err)
	carriage := NewTransport(conn)
	defer func() { _ = carriage.Close() }()

	_, err = carriage.RecvBounded(1)
	require.ErrorIs(t, err, ssh.ErrExit)
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, ExitNoDaemon, exit.ExitCode())
}

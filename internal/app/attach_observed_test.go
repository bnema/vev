//go:build linux

package app

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"bnema.dev/libnefer/mux/rawterm"
	"bnema.dev/vev/internal/adapters/uidriver"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	"github.com/stretchr/testify/require"
)

// withProcessPTY makes a real PTY the process' stdin and stdout for one test.
func withProcessPTY(t *testing.T) {
	t.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_NOCTTY, 0)
	require.NoError(t, err)
	slave, err := rawterm.PreparePty(int(master.Fd()))
	require.NoError(t, err)
	require.NoError(t, rawterm.SetWinsizeFull(int(slave.Fd()), rawterm.Winsize{Col: 100, Row: 24}))
	stdin, stdout := os.Stdin, os.Stdout
	os.Stdin, os.Stdout = slave, slave
	t.Cleanup(func() {
		os.Stdin, os.Stdout = stdin, stdout
		// The master closes first, so a read still blocked on the slave ends.
		_ = master.Close()
		_ = slave.Close()
	})
}

// TestObservedAttachWakesEarlyWaits pins that the driver socket
// of an observed attach serves waits as soon as it accepts requests: a wait
// sent before the create prompt is on screen succeeds when the prompt appears,
// while no broker client runs yet. Cancelling the attach then ends the stream
// of a wait that never matched.
// real I/O: a real PTY and a real unix socket.
func TestObservedAttachWakesEarlyWaits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options interactiveUIOptions
	}{
		{name: "observe", options: interactiveUIOptions{observe: true}},
		{name: "control", options: interactiveUIOptions{control: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("XDG_STATE_HOME", t.TempDir())
			t.Setenv("XDG_CONFIG_HOME", t.TempDir())
			withProcessPTY(t)
			withDaemonSessions(t, nil, nil)
			service := portsmocks.NewMockBrokerService(t)
			service.EXPECT().Snapshot().Return(terminalCompositionSnapshot(nil, nil)).Once()
			service.EXPECT().Close().Return(nil).Once()
			// The preflight runs once the socket is bound and before the
			// prompt, so holding it keeps the prompt off the screen.
			listening, showPrompt := make(chan struct{}), make(chan struct{})
			withPreflightBroker(t, func(ctx context.Context) (ports.BrokerService, error) {
				close(listening)
				select {
				case <-showPrompt:
				case <-ctx.Done():
				}
				return service, nil
			})

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			options := tc.options
			options.socket = filepath.Join(t.TempDir(), "ui", "s")
			attached := make(chan error, 1)
			go func() { attached <- runAttachWithOptions(ctx, protocol.IntentAttach, "gone", "", options) }()
			select {
			case <-listening:
			case err := <-attached:
				t.Fatalf("the attach ended before its preflight: %v", err)
			}
			stream := newUIDriverTestStream()
			bridged := make(chan error, 1)
			go func() { bridged <- uidriver.Bridge(t.Context(), options.socket, stream, stream) }()

			ready := stream.awaitReady(t)
			require.Equal(t, tc.options.control, ready.Control)
			wait := func(text string) uint64 {
				id := stream.nextID()
				require.NoError(t, stream.writeRequest(map[string]any{
					"version": 1, "id": id, "op": "wait", "attachment": ready.Attachment,
					"expect": map[string]any{"text_contains": text}, "timeout_ms": 5000,
				}))
				// Requests are read in order, so an answered capture proves the
				// driver admitted the wait.
				barrier := stream.nextID()
				require.NoError(t, stream.writeRequest(map[string]any{
					"version": 1, "id": barrier, "op": "capture", "attachment": ready.Attachment,
				}))
				stream.awaitEnvelope(t, barrier)
				return id
			}

			prompt := wait(`session "gone" doesn't exist`)
			close(showPrompt)
			envelope := stream.awaitEnvelope(t, prompt)
			require.Nil(t, envelope.Error, "the prompt did not wake the wait")

			wait("never on screen")
			cancel()
			select {
			case err := <-attached:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(brokerTestWait):
				t.Fatal("the attach did not stop")
			}
			require.NoFileExists(t, options.socket)
			select {
			case err := <-bridged:
				require.NoError(t, err)
			case <-time.After(brokerTestWait):
				t.Fatal("the endpoint did not end its stream")
			}
		})
	}
}

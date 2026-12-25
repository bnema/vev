package livesocket

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
)

// real I/O: real filesystem. The library owns the behavior; this pins what the
// adapter chooses: the name, the paths, the socket mapping and the error.
func TestSocketsUnderVevNames(t *testing.T) {
	session := domain.IncarnationID{1}
	tests := []struct {
		name   string
		socket ports.LiveSocket
		file   string
	}{
		{name: "wayland", socket: ports.LiveSocketWayland, file: "wayland"},
		{name: "ssh agent", socket: ports.LiveSocketSSHAgent, file: "ssh-agent"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// A short path keeps addresses under the unix socket path limit.
			dir, err := os.MkdirTemp("/tmp", "ls")
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			sockets, err := New(dir)
			require.NoError(t, err)
			require.Equal(t, ports.ShellEnvironmentVariable, sockets.sockets.ShellEnvironmentVariable())
			sessionDir := filepath.Join(dir, "live", session.String())

			address, err := sockets.Link(session, tt.socket, "", "/run/gone")
			require.NoError(t, err)
			require.Equal(t, filepath.Join(sessionDir, tt.file), address)

			_, err = sockets.Link(domain.IncarnationID{2}, tt.socket, "", address)
			require.ErrorIs(t, err, ports.ErrDeadLiveAddress)

			require.NoError(t, sockets.Unlink(session, tt.socket))
			require.NoFileExists(t, address)

			require.NoError(t, sockets.WriteFishHook())
			command, ok := sockets.FishHook(session)
			require.True(t, ok)
			require.Equal(t, "source "+FishQuote(filepath.Join(dir, "live", "vev.fish"))+" "+FishQuote(filepath.Join(sessionDir, "env")), command)
		})
	}
}

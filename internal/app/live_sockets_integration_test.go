//go:build linux

package app

import (
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/adapters/livesocket"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/daemon"
)

// real I/O: real unix-socket daemon stack, PTY and symlinks.
func TestIntegration_RunningPaneFollowsAttachedDesktop(t *testing.T) {
	// t.TempDir and TMPDIR can push the addresses past the unix socket path limit.
	root, err := os.MkdirTemp("/tmp", "vl")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	for _, name := range []string{"wayland-0", "wayland-1"} {
		ln, err := net.Listen("unix", filepath.Join(root, name))
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })
	}
	held := filepath.Join(root, "held")
	shell := filepath.Join(root, "shell")
	require.NoError(t, os.WriteFile(shell, []byte("#!/bin/sh\nprintf %s \"$WAYLAND_DISPLAY\" >'"+held+"'\nprintf 'SHELL_READY\\n'\nexec /bin/sh\n"), 0o700))
	sz := domain.Size{Cols: 80, Rows: 24}
	dir := filepath.Join(root, "vev")
	sockets, err := livesocket.New(dir)
	require.NoError(t, err)
	startDaemonInDir(t, dir, daemon.WithLiveSockets(sockets))

	sshEnv := []string{"SHELL=" + shell, "XDG_RUNTIME_DIR=" + root, "SSH_CONNECTION=10.0.0.2 1 10.0.0.1 22"}
	tr1, p1 := attachWithEnvironment(t, dir, protocol.IntentNew, "live", sz, sshEnv)
	defer func() { _ = tr1.Close() }()
	awaitText(t, p1, sz, "SHELL_READY")
	address, err := os.ReadFile(held)
	require.NoError(t, err)
	require.True(t, filepath.IsAbs(string(address)), "pane address %q", address)
	requireResolves(t, string(address), filepath.Join(root, "wayland-0"))

	desktop := []string{"SHELL=" + shell, "XDG_RUNTIME_DIR=" + root, "WAYLAND_DISPLAY=wayland-1"}
	tr2, p2 := attachWithEnvironment(t, dir, protocol.IntentAttach, "live", sz, desktop)
	defer func() { _ = tr2.Close() }()
	awaitText(t, p2, sz, "SHELL_READY")
	requireResolves(t, string(address), filepath.Join(root, "wayland-1"))
}

func requireResolves(t *testing.T, address, socket string) {
	t.Helper()
	got, err := os.Stat(address)
	require.NoError(t, err)
	want, err := os.Stat(socket)
	require.NoError(t, err)
	require.True(t, os.SameFile(want, got), "%s does not resolve to %s", address, socket)
}

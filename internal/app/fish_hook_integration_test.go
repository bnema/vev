//go:build linux

package app

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/adapters/livesocket"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/daemon"
)

// real I/O: real unix-socket daemon stack and an interactive fish in a PTY.
func TestIntegration_FishPromptHookFollowsAttach(t *testing.T) {
	fish, err := exec.LookPath("fish")
	if err != nil {
		t.Skip("fish is not installed")
	}
	root, err := os.MkdirTemp("", "vf")
	require.NoError(t, err)
	// fish may still be writing below HOME while the daemon stops.
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	ln, err := net.Listen("unix", filepath.Join(root, "wayland-0"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	loading, running := filepath.Join(root, "loading"), filepath.Join(root, "running")
	require.NoError(t, syscall.Mkfifo(loading, 0o600))
	require.NoError(t, syscall.Mkfifo(running, 0o600))
	config := filepath.Join(root, "config", "fish")
	require.NoError(t, os.MkdirAll(config, 0o700))
	// config.fish blocks, so an attach can happen while it is loading.
	require.NoError(t, os.WriteFile(filepath.Join(config, "config.fish"), []byte(`set -g fish_greeting
function fish_prompt
    printf 'P[%s|%s]> ' $status "$pipestatus"
end
printf 'CONFIG_%s\n' LOADING
read -l line <'`+loading+`'
`), 0o600))

	dir := filepath.Join(root, "vev")
	sockets := livesocket.New(dir)
	require.NoError(t, sockets.WriteFishHook())
	startDaemonInDir(t, dir, daemon.WithLiveSockets(sockets))

	sz := domain.Size{Cols: 120, Rows: 40}
	environment := func(extra ...string) []string {
		return append([]string{
			"SHELL=" + fish, "PATH=" + os.Getenv("PATH"), "HOME=" + root, "XDG_RUNTIME_DIR=" + root,
			"XDG_CONFIG_HOME=" + filepath.Join(root, "config"), "XDG_DATA_HOME=" + filepath.Join(root, "data"),
			"XDG_CACHE_HOME=" + filepath.Join(root, "cache"), "WAYLAND_DISPLAY=wayland-0",
		}, extra...)
	}
	var clients []ports.ClientConnection
	defer func() {
		for _, client := range clients {
			_ = client.Close()
		}
	}()
	attachAs := func(intent uint8, extra ...string) (ports.ClientConnection, *typedPump) {
		tr, p := attachWithEnvironment(t, dir, intent, "fish", sz, environment(extra...))
		clients = append(clients, tr)
		return tr, p
	}
	run := func(tr ports.ClientConnection, command string) {
		require.NoError(t, tr.SendClient(protocol.Input{Data: []byte(command + "\r")}))
	}
	release := func(fifo string) { require.NoError(t, os.WriteFile(fifo, []byte("go\n"), 0o600)) }
	const show = `printf 'V[%s|%s|%s]\n' $XDG_SESSION_ID $XDG_CURRENT_DESKTOP (set -q XDG_SESSION_DESKTOP; and echo $XDG_SESSION_DESKTOP; or echo erased)`

	_, p1 := attachAs(protocol.IntentNew, "XDG_SESSION_ID=1", "XDG_CURRENT_DESKTOP=one", "XDG_SESSION_DESKTOP=old")
	awaitText(t, p1, sz, "CONFIG_LOADING")
	tr2, p2 := attachAs(protocol.IntentAttach, "XDG_SESSION_ID=2", "XDG_CURRENT_DESKTOP=two")
	awaitText(t, p2, sz, "CONFIG_LOADING")
	release(loading)
	awaitText(t, p2, sz, "P[0|0]>")
	run(tr2, show)
	awaitText(t, p2, sz, "V[2|two|erased]")

	run(tr2, `sh -c 'printf "child[%s]\n" "${VEV_SHELL_ENV-unset}"'`)
	awaitText(t, p2, sz, "child[unset]")

	// A variable changed by hand is left alone; the others still follow, and
	// the user's prompt sees the status of the command that just ran.
	run(tr2, "set -gx XDG_CURRENT_DESKTOP manual; printf 'WAIT%s\\n' ING; read -l line <'"+running+"'; false | true | false")
	awaitText(t, p2, sz, "WAITING")
	tr3, p3 := attachAs(protocol.IntentAttach, "XDG_SESSION_ID=3", "XDG_CURRENT_DESKTOP=three", "XDG_SESSION_DESKTOP=new")
	awaitText(t, p3, sz, "WAITING")
	release(running)
	awaitText(t, p3, sz, "P[1|1 0 1]>")
	run(tr3, show)
	awaitText(t, p3, sz, "V[3|manual|new]")

	run(tr3, `printf 'H[%s]\n' (count (history search --contains vev.fish))`)
	awaitText(t, p3, sz, "H[0]")
}

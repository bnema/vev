//go:build linux

package app

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	root, err := os.MkdirTemp("/tmp", "vf")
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
	// config.fish blocks, so an attach can happen while it is loading. Only one
	// shell may read the FIFO: the floating spare runs a command, not a shell.
	require.NoError(t, os.WriteFile(filepath.Join(config, "config.fish"), []byte(`status is-interactive; or exit
set -g fish_greeting
function fish_prompt
    printf 'P[%s|%s]> ' $status "$pipestatus"
end
printf 'CONFIG_%s\n' LOADING
read -l line <'`+loading+`'
`), 0o600))

	dir := filepath.Join(root, "vev")
	sockets, err := livesocket.New(dir)
	require.NoError(t, err)
	require.NoError(t, sockets.WriteFishHook())
	daemonConfig := domain.Defaults()
	daemonConfig.Floating.Command = "cat"
	startDaemonInDir(t, dir, daemon.WithLiveSockets(sockets), daemon.WithConfig(daemonConfig))

	sz := domain.Size{Cols: 120, Rows: 40}
	environment := func(extra ...string) []string {
		return append([]string{
			"SHELL=" + fish, "PATH=" + os.Getenv("PATH"), "HOME=" + root, "XDG_RUNTIME_DIR=" + root,
			"XDG_CONFIG_HOME=" + filepath.Join(root, "config"), "XDG_DATA_HOME=" + filepath.Join(root, "data"),
			"XDG_CACHE_HOME=" + filepath.Join(root, "cache"), "WAYLAND_DISPLAY=wayland-0",
			"FISH_UNIT_TESTS_RUNNING=1", // no completions written after the test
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

	// A universal variable shows through while the session has no value, and
	// must not stop the session's from coming back. A global set by hand stays.
	showAgent := func(tr ports.ClientConnection, step string) {
		run(tr, fmt.Sprintf(`printf 'A%%s[%%s]\n' %s "$SSH_AUTH_SOCK"`, step))
	}
	run(tr3, "set -U SSH_AUTH_SOCK /universal")
	showAgent(tr3, "1")
	awaitText(t, p3, sz, "A1[/universal]")
	agent := filepath.Join(root, "wayland-0")
	tr4, p4 := attachAs(protocol.IntentAttach, "SSH_AUTH_SOCK="+agent)
	awaitText(t, p4, sz, "A1[/universal]")
	run(tr4, "true")
	showAgent(tr4, "2")
	awaitText(t, p4, sz, "/ssh-agent]")
	tr5, p5 := attachAs(protocol.IntentAttach)
	awaitText(t, p5, sz, "/ssh-agent]")
	run(tr5, "true")
	showAgent(tr5, "3")
	awaitText(t, p5, sz, "A3[/universal]")
	tr6, p6 := attachAs(protocol.IntentAttach, "SSH_AUTH_SOCK="+agent)
	awaitText(t, p6, sz, "A3[/universal]")
	run(tr6, "true")
	run(tr6, `string match -q '*/ssh-agent' -- $SSH_AUTH_SOCK; and printf 'BACK%s\n' ED`)
	awaitText(t, p6, sz, "BACKED")
	run(tr6, "set -g SSH_AUTH_SOCK /by-hand")
	tr7, p7 := attachAs(protocol.IntentAttach)
	awaitText(t, p7, sz, "BACKED")
	run(tr7, "true")
	showAgent(tr7, "4")
	awaitText(t, p7, sz, "A4[/by-hand]")
	// Nor does it give way when the session gets an agent again.
	tr8, p8 := attachAs(protocol.IntentAttach, "SSH_AUTH_SOCK="+agent)
	awaitText(t, p8, sz, "A4[/by-hand]")
	run(tr8, "true")
	showAgent(tr8, "5")
	awaitText(t, p8, sz, "A5[/by-hand]")

	// Without its file the hook changes nothing.
	const kept = `printf 'G%s[%s|%s|%s]\n' STEP (string match -r '[^/]+$' -- "$WAYLAND_DISPLAY") "$XDG_CURRENT_DESKTOP" "$SSH_AUTH_SOCK"`
	run(tr8, strings.Replace(kept, "STEP", "1", 1))
	awaitText(t, p8, sz, "G1[wayland|manual|/by-hand]")
	published, err := filepath.Glob(filepath.Join(dir, "live", "*", "env"))
	require.NoError(t, err)
	require.Len(t, published, 1)
	require.NoError(t, os.Remove(published[0]))
	run(tr8, "true")
	run(tr8, strings.Replace(kept, "STEP", "2", 1))
	awaitText(t, p8, sz, "G2[wayland|manual|/by-hand]")

	run(tr8, `printf 'H[%s]\n' (count (history search --contains vev.fish))`)
	awaitText(t, p8, sz, "H[0]")
}

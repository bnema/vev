package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode"

	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/quic"

	"bnema.dev/vev/internal/adapters/brokerconfig"
	"bnema.dev/vev/internal/adapters/brokeripc"
	"bnema.dev/vev/internal/adapters/carriage"
	"bnema.dev/vev/internal/adapters/daemonmux"
	"bnema.dev/vev/internal/adapters/ipc"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
)

// Real-composition coverage for the P3.4 slice E remote mux helpers.
//
// The SSH carriage is exercised with an owned test subprocess: a fake `ssh`
// on PATH re-executes this test binary through TestMain's broker-helper
// interception, so the real helper code runs with real pipes and a real unix
// daemonmux fixture, and the exact ssh argv is captured for inspection. The
// QUIC carriage runs a real loopback authenticated QUIC server, so a successful
// round trip proves pin, token, nonce, and daemonmux handshake all compose.

const (
	fakeSSHArgsEnv    = "VEV_TEST_SSH_ARGS"
	fakeSSHReadyEnv   = "VEV_TEST_SSH_READY"
	fakeSSHPIDEnv     = "VEV_TEST_SSH_PID"
	fakeSSHBinEnv     = "VEV_TEST_SSH_BIN"
	fakeSSHModeEnv    = "VEV_TEST_SSH_MODE"
	fakeSSHRuntimeEnv = "VEV_TEST_SSH_REMOTE_RUNTIME"
	fakeSSHStateEnv   = "VEV_TEST_SSH_REMOTE_STATE"
	fakeSSHConfigEnv  = "VEV_TEST_SSH_REMOTE_CONFIG"
)

// fakeSSHExecHelper is an owned test ssh: it records its exact argv and then
// re-executes this test binary as the named hidden mux helper against an
// isolated remote production XDG layout. Its stdin/stdout remain the carriage pipes.
const fakeSSHExecHelper = `#!/bin/sh
printf '%s\n' "$@" > "$` + fakeSSHArgsEnv + `"
export XDG_RUNTIME_DIR="$` + fakeSSHRuntimeEnv + `"
export XDG_STATE_HOME="$` + fakeSSHStateEnv + `"
export XDG_CONFIG_HOME="$` + fakeSSHConfigEnv + `"
exec "$` + fakeSSHBinEnv + `" "$` + fakeSSHModeEnv + `" --production
`

// fakeSSHEmitReadiness prints one controlled readiness line and exits, so a
// test can drive the broker-side pinned QUIC dial without a real remote host.
const fakeSSHEmitReadiness = `#!/bin/sh
printf '%s\n' "$@" > "$` + fakeSSHArgsEnv + `"
printf '%s\n' "$` + fakeSSHReadyEnv + `"
exit 0
`

// fakeSSHSleep blocks without producing readiness, so a test can prove setup
// cancellation reaps the bootstrap child.
const fakeSSHSleep = `#!/bin/sh
printf '%s\n' "$@" > "$` + fakeSSHArgsEnv + `"
printf '%s\n' "$$" > "$` + fakeSSHPIDEnv + `"
sleep 30
`

// fakeSSHFloodStderr floods stderr with text carrying a terminal escape and a
// control byte and never prints readiness, so a test can prove the broker-side
// diagnostic sink is read only after the os/exec copy goroutine has been killed
// and joined.
const fakeSSHFloodStderr = `#!/bin/sh
printf '%s\n' "$@" > "$` + fakeSSHArgsEnv + `"
printf '%s\n' "$$" > "$` + fakeSSHPIDEnv + `"
i=0
while true; do
	printf 'flood-%s\033[31mred\033[0m\001\002-noise\n' "$i" >&2
	i=$((i+1))
	sleep 0.01
done
`

// fakeSSHStallNeverReady stalls without printing readiness and without exiting,
// so a test can prove the independent broker-side setup timeout interrupts a
// bootstrap that the caller never cancels. It execs the blocking sleep so the
// reaped process owns the captured stderr pipe and no grandchild lingers.
const fakeSSHStallNeverReady = `#!/bin/sh
printf '%s\n' "$@" > "$` + fakeSSHArgsEnv + `"
printf '%s\n' "$$" > "$` + fakeSSHPIDEnv + `"
exec sleep 30
`

// installFakeSSH puts an owned `ssh` executable first on PATH and returns the
// file its argv is recorded to.
func installFakeSSH(t *testing.T, script string) string {
	t.Helper()
	binDir := t.TempDir()
	require.NoError(t, os.Chmod(binDir, 0o755))
	argsFile := filepath.Join(t.TempDir(), "ssh-args")
	require.NoError(t, os.WriteFile(filepath.Join(binDir, "ssh"), []byte(script), 0o755))
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(fakeSSHArgsEnv, argsFile)
	t.Setenv(fakeSSHBinEnv, os.Args[0])
	return argsFile
}

// muxTestEnv isolates production XDG roots and records every detached mux
// helper so no test leaks a process.
type muxTestEnv struct {
	t         *testing.T
	recordDir string
}

func newMuxTestEnv(t *testing.T) *muxTestEnv {
	t.Helper()
	emptyProductionBrokerLayout(t, "")
	recordDir := filepath.Join(shortTempDir(t, "vevm"), "r")
	require.NoError(t, os.MkdirAll(recordDir, 0o700))
	t.Setenv(brokerHelperEnv, "1")
	// A developer's own SSH session must not steer the helpers' dial address.
	t.Setenv("SSH_CONNECTION", "")
	t.Setenv(brokerHelperRecordDirEnv, recordDir)
	env := &muxTestEnv{t: t, recordDir: recordDir}
	t.Cleanup(env.cleanup)
	return env
}

// remoteMuxFixture runs the SSH-side mux helper with a distinct production
// XDG environment and a fixture listening at that environment's daemon path.
func remoteMuxFixture(t *testing.T, policy ports.BrokerPolicy) *brokerMuxFixture {
	t.Helper()
	localRuntime, localState, localConfig := os.Getenv("XDG_RUNTIME_DIR"), os.Getenv("XDG_STATE_HOME"), os.Getenv("XDG_CONFIG_HOME")
	remoteRuntime, remoteState, remoteConfig := shortTempDir(t, "vb"), shortTempDir(t, "vb"), shortTempDir(t, "vb")
	t.Setenv("XDG_RUNTIME_DIR", remoteRuntime)
	t.Setenv("XDG_STATE_HOME", remoteState)
	t.Setenv("XDG_CONFIG_HOME", remoteConfig)
	path := daemonmux.SocketPath(ipc.SocketDir())
	fixture := newBrokerMuxFixtureAt(t, policy, path)
	t.Setenv("XDG_RUNTIME_DIR", localRuntime)
	t.Setenv("XDG_STATE_HOME", localState)
	t.Setenv("XDG_CONFIG_HOME", localConfig)
	t.Setenv(fakeSSHRuntimeEnv, remoteRuntime)
	t.Setenv(fakeSSHStateEnv, remoteState)
	t.Setenv(fakeSSHConfigEnv, remoteConfig)
	return fixture
}

// cleanup kills every recorded mux helper process.
func (e *muxTestEnv) cleanup() {
	for _, role := range []string{ports.BrokerMuxStdioCommand, ports.BrokerMuxQUICBootstrapCommand, brokerMuxQUICProxyCommand} {
		raw, err := os.ReadFile(filepath.Join(e.recordDir, role+".pids"))
		if err != nil {
			continue
		}
		for _, field := range strings.Fields(string(raw)) {
			pid, convErr := strconv.Atoi(field)
			if convErr != nil {
				continue
			}
			if err := syscall.Kill(pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
				continue
			}
			_ = waitForProcessExit(pid, 5*time.Second)
		}
	}
}

// writeMuxRoot provisions one pinned host route in this test's production
// broker.json and returns the production layout for its reader.
func writeMuxRoot(t *testing.T, route any) brokerconfig.Layout {
	t.Helper()
	layout := emptyProductionBrokerLayout(t, "")
	writeProductionBrokerDocument(t, sandboxRegistrationDocument(route))
	return layout
}

// loadTestRoute loads one production broker configuration and returns the route its
// resolver publishes, so a test can inspect a parsed route without the
// unexported brokerconfig fields.
func loadTestRoute(t *testing.T, route any) brokerconfig.Route {
	t.Helper()
	_, parsed := loadTestRouteAndConfig(t, route)
	return parsed
}

// loadTestRouteAndConfig loads one production broker configuration and returns both the
// immutable configuration and the route its resolver publishes, so a test can
// dial the route the way the broker does: with the whole resolved target.
func loadTestRouteAndConfig(t *testing.T, route any) (*brokerconfig.Config, brokerconfig.Route) {
	t.Helper()
	layout := writeMuxRoot(t, route)
	config, err := brokerconfig.LoadProduction(layout, productionBrokerConfigPath(), "", localDaemonPolicy(), daemonmux.SocketPath(ipc.SocketDir()))
	require.NoError(t, err)
	resolved, err := config.Resolver().ResolveDialTarget(context.Background(), ports.BrokerOpenStreamRequest{
		Purpose:      ports.BrokerStreamControl,
		Stream:       1,
		Endpoint:     brokerTestEndpoint,
		Registration: brokerTestRegistration(),
		Policy:       brokerTestPolicy(),
		StartMode:    ports.BrokerDaemonStartIfNeeded,
	})
	require.NoError(t, err)
	parsed, ok := config.RouteByAddress(resolved.Address)
	require.True(t, ok)
	return config, parsed
}

// testMuxDialTarget resolves the exact dial target the broker publishes for one
// provisioned route under one start authorization, so a test dials the route
// with the same whole target the pool does.
func testMuxDialTarget(t *testing.T, config *brokerconfig.Config, route brokerconfig.Route, mode ports.BrokerDaemonStartMode) ports.BrokerDialTarget {
	t.Helper()
	resolved, err := config.Resolver().ResolveDialTarget(context.Background(), ports.BrokerOpenStreamRequest{
		Purpose:      ports.BrokerStreamControl,
		Stream:       1,
		Endpoint:     brokerTestEndpoint,
		Registration: brokerTestRegistration(),
		Policy:       brokerTestPolicy(),
		StartMode:    mode,
	})
	require.NoError(t, err)
	require.Equal(t, route.Address(), resolved.Address, "the test dials the provisioned route")
	return resolved
}

// loadTestRouteTarget loads one production broker configuration and returns both the
// parsed route and the exact resolved dial target the broker would publish for
// it, so a test can call dialBrokerRoute exactly as the pool does.
func loadTestRouteTarget(t *testing.T, route any) (brokerconfig.Route, ports.BrokerDialTarget) {
	t.Helper()
	config, parsed := loadTestRouteAndConfig(t, route)
	return parsed, testMuxDialTarget(t, config, parsed, ports.BrokerDaemonStartIfNeeded)
}

// TestParseBrokerMuxArgs pins the strict hidden-helper argument contract.
func TestParseBrokerMuxArgs(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
		want    brokerMuxOptions
	}{
		{name: "valid", args: []string{"--production"}, want: brokerMuxOptions{startMode: ports.BrokerDaemonExistingOnly}},
		{name: "explicit existing-only", args: []string{"--production", brokerDaemonStartArg, "existing-only"}, want: brokerMuxOptions{startMode: ports.BrokerDaemonExistingOnly}},
		{name: "explicit if-needed", args: []string{"--production", brokerDaemonStartArg, "if-needed"}, want: brokerMuxOptions{startMode: ports.BrokerDaemonStartIfNeeded}},
		{name: "unknown flag", args: []string{"--production", "--idle-grace", "1m"}, wantErr: "unknown flag"},
		{name: "positional", args: []string{"--production", "extra"}, wantErr: "positional"},
		{name: "missing daemon-start value", args: []string{"--production", brokerDaemonStartArg}, wantErr: "requires a value"},
		{name: "duplicate daemon-start", args: []string{"--production", brokerDaemonStartArg, "if-needed", brokerDaemonStartArg, "existing-only"}, wantErr: "duplicate"},
		{name: "unknown daemon-start", args: []string{"--production", brokerDaemonStartArg, "always"}, wantErr: "unknown daemon start mode"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			command, err := parseBrokerMuxArgs(ports.BrokerMuxStdioCommand, kindBrokerMuxStdio, tt.args)
			if tt.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, command.brokerMux)
		})
	}
}

// TestBrokerMuxHelpersHiddenFromPublicHelp proves the three helpers parse but
// stay out of public help and never alter ordinary commands.
func TestBrokerMuxHelpersHiddenFromPublicHelp(t *testing.T) {
	for _, tt := range []struct {
		name string
		kind cmdKind
	}{
		{ports.BrokerMuxStdioCommand, kindBrokerMuxStdio},
		{ports.BrokerMuxQUICBootstrapCommand, kindBrokerMuxQUICBootstrap},
		{brokerMuxQUICProxyCommand, kindBrokerMuxQUICProxy},
	} {
		require.NotContains(t, usageText, tt.name)
		command, err := parseArgs([]string{tt.name, "--production"})
		require.NoError(t, err)
		require.Equal(t, tt.kind, command.kind)
	}
	// Ordinary commands are untouched by the new hidden entries.
	attach, err := parseArgs(nil)
	require.NoError(t, err)
	require.Equal(t, kindAttach, attach.kind)
	list, err := parseArgs([]string{"ls"})
	require.NoError(t, err)
	require.Equal(t, kindList, list.kind)
}

// TestSSHMuxCommandSpecPreservesTrustAndNoPTY proves the ssh argv keeps `-T`,
// the option terminator, and the quoted remote argv, splices only the explicit
// trust inputs, and never disables host-key verification.
func TestSSHMuxCommandSpecPreservesTrustAndNoPTY(t *testing.T) {
	emptyProductionBrokerLayout(t, "")
	route := loadTestRoute(t, map[string]any{
		"kind":   "ssh-stdio",
		"target": "user@host:2222",
		"argv":   []any{"vev", ports.BrokerMuxStdioCommand, "--production"},
		"trust":  map[string]any{"knownHostsFile": "/etc/ssh/known_hosts", "connectTimeout": "30s"},
	})
	spec, err := sshMuxCommandSpec(route, ports.BrokerDaemonStartIfNeeded)
	require.NoError(t, err)
	require.Equal(t, "ssh", spec.Path)
	require.Equal(t, "-T", spec.Args[0])
	require.Contains(t, spec.Args, "--")
	require.Contains(t, spec.Args, "UserKnownHostsFile=/etc/ssh/known_hosts")
	require.Contains(t, spec.Args, "ConnectTimeout=30")
	require.Equal(t, []string{
		"-T", "-o", "ConnectTimeout=30", "-o", "UserKnownHostsFile=/etc/ssh/known_hosts", "--", "user@host:2222",
		"'vev' '_broker-mux-stdio' '--production' '--daemon-start' 'if-needed'",
	}, spec.Args)
	joined := strings.Join(spec.Args, " ")
	require.Contains(t, joined, "-- user@host:2222 ")
	require.Contains(t, joined, ports.BrokerMuxStdioCommand)
	require.Contains(t, joined, "'"+brokerDaemonStartArg+"' 'if-needed'")
	require.NotContains(t, joined, "StrictHostKeyChecking")
	require.NotContains(t, joined, "BatchMode")
	require.NotContains(t, joined, "ProxyCommand")
	// The option terminator protects the target, and the -T option comes first.
	require.Less(t, indexOf(spec.Args, "-T"), indexOf(spec.Args, "--"))
	for _, arg := range spec.Args {
		require.NotEqual(t, "no", strings.ToLower(arg))
	}

	// A route without trust inputs reuses the mux command construction
	// unchanged (`-T -- target remote`).
	plain := loadTestRoute(t, map[string]any{
		"kind":   "ssh-quic",
		"target": "host",
		"argv":   []any{"vev", ports.BrokerMuxQUICBootstrapCommand, "--production"},
	})
	plainSpec, err := sshMuxCommandSpec(plain, ports.BrokerDaemonExistingOnly)
	require.NoError(t, err)
	require.Equal(t, []string{"-T", "--"}, append([]string(nil), plainSpec.Args[:2]...))
	require.NotContains(t, plainSpec.Args, "-o")
	require.Contains(t, strings.Join(plainSpec.Args, " "), "'"+brokerDaemonStartArg+"' 'existing-only'")
}

// TestSSHMuxCommandSpecRefusesUnknownStartMode proves a route never carries an
// unreadable start authorization: an unknown mode is refused instead of
// defaulting the helper to a permissive one.
func TestSSHMuxCommandSpecRefusesUnknownStartMode(t *testing.T) {
	emptyProductionBrokerLayout(t, "")
	route := loadTestRoute(t, map[string]any{
		"kind":   "ssh-stdio",
		"target": "host",
		"argv":   []any{"vev", ports.BrokerMuxStdioCommand, "--production"},
	})
	_, err := sshMuxCommandSpec(route, ports.BrokerDaemonStartMode(0))
	require.Error(t, err)
}

// TestSSHMuxCommandSpecTargetQuotesSpacesInsideArgv proves a remote argv word
// with a space stays one quoted word and never becomes a second option.
func TestSSHMuxCommandSpecTargetQuotesSpacesInsideArgv(t *testing.T) {
	emptyProductionBrokerLayout(t, "")
	route := loadTestRoute(t, map[string]any{
		"kind":   "ssh-stdio",
		"target": "host",
		"argv":   []any{"vev", "_broker-mux-stdio", "--production", "with space"},
	})
	spec, err := sshMuxCommandSpec(route, ports.BrokerDaemonExistingOnly)
	require.NoError(t, err)
	// The whole remote command stays one quoted argv word, so the space-bearing
	// path is still one word and never becomes a second option.
	require.Contains(t, spec.Args[len(spec.Args)-1], `'with space'`)
	require.Contains(t, spec.Args[len(spec.Args)-1], "'"+brokerDaemonStartArg+"' 'existing-only'")
}

func TestBrokerMuxHelperReturnsTypedNoDaemonExit(t *testing.T) {
	emptyProductionBrokerLayout(t, "")
	emptyProductionBrokerLayout(t, "")
	parsed, err := parseBrokerMuxArgs(ports.BrokerMuxStdioCommand, kindBrokerMuxStdio, []string{"--production"})
	require.NoError(t, err)
	err = runBrokerMuxStdioCommand(context.Background(), parsed.brokerMux)
	var coded *exitCoded
	require.ErrorAs(t, err, &coded)
	require.Equal(t, carriage.ExitNoDaemon, coded.code)
}

// TestBrokerServeSSHStdioRouteRoundTrip drives the full broker path over an SSH
// stdio route: the broker dials the fake ssh child, the hidden helper bridges
// its stdio to a real unix daemonmux fixture, and a typed Ping returns a Pong.
func TestBrokerServeSSHStdioRouteRoundTrip(t *testing.T) {
	newMuxTestEnv(t)
	policy := brokerTestPolicy()
	fixture := remoteMuxFixture(t, policy)
	argsFile := installFakeSSH(t, fakeSSHExecHelper)
	t.Setenv(fakeSSHModeEnv, ports.BrokerMuxStdioCommand)
	writeMuxRoot(t, map[string]any{
		"kind":   "ssh-stdio",
		"target": "user@muxhost:2222",
		"argv":   []any{"vev", ports.BrokerMuxStdioCommand, "--production"},
	})

	socketPath, stop := startMuxBrokerServe(t)
	defer stop()
	requireBrokerPing(t, socketPath)
	require.Positive(t, fixture.streams.Load())

	// The exact ssh argv was built by ssh.RemoteCommand with OpenSSH trust policy.
	argv := readFileString(t, argsFile)
	require.Contains(t, argv, "-T\n")
	require.Contains(t, argv, "--\nuser@muxhost:2222\n")
	require.Contains(t, argv, ports.BrokerMuxStdioCommand)
	require.NotContains(t, argv, "UserKnownHostsFile=")
	require.NotContains(t, argv, "StrictHostKeyChecking")
	require.NotContains(t, argv, "BatchMode")

	stop()
}

// TestBrokerServeSSHQUICRouteRoundTrip drives the full broker path over an
// SSH-authenticated QUIC route with a real loopback QUIC server and a real
// one-time credential.
func TestBrokerServeSSHQUICRouteRoundTrip(t *testing.T) {
	newMuxTestEnv(t)
	policy := brokerTestPolicy()
	fixture := remoteMuxFixture(t, policy)
	installFakeSSH(t, fakeSSHExecHelper)
	t.Setenv(fakeSSHModeEnv, ports.BrokerMuxQUICBootstrapCommand)
	writeMuxRoot(t, map[string]any{
		"kind":   "ssh-quic",
		"target": "127.0.0.1",
		"argv":   []any{"vev", ports.BrokerMuxQUICBootstrapCommand, "--production"},
	})

	socketPath, stop := startMuxBrokerServe(t)
	defer stop()
	requireBrokerPing(t, socketPath)
	require.Positive(t, fixture.streams.Load())

	stop()
}

// TestBrokerMuxQUICWithoutDaemonFailsPromptly proves the remote proxy stays
// alive until the end of its connection is delivered. Otherwise one lost packet
// would leave the broker waiting for a daemon that does not exist until the QUIC
// idle timeout of 60 s. The proxy is a real process, reached through a relay that
// loses the first packets it sends after the handshake.
// real I/O: real subprocesses and QUIC UDP sockets.
func TestBrokerMuxQUICWithoutDaemonFailsPromptly(t *testing.T) {
	env := newMuxTestEnv(t)
	config, route := loadTestRouteAndConfig(t, map[string]any{
		"kind":   "ssh-quic",
		"target": "127.0.0.1",
		"argv":   []any{"vev", ports.BrokerMuxQUICBootstrapCommand, "--production"},
	})
	target := testMuxDialTarget(t, config, route, ports.BrokerDaemonExistingOnly)
	// The deadline only ends a failing test: it is later than the bound below.
	ctx, cancel := context.WithTimeout(context.Background(), 14*time.Second)
	defer cancel()

	line, err := exec.CommandContext(ctx, os.Args[0], ports.BrokerMuxQUICBootstrapCommand, "--production", brokerDaemonStartArg, "existing-only").Output()
	require.NoError(t, err)
	readiness, err := quic.ParseReadiness(line)
	require.NoError(t, err)
	proxy := readPID(t, filepath.Join(env.recordDir, brokerMuxQUICProxyCommand+".pids"))
	require.NotEqual(t, os.Getpid(), proxy)
	port, lost := startLossyQUICRelay(t, readiness.Port, 500*time.Millisecond)
	readiness.Port = port
	argsFile := installFakeSSH(t, fakeSSHEmitReadiness)
	t.Setenv(fakeSSHReadyEnv, string(mustJSON(t, readiness)))

	connector, err := daemonmux.NewEndpointConnector(func(ctx context.Context, target ports.BrokerDialTarget) (daemonmux.RawFramedTransport, error) {
		return dialBrokerRoute(ctx, route, target, nil)
	}, daemonmux.DefaultMuxCeilings())
	require.NoError(t, err)
	start := time.Now()
	physical, err := connector.Connect(ctx, target)
	elapsed := time.Since(start)
	require.Nil(t, physical)
	require.Error(t, err)
	require.Less(t, elapsed, 10*time.Second, "a missing daemon must end the dial before the QUIC idle timeout")
	require.Positive(t, lost.Load(), "the relay must have lost packets")
	var brokerErr ports.BrokerError
	require.ErrorAs(t, err, &brokerErr)
	require.Equal(t, ports.BrokerErrorUnavailable, brokerErr.Code)
	require.Contains(t, readFileString(t, argsFile), "'"+brokerDaemonStartArg+"' 'existing-only'")
	require.NoError(t, waitForProcessExit(proxy, 5*time.Second))
}

// startLossyQUICRelay forwards UDP packets between one client and the loopback
// server port. It loses every packet the server sends after the handshake,
// during a window that starts with the first one, and counts them.
func startLossyQUICRelay(t *testing.T, serverPort int, window time.Duration) (int, *atomic.Int64) {
	t.Helper()
	loopback := net.IPv4(127, 0, 0, 1)
	front, err := net.ListenUDP("udp4", &net.UDPAddr{IP: loopback})
	require.NoError(t, err)
	back, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: loopback, Port: serverPort})
	require.NoError(t, err)
	var client atomic.Pointer[net.UDPAddr]
	lost := new(atomic.Int64)
	var relays sync.WaitGroup
	t.Cleanup(func() {
		_ = front.Close()
		_ = back.Close()
		relays.Wait()
	})
	relays.Go(func() {
		buf := make([]byte, 64<<10)
		for {
			n, from, err := front.ReadFromUDP(buf)
			if err != nil {
				return
			}
			client.Store(from)
			_, _ = back.Write(buf[:n]) // fails once the proxy is gone
		}
	})
	relays.Go(func() {
		buf := make([]byte, 64<<10)
		var end time.Time
		for {
			n, err := back.Read(buf)
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if err != nil || n == 0 {
				continue // the proxy is gone
			}
			// Handshake packets have a long header: the first bit is set.
			if buf[0]&0x80 == 0 {
				if end.IsZero() {
					end = time.Now().Add(window)
				}
				if time.Now().Before(end) {
					lost.Add(1)
					continue
				}
			}
			_, _ = front.WriteToUDP(buf[:n], client.Load())
		}
	})
	return front.LocalAddr().(*net.UDPAddr).Port, lost
}

// TestBrokerMuxQUICBootstrapExitIsNotNoDaemon proves the reserved exit code only
// means "no daemon" on an SSH stdio route: a QUIC bootstrap never reports it.
// real I/O: real subprocesses and a QUIC UDP socket.
func TestBrokerMuxQUICBootstrapExitIsNotNoDaemon(t *testing.T) {
	server, readiness, err := quic.NewServer(carriage.QUICConfig())
	require.NoError(t, err)
	defer func() { _ = server.Close() }()
	emptyProductionBrokerLayout(t, "")
	installFakeSSH(t, strings.Replace(fakeSSHEmitReadiness, "exit 0", "exit "+strconv.Itoa(carriage.ExitNoDaemon), 1))
	t.Setenv(fakeSSHReadyEnv, string(mustJSON(t, readiness)))
	route, target := loadTestRouteTarget(t, map[string]any{
		"kind":   "ssh-quic",
		"target": "127.0.0.1",
		"argv":   []any{"vev", ports.BrokerMuxQUICBootstrapCommand, "--production"},
	})
	connector, err := daemonmux.NewEndpointConnector(func(ctx context.Context, target ports.BrokerDialTarget) (daemonmux.RawFramedTransport, error) {
		return dialBrokerRoute(ctx, route, target, nil)
	}, daemonmux.DefaultMuxCeilings())
	require.NoError(t, err)

	_, err = connector.Connect(context.Background(), target)
	requireBrokerErrorHasNoReadiness(t, err, readiness)
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Equal(t, carriage.ExitNoDaemon, exit.ExitCode())
	var brokerErr ports.BrokerError
	require.ErrorAs(t, err, &brokerErr)
	require.Equal(t, ports.BrokerErrorUnavailable, brokerErr.Code)
}

// TestBrokerMuxRemoteDialFailureIsLogged proves a failed remote dial, such as a
// wrong certificate pin, fails closed and is logged once with its stage, and
// that the one-time credential reaches neither the error nor the log.
// real I/O: real subprocesses and QUIC UDP sockets.
func TestBrokerMuxRemoteDialFailureIsLogged(t *testing.T) {
	server, readiness, err := quic.NewServer(carriage.QUICConfig())
	require.NoError(t, err)
	defer func() { _ = server.Close() }()
	// Flip the pin: the TLS handshake must fail before any token is accepted.
	tampered := readiness
	tampered.Fingerprint = strings.Repeat("00", 32)
	badPin := string(mustJSON(t, tampered))

	live := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), 3*time.Second)
	}
	tests := []struct {
		name      string
		line      string
		context   func() (context.Context, context.CancelFunc)
		stage     string // empty: nothing is logged
		addresses []string
	}{
		{name: "bootstrap", line: "not readiness", context: live, stage: "bootstrap"},
		{
			name: "bad pin", line: badPin, context: live, stage: "quic_dial",
			addresses: []string{net.JoinHostPort("127.0.0.1", strconv.Itoa(readiness.Port))},
		},
		{
			name: "expired deadline", line: badPin, stage: "bootstrap",
			context: func() (context.Context, context.CancelFunc) {
				return context.WithDeadline(context.Background(), time.Unix(0, 0))
			},
		},
		{
			name: "cancelled by a deadline cause", line: badPin, stage: "bootstrap",
			context: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancelCause(context.Background())
				cancel(fmt.Errorf("probe timed out: %w", context.DeadlineExceeded))
				return ctx, func() {}
			},
		},
		{
			name: "cancelled caller", line: badPin,
			context: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			emptyProductionBrokerLayout(t, "")
			installFakeSSH(t, fakeSSHEmitReadiness)
			t.Setenv(fakeSSHReadyEnv, test.line)
			route, target := loadTestRouteTarget(t, map[string]any{
				"kind":   "ssh-quic",
				"target": "127.0.0.1",
				"argv":   []any{"vev", ports.BrokerMuxQUICBootstrapCommand, "--production"},
			})
			var logs bytes.Buffer
			ctx, cancel := test.context()
			defer cancel()

			_, err := dialBrokerRoute(ctx, route, target, slog.New(slog.NewJSONHandler(&logs, nil)))
			require.Error(t, err)
			requireBrokerErrorHasNoReadiness(t, err, readiness)
			require.Equal(t, 1, bytes.Count(logs.Bytes(), []byte(`"msg":"broker_remote_dial"`)))

			var failures []map[string]any
			for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
				var record map[string]any
				require.NoError(t, json.Unmarshal(line, &record))
				if record["msg"] == "broker_remote_dial_failed" {
					failures = append(failures, record)
				}
			}
			if test.stage == "" {
				require.Empty(t, failures)
				return
			}
			require.Len(t, failures, 1)
			record := failures[0]
			require.Equal(t, "WARN", record["level"])
			require.Equal(t, string(target.Fence.Registration.Endpoint), record["endpoint"])
			require.Equal(t, "ssh-quic", record["route"])
			require.Equal(t, test.stage, record["stage"])
			require.Equal(t, err.Error(), record["error"])
			var addresses []string
			if listed, ok := record["addresses"].([]any); ok {
				for _, address := range listed {
					addresses = append(addresses, fmt.Sprint(address))
				}
			}
			require.Equal(t, test.addresses, addresses)
			require.NotContains(t, logs.String(), readiness.Token)
			require.NotContains(t, logs.String(), readiness.Nonce)
		})
	}
}

// TestBrokerMuxQUICBootstrapReportsSSHAddress runs the real bootstrap helper
// and reads the readiness line it prints.
// real I/O: real subprocesses and QUIC UDP sockets.
func TestBrokerMuxQUICBootstrapReportsSSHAddress(t *testing.T) {
	newMuxTestEnv(t)
	t.Setenv("SSH_CONNECTION", "203.0.113.5 51000 203.0.113.7 22")
	ctx, cancel := context.WithTimeout(context.Background(), brokerTestWait)
	defer cancel()

	line, err := exec.CommandContext(ctx, os.Args[0], ports.BrokerMuxQUICBootstrapCommand, "--production").Output()
	require.NoError(t, err)
	readiness, err := quic.ParseReadiness(line)
	require.NoError(t, err)
	require.Equal(t, "203.0.113.7", readiness.SSHAddress)
}

// TestBrokerMuxQUICRejectsExpiredReadiness proves client-side parsing refuses
// an implausibly old credential before dialing and never echoes its secret.
func TestBrokerMuxQUICRejectsExpiredReadiness(t *testing.T) {
	emptyProductionBrokerLayout(t, "")
	installFakeSSH(t, fakeSSHEmitReadiness)

	token := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("A", 32)))
	nonce := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("B", 16)))
	readiness := quic.Readiness{
		Version:     1,
		Port:        2222,
		Token:       token,
		Nonce:       nonce,
		Fingerprint: strings.Repeat("00", 32),
		ExpiresAt:   time.Now().Add(-time.Hour).Unix(),
	}
	t.Setenv(fakeSSHReadyEnv, string(mustJSON(t, readiness)))

	route, target := loadTestRouteTarget(t, map[string]any{
		"kind":   "ssh-quic",
		"target": "127.0.0.1",
		"argv":   []any{"vev", ports.BrokerMuxQUICBootstrapCommand, "--production"},
	})
	_, err := dialBrokerRoute(context.Background(), route, target, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.Error(t, err)
	require.NotContains(t, err.Error(), token)
	require.NotContains(t, err.Error(), nonce)
}

// TestBrokerMuxDialCancellationReapsBootstrap proves one setup context bounds
// the bootstrap wait, a cancellation returns promptly, and the bootstrap child
// is killed and reaped rather than leaked.
func TestBrokerMuxDialCancellationReapsBootstrap(t *testing.T) {
	emptyProductionBrokerLayout(t, "")
	installFakeSSH(t, fakeSSHSleep)
	pidFile := filepath.Join(t.TempDir(), "ssh.pid")
	t.Setenv(fakeSSHPIDEnv, pidFile)

	route, target := loadTestRouteTarget(t, map[string]any{
		"kind":   "ssh-quic",
		"target": "127.0.0.1",
		"argv":   []any{"vev", ports.BrokerMuxQUICBootstrapCommand, "--production"},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := dialBrokerRoute(ctx, route, target, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.Error(t, err)
	require.Less(t, time.Since(start), 3*time.Second, "cancellation must return promptly")

	pid := readPID(t, pidFile)
	require.NoError(t, waitForProcessExit(pid, 3*time.Second), "the bootstrap child must be reaped")
}

// TestBrokerMuxDialFloodedStderrIsReapedAndSanitized is the regression for the
// captured stderr race: a bootstrap that floods stderr and never prints
// readiness must be killed and reaped before the captured sink is read, and the
// diagnostic that reaches the log must stay bounded and control-byte-free. Run
// under -race with -count>1, this fails if the os/exec copy goroutine is ever
// observed while it is still writing the sink.
func TestBrokerMuxDialFloodedStderrIsReapedAndSanitized(t *testing.T) {
	emptyProductionBrokerLayout(t, "")
	installFakeSSH(t, fakeSSHFloodStderr)
	pidFile := filepath.Join(t.TempDir(), "ssh.pid")
	t.Setenv(fakeSSHPIDEnv, pidFile)

	route, target := loadTestRouteTarget(t, map[string]any{
		"kind":   "ssh-quic",
		"target": "127.0.0.1",
		"argv":   []any{"vev", ports.BrokerMuxQUICBootstrapCommand, "--production"},
	})

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	_, err := dialBrokerRoute(ctx, route, target, logger)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "flood", "bootstrap stderr must never reach the error")

	// Reaping is observable: the flooding bootstrap is gone, not leaked.
	pid := readPID(t, pidFile)
	require.NoError(t, waitForProcessExit(pid, 3*time.Second), "the flooding bootstrap must be reaped")

	record := decodeBootstrapDiagnostic(t, logs.Bytes())
	// Each remote physical bootstrap logs exactly one broker_remote_dial; the
	// warm-reuse harness asserts its absence.
	require.Equal(t, 1, bytes.Count(logs.Bytes(), []byte(`"msg":"broker_remote_dial"`)))
	require.NotEmpty(t, record.Diagnostic)
	require.LessOrEqual(t, len(record.Diagnostic), 512, "the captured diagnostic must stay bounded")
	for _, r := range record.Diagnostic {
		require.False(t, unicode.IsControl(r) && r != '\t' && r != '\n', "control byte %q leaked into the diagnostic", r)
	}
}

// TestBrokerMuxDialStalledBootstrapUsesSetupTimeout proves the independent
// broker-side setup timeout bounds the readiness wait: with no caller deadline a
// helper that stalls without printing readiness is still interrupted within the
// bound, and its child is killed and reaped. It is deterministic because the
// effective bound is narrowed to a test value instead of the production one.
func TestBrokerMuxDialStalledBootstrapUsesSetupTimeout(t *testing.T) {
	emptyProductionBrokerLayout(t, "")
	installFakeSSH(t, fakeSSHStallNeverReady)
	pidFile := filepath.Join(t.TempDir(), "ssh.pid")
	t.Setenv(fakeSSHPIDEnv, pidFile)

	restore := brokerMuxBootstrapReadyTimeout
	brokerMuxBootstrapReadyTimeout = 250 * time.Millisecond
	t.Cleanup(func() { brokerMuxBootstrapReadyTimeout = restore })

	route, target := loadTestRouteTarget(t, map[string]any{
		"kind":   "ssh-quic",
		"target": "127.0.0.1",
		"argv":   []any{"vev", ports.BrokerMuxQUICBootstrapCommand, "--production"},
	})
	start := time.Now()
	_, err := dialBrokerRoute(context.Background(), route, target, slog.New(slog.NewTextHandler(io.Discard, nil)))
	elapsed := time.Since(start)
	require.Error(t, err)
	require.Contains(t, err.Error(), "read bootstrap readiness")
	require.GreaterOrEqual(t, elapsed, 200*time.Millisecond, "the independent bound must not return early")
	require.Less(t, elapsed, 5*time.Second, "the independent bound must interrupt a stalled bootstrap")

	pid := readPID(t, pidFile)
	require.NoError(t, waitForProcessExit(pid, 3*time.Second), "the stalled bootstrap must be reaped")
}

// TestBrokerServeUnixRouteRoundTrip proves the transport selector also handles
// the explicit unix route variant, not just the legacy path string.
// real I/O: real unix-socket broker/daemon stack.
func TestBrokerServeUnixRouteRoundTrip(t *testing.T) {
	newMuxTestEnv(t)
	fixture := newBrokerMuxFixture(t, brokerTestPolicy())
	writeMuxRoot(t, map[string]any{"kind": "unix", "path": fixture.route})

	socketPath, stop := startMuxBrokerServe(t)
	defer stop()
	requireBrokerPing(t, socketPath)
	require.Positive(t, fixture.streams.Load())

	stop()
}

// startMuxBrokerServe starts one production broker and returns its
// socket path plus an idempotent stop.
func startMuxBrokerServe(t *testing.T) (string, func()) {
	t.Helper()
	deps, ready := testBrokerServeDeps(idleSandboxClock(t))
	ctx, cancel := context.WithCancel(context.Background())
	done := runSandbox(ctx, brokerServeOptions{}, deps)
	socketPath := awaitSandboxReady(t, ready, done)
	var once bool
	stop := func() {
		if once {
			return
		}
		once = true
		awaitSandboxCancel(t, cancel, done)
		requireSocketRemoved(t, socketPath)
	}
	return socketPath, stop
}

// requireBrokerPing opens one control stream and requires one Pong.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func requireBrokerPing(t *testing.T, socketPath string) {
	t.Helper()
	clientCtx, clientCancel := context.WithTimeout(context.Background(), brokerTestWait)
	defer clientCancel()
	service, err := brokeripc.Dial(clientCtx, socketPath, brokeripc.Config{})
	require.NoError(t, err)
	defer func() { _ = service.Close() }()

	streamID, err := service.NextStreamID()
	require.NoError(t, err)
	stream, err := service.OpenStream(clientCtx, ports.BrokerOpenStreamRequest{
		Purpose:      ports.BrokerStreamControl,
		Stream:       streamID,
		Endpoint:     brokerTestEndpoint,
		Registration: brokerTestRegistration(),
		Policy:       brokerTestPolicy(),
		StartMode:    ports.BrokerDaemonStartIfNeeded,
	})
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()

	type pingResult struct {
		message protocol.ServerMessage
		err     error
	}
	result := make(chan pingResult, 1)
	go func() {
		if sendErr := stream.SendClient(protocol.Ping{}); sendErr != nil {
			result <- pingResult{err: sendErr}
			return
		}
		message, recvErr := stream.ReceiveServer()
		result <- pingResult{message: message, err: recvErr}
	}()
	select {
	case outcome := <-result:
		require.NoError(t, outcome.err)
		require.Equal(t, protocol.Pong{}, outcome.message)
	case <-time.After(brokerTestWait):
		t.Fatal("typed broker -> mux round trip timed out")
	}
}

// requireBrokerErrorHasNoReadiness asserts no readiness secret or stderr leaks
// into a returned error.
func requireBrokerErrorHasNoReadiness(t *testing.T, err error, readiness quic.Readiness) {
	t.Helper()
	message := err.Error()
	require.NotContains(t, message, readiness.Token)
	require.NotContains(t, message, readiness.Nonce)
	require.NotContains(t, message, readiness.Fingerprint)
	require.NotContains(t, message, "token")
	require.NotContains(t, message, "nonce")
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	require.NoError(t, err)
	return raw
}

func readFileString(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(raw)
}

func readPID(t *testing.T, path string) int {
	t.Helper()
	var raw []byte
	var readErr error
	// A pid file appearing on disk publishes no event, so this polls.
	if !pollUntil(3*time.Second, func() bool {
		raw, readErr = os.ReadFile(path)
		return readErr == nil
	}) {
		t.Fatalf("read pid file %s: %v", path, readErr)
	}
	pid, convErr := strconv.Atoi(strings.TrimSpace(string(raw)))
	require.NoError(t, convErr)
	return pid
}

func indexOf(values []string, want string) int {
	for i, value := range values {
		if value == want {
			return i
		}
	}
	return -1
}

// bootstrapDiagnostic is one decoded broker_mux_bootstrap_stderr log record.
type bootstrapDiagnostic struct {
	Message    string `json:"msg"`
	Diagnostic string `json:"diagnostic"`
}

// decodeBootstrapDiagnostic decodes the single sanitized diagnostic the broker
// logs for a failed bootstrap. Other records (the broker_remote_dial line) are
// skipped; exactly one diagnostic must be present.
func decodeBootstrapDiagnostic(t *testing.T, raw []byte) bootstrapDiagnostic {
	t.Helper()
	var found []bootstrapDiagnostic
	for _, line := range bytes.Split(bytes.TrimSpace(raw), []byte("\n")) {
		var record bootstrapDiagnostic
		require.NoError(t, json.Unmarshal(line, &record))
		if record.Message == "broker_mux_bootstrap_stderr" {
			found = append(found, record)
		}
	}
	require.Len(t, found, 1)
	return found[0]
}

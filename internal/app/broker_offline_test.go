package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	muxdaemon "bnema.dev/libnefer/mux/daemon"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/adapters/brokerconfig"
	"bnema.dev/vev/internal/adapters/brokeripc"
	"bnema.dev/vev/internal/adapters/daemonmux"
	"bnema.dev/vev/internal/adapters/ipc"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
)

const (
	brokerTestEndpoint = "offline@daemon:2222"
	brokerTestIdentity = "offline-daemon"
	// brokerTestWait bounds waits for an event that must happen. It only costs
	// time when a test fails, so it is sized for a loaded race-enabled CI
	// runner: at 5s a pooled carriage handshake could miss it there.
	brokerTestWait        = 30 * time.Second
	brokerTestIdleAdvance = brokerconfig.MaxIdleGrace
)

// brokerTestPolicy is the exact policy provisioned and offered by the fixture.
func brokerTestPolicy() ports.BrokerPolicy {
	return ports.BrokerPolicy{
		ProtocolVersion:      protocol.Version,
		CatalogSchemaVersion: catalogue.RemoteCatalogSchemaVersion,
		EnvironmentPolicy:    protocol.EnvironmentPolicyClientOwned,
		Transport:            "unix-mux",
		Trust:                "offline-trust",
		Launch:               "offline-launch",
		Isolation:            "offline-isolation",
	}
}

// brokerTestRegistration is the exact registration provisioned by the sandbox
// config and carried by the request.
func brokerTestRegistration() domain.RemoteRegistration {
	var registration domain.RemoteRegistration
	registration.Endpoint = brokerTestEndpoint
	for i := range registration.Incarnation {
		registration.Incarnation[i] = byte(i + 1)
	}
	registration.Generation = 1
	return registration
}

// sandboxRegistrationDocument renders one registration document with the given
// route (a Unix path string or an explicit route object).
func sandboxRegistrationDocument(route any) map[string]any {
	policy := brokerTestPolicy()
	return map[string]any{
		"marker": brokerconfig.Marker,
		"registrations": []any{map[string]any{
			"endpoint":    brokerTestEndpoint,
			"incarnation": "0102030405060708090a0b0c0d0e0f10",
			"generation":  1,
			"identity":    brokerTestIdentity,
			"route":       route,
			"policy": map[string]any{
				"protocolVersion":      policy.ProtocolVersion,
				"catalogSchemaVersion": policy.CatalogSchemaVersion,
				"environmentPolicy":    "client-owned",
				"transport":            policy.Transport,
				"trust":                policy.Trust,
				"launch":               policy.Launch,
				"isolation":            policy.Isolation,
			},
		}},
	}
}

// isolateSandboxEnv redirects production XDG roots into private temporary
// directories and returns one fresh offline root beside them, so the sandbox
// can never touch the real runtime or state paths.
func isolateSandboxEnv(t *testing.T) (root, prodRuntime, prodState string) {
	t.Helper()
	prodRuntime = t.TempDir()
	prodState = t.TempDir()
	t.Setenv("VEV_ENV", "")
	t.Setenv("VEV_ENV_ROOT", "")
	t.Setenv("XDG_RUNTIME_DIR", prodRuntime)
	t.Setenv("XDG_STATE_HOME", prodState)
	root = filepath.Join(shortTempDir(t, "vevs"), "sandbox")
	return root, prodRuntime, prodState
}

// testBrokerServeDeps builds sandbox deps with a deterministic clock and a
// discard logger, and reports readiness on the returned channel.
func testBrokerServeDeps(clk ports.Clock) (brokerServeDeps, <-chan string) {
	deps := defaultBrokerServeDeps()
	deps.clock = func() ports.Clock { return clk }
	deps.newLogger = func(string) (*slog.Logger, io.Closer, error) {
		return slog.New(slog.NewTextHandler(io.Discard, nil)), io.NopCloser(strings.NewReader("")), nil
	}
	ready := make(chan string, 1)
	deps.onReady = func(socketPath string) {
		select {
		case ready <- socketPath:
		default:
		}
	}
	return deps, ready
}

// runSandbox starts one sandbox serve goroutine and returns its result channel.
func runSandbox(ctx context.Context, options brokerServeOptions, deps brokerServeDeps) <-chan error {
	done := make(chan error, 1)
	go func() { done <- runBrokerServe(ctx, options, deps) }()
	return done
}

// awaitSandboxCancel cancels the sandbox and requires an orderly shutdown.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func awaitSandboxCancel(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(brokerTestWait):
		t.Fatal("sandbox did not shut down after cancellation")
	}
}

// newFatalListener is a ports.BrokerListener whose Accept always reports one
// fixed terminal error, so a test can drive the accept drain without a carriage.
func newFatalListener(t *testing.T, err error) *portsmocks.MockBrokerListener {
	t.Helper()
	listener := portsmocks.NewMockBrokerListener(t)
	listener.EXPECT().Accept().Return(nil, err).Maybe()
	listener.EXPECT().Close().Return(nil).Maybe()
	listener.EXPECT().Addr().Return("fatal").Maybe()
	return listener
}

// TestDrainBrokerAcceptClassifiesTerminalFailure proves the drain treats a
// listener close as an orderly end with no log and no failure signal, while any
// other terminal accept failure is logged and reported on the failure channel so
// the caller can commit shutdown.
func TestDrainBrokerAcceptClassifiesTerminalFailure(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantLogged bool
		wantFailed bool
	}{
		{name: "listener close is orderly and quiet", err: brokeripc.ErrListenerClosed},
		{name: "unexpected terminal failure is logged and signaled", err: errors.New("carriage accept failed"), wantLogged: true, wantFailed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var buffer bytes.Buffer
				log := slog.New(slog.NewTextHandler(&buffer, nil))
				started := make(chan struct{})
				drained := make(chan struct{})
				failed := make(chan struct{})
				go drainBrokerAccept(newFatalListener(t, tt.err), log, started, drained, failed)

				synctest.Wait()
				select {
				case <-started:
				default:
					t.Fatal("the drain never started")
				}
				select {
				case <-drained:
				default:
					t.Fatal("the drain did not stop on a terminal accept failure")
				}

				select {
				case <-failed:
					require.True(t, tt.wantFailed, "an orderly listener close must not signal failure")
				default:
					require.False(t, tt.wantFailed, "an unexpected terminal failure must signal shutdown")
				}

				if tt.wantLogged {
					require.Contains(t, buffer.String(), "broker_offline_accept_failed")
					return
				}
				require.Empty(t, strings.TrimSpace(buffer.String()), "an orderly listener close must not be logged")
			})
		})
	}
}

func TestProductionBrokerServeRejectsUnsafeRoot(t *testing.T) {
	layout := emptyProductionBrokerLayout(t, "")
	require.NoError(t, os.MkdirAll(layout.Root, 0o755))
	deps, _ := testBrokerServeDeps(idleSandboxClock(t))
	err := runBrokerServe(context.Background(), brokerServeOptions{}, deps)
	require.ErrorContains(t, err, "0755")
	require.NoFileExists(t, filepath.Join(layout.Runtime, "lifecycle.lock"))
}

// real I/O: real unix-socket broker/daemon stack.
func TestBrokerServeRoundTrip(t *testing.T) {
	emptyProductionBrokerLayout(t, "")
	policy := brokerTestPolicy()
	fixture := newBrokerMuxFixture(t, policy)
	writeProductionBrokerDocument(t, sandboxRegistrationDocument(fixture.route))

	clock, _ := newSandboxClockMock(t)
	deps, ready := testBrokerServeDeps(clock)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runSandbox(ctx, brokerServeOptions{}, deps)

	socketPath := awaitSandboxReady(t, ready, done)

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
		Policy:       policy,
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
		t.Fatal("typed IPC -> pool -> mux round trip timed out")
	}
	require.Positive(t, fixture.streams.Load())

	awaitSandboxCancel(t, cancel, done)
	requireSocketRemoved(t, socketPath)
}

// writeProductionBrokerDocument replaces only the private per-test bootstrap.
func writeProductionBrokerDocument(t *testing.T, document any) {
	t.Helper()
	raw, err := json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(productionBrokerConfigPath(), raw, 0o600))
}

// awaitSandboxReady waits for the sandbox readiness hook and returns the
// reported socket path.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func awaitSandboxReady(t *testing.T, ready <-chan string, done <-chan error) string {
	t.Helper()
	select {
	case socketPath := <-ready:
		require.NotEmpty(t, socketPath)
		return socketPath
	case err := <-done:
		t.Fatalf("sandbox exited before readiness: %v", err)
		return ""
	case <-time.After(brokerTestWait):
		t.Fatal("sandbox never reported readiness and did not exit")
		return ""
	}
}

// requireSocketRemoved asserts the sandbox socket inode was unlinked.
func requireSocketRemoved(t *testing.T, socketPath string) {
	t.Helper()
	_, err := os.Lstat(socketPath)
	require.ErrorIs(t, err, os.ErrNotExist)
}

// waitForSandboxShutdown advances the manual clock until the sandbox has shut
// down, so a real idle grace is never awaited.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func waitForSandboxShutdown(t *testing.T, clk *sandboxClockState, done <-chan error) {
	t.Helper()
	deadline := time.After(brokerTestWait)
	for {
		select {
		case err := <-done:
			require.NoError(t, err)
			return
		case <-clk.armed:
			// A timer was armed: the idle grace is now pending, so step past it.
			clk.Advance(brokerTestIdleAdvance)
		case <-deadline:
			t.Fatal("idle sandbox did not shut down")
		}
	}
}

// real I/O: real unix-socket broker/daemon stack.
func TestBrokerServeIdleShutdownOnEmptyConfig(t *testing.T) {
	layout := emptyProductionBrokerLayout(t, "")
	clock, clk := newSandboxClockMock(t)

	deps, ready := testBrokerServeDeps(clock)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runSandbox(ctx, brokerServeOptions{}, deps)

	socketPath := awaitSandboxReady(t, ready, done)
	waitForSandboxShutdown(t, clk, done)

	requireSocketRemoved(t, socketPath)
	requireOwnerLockReleased(t, layout.Runtime)

}

// requireOwnerLockReleased proves the lifetime lock is no longer held.
func requireOwnerLockReleased(t *testing.T, runtimeDir string) {
	t.Helper()
	owner, err := muxdaemon.TryAcquire(lifetimeLockPath(runtimeDir))
	require.NoError(t, err)
	require.NoError(t, owner.Release())
}

// real I/O: real unix-socket broker/daemon stack.
func TestBrokerServeCancelCleanup(t *testing.T) {
	layout := emptyProductionBrokerLayout(t, "")
	clock, _ := newSandboxClockMock(t)

	deps, ready := testBrokerServeDeps(clock)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runSandbox(ctx, brokerServeOptions{}, deps)

	socketPath := awaitSandboxReady(t, ready, done)
	awaitSandboxCancel(t, cancel, done)

	requireSocketRemoved(t, socketPath)
	requireOwnerLockReleased(t, layout.Runtime)
	_, err := os.Lstat(filepath.Join(layout.State, "state.json"))
	require.NoError(t, err, "durable broker state must remain after shutdown")

}

// newWedgedListener is a ports.BrokerListener whose Accept always reports one
// unexpected terminal failure and whose Close records that the sandbox tore it
// down, so a test can prove an accept failure does not leave a bound broker.
func newWedgedListener(t *testing.T, err error, addr string) (*portsmocks.MockBrokerListener, *atomic.Bool) {
	t.Helper()
	closed := &atomic.Bool{}
	listener := portsmocks.NewMockBrokerListener(t)
	listener.EXPECT().Accept().Return(nil, err).Maybe()
	listener.EXPECT().Close().RunAndReturn(func() error {
		closed.Store(true)
		return nil
	}).Maybe()
	listener.EXPECT().Addr().Return(addr).Maybe()
	return listener, closed
}

// TestBrokerServeShutsDownOnUnexpectedAcceptFailure proves an unexpected
// terminal accept failure commits shutdown and drains the listener, instead of
// leaving a bound broker whose socket can no longer admit work.
// real I/O: real unix-socket broker/daemon stack.
func TestBrokerServeShutsDownOnUnexpectedAcceptFailure(t *testing.T) {
	layout := emptyProductionBrokerLayout(t, "")
	clock, _ := newSandboxClockMock(t)

	listener, listenerClosed := newWedgedListener(t, errors.New("carriage accept failed"), "wedged")
	deps, ready := testBrokerServeDeps(clock)
	deps.listen = func(string, ports.BrokerEpoch, ports.BrokerAuthority, brokeripc.Config) (ports.BrokerListener, error) {
		return listener, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runSandbox(ctx, brokerServeOptions{}, deps)

	awaitSandboxReady(t, ready, done)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(brokerTestWait):
		t.Fatal("the broker wedged on an unexpected accept failure")
	}
	require.True(t, listenerClosed.Load(), "shutdown must close the wedged listener")
	requireOwnerLockReleased(t, layout.Runtime)

}

// real I/O: real unix-socket broker/daemon stack.
func TestBrokerServeRefusesDuplicateOwnership(t *testing.T) {
	emptyProductionBrokerLayout(t, "")
	clock, _ := newSandboxClockMock(t)

	deps, ready := testBrokerServeDeps(clock)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runSandbox(ctx, brokerServeOptions{}, deps)
	socketPath := awaitSandboxReady(t, ready, done)

	// A second foreground owner fails fast on the lifetime lock.
	secondDeps, _ := testBrokerServeDeps(idleSandboxClock(t))
	err := runBrokerServe(context.Background(), brokerServeOptions{}, secondDeps)
	require.ErrorIs(t, err, muxdaemon.ErrBusy)

	// A duplicate listener on the live socket is refused as well.
	duplicate, err := ipc.ListenMux(socketPath)
	if duplicate != nil {
		_ = duplicate.Close()
	}
	require.ErrorIs(t, err, ipc.ErrDaemonRunning)

	awaitSandboxCancel(t, cancel, done)
}

// serveTestPongs answers every typed Ping of one accepted daemonmux stream with
// exactly one Pong until the stream ends.
func serveTestPongs(connection ports.ServerConnection) {
	for {
		message, err := connection.ReceiveClient()
		if err != nil {
			return
		}
		if _, ok := message.(protocol.Ping); !ok {
			continue
		}
		if err := connection.SendServer(protocol.Pong{}); err != nil {
			return
		}
	}
}

// brokerMuxFixture is a real Unix daemonmux server: one private mux carriage
// adopted by a supervisor into an aggregate listener that answers typed Pings.
// streams counts admitted typed logical streams so a test can prove the
// request actually reached the mux fixture.
type brokerMuxFixture struct {
	route   string
	streams atomic.Int64
}

// newBrokerMuxFixture binds one real private Unix mux carriage and serves typed
// Pings on every admitted logical stream.
func newBrokerMuxFixture(t *testing.T, policy ports.BrokerPolicy) *brokerMuxFixture {
	t.Helper()
	routeDir := shortTempDir(t, "mux")
	require.NoError(t, os.Chmod(routeDir, 0o700))
	return newBrokerMuxFixtureAt(t, policy, filepath.Join(routeDir, "mux.sock"))
}

// newBrokerMuxFixtureAt binds at a caller-chosen production daemonmux path.
func newBrokerMuxFixtureAt(t *testing.T, policy ports.BrokerPolicy, route string) *brokerMuxFixture {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(route), 0o700))
	listener, err := ipc.ListenMux(route)
	require.NoError(t, err)

	aggregate := daemonmux.NewAggregateListener()
	var incarnation ports.BrokerDaemonIncarnation
	for i := range incarnation {
		incarnation[i] = byte(0x10 + i)
	}
	binding, err := daemonmux.NewServerBindings(ports.BrokerDaemonIdentity(brokerTestIdentity), incarnation, []daemonmux.ServerPolicyAdmission{{Policy: policy, Origin: ports.SessionOriginRemote}})
	require.NoError(t, err)
	supervisor, err := daemonmux.NewServerSupervisor(aggregate, binding, daemonmux.DefaultMuxCeilings(), 8)
	require.NoError(t, err)

	fixture := &brokerMuxFixture{route: route}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		_ = supervisor.Close()
		_ = aggregate.Close()
		_ = listener.Close()
	})

	go func() {
		for {
			raw, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go func() { _ = supervisor.Adopt(ctx, raw) }()
		}
	}()
	go func() {
		for {
			connection, acceptErr := aggregate.Accept()
			if acceptErr != nil {
				return
			}
			fixture.streams.Add(1)
			go serveTestPongs(connection)
		}
	}()
	return fixture
}

func TestSandboxClockFiresOnAdvance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, state := newSandboxClockMock(t)
		timer := clk.NewTimer(time.Minute)
		require.True(t, timer.Stop())
		timer = clk.NewTimer(time.Minute)
		state.Advance(time.Minute)
		synctest.Wait()
		select {
		case <-timer.C():
		default:
			t.Fatal("manual timer did not fire")
		}
	})
}

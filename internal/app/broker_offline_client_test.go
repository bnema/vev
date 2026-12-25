//go:build linux

package app

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/frame"
	"bnema.dev/libnefer/mux/safedir"
	snapshotstore "bnema.dev/libnefer/mux/snapshot/store"
	"bnema.dev/vev/internal/adapters/brokeripc"
	"bnema.dev/vev/internal/adapters/clock"
	"bnema.dev/vev/internal/adapters/daemonidentity"
	"bnema.dev/vev/internal/adapters/daemonmux"
	"bnema.dev/vev/internal/adapters/ipc"
	"bnema.dev/vev/internal/adapters/pty"
	"bnema.dev/vev/internal/adapters/uiterm"
	"bnema.dev/vev/internal/adapters/webterm"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/persist"
	"bnema.dev/vev/internal/platform"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/daemon"
	"bnema.dev/vev/internal/usecase/recovery"
)

type offlineClientFixture struct {
	root    string
	socket  string
	streams <-chan struct{}
	// attachments reports, per accepted attachment stream, its ID on the
	// carriage that brought it. IDs are never reused within one carriage.
	attachments   <-chan daemonmux.PhysicalStreamID
	physicalCount func() int
	policy        ports.BrokerPolicy
	losePhysical  func()
	cancel        context.CancelFunc
	prodRuntime   string
	prodState     string
	// catalogue is the daemon's durable session catalogue when the fixture was
	// started with persistence; nil otherwise.
	catalogue *persist.Persister
}

func startOfflineClientFixture(t *testing.T) offlineClientFixture {
	t.Helper()
	// The default isolated production fixture shell prints one marker and then parks on read, so a
	// client proves it reached a session without depending on shell echo of
	// injected input.
	return startOfflineClientFixtureWithShell(t, "/bin/sh", []string{"-c", "sleep 0.1; printf offline-ready; trap : TERM; while :; do read line || exit; done"})
}

// startOfflineClientFixtureWithShell starts the same isolated production broker with
// an explicitly supplied daemon shell, so a browser test can drive real session
// content and real session actions (echo and command output) through the
// ordinary client path instead of a parked shell.
func startOfflineClientFixtureWithShell(t *testing.T, shell string, shellArgs []string) offlineClientFixture {
	t.Helper()
	return startPersistentOfflineClientFixture(t, shell, shellArgs, false)
}

// startPersistentOfflineClientFixture starts the same isolated production broker but
// additionally binds the daemon to real session persistence under the production daemon
// state directory. It exists so a test can prove which lifecycle state the
// daemon actually persists: a named session appears in the durable catalogue,
// while an ephemeral one is never written.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func startPersistentOfflineClientFixture(t *testing.T, shell string, shellArgs []string, persistEnabled bool) offlineClientFixture {
	t.Helper()
	layout := emptyProductionBrokerLayout(t, "")
	root := layout.Root
	prodRuntime, prodState := os.Getenv("XDG_RUNTIME_DIR"), os.Getenv("XDG_STATE_HOME")
	identity, err := daemonidentity.LoadOrCreate(platform.StateDir())
	require.NoError(t, err)
	require.NoError(t, ensureProductionBrokerConfig())
	route := daemonmux.SocketPath(ipc.SocketDir())
	policy := localDaemonPolicy()
	require.NoError(t, safedir.EnsurePrivate(ipc.SocketDir()))
	rawListener, err := ipc.ListenMux(route)
	require.NoError(t, err)
	var physicalMu sync.Mutex
	var physicalConnections []io.Closer
	aggregate := daemonmux.NewAggregateListener()
	binding, err := daemonmux.NewServerBinding(identity, ports.BrokerDaemonIncarnation{1}, policy)
	require.NoError(t, err)
	mux, err := daemonmux.NewServerSupervisor(aggregate, binding, daemonmux.DefaultMuxCeilings(), 8)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			raw, acceptErr := rawListener.Accept()
			if acceptErr != nil {
				return
			}
			physicalMu.Lock()
			physicalConnections = append(physicalConnections, raw)
			physicalMu.Unlock()
			go func() { _ = mux.Adopt(ctx, raw) }()
		}
	}()
	streamSeen := make(chan struct{}, 16)
	attachmentSeen := make(chan daemonmux.PhysicalStreamID, 16)
	counting := newCountingServerListener(t, aggregate, streamSeen, attachmentSeen)
	daemonOpts := []daemon.Option{daemon.WithShell(shell, shellArgs)}
	var fixtureCatalogue *persist.Persister
	if persistEnabled {
		stateDir := platform.StateDir()
		opened, err := persist.OpenOrCreate(stateDir)
		require.NoError(t, err)
		repository, err := snapshotstore.New(filepath.Join(stateDir, "snapshots"), slog.Default())
		require.NoError(t, err)
		coordinator := recovery.NewCoordinator(opened.Catalogue, repository, rand.Reader)
		daemonOpts = append(daemonOpts,
			daemon.WithCatalogue(opened.Catalogue, opened.Records),
			daemon.WithSnapshotRepository(repository),
			daemon.WithRecoveryCoordinator(coordinator),
		)
		fixtureCatalogue = opened.Catalogue
	}
	d := daemon.New(pty.NewFactory(), clock.New(), discardLog(), daemonOpts...)
	go func() { _ = d.Serve(ctx, counting) }()

	// The client picker and registry must share wall-clock freshness semantics:
	// a manual clock rooted at Unix zero would correctly make the observation
	// stale to the real client clock before initial navigation resolves.
	deps, ready := testBrokerServeDeps(clock.New())
	brokerDone := runSandbox(ctx, brokerServeOptions{idleGrace: time.Hour}, deps)
	var socket string
	select {
	case socket = <-ready:
	case serveErr := <-brokerDone:
		t.Fatalf("production broker exited before readiness: %v", serveErr)
	case <-time.After(brokerTestWait):
		t.Fatal("production broker did not become ready")
	}
	// The production broker becomes socket-ready before its first local daemon
	// observation is committed. Product clients start from a committed local
	// authority; wait for the fixture to provide the same contract so one-shot
	// initial navigation is not consumed against an artificial empty catalogue.
	probe, err := brokeripc.NewConnector(socket, brokeripc.Config{}).Connect(ctx)
	require.NoError(t, err)
	awaitBrokerSnapshot(t, probe, func(snapshot ports.BrokerSnapshot) bool {
		for _, observation := range snapshot.Daemons {
			if observation.Local {
				return true
			}
		}
		return false
	}, "the production broker to commit its local daemon authority")
	require.NoError(t, probe.Close())
	t.Cleanup(func() {
		cancel()
		_ = rawListener.Close()
		_ = mux.Close()
		_ = aggregate.Close()
		select {
		case <-brokerDone:
		case <-time.After(brokerTestWait):
			t.Error("production broker did not stop")
		}
	})
	losePhysical := func() {
		physicalMu.Lock()
		connections := append([]io.Closer(nil), physicalConnections...)
		physicalMu.Unlock()
		for _, connection := range connections {
			_ = connection.Close()
		}
	}
	physicalCount := func() int {
		physicalMu.Lock()
		defer physicalMu.Unlock()
		return len(physicalConnections)
	}
	return offlineClientFixture{
		root: root, socket: socket, streams: streamSeen, attachments: attachmentSeen,
		physicalCount: physicalCount, policy: policy, losePhysical: losePhysical,
		cancel: cancel, prodRuntime: prodRuntime, prodState: prodState,
		catalogue: fixtureCatalogue,
	}
}

// newCountingServerListener wraps a real server listener in a generated mock
// that forwards to it, signals seen on every accepted connection, and reports
// the carriage stream ID of every attachment. Neither channel ever blocks it.
func newCountingServerListener(t *testing.T, inner ports.ServerListener, seen chan<- struct{}, attachments chan<- daemonmux.PhysicalStreamID) *portsmocks.MockServerListener {
	t.Helper()
	listener := portsmocks.NewMockServerListener(t)
	listener.EXPECT().Accept().RunAndReturn(func() (ports.ServerConnection, error) {
		connection, err := inner.Accept()
		if err == nil {
			select {
			case seen <- struct{}{}:
			default:
			}
			if stream, ok := connection.(*daemonmux.ListenerConnection); ok {
				if admission, _ := stream.SessionAdmission(); admission.Purpose == ports.BrokerStreamAttachment {
					select {
					case attachments <- stream.Ref().Physical:
					default:
					}
				}
			}
		}
		return connection, err
	}).Maybe()
	listener.EXPECT().Close().RunAndReturn(inner.Close).Maybe()
	listener.EXPECT().Addr().RunAndReturn(inner.Addr).Maybe()
	return listener
}

// awaitLogicalStream uses real I/O; its waits are wall-clock bounded.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func awaitLogicalStream(t *testing.T, streams <-chan struct{}) {
	t.Helper()
	select {
	case <-streams:
	case <-time.After(brokerTestWait):
		t.Fatal("client did not reach a session through a broker logical stream")
	}
}

func offlineSnapshotText(snapshot ports.UISnapshot) string {
	var text strings.Builder
	for _, cell := range snapshot.Cells {
		if !cell.Continuation {
			text.WriteString(cell.Text)
		}
	}
	return text.String()
}

// awaitUITerminalMarker uses real I/O; its waits are wall-clock bounded.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func awaitUITerminalMarker(t *testing.T, terminal *uiterm.Terminal, marker string) {
	t.Helper()
	deadline := time.NewTimer(brokerTestWait)
	defer deadline.Stop()
	for {
		if snapshot, err := terminal.Snapshot(); err == nil && strings.Contains(offlineSnapshotText(snapshot), marker) {
			return
		}
		select {
		case <-terminal.Changes():
		case <-deadline.C:
			t.Fatalf("terminal never rendered session marker %q", marker)
		}
	}
}

// TestOfflineEphemeralSessionIsNotPersistedViaBroker proves the daemon-owned
// broker fixture persists a named session but never an ephemeral one: the
// durable catalogue holds exactly the named record after both lifecycles, so
// the ephemeral session survives only while its daemon does.
// real I/O: real unix-socket broker/daemon stack.
func TestOfflineEphemeralSessionIsNotPersistedViaBroker(t *testing.T) {
	fixture := startPersistentOfflineClientFixture(t, "/bin/sh",
		[]string{"-c", "sleep 0.1; printf ephemeral-ready; trap : TERM; while :; do read line || exit; done"}, true)
	require.NotNil(t, fixture.catalogue, "the persistent fixture must expose its durable catalogue")
	ctx, cancel := context.WithTimeout(context.Background(), brokerTestWait)
	defer cancel()

	service, err := brokeripc.NewConnector(fixture.socket, brokeripc.Config{}).Connect(ctx)
	require.NoError(t, err)
	defer service.Close()

	create := func(name string, admission ports.BrokerStreamAdmission, intent uint8) {
		t.Helper()
		streamID, err := service.NextStreamID()
		require.NoError(t, err)
		request := ports.BrokerOpenStreamRequest{
			Purpose: ports.BrokerStreamAttachment, Stream: streamID, Local: true,
			Policy: fixture.policy, Admission: admission, Name: name,
			StartMode: ports.BrokerDaemonStartIfNeeded,
		}
		stream, err := service.OpenStream(ctx, request)
		require.NoError(t, err)
		require.NoError(t, stream.SendClient(protocol.Hello{
			Version: protocol.Version, Intent: intent, Name: name,
			Size: domain.Size{Cols: 80, Rows: 24}, EnvironmentPolicy: protocol.EnvironmentPolicyClientOwned,
		}))
		receiveOfflineWelcome(t, stream)
		detachOfflineCreation(t, stream)
	}

	create("persisted", ports.BrokerAdmissionCreateNamed, protocol.IntentNew)
	create("", ports.BrokerAdmissionCreateEphemeral, protocol.IntentEphemeral)

	// The daemon persists on its own cadence; the durable catalogue must settle
	// to exactly the named record and never gain the ephemeral one.
	// The catalogue is on disk and publishes no event, so this polls.
	var records []domain.CatalogueRecord
	var recordsErr error
	settled := pollUntil(brokerTestWait, func() bool {
		records, recordsErr = fixture.catalogue.Records()
		return recordsErr == nil && len(records) == 1 && records[0].Name == "persisted"
	})
	require.NoError(t, recordsErr, "the durable catalogue cannot be read (a failed save also fences it)")
	names := make([]string, len(records))
	for i, record := range records {
		names[i] = record.Name
	}
	require.True(t, settled, "the durable catalogue must hold exactly the session %q, it holds %d: %q (without it: the named session was removed; any other: the ephemeral one was persisted)", "persisted", len(records), names)
}

// real I/O: real unix-socket broker/daemon stack, a real PTY.
func TestOfflineClientTerminalReachesSessionThroughBrokerIPC(t *testing.T) {
	fixture := startOfflineClientFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	terminal, err := uiterm.New(ctx, domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}}, "")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		done <- runOfflineClient(ctx, fixture.socket, terminal, nil, discardLog(), nil, nil)
	}()
	awaitLogicalStream(t, fixture.streams)
	awaitUITerminalMarker(t, terminal, "offline-ready")
	cancel()
	select {
	case err := <-done:
		require.NoError(t, ignoreContextCancellation(err))
	case <-time.After(brokerTestWait):
		t.Fatal("offline terminal client did not stop")
	}
}

// The sandbox UI-driver harness is exercised by
// TestUIDriverSandboxHarnessUsesItsOwnConnector, TestUIDriverSandboxHarnessPickerOpensNothing,
// TestUIDriverClientKeepsSharedDaemonOnEOF, and the shared
// runUIDriverClient tests in ui_driver_client_test.go; the harness is the same
// runUIDriverClient call production uses, so it is not re-tested here.

// real I/O: real unix-socket broker/daemon stack.
func TestOfflineBrokerSharedTransportKeepsAttachmentsIndependent(t *testing.T) {
	fixture := startOfflineClientFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), brokerTestWait)
	defer cancel()

	service, err := brokeripc.NewConnector(fixture.socket, brokeripc.Config{}).Connect(ctx)
	require.NoError(t, err)
	defer service.Close()
	connections := make([]ports.BrokerLogicalConnection, 3)
	welcomes := make([]protocol.Welcome, 3)
	for i := range connections {
		streamID, err := service.NextStreamID()
		require.NoError(t, err)
		request := ports.BrokerOpenStreamRequest{Purpose: ports.BrokerStreamAttachment, Stream: streamID, Local: true, Policy: fixture.policy, StartMode: ports.BrokerDaemonStartIfNeeded}
		if i == 0 {
			request.Admission, request.Name = ports.BrokerAdmissionCreateNamed, "shared"
		} else {
			require.NotNil(t, welcomes[0].CommittedIdentity)
			request.Admission, request.Target = ports.BrokerAdmissionExact, welcomes[0].CommittedIdentity.Target
		}
		connection, err := service.OpenStream(ctx, request)
		require.NoError(t, err)
		connections[i] = connection
		hello := protocol.Hello{Version: protocol.Version, ClientID: [16]byte{9}, Size: domain.Size{Cols: 80 + i*10, Rows: 24 + i}}
		if i == 0 {
			hello.Intent, hello.Name = protocol.IntentNew, "shared"
		} else {
			hello.Intent, hello.Name, hello.ExactTarget = protocol.IntentAttach, "shared", &request.Target
		}
		require.NoError(t, connection.SendClient(hello))
		welcomes[i] = receiveOfflineWelcome(t, connection)
	}
	// The attachments share one pooled carriage, so their stream IDs differ. A
	// carriage dialed for one of them would number its streams from the start.
	// Every Welcome arrived, so all three streams were already reported.
	ids := make(map[daemonmux.PhysicalStreamID]bool)
	for range connections {
		id := <-fixture.attachments
		require.False(t, ids[id], "logical attachments opened another daemonmux carriage: stream %d repeats", id)
		ids[id] = true
	}

	for i, welcome := range welcomes {
		require.Equal(t, "shared", welcome.SessionName)
		require.NotZero(t, welcome.ResumeToken, "attachment %d has no independent resume token", i)
		for j := range i {
			require.NotEqual(t, welcomes[j].ResumeToken, welcome.ResumeToken, "same client process identity collapsed attachments %d and %d", j, i)
		}
	}
	// Resize remains attachment session traffic: each logical stream reports its
	// own window after distinct claims rather than a broker-coalesced peer size.
	sizes := make([]domain.Size, len(connections))
	for i, connection := range connections {
		sizes[i] = domain.Size{Cols: 101 + i*11, Rows: 31 + i}
		require.NoError(t, connection.SendClient(protocol.Resize{Size: sizes[i]}))
	}
	for i, connection := range connections {
		require.Equal(t, sizes[i], receiveOfflineOutputSize(t, connection, sizes[i]))
	}
	require.NoError(t, connections[0].SendClient(protocol.CommandRequest{Version: protocol.Version, RequestID: 6, Attached: true, Slug: "next-tab"}))
	// The command's output and its result arrive in either order.
	var result6 *protocol.CommandResult
	var output6 bool
	receiveOfflineMessage(t, connections[0], "CommandResult and Output", func(message protocol.ServerMessage) bool {
		switch typed := message.(type) {
		case protocol.CommandResult:
			if typed.RequestID == 6 {
				result6 = &typed
			}
		case protocol.Output:
			output6 = output6 || typed.Size == sizes[0]
		}
		failed := result6 != nil && result6.Outcome != protocol.CommandSucceeded
		return failed || result6 != nil && output6
	})
	require.True(t, result6.Outcome == protocol.CommandSucceeded, result6.Text)
	for _, connection := range connections {
		require.NoError(t, connection.SendClient(protocol.CommandRequest{Version: protocol.Version, RequestID: 7, Attached: true, Slug: "next-tab"}))
		result := receiveOfflineCommandResult(t, connection, 7)
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
	}

	sendOfflineDetach(t, connections[0])
	require.NoError(t, receiveOfflineDetachedEOF(t, connections[0]), "detach must end its logical stream with Detached, then orderly EOF")
	for i := 1; i < len(connections); i++ {
		requestID := uint64(20 + i)
		require.NoError(t, connections[i].SendClient(protocol.CommandRequest{Version: protocol.Version, RequestID: requestID, Attached: true, Slug: "next-tab"}))
		require.True(t, receiveOfflineCommandResult(t, connections[i], requestID).Outcome == protocol.CommandSucceeded)
	}
	for i := 1; i < len(connections); i++ {
		require.NoError(t, connections[i].Close())
	}
}

// real I/O: real unix-socket broker/daemon stack.
func TestOfflineBrokerPhysicalLossSettlesEverySharedStream(t *testing.T) {
	fixture := startOfflineClientFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), brokerTestWait)
	defer cancel()
	service, err := brokeripc.NewConnector(fixture.socket, brokeripc.Config{}).Connect(ctx)
	require.NoError(t, err)
	defer service.Close()

	var target protocol.ExactSessionTarget
	connections := make([]ports.BrokerLogicalConnection, 3)
	for i := range connections {
		streamID, err := service.NextStreamID()
		require.NoError(t, err)
		request := ports.BrokerOpenStreamRequest{Purpose: ports.BrokerStreamAttachment, Stream: streamID, Local: true, Policy: fixture.policy, StartMode: ports.BrokerDaemonStartIfNeeded}
		if i == 0 {
			request.Admission, request.Name = ports.BrokerAdmissionCreateNamed, "loss"
		} else {
			request.Admission, request.Target = ports.BrokerAdmissionExact, target
		}
		connection, err := service.OpenStream(ctx, request)
		require.NoError(t, err)
		connections[i] = connection
		hello := protocol.Hello{Version: protocol.Version, ClientID: [16]byte{3}, Size: domain.Size{Cols: 80 + i, Rows: 24}, Intent: protocol.IntentAttach, Name: "loss", ExactTarget: &target}
		if i == 0 {
			hello.Intent, hello.ExactTarget = protocol.IntentNew, nil
		}
		require.NoError(t, connection.SendClient(hello))
		welcome := receiveOfflineWelcome(t, connection)
		if i == 0 {
			require.NotNil(t, welcome.CommittedIdentity)
			target = welcome.CommittedIdentity.Target
		}
	}
	fixture.losePhysical()
	for i, connection := range connections {
		select {
		case <-connection.Done():
			// Closing the accepted raw carriage is an orderly transport loss at
			// this seam; the required invariant is that every stream settles.
		case <-time.After(brokerTestWait):
			t.Fatalf("stream %d survived physical transport loss", i)
		}
	}
}

func receiveOfflineWelcome(t *testing.T, connection ports.BrokerLogicalConnection) protocol.Welcome {
	t.Helper()
	message := receiveOfflineMessage(t, connection, "Welcome", func(message protocol.ServerMessage) bool {
		_, ok := message.(protocol.Welcome)
		return ok
	})
	return message.(protocol.Welcome)
}

func receiveOfflineOutputSize(t *testing.T, connection ports.BrokerLogicalConnection, expected domain.Size) domain.Size {
	t.Helper()
	message := receiveOfflineMessage(t, connection, "Output size", func(message protocol.ServerMessage) bool {
		output, ok := message.(protocol.Output)
		return ok && output.Size == expected
	})
	return message.(protocol.Output).Size
}

func receiveOfflineCommandResult(t *testing.T, connection ports.BrokerLogicalConnection, requestID uint64) protocol.CommandResult {
	t.Helper()
	message := receiveOfflineMessage(t, connection, "CommandResult", func(message protocol.ServerMessage) bool {
		result, ok := message.(protocol.CommandResult)
		return ok && result.RequestID == requestID
	})
	return message.(protocol.CommandResult)
}

// sendOfflineDetach asks the daemon to end connection. The daemon answers and
// closes the stream at once, so the send may report that close even though the
// request went through: io.EOF on a daemonmux stream, frame.ErrClosed through
// the broker. The caller checks that the daemon handled the detach.
func sendOfflineDetach(t *testing.T, connection ports.BrokerLogicalConnection) {
	t.Helper()
	if err := connection.SendClient(protocol.Detach{}); err != nil && !errors.Is(err, io.EOF) {
		require.ErrorIs(t, err, frame.ErrClosed)
	}
}

// detachOfflineCreation leaves a session this stream has just created, keeping
// it. Closing right after Welcome is not enough: the attach may not be committed
// yet, and the daemon then removes the session it created for it. The daemon
// reads Detach only once the attach is committed.
func detachOfflineCreation(t *testing.T, connection ports.BrokerLogicalConnection) {
	t.Helper()
	sendOfflineDetach(t, connection)
	require.NoError(t, receiveOfflineDetachedEOF(t, connection))
	require.NoError(t, connection.Close())
}

// receiveOfflineDetachedEOF returns nil once the daemon confirmed a detach and
// then ended the stream in order. It uses real I/O; its waits are wall-clock
// bounded.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func receiveOfflineDetachedEOF(t *testing.T, connection ports.BrokerLogicalConnection) error {
	t.Helper()
	result := make(chan error, 1)
	go func() {
		confirmed := false
		for {
			message, err := connection.ReceiveServer()
			if err != nil {
				if errors.Is(err, io.EOF) && !confirmed {
					err = errors.New("stream ended without Detached")
				}
				result <- err
				return
			}
			if detached, ok := message.(protocol.Detached); ok && detached.Reason == protocol.ReasonDetach {
				confirmed = true
			}
		}
	}()
	select {
	case err := <-result:
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	case <-time.After(brokerTestWait):
		return errors.New("timed out waiting for orderly EOF")
	}
}

// receiveOfflineMessage uses real I/O; its waits are wall-clock bounded.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func receiveOfflineMessage(t *testing.T, connection ports.BrokerLogicalConnection, want string, match func(protocol.ServerMessage) bool) protocol.ServerMessage {
	t.Helper()
	type result struct {
		message protocol.ServerMessage
		err     error
	}
	resultCh := make(chan result, 1)
	go func() {
		for {
			message, err := connection.ReceiveServer()
			if err != nil || match(message) {
				resultCh <- result{message: message, err: err}
				return
			}
		}
	}()
	select {
	case received := <-resultCh:
		require.NoError(t, received.err, "waiting for %s", want)
		return received.message
	case <-connection.Done():
		t.Fatalf("connection settled while waiting for %s: %v", want, connection.Err())
	case <-time.After(brokerTestWait):
		_ = connection.Close()
		t.Fatalf("timed out waiting for %s", want)
	}
	return nil
}

// real I/O: real unix-socket broker/daemon stack.
func TestOfflineClientBrowserReachesSessionThroughBrokerIPC(t *testing.T) {
	fixture := startOfflineClientFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	token := strings.Repeat("b", 43)
	handler, err := webterm.NewServer(ctx, webterm.Settings{}, token, func(runCtx context.Context, terminal *webterm.Terminal) error {
		return runOfflineClient(runCtx, fixture.socket, terminal, nil, discardLog(), nil, nil)
	})
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { r.Host = webterm.Address; handler.ServeHTTP(w, r) }))
	defer server.Close()
	headers := http.Header{"Origin": {webterm.Origin}, "Cookie": {"vev-web-session=" + token}}
	connection, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/ws", &websocket.DialOptions{HTTPHeader: headers})
	require.NoError(t, err)
	defer connection.CloseNow()
	connection.SetReadLimit(64 << 20)
	awaitLogicalStream(t, fixture.streams)
	readCtx, stopRead := context.WithTimeout(ctx, brokerTestWait)
	defer stopRead()
	// This proves authenticated browser transport, real broker logical-stream
	// admission, and live browser frames. It does not prove post-Hello session
	// output: webterm may publish its transactional full-screen snapshot before
	// the fixture marker and does not guarantee another frame containing it.
	_, frame, err := connection.Read(readCtx)
	require.NoError(t, err)
	require.NotEmpty(t, frame, "browser emitted no frame after broker logical-stream admission")
	require.NoError(t, connection.CloseNow())
	waited := make(chan struct{})
	go func() {
		handler.Wait()
		close(waited)
	}()
	select {
	case <-waited:
	case <-time.After(brokerTestWait):
		t.Fatal("browser handler did not stop")
	}
}

//go:build linux

package app

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/adapters/brokerconfig"
	"bnema.dev/vev/internal/adapters/clock"
	"bnema.dev/vev/internal/adapters/daemonidentity"
	"bnema.dev/vev/internal/adapters/daemonmux"
	"bnema.dev/vev/internal/adapters/ipc"
	"bnema.dev/vev/internal/adapters/pty"
	"bnema.dev/vev/internal/adapters/sessionwire"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
	"bnema.dev/vev/internal/usecase/broker"
	"bnema.dev/vev/internal/usecase/daemon"
)

// P7.4b real-composition coverage for the broker-owned local probe.
//
// The scripted tests prove the probe's exact stream semantics. These tests run
// the same probe against a real daemon serving a real private Unix daemonmux
// carriage, so the authenticated physical preamble, the observation open, the
// typed remote-catalog command, and the catalogue validation all compose against
// production daemon code. They prove the observation is real: it creates no
// session or process and does not change daemon-owned identity; the catalogue it publishes
// is exactly what makes an exact terminal attach resolvable.

// realLocalDaemonFixture is a real daemon serving one private Unix daemonmux
// carriage, plus the production daemon state directory a probe must never mutate.
type realLocalDaemonFixture struct {
	binding   brokerconfig.LocalBinding
	route     string
	stateDir  string
	connector *daemonmux.EndpointConnector
	// nextStream allocates the strictly increasing logical stream identity each
	// helper attachment names, as the daemonmux engine requires within one
	// physical connection.
	nextStream ports.BrokerStreamID
}

// startRealLocalDaemon starts one real daemon over a private local daemonmux
// carriage and returns the fixture the probe dials. script, when given,
// replaces the shell script every pane runs.
func startRealLocalDaemon(t *testing.T, script ...string) *realLocalDaemonFixture {
	t.Helper()
	shell := "trap : TERM; while :; do read line || exit; done"
	if len(script) != 0 {
		shell = script[0]
	}
	layout := emptyProductionBrokerLayout(t, "")
	stateDir := filepath.Dir(layout.Root)
	identity, err := daemonidentity.LoadOrCreate(stateDir)
	require.NoError(t, err)
	config, err := brokerconfig.LoadProduction(layout, productionBrokerConfigPath(), identity, localDaemonPolicy(), daemonmux.SocketPath(ipc.SocketDir()))
	require.NoError(t, err)
	binding, ok := config.LocalBinding()
	require.True(t, ok)
	route := binding.Route.Path()
	require.NoError(t, os.MkdirAll(filepath.Dir(route), 0o700))

	listener, err := ipc.ListenMux(route)
	require.NoError(t, err)
	aggregate := daemonmux.NewAggregateListener()
	serverBinding := testServerBinding(t, binding)
	supervisor, err := daemonmux.NewServerSupervisor(aggregate, serverBinding, daemonmux.DefaultMuxCeilings(), 0)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	d := daemon.New(pty.NewFactory(), clock.New(), discardLog(),
		daemon.WithShell("/bin/sh", []string{"-c", shell}))
	go func() { _ = d.Serve(ctx, aggregate) }()
	go func() {
		for {
			raw, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			go func() { _ = supervisor.Adopt(ctx, raw) }()
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		_ = supervisor.Close()
		_ = aggregate.Close()
	})

	dial := func(ctx context.Context, _ ports.BrokerDialTarget) (daemonmux.RawFramedTransport, error) {
		return ipc.DialMuxContext(ctx, route)
	}
	connector, err := daemonmux.NewEndpointConnector(daemonmux.RawCarrierDialer(dial), daemonmux.DefaultMuxCeilings())
	require.NoError(t, err)
	return &realLocalDaemonFixture{binding: binding, route: route, stateDir: stateDir, connector: connector}
}

// probe returns one probe over the fixture's real carriage.
func (f *realLocalDaemonFixture) probe(t *testing.T) *broker.LocalDaemonProbe {
	t.Helper()
	dial := func(ctx context.Context, target ports.BrokerDialTarget) (daemonmux.RawFramedTransport, error) {
		require.Equal(t, f.binding.Route.Address(), target.Address, "the probe dials only its provisioned local address")
		return ipc.DialMuxContext(ctx, f.route)
	}
	probe, err := newLocalRouteProbe(f.binding, brokerLocalTestEpoch, dial, daemonmux.DefaultMuxCeilings())
	require.NoError(t, err)
	return probe
}

// openStream opens one logical stream over the fixture's real carriage under
// the fixture's authenticated local endpoint.
func (f *realLocalDaemonFixture) openStream(t *testing.T, request ports.BrokerOpenStreamRequest) ports.BrokerLogicalConnection {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), brokerTestWait)
	t.Cleanup(cancel)
	physical, err := f.connector.Connect(ctx, ports.BrokerDialTarget{
		Fence: ports.BrokerEndpointFence{Local: true}, Policy: f.binding.Policy, Address: f.binding.Route.Address(),
		StartMode:        ports.BrokerDaemonExistingOnly,
		ExpectedIdentity: ports.BrokerExpectedIdentity{Identity: f.binding.Identity, Bound: true},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = physical.Close() })

	request.Epoch = brokerLocalTestEpoch
	request.Local = true
	request.Policy = f.binding.Policy
	request.Connection = ports.BrokerConnectionID{4, 4}
	if request.Stream == 0 {
		f.nextStream++
		request.Stream = f.nextStream
	}
	stream, err := physical.OpenStream(ctx, request)
	require.NoError(t, err)
	typed := newBrokerLogicalView(t, stream)
	t.Cleanup(func() { _ = typed.Close() })
	return typed
}

// newBrokerLogicalView is the typed client view of one raw logical stream: a
// generated logical-connection mock that forwards to the typed client codec and
// takes its Done/Err from the raw stream.
func newBrokerLogicalView(t *testing.T, stream ports.BrokerEnvelopeStream) ports.BrokerLogicalConnection {
	t.Helper()
	typed := sessionwire.BrokerCodec{}.Client(stream)
	view := portsmocks.NewMockBrokerLogicalConnection(t)
	view.EXPECT().SendClient(mock.Anything).RunAndReturn(typed.SendClient).Maybe()
	view.EXPECT().ReceiveServer().RunAndReturn(typed.ReceiveServer).Maybe()
	view.EXPECT().Capabilities().RunAndReturn(typed.Capabilities).Maybe()
	view.EXPECT().LinkState().RunAndReturn(typed.LinkState).Maybe()
	view.EXPECT().LinkEvents().RunAndReturn(typed.LinkEvents).Maybe()
	view.EXPECT().Done().RunAndReturn(stream.Done).Maybe()
	view.EXPECT().Err().RunAndReturn(stream.Err).Maybe()
	view.EXPECT().Close().RunAndReturn(typed.Close).Maybe()
	return view
}

// awaitWelcome receives server messages until the typed Welcome arrives.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func awaitWelcome(t *testing.T, stream ports.BrokerLogicalConnection) protocol.Welcome {
	t.Helper()
	type outcome struct {
		message protocol.ServerMessage
		err     error
	}
	results := make(chan outcome, 1)
	go func() {
		for {
			message, err := stream.ReceiveServer()
			if err != nil {
				results <- outcome{err: err}
				return
			}
			if welcome, ok := message.(protocol.Welcome); ok {
				results <- outcome{message: welcome}
				return
			}
		}
	}()
	select {
	case result := <-results:
		require.NoError(t, result.err, "waiting for Welcome")
		return result.message.(protocol.Welcome)
	case <-time.After(brokerTestWait):
		t.Fatal("timed out waiting for Welcome")
		return protocol.Welcome{}
	}
}

// TestBrokerLocalProbeRealCatalogueEnablesExactAttach proves the broker-owned
// local probe reads a real daemon's catalogue and that the catalogue it
// publishes is exactly what makes an exact terminal attach resolvable.
// real I/O: real unix-socket broker/daemon stack, a real PTY.
func TestBrokerLocalProbeRealCatalogueEnablesExactAttach(t *testing.T) {
	fixture := startRealLocalDaemon(t)
	probe := fixture.probe(t)

	// An observation of a daemon that owns no session reports reachable, known,
	// and empty inventory: observing never creates a session.
	empty, err := probe.ProbeLocal(context.Background())
	require.NoError(t, err)
	require.Equal(t, domain.RemoteAvailabilityReachable, empty.Availability)
	require.True(t, empty.InventoryKnown)
	require.Empty(t, empty.Sessions, "an observation must never create a session")
	require.Equal(t, fixture.binding.Identity, empty.Identity)
	require.NotZero(t, empty.ProtocolVersion)

	// One real session is created through one real attachment stream.
	attachment := fixture.openStream(t, ports.BrokerOpenStreamRequest{
		Purpose:   ports.BrokerStreamAttachment,
		Admission: ports.BrokerAdmissionCreateNamed,
		Name:      "probe-target",
		StartMode: ports.BrokerDaemonStartIfNeeded,
	})
	require.NoError(t, attachment.SendClient(protocol.Hello{
		Version: protocol.Version, Intent: protocol.IntentNew, Name: "probe-target",
		Size: domain.Size{Cols: 80, Rows: 24}, EnvironmentPolicy: protocol.EnvironmentPolicyClientOwned,
	}))
	welcome := awaitWelcome(t, attachment)
	require.NotNil(t, welcome.CommittedIdentity)
	target := welcome.CommittedIdentity.Target

	// The observation reports the real daemon's catalogue: the exact session
	// lifecycle the daemon committed, so the observation is the authority an
	// exact attach resolves against.
	observed, err := probe.ProbeLocal(context.Background())
	require.NoError(t, err)
	require.Equal(t, domain.RemoteAvailabilityReachable, observed.Availability)
	require.True(t, observed.InventoryKnown)
	require.Equal(t, fixture.binding.Identity, observed.Identity)
	require.Len(t, observed.Sessions, 1)
	require.Equal(t, "probe-target", observed.Sessions[0].Name)
	require.Equal(t, target.LifecycleID, observed.Sessions[0].LifecycleID)
	require.Equal(t, catalogue.RemoteCatalogSessionUp, observed.Sessions[0].State)

	// The published catalogue resolves the exact attach target the client
	// composition uses, and that exact target attaches successfully.
	resolved, ok := brokerObservationExactTarget(observed, "probe-target")
	require.True(t, ok)
	require.Equal(t, target, resolved)

	exact := fixture.openStream(t, ports.BrokerOpenStreamRequest{
		Purpose:   ports.BrokerStreamAttachment,
		Admission: ports.BrokerAdmissionExact,
		Target:    resolved,
		StartMode: ports.BrokerDaemonStartIfNeeded,
	})
	exactTarget := resolved
	require.NoError(t, exact.SendClient(protocol.Hello{
		Version: protocol.Version, Intent: protocol.IntentAttach, Name: resolved.SessionName, ExactTarget: &exactTarget,
		Size: domain.Size{Cols: 80, Rows: 24}, EnvironmentPolicy: protocol.EnvironmentPolicyClientOwned,
	}))
	exactWelcome := awaitWelcome(t, exact)
	require.NotNil(t, exactWelcome.CommittedIdentity)
	require.Equal(t, resolved, exactWelcome.CommittedIdentity.Target)

	// The daemon-owned identity persists unchanged after probing.
	_, statErr := os.Lstat(daemonidentity.Path(fixture.stateDir))
	require.NoError(t, statErr, "the daemon-owned identity remains after observation")
}

// TestBrokerLocalProbeAbsentDaemonStaysUnavailable proves that without daemon
// identity, production observation stays unknown and never dials or starts a daemon.
// real I/O: real unix-socket broker/daemon stack.
func TestBrokerLocalProbeAbsentDaemonStaysUnavailable(t *testing.T) {
	layout := emptyProductionBrokerLayout(t, "")
	stateDir := filepath.Dir(layout.Root)
	config, err := brokerconfig.LoadProduction(layout, productionBrokerConfigPath(), "", localDaemonPolicy(), daemonmux.SocketPath(ipc.SocketDir()))
	require.NoError(t, err)
	binding, ok := config.LocalBinding()
	require.True(t, ok)
	route := binding.Route.Path()

	var dialed []string
	var mu sync.Mutex
	probe, err := newLocalRouteProbe(binding, brokerLocalTestEpoch, func(ctx context.Context, target ports.BrokerDialTarget) (daemonmux.RawFramedTransport, error) {
		mu.Lock()
		dialed = append(dialed, target.Address)
		mu.Unlock()
		return ipc.DialMuxContext(ctx, binding.Route.Path())
	}, daemonmux.DefaultMuxCeilings())
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), brokerTestWait)
	defer cancel()
	observation, err := probe.ProbeLocal(ctx)
	require.NoError(t, err)
	require.Equal(t, domain.RemoteAvailabilityUnknown, observation.Availability)
	require.Zero(t, observation.Identity)
	require.False(t, observation.InventoryKnown)
	require.Empty(t, observation.Sessions)

	mu.Lock()
	require.Empty(t, dialed, "without daemon identity the probe must not dial")
	mu.Unlock()
	// Nothing was created: no socket, no identity, no production path entry.
	_, statErr := os.Lstat(route)
	require.ErrorIs(t, statErr, os.ErrNotExist, "a probe must never create a carriage")
	_, identityErr := os.Lstat(daemonidentity.Path(stateDir))
	require.ErrorIs(t, identityErr, os.ErrNotExist, "a probe must never create daemon identity")

}

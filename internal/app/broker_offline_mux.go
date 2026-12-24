package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"bnema.dev/libnefer/mux/quic"
	"bnema.dev/libnefer/mux/ssh"
	"bnema.dev/libnefer/mux/sshquic"

	"bnema.dev/vev/internal/adapters/brokerconfig"
	"bnema.dev/vev/internal/adapters/carriage"
	"bnema.dev/vev/internal/adapters/daemonmux"
	"bnema.dev/vev/internal/adapters/ipc"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol/wire"
	"bnema.dev/vev/internal/usecase/broker"
)

// Broker mux remote helper composition.
//
// The offline broker reaches a remote daemon's private daemonmux carriage
// through one of three explicitly provisioned routes: a local Unix mux socket,
// an SSH stdio child that runs a hidden mux helper, or an SSH-authenticated
// QUIC bootstrap that pins a freshly minted ephemeral certificate. This file
// owns both halves.
//
// The broker side is a transport-selecting daemonmux.EndpointConnector. In
// production it rechecks remote targets against committed registry records;
// sandbox fixtures retain their immutable configured routes and trust inputs. It
// never authenticates the carriage itself: the daemonmux physical preamble
// verifies the daemon identity, incarnation, and policy the resolver already
// pinned. One caller-supplied setup context bounds bootstrap, pinned dial, and
// the daemonmux handshake together; a successful physical connection detaches
// from that context and is owned by the pool.
//
// The remote side is three hidden helpers, excluded from public help:
//
//   - `_broker-mux-stdio --offline-root ABS` bridges its own stdio to the
//     single provisioned private Unix daemonmux carriage.
//   - `_broker-mux-quic-bootstrap --offline-root ABS` starts one detached
//     `_broker-mux-quic-proxy`, forwards its single readiness line, and exits.
//   - `_broker-mux-quic-proxy --offline-root ABS` mints one ephemeral QUIC
//     server, admits exactly one authenticated carriage, and bridges it to the
//     same private Unix daemonmux carriage.
//
// Each helper also accepts --production instead of --offline-root. That scope
// derives the private carriage from this user's production runtime. Helpers
// never start a broker or observer. Only an explicit if-needed authorization
// permits the shared daemon starter; existing-only observation never spawns.
// The daemon on the other side owns its identity and incarnation.
// The one-time QUIC token and nonce are minted per physical connection, travel
// only inside the SSH channel and the encrypted stream, and never reach an
// address, a log, or an error. SSH host-key verification, noninteractive
// authentication, and the absence of a remote PTY are preserved: the helpers
// only add explicit trust inputs that narrow verification, never disable it.

// brokerMuxQUICProxyCommand is the hidden detached remote QUIC mux proxy. The
// stdio and bootstrap helpers are named by ports.BrokerMuxStdioCommand and
// ports.BrokerMuxQUICBootstrapCommand because durable routes persist them.
const brokerMuxQUICProxyCommand = "_broker-mux-quic-proxy"

// brokerMuxBootstrapReadyTimeout bounds the broker's wait for the readiness line
// of a QUIC bootstrap. An earlier setup deadline wins. A test narrows it to
// exercise a stalled helper.
var brokerMuxBootstrapReadyTimeout = 30 * time.Second

// proxyTeardownTimeout bounds the QUIC proxy's wait for the end of its
// connection. The library ends it about one second after Close.
const proxyTeardownTimeout = 2 * time.Second

// brokerDaemonStartArg is the closed helper flag that carries one daemon-start
// authorization across the SSH process boundary. It is added by the broker to
// the provisioned remote argv and parsed strictly by the helper; the value is
// brokerDaemonStartArgvFlag's exact spelling, so the two sides can never drift.
const brokerDaemonStartArg = "--daemon-start"

// brokerMuxOptions is the parsed hidden mux helper invocation.
type brokerMuxOptions struct {
	// startMode is the daemon-start authorization the broker propagated. An
	// absent flag is the safe default: the helper observes only what is already
	// running and never starts a daemon, a broker, or a recursive helper.
	startMode ports.BrokerDaemonStartMode
}

// parseBrokerMuxArgs strictly parses `<hidden> [--daemon-start
// existing-only|if-needed]`. Unknown or duplicate flags, a missing or unknown
// value, and positionals are refused. An absent --daemon-start defaults to
// existing-only, and an unrecognized value is never mapped onto a permissive
// authorization.
func parseBrokerMuxArgs(name string, kind cmdKind, args []string) (command, error) {
	options := brokerMuxOptions{startMode: ports.BrokerDaemonExistingOnly}
	scopeSet, startSet := false, false
	for index := 0; index < len(args); {
		switch args[index] {
		case ports.BrokerRouteScopeArg:
			// The scope flag is part of every durable remote route argv, so it
			// stays accepted; the helper always serves the per-user scope.
			if scopeSet {
				return command{}, usagef("`%s` received duplicate %s", name, ports.BrokerRouteScopeArg)
			}
			scopeSet = true
			index++
		case brokerDaemonStartArg:
			if startSet {
				return command{}, usagef("`%s` received duplicate %s", name, brokerDaemonStartArg)
			}
			if index+1 >= len(args) {
				return command{}, usagef("`%s` requires a value", brokerDaemonStartArg)
			}
			mode, err := parseBrokerDaemonStartArgvFlag(args[index+1])
			if err != nil {
				return command{}, usagef("`%s`: %s", name, err)
			}
			options.startMode = mode
			startSet = true
			index += 2
		default:
			if strings.HasPrefix(args[index], "-") {
				return command{}, usagef("unknown flag %q for `%s`", args[index], name)
			}
			return command{}, usagef("`%s` does not accept positional arguments", name)
		}
	}
	return command{kind: kind, brokerMux: options}, nil
}

// newBrokerRoutes composes the broker's route authorization policy over the
// configured local binding. Remote hosts are wired once the registry exists.
func newBrokerRoutes(config *brokerconfig.Config) *broker.Routes {
	return &broker.Routes{Local: config.Resolver(), Address: brokerconfig.RouteSpecAddress}
}

// brokerDynamicMuxConnector dials one authorized target. Remote targets are
// re-authorized by broker.Routes against committed membership immediately
// before dialing; the local target must still name the provisioned binding.
func brokerDynamicMuxConnector(config *brokerconfig.Config, routes *broker.Routes, log *slog.Logger) (*daemonmux.EndpointConnector, error) {
	return daemonmux.NewEndpointConnector(func(ctx context.Context, target ports.BrokerDialTarget) (daemonmux.RawFramedTransport, error) {
		if !target.Fence.Local {
			spec, err := routes.AuthorizeRemoteDial(ctx, target)
			if err != nil {
				return nil, err
			}
			route, err := brokerconfig.RouteFromSpec(spec)
			if err != nil {
				return nil, err
			}
			return dialBrokerRoute(ctx, route, target, log)
		}
		binding, ok := config.LocalBinding()
		if !ok || binding.Route.Address() != target.Address || !binding.Policy.Compatible(target.Policy) {
			return nil, ports.BrokerError{Code: ports.BrokerErrorConflictingPolicy, Cause: errors.New("broker mux: local route authority does not match the resolved target")}
		}
		return dialBrokerRoute(ctx, binding.Route, target, log)
	}, daemonmux.DefaultMuxCeilings())
}

// dialBrokerRoute dials one provisioned route under one resolved target as an
// already-authenticated raw framed carriage. Authentication, identity, and
// policy remain the daemonmux connector's concern; this function selects the
// transport and forwards the whole target, so a mux stdio/QUIC helper receives
// the start authorization before it decides anything about the remote daemon.
//
// A Unix route is dialed directly by this process. The configuration's own
// local binding route is the machine daemon the broker may start, so it goes
// through the broker-owned local daemon start; every other Unix route is a
// provisioned endpoint carriage that the broker only ever dials.
func dialBrokerRoute(ctx context.Context, route brokerconfig.Route, target ports.BrokerDialTarget, log *slog.Logger) (daemonmux.RawFramedTransport, error) {
	if !target.Fence.Local && log != nil {
		// One line per remote physical bootstrap: warm reuse is verified by
		// the absence of this event, not by timing.
		log.Info("broker_remote_dial", "endpoint", target.Fence.Registration.Endpoint, "route", string(route.Kind()))
	}
	transport, stage, err := dialBrokerRouteCarriage(ctx, route, target, log)
	// A dial the caller abandoned is not a failure; an expired deadline is, even
	// when it is enforced by cancelling with a deadline cause (registry probes).
	abandoned := errors.Is(ctx.Err(), context.Canceled) && !errors.Is(context.Cause(ctx), context.DeadlineExceeded)
	if err != nil && !target.Fence.Local && log != nil && !abandoned {
		logBrokerRemoteDialFailure(log, route, target, stage, err)
	}
	return transport, err
}

// brokerDialStage names the step of a route dial that failed.
type brokerDialStage string

const (
	// brokerDialStageBootstrap covers everything before the QUIC dial.
	brokerDialStageBootstrap brokerDialStage = "bootstrap"
	// brokerDialStageQUIC covers the peer address and the authenticated dial.
	brokerDialStageQUIC brokerDialStage = "quic_dial"
)

// logBrokerRemoteDialFailure records one failed remote dial. Dial errors carry
// neither bootstrap secrets nor ssh stderr.
func logBrokerRemoteDialFailure(log *slog.Logger, route brokerconfig.Route, target ports.BrokerDialTarget, stage brokerDialStage, err error) {
	attrs := []any{"endpoint", target.Fence.Registration.Endpoint, "route", string(route.Kind()), "stage", string(stage)}
	var dialErr *quic.DialError
	if errors.As(err, &dialErr) && len(dialErr.Attempts) > 0 {
		attrs = append(attrs, "addresses", dialErr.Addresses())
	}
	log.Warn("broker_remote_dial_failed", append(attrs, "error", err.Error())...)
}

// dialBrokerRouteCarriage selects the transport for one route and reports the
// stage it reached.
func dialBrokerRouteCarriage(ctx context.Context, route brokerconfig.Route, target ports.BrokerDialTarget, log *slog.Logger) (daemonmux.RawFramedTransport, brokerDialStage, error) {
	switch route.Kind() {
	case brokerconfig.RouteUnix:
		if target.Fence.Local {
			// The broker-owned local fence is the machine daemon this process may
			// start; it goes through the shared daemon start so the authorization
			// reaches the election. Every other Unix carriage is only dialed.
			transport, err := dialBrokerLocalDaemon(ctx, route.Path(), target)
			return transport, brokerDialStageBootstrap, err
		}
		transport, err := ipc.DialMuxContext(ctx, route.Path())
		return transport, brokerDialStageBootstrap, err
	case brokerconfig.RouteSSHStdio:
		command, err := sshMuxCommandSpec(route, target.StartMode)
		if err != nil {
			return nil, brokerDialStageBootstrap, err
		}
		conn, err := ssh.Dial(ctx, command, ssh.Options{Logger: log})
		if err != nil {
			return nil, brokerDialStageBootstrap, err
		}
		return carriage.NewTransport(conn), brokerDialStageBootstrap, nil
	case brokerconfig.RouteSSHQUIC:
		return dialBrokerQUICRoute(ctx, route, target.StartMode, log)
	default:
		return nil, brokerDialStageBootstrap, fmt.Errorf("broker mux: unsupported route kind %q", route.Kind())
	}
}

// sshMuxCommandSpec builds the ssh command for one provisioned route and one
// start authorization. It passes on only the explicit trust inputs the operator
// provisioned, and appends the closed `--daemon-start existing-only|if-needed`
// word so the remote helper reads the authorization the broker propagated
// instead of defaulting. It never disables host-key verification, never forces a
// non-interactive auth bypass, and never requests a PTY.
func sshMuxCommandSpec(route brokerconfig.Route, mode ports.BrokerDaemonStartMode) (ssh.Command, error) {
	flag, err := brokerDaemonStartArgvFlag(mode)
	if err != nil {
		return ssh.Command{}, err
	}
	argv := route.Argv()
	for _, word := range argv {
		if word == brokerDaemonStartArg {
			return ssh.Command{}, fmt.Errorf("broker mux route provisions its own %s", brokerDaemonStartArg)
		}
	}
	argv = append(argv, brokerDaemonStartArg, flag)
	options := ssh.CommandOptions{ConnectTimeout: route.ConnectTimeout(), KnownHostsFile: route.KnownHostsFile()}
	return ssh.RemoteCommand(route.Target(), options, argv...), nil
}

// dialBrokerQUICRoute runs one SSH-authenticated QUIC bootstrap and returns the
// authenticated raw bounded carriage. The remote bootstrap helper leaves a
// detached proxy that serves this one carriage. Captured ssh stderr is logged,
// never part of the returned error.
func dialBrokerQUICRoute(ctx context.Context, route brokerconfig.Route, mode ports.BrokerDaemonStartMode, log *slog.Logger) (wire.BoundedTransport, brokerDialStage, error) {
	command, err := sshMuxCommandSpec(route, mode)
	if err != nil {
		return nil, brokerDialStageBootstrap, err
	}
	conn, err := sshquic.Dial(ctx, sshquic.Options{
		Command:      command,
		Host:         route.Target(),
		QUIC:         carriage.QUICConfig(),
		ReadyTimeout: brokerMuxBootstrapReadyTimeout,
	})
	if err != nil {
		stage, err := brokerQUICDialFailure(log, err)
		return nil, stage, err
	}
	return carriage.NewTransport(conn), brokerDialStageQUIC, nil
}

// brokerQUICDialFailure logs the ssh diagnostic of a failed QUIC route dial, if
// any, and returns the stage and the error the broker reports.
func brokerQUICDialFailure(log *slog.Logger, err error) (brokerDialStage, error) {
	var failure *sshquic.Error
	if !errors.As(err, &failure) {
		return brokerDialStageBootstrap, fmt.Errorf("broker mux QUIC unavailable: %w", err)
	}
	logBrokerBootstrapStderr(log, failure.Stderr)
	stage := brokerDialStageBootstrap
	if failure.Stage == sshquic.StageDial {
		stage = brokerDialStageQUIC
	}
	cause := classifyBootstrapFailure(failure.Stderr, failure.Err)
	return stage, fmt.Errorf("broker mux QUIC unavailable: %s: %w", failure.Action, cause)
}

// logBrokerBootstrapStderr records the bounded, sanitized ssh diagnostic of a
// failed bootstrap. The readiness secret is never on stderr.
func logBrokerBootstrapStderr(log *slog.Logger, diagnostic string) {
	if log == nil || diagnostic == "" {
		return
	}
	log.Warn("broker_mux_bootstrap_stderr", "diagnostic", diagnostic)
}

// classifyBootstrapFailure wraps err in a typed remote failure when the
// captured ssh stderr names a recognizable cause (authentication, host key,
// timeout), so the picker explains the failure. The raw text stays in the log.
func classifyBootstrapFailure(stderr string, err error) error {
	if kind := remoteFailureKind(ssh.Classify(stderr)); kind != domain.RemoteFailureNone {
		return fmt.Errorf("%w: %w", domain.RemoteFailure{Kind: kind}, err)
	}
	return err
}

func remoteFailureKind(failure ssh.Failure) domain.RemoteFailureKind {
	switch failure {
	case ssh.FailureTrust:
		return domain.RemoteFailureTrust
	case ssh.FailureAuthentication:
		return domain.RemoteFailureAuthentication
	case ssh.FailureTimeout:
		return domain.RemoteFailureTimeout
	default:
		return domain.RemoteFailureNone
	}
}

// runBrokerMuxStdioCommand bridges the process' own stdio to the single
// provisioned private Unix daemonmux carriage, under the daemon-start
// authorization the broker propagated.
func runBrokerMuxStdioCommand(ctx context.Context, options brokerMuxOptions) error {
	raw, err := dialBrokerMuxHelper(ctx, options)
	if err != nil {
		if daemonCarriageAbsence(err) {
			return &exitCoded{code: carriage.ExitNoDaemon, err: err}
		}
		return fmt.Errorf("broker mux stdio: dial daemonmux carriage: %w", err)
	}
	bounded, ok := raw.(wire.BoundedTransport)
	if !ok {
		_ = raw.Close()
		return errors.New("broker mux stdio: carriage is not a bounded transport")
	}
	return bridgeMuxTransports(ctx, carriage.NewTransport(ssh.Stdio()), bounded)
}

// runBrokerMuxQUICBootstrapCommand starts one detached `_broker-mux-quic-proxy`,
// forwards its single readiness line on this process' stdout, and exits. The
// proxy owns the carriage lifetime in its own session and survives this short-
// lived bootstrap, exactly like the ordinary QUIC bootstrap. Running directly
// under sshd, it adds the server address of the SSH connection to the line.
func runBrokerMuxQUICBootstrapCommand(ctx context.Context, options brokerMuxOptions) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	flag, err := brokerDaemonStartArgvFlag(options.startMode)
	if err != nil {
		return err
	}
	helper := sshquic.Helper{
		Path:          exe,
		Args:          []string{brokerMuxQUICProxyCommand, ports.BrokerRouteScopeArg, brokerDaemonStartArg, flag},
		SSHConnection: os.Getenv("SSH_CONNECTION"),
	}
	if err := sshquic.Bootstrap(ctx, helper, os.Stdout); err != nil {
		return fmt.Errorf("broker mux bootstrap: %w", err)
	}
	return nil
}

// runBrokerMuxQUICProxyCommand mints one ephemeral QUIC server, admits exactly
// one authenticated carriage, and bridges it to the single provisioned private
// Unix daemonmux carriage. It exits after its carriage ends, on credential
// expiry, or on setup failure, so it can never outlive its advertised
// credential or serve a second physical connection.
func runBrokerMuxQUICProxyCommand(ctx context.Context, options brokerMuxOptions) error {
	server, readiness, err := quic.NewServer(carriage.QUICConfig())
	if err != nil {
		return err
	}
	defer func() { _ = server.Close() }()
	line, err := quic.EncodeReadiness(readiness)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(os.Stdout, "%s\n", line); err != nil {
		return err
	}
	conn, err := server.Accept(ctx)
	if err != nil {
		return err
	}
	// Close returns before the end of the stream is delivered, and this process
	// is about to exit. Without the wait, the broker would not learn that an
	// existing-only dial was refused (no daemon running) until the QUIC idle
	// timeout.
	defer func() {
		_ = conn.Close()
		closeCtx, cancel := context.WithTimeout(context.Background(), proxyTeardownTimeout)
		defer cancel()
		_ = conn.WaitClosed(closeCtx)
	}()
	raw, err := dialBrokerMuxHelper(ctx, options)
	if err != nil {
		if daemonCarriageAbsence(err) {
			return &exitCoded{code: carriage.ExitNoDaemon, err: err}
		}
		return fmt.Errorf("broker mux quic proxy: dial daemonmux carriage: %w", err)
	}
	bounded, ok := raw.(wire.BoundedTransport)
	if !ok {
		_ = raw.Close()
		return errors.New("broker mux quic proxy: carriage is not a bounded transport")
	}
	return bridgeMuxTransports(ctx, carriage.NewTransport(conn), bounded)
}

// dialBrokerMuxHelper is a remote-side broker carriage helper, not a client
// daemon dial. Production authority is derived locally, never from SSH argv.
func dialBrokerMuxHelper(ctx context.Context, options brokerMuxOptions) (daemonmux.RawFramedTransport, error) {
	route, err := brokerconfig.RouteFromSpec(ports.BrokerRouteSpec{Kind: ports.BrokerRouteUnix, Path: daemonmux.SocketPath(ipc.SocketDir())})
	if err != nil {
		return nil, err
	}
	target := ports.BrokerDialTarget{Fence: ports.BrokerEndpointFence{Local: true}, Policy: localDaemonPolicy(), Address: route.Address(), StartMode: options.startMode}
	if err := target.Validate(); err != nil {
		return nil, err
	}
	return dialBrokerLocalDaemon(ctx, route.Path(), target)
}

// bridgeMuxTransports copies raw frames both ways until either carriage ends or
// ctx is done, then closes both. An orderly end of either direction (EOF) is a
// normal exit for a bridge owner that merely forwards bytes.
func bridgeMuxTransports(ctx context.Context, a, b wire.BoundedTransport) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()
	errCh := make(chan error, 2)
	go func() { errCh <- relayMux(ctx, a, b) }()
	go func() { errCh <- relayMux(ctx, b, a) }()
	select {
	case err := <-errCh:
		return orderlyRelay(err)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// relayMux copies one direction of raw bounded frames.
func relayMux(ctx context.Context, src, dst wire.BoundedTransport) error {
	for {
		envelope, err := src.RecvBounded(wire.AbsoluteEnvelopeLimit)
		if err != nil {
			return err
		}
		if err := dst.Send(envelope); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// orderlyRelay treats EOF as a clean bridge end and passes every other outcome
// through unchanged.
func orderlyRelay(err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

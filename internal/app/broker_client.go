package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"bnema.dev/vev/internal/adapters/clipboard"
	"bnema.dev/vev/internal/adapters/clock"
	"bnema.dev/vev/internal/adapters/term"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/platform"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
	"bnema.dev/vev/internal/usecase/client"
	"bnema.dev/vev/internal/usecase/ui"
)

// Common broker client composition.
//
// runBrokerClient is the single terminal composition every frontend promotes:
// the sandbox terminal harness, the sandbox UI-driver harness, and the ordinary
// production terminal attach all build one brokerClientConfig and delegate
// here. It constructs exactly one client.Picker and exactly one
// client.Supervisor and hands the whole run to Supervisor.Run, so no frontend
// keeps a parallel picker, supervisor, attachment stream, or daemon dialer.
//
// The composition owns only what the supervisor cannot: the connector (or the
// production connect-or-spawn behind it), the terminal, the clock, the optional
// UI publication/action seam, the one-shot initial navigation intent (or the
// single-shot resolver that translates a CLI target into it), the copied
// attachment environment, the optional lifecycle-action channel, and the
// presentation callbacks. It never opens a stream, resolves a key, or drives
// picker input itself.

// brokerClientConfig is the common client configuration shared by every
// frontend. Connector, Terminal, and Clock are required (a nil Clock falls back
// to the process clock); the remaining fields are optional and keep the
// supervisor defaults when they are left zero.
type brokerClientConfig struct {
	Logger    *slog.Logger
	Connector ports.BrokerConnector
	Terminal  ports.Terminal
	Clock     ports.Clock
	Clipboard ports.ClipboardReader
	UI        *client.UI
	// InitialNavigation is the one-shot intent decided before the connection.
	// Its zero value is InitialNavigationPicker, which opens nothing.
	InitialNavigation client.InitialNavigation
	// ResolveInitialNavigation translates a composition-owned CLI target (an
	// attach name or a remote endpoint) into an exact navigation identity
	// against the first committed broker publication. It is mutually exclusive
	// with a non-zero InitialNavigation.
	ResolveInitialNavigation client.InitialNavigationResolver
	// AttachmentEnvironment is the copied process context of each attachment
	// Hello. It is never read from the broker process.
	AttachmentEnvironment client.AttachmentEnvironment
	// SessionEnvironment is the process snapshot for session creation. The
	// production frontends capture one LocalCLI snapshot before NewSupervisor;
	// offline and test compositions pass an explicit valid value (LocalCLI
	// with empty Env/Cwd unless the test asserts env). A zero value falls
	// back to the production LocalCLI snapshot inside runBrokerClient so the
	// ordinary terminal path keeps no second capture.
	SessionEnvironment client.SessionEnvironment
	// LifecycleActions carries explicit attachment lifecycle requests. A nil
	// channel disables external lifecycle actions.
	LifecycleActions <-chan client.AttachmentLifecycleAction
	// OnState observes every supervisor state. Optional.
	OnState func(client.State)
	// OnFailure surfaces one typed attachment or connectivity failure without
	// ending the run. Optional.
	OnFailure func(error)
	// OnLifecycle reports typed, bounded lifecycle transitions. Optional.
	OnLifecycle func(client.LifecycleNotice)
}

// brokerClientPresentation is the single terminal writer of one broker client
// run. Rendering the picker and reporting a bounded failure both go through it,
// so a failure notice can never interleave bytes with a picker frame.
type brokerClientPresentation struct {
	terminal ports.Terminal
	picker   *client.Picker
	// ui is the run's UI owner. When set, the picker frame is written inside the
	// terminal's UI output transaction under the Picker presentation, exactly like
	// daemon output, so the committed snapshot and the painted bytes describe the
	// same unattached state. Optional: a test may paint without an observation
	// channel.
	ui      *client.UI
	onState func(client.State)
	clock   ports.Clock
	// glyphs is the client's resolved ui.glyphs set.
	glyphs  ui.GlyphSet
	spinner ports.Timer
	frame   int
	// spinning is set while a transition notice is due or shown, so the
	// spinner timer exists only then and never repaints the plain picker.
	spinning bool
	// connectingSince is when the current Connecting presentation began, zero
	// outside it. The notice stays hidden for connectingNoticeDelay so a fast
	// session switch never flashes it.
	connectingSince time.Time

	mu sync.Mutex
}

// connectingNoticeDelay is how long Connecting stays silent before its notice
// is painted. A spinner tick repaints after it elapses.
const connectingNoticeDelay = 200 * time.Millisecond

// Render observes the state and paints the picker frame and notice while the
// shared client.PickerPresentation fence admits the presentation. That is
// exactly PresentPicker: an admitted attachment foreground owns the same
// terminal writer before its attached marker and initial publication, and a
// terminating process is leaving the terminal, so neither is ever painted over.
// Picker is therefore never painted while the supervisor presents Connecting.
//
// The frame is committed through the terminal's UI output transaction under the
// Picker presentation, so the published context and the painted bytes are one
// coherent unattached state; Picker carries the run's handle with no session
// identity and no actionable generation. An unavailable observation channel
// leaves the frame written and flushed, exactly like the attachment foreground.
//
// ResizeEvents has exactly one consumer for the whole supervisor run (its
// attachment geometry collector); rendering samples Geometry here at render
// time instead of competing for that single event channel, so a repaint always
// observes the latest size.
func (p *brokerClientPresentation) Render(state client.State) {
	if p == nil {
		return
	}
	if p.onState != nil {
		p.onState(state)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if state.Presentation != client.PresentConnecting {
		p.connectingSince = time.Time{}
	}
	if !client.PickerPresentation(state) && (state.Presentation != client.PresentConnecting || p.clock == nil) {
		return
	}
	if state.Presentation == client.PresentConnecting || state.Connectivity == client.ConnectivityRetryWait {
		p.spinning = true
	}
	if state.Presentation == client.PresentConnecting && state.Connectivity != client.ConnectivityRetryWait && !state.SlowConnecting {
		now := p.clock.Now()
		if p.connectingSince.IsZero() {
			p.connectingSince = now
		}
		if now.Sub(p.connectingSince) < connectingNoticeDelay {
			return
		}
	}
	geometry, err := p.terminal.Geometry()
	if err != nil {
		return
	}
	var frame, notice []byte
	if client.PickerPresentation(state) {
		frame = p.picker.Render(geometry.Size)
		notice = p.picker.RenderNotice(geometry.Size)
	} else {
		// The picker left the terminal cursor shown at its query caret; the
		// session's first frame restores the session's own cursor.
		frame = append([]byte(client.CursorHide), client.RenderTransitionNotice(geometry.Size, p.frame, "Connecting to session…", p.glyphs)...)
	}
	if state.Connectivity == client.ConnectivityRetryWait {
		notice = client.RenderTransitionNotice(geometry.Size, p.frame, "Connection lost; retrying…", p.glyphs)
	}
	if len(frame) == 0 && len(notice) == 0 {
		return
	}
	writer := p.terminal.Out()
	if writer == nil {
		return
	}
	transaction, _ := p.terminal.(ports.UIOutputTransaction)
	context := p.pickerContext()
	switch state.Presentation {
	case client.PresentConnecting:
		context.Status = ports.UIStatusConnecting
	case client.PresentAttachedPicker:
		// The picker is composed over a live attachment: the attachment stays
		// the actionable generation, so the frame keeps its attached context.
		if attached, ok := p.ui.OverlayContext(); ok {
			context = attached
		}
	}
	if transaction != nil {
		transaction.BeginOutput(context)
		if err := transaction.PublishContext(context); err != nil && !errors.Is(err, ports.ErrUIUnavailable) {
			transaction.EndOutput(false)
			return
		}
	}
	success := true
	if len(frame) != 0 {
		if _, writeErr := writer.Write(frame); writeErr != nil {
			success = false
		}
	}
	if success && len(notice) != 0 {
		if _, writeErr := writer.Write(notice); writeErr != nil {
			success = false
		}
	}
	if success && p.terminal.Flush() != nil {
		success = false
	}
	if transaction != nil {
		transaction.EndOutput(success)
	}
}

func (p *brokerClientPresentation) Spinner() <-chan time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.spinning || p.clock == nil {
		return nil
	}
	if p.spinner == nil {
		delay := client.SpinnerInterval
		if !p.connectingSince.IsZero() {
			// While the notice is held back, the next tick lands exactly when
			// it becomes due.
			if remaining := connectingNoticeDelay - p.clock.Now().Sub(p.connectingSince); remaining > 0 {
				delay = remaining
			}
		}
		p.spinner = p.clock.NewTimer(delay)
	}
	return p.spinner.C()
}

func (p *brokerClientPresentation) AdvanceSpinner(state client.State) {
	p.mu.Lock()
	p.frame++
	if p.spinner != nil {
		p.spinner.Reset(client.SpinnerInterval)
	}
	p.mu.Unlock()
	p.Render(state)
}

func (p *brokerClientPresentation) StopSpinner() {
	p.mu.Lock()
	p.spinning = false
	if p.spinner != nil {
		p.spinner.Stop()
		// A stopped timer never fires again: the next transition needs a
		// fresh one or its delayed notice would never appear.
		p.spinner = nil
	}
	p.mu.Unlock()
}

// pickerContext is the Picker presentation of this run: the stable UI handle and
// the status alone. It is the shape every unattached publication uses, so a
// capture of the painted picker never shows an old attachment's session
// identity or generation.
func (p *brokerClientPresentation) pickerContext() ports.UIContext {
	context := ports.UIContext{Status: ports.UIStatusPicker}
	if p.ui != nil {
		context.AttachmentHandle = p.ui.Handle()
	}
	return context
}

// Failure reports one bounded attachment or connectivity failure on the same
// terminal writer. The supervisor already reports a typed, bounded lifecycle
// notice through the picker, so this is the complementary diagnostic: one
// bounded line under the shared writer lock, never a raw cause chain and never
// a competing terminal owner.
func (p *brokerClientPresentation) Failure(state client.State, err error) {
	if p == nil || err == nil {
		return
	}
	// A retryable failure is already shown by the repainted retry notice. A
	// raw line here would scroll the painted screen on every attempt and
	// leave a trail of stale notices behind it.
	if state.Connectivity == client.ConnectivityRetryWait {
		return
	}
	text := err.Error()
	if len(text) > ports.BrokerMaxErrorBytes {
		text = text[:ports.BrokerMaxErrorBytes]
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	writer := p.terminal.Out()
	if writer == nil {
		return
	}
	if _, writeErr := writer.Write([]byte("\r\nvev: " + text + "\r\n")); writeErr != nil {
		return
	}
	_ = p.terminal.Flush()
}

// runBrokerClient builds exactly one picker and one supervisor over cfg and
// delegates the whole run to the supervisor. It returns the supervisor's
// terminal cause: a clean terminal EOF, an explicit exit, or the run's
// cancellation, joined with any failure the supervisor classified as terminal.
func runBrokerClient(ctx context.Context, cfg brokerClientConfig) error {
	if cfg.Terminal == nil {
		return errors.New("broker client requires a terminal")
	}
	if cfg.UI != nil {
		// Waiters wake only through this relay of the terminal's changes.
		observeCtx, stopObserve := context.WithCancel(ctx)
		observed := make(chan struct{})
		go func() {
			defer close(observed)
			cfg.UI.Observe(observeCtx)
		}()
		defer func() {
			stopObserve()
			<-observed
		}()
	}
	clk := cfg.Clock
	if clk == nil {
		clk = clock.New()
	}
	sessionEnv := cfg.SessionEnvironment
	if sessionEnv.Provenance == client.SessionEnvironmentUnspecified {
		// Production fallback: capture one LocalCLI process snapshot before
		// NewSupervisor so ordinary terminal attach keeps no second capture.
		sessionEnv = terminalSessionEnvironment()
	}
	attachmentEnv := cfg.AttachmentEnvironment
	if sessionEnv.Cwd != "" {
		attachmentEnv.Cwd = sessionEnv.Cwd
	}
	reader := cfg.Clipboard
	if reader == nil {
		reader = clipboard.New()
	}
	picker := client.NewPicker(clk, 0, attachmentEnv.Color)
	picker.SetGlyphs(attachmentEnv.Glyphs)
	picker.SetAgents(attachmentEnv.Agents)
	presentation := &brokerClientPresentation{terminal: cfg.Terminal, picker: picker, ui: cfg.UI, onState: cfg.OnState, clock: clk, glyphs: attachmentEnv.Glyphs}
	supervisor, err := client.NewSupervisor(client.SupervisorConfig{
		Logger:                   cfg.Logger,
		Connector:                cfg.Connector,
		Terminal:                 cfg.Terminal,
		Clock:                    clk,
		Clipboard:                reader,
		UI:                       cfg.UI,
		Picker:                   picker,
		InitialNavigation:        cfg.InitialNavigation,
		ResolveInitialNavigation: cfg.ResolveInitialNavigation,
		AttachmentEnvironment:    attachmentEnv,
		SessionEnvironment:       sessionEnv,
		LifecycleActions:         cfg.LifecycleActions,
		Render:                   presentation.Render,
		Notify: func(state client.State, err error) {
			if cfg.OnFailure != nil {
				cfg.OnFailure(err)
				return
			}
			presentation.Failure(state, err)
		},
		NotifyLifecycle: func(notice client.LifecycleNotice) {
			if cfg.OnLifecycle != nil {
				cfg.OnLifecycle(notice)
			}
			if notice.Kind == client.LifecycleNoticeBrokerLost {
				picker.Notify(domain.Notification{Code: domain.NoticeConnection, Severity: domain.NoticeWarn, Message: "Connection lost; retrying…"})
			}
			if notice.Kind == client.LifecycleNoticeBrokerReconnected {
				picker.Notify(domain.Notification{Code: domain.NoticeConnection, Severity: domain.NoticeInfo, Message: "Connection restored"})
			}
		},
		Spinner: presentation,
	})
	if err != nil {
		return err
	}
	return supervisor.Run(ctx)
}

// localEphemeralNavigation is the no-argument product intent: create one
// ephemeral session on the broker-owned local daemon. It is decided before the
// connection, so it carries no epoch and needs no resolver.
func localEphemeralNavigation() client.InitialNavigation {
	return client.InitialNavigation{
		Kind:        client.InitialNavigationCreateEphemeral,
		Destination: ports.BrokerEndpointFence{Local: true},
	}
}

// errTerminalNavigationUnresolved reports that a CLI target names a host the
// broker catalogue does not carry. It is a local refusal:
// no destination was dialed, so the supervisor surfaces it as a bounded
// selection-unavailable notice and returns to the picker instead of attaching a
// fallback or creating implicitly.
var errTerminalNavigationUnresolved = errors.New("attach host is not in the broker catalogue")

// terminalBrokerNavigation translates the parsed terminal CLI intent into the
// closed initial-navigation union. An intent that is fully determined before
// the connection (local creation, local named attach) is a value; a remote
// target is a single-shot resolver that runs once against the first committed
// snapshot to fence the host registration.
//
// Named attach never consults the catalogue for session existence: the daemon
// restores or refuses the name. A remote destination is only ever the complete
// registration a snapshot carries; an unknown host is a refusal.
func terminalBrokerNavigation(intent uint8, name, remoteTarget string) (client.InitialNavigation, client.InitialNavigationResolver, error) {
	if remoteTarget == "" {
		switch intent {
		case protocol.IntentEphemeral:
			return localEphemeralNavigation(), nil, nil
		case protocol.IntentNew:
			if err := domain.ValidateSessionName(name); err != nil {
				return client.InitialNavigation{}, nil, err
			}
			return client.InitialNavigation{
				Kind:        client.InitialNavigationCreateNamed,
				Destination: ports.BrokerEndpointFence{Local: true},
				Name:        name,
			}, nil, nil
		case protocol.IntentAttach:
			if err := domain.ValidateSessionName(name); err != nil {
				return client.InitialNavigation{}, nil, err
			}
			// The daemon resolves the name, so a catalogue that has not
			// observed the session yet cannot refuse it.
			return client.InitialNavigation{
				Kind:        client.InitialNavigationAttachNamed,
				Destination: ports.BrokerEndpointFence{Local: true},
				Name:        name,
			}, nil, nil
		default:
			return client.InitialNavigation{}, nil, usagef("unsupported attach intent %d", intent)
		}
	}
	if err := domain.ValidateRemoteHostTarget(remoteTarget); err != nil {
		return client.InitialNavigation{}, nil, err
	}
	switch intent {
	case protocol.IntentEphemeral:
		// `attach user@host` without a session keeps its product behavior: a
		// fresh ephemeral session on that remote daemon.
		return client.InitialNavigation{}, remoteEphemeralCreateResolver(remoteTarget), nil
	case protocol.IntentNew:
		if err := domain.ValidateSessionName(name); err != nil {
			return client.InitialNavigation{}, nil, err
		}
		return client.InitialNavigation{}, remoteNamedCreateResolver(remoteTarget, name), nil
	case protocol.IntentAttach:
		if err := domain.ValidateSessionName(name); err != nil {
			return client.InitialNavigation{}, nil, err
		}
		return client.InitialNavigation{}, remoteNamedAttachResolver(remoteTarget, name), nil
	default:
		return client.InitialNavigation{}, nil, usagef("unsupported attach intent %d", intent)
	}
}

// remoteNamedAttachResolver binds a remote named attach to the endpoint's
// committed registration; the remote daemon resolves the name.
func remoteNamedAttachResolver(endpoint, name string) client.InitialNavigationResolver {
	return func(snapshot ports.BrokerSnapshot) (client.InitialNavigation, error) {
		observation, ok := snapshot.Find(endpoint)
		if !ok {
			return client.InitialNavigation{}, fmt.Errorf("%w: %q is not a configured broker host", errTerminalNavigationUnresolved, endpoint)
		}
		return client.InitialNavigation{
			Kind:        client.InitialNavigationAttachNamed,
			Epoch:       snapshot.Epoch,
			Destination: ports.BrokerEndpointFence{Registration: observation.Registration},
			Name:        name,
		}, nil
	}
}

// remoteExactAttachResolver resolves one remote session name to its exact
// lifecycle under the endpoint's committed registration. The destination is the
// complete observed registration (endpoint, incarnation, and generation), never
// a bare hostname and never an invented daemon identity; an endpoint the broker
// does not carry is refused rather than dialed.
func remoteExactAttachResolver(endpoint, name string) client.InitialNavigationResolver {
	return func(snapshot ports.BrokerSnapshot) (client.InitialNavigation, error) {
		observation, ok := snapshot.Find(endpoint)
		if !ok {
			return client.InitialNavigation{}, fmt.Errorf("%w: %q is not a configured broker host", errTerminalNavigationUnresolved, endpoint)
		}
		target, ok := brokerObservationExactTarget(observation, name)
		if !ok {
			return client.InitialNavigation{}, fmt.Errorf("%w: %q on %q", errTerminalNavigationUnresolved, name, endpoint)
		}
		return client.InitialNavigation{
			Kind:        client.InitialNavigationAttachExact,
			Epoch:       snapshot.Epoch,
			Destination: ports.BrokerEndpointFence{Registration: observation.Registration},
			Target:      target,
		}, nil
	}
}

func remoteNamedCreateResolver(endpoint, name string) client.InitialNavigationResolver {
	return func(snapshot ports.BrokerSnapshot) (client.InitialNavigation, error) {
		observation, ok := snapshot.Find(endpoint)
		if !ok {
			return client.InitialNavigation{}, fmt.Errorf("%w: %q is not a configured broker host", errTerminalNavigationUnresolved, endpoint)
		}
		return client.InitialNavigation{
			Kind:        client.InitialNavigationCreateNamed,
			Epoch:       snapshot.Epoch,
			Destination: ports.BrokerEndpointFence{Registration: observation.Registration},
			Name:        name,
		}, nil
	}
}

// remoteAttachOrCreateResolver resolves one remote session name to an exact
// attach when the endpoint's committed observation carries it, and to a named
// creation fenced to the same registration once an inventory observed at or
// after requestedAt proves it absent. Before such an observation it asks the
// supervisor to request one and resolve again, with the creation as the
// fallback should the host stay unobserved. An endpoint the broker does not
// carry is refused rather than dialed.
func remoteAttachOrCreateResolver(endpoint, name string, requestedAt time.Time) client.InitialNavigationResolver {
	attach := remoteExactAttachResolver(endpoint, name)
	create := remoteNamedCreateResolver(endpoint, name)
	return func(snapshot ports.BrokerSnapshot) (client.InitialNavigation, error) {
		observation, ok := snapshot.Find(endpoint)
		if !ok {
			return client.InitialNavigation{}, fmt.Errorf("%w: %q is not a configured broker host", errTerminalNavigationUnresolved, endpoint)
		}
		if _, exists := brokerObservationExactTarget(observation, name); exists {
			return attach(snapshot)
		}
		if !observation.InventoryKnown || observation.LastSuccess.Before(requestedAt) {
			// Should the host stay unobserved, creating is still the only
			// resolvable intent; the remote daemon refuses a live name.
			fallback, err := create(snapshot)
			if err != nil {
				fallback = client.InitialNavigation{}
			}
			return client.InitialNavigation{}, client.InitialNavigationNotObserved{Endpoint: endpoint, Fallback: fallback}
		}
		return create(snapshot)
	}
}

// remoteEphemeralCreateResolver resolves `attach user@host` (no session) into a
// remote ephemeral creation fenced to the endpoint's committed registration and
// the epoch of the snapshot that resolved it.
func remoteEphemeralCreateResolver(endpoint string) client.InitialNavigationResolver {
	return func(snapshot ports.BrokerSnapshot) (client.InitialNavigation, error) {
		observation, ok := snapshot.Find(endpoint)
		if !ok {
			return client.InitialNavigation{}, fmt.Errorf("%w: %q is not a configured broker host", errTerminalNavigationUnresolved, endpoint)
		}
		return client.InitialNavigation{
			Kind:        client.InitialNavigationCreateEphemeral,
			Epoch:       snapshot.Epoch,
			Destination: ports.BrokerEndpointFence{Registration: observation.Registration},
		}, nil
	}
}

// localBrokerObservation returns the single local daemon observation of one
// publication.
func localBrokerObservation(snapshot ports.BrokerSnapshot) (ports.BrokerDaemonObservation, bool) {
	for _, observation := range snapshot.Daemons {
		if observation.Local {
			return observation, true
		}
	}
	return ports.BrokerDaemonObservation{}, false
}

// brokerObservationExactTarget resolves one session name to the exact
// lifecycle/name pair the observation publishes. A broken session is refused:
// its identity is known but not attachable, so an explicit attempt would only be
// a guaranteed refusal.
func brokerObservationExactTarget(observation ports.BrokerDaemonObservation, name string) (protocol.ExactSessionTarget, bool) {
	for _, session := range observation.Sessions {
		if session.Name != name || session.State == catalogue.RemoteCatalogSessionBroken {
			continue
		}
		target := protocol.ExactSessionTarget{LifecycleID: session.LifecycleID, SessionName: session.Name}
		if err := target.Validate(); err != nil {
			return protocol.ExactSessionTarget{}, false
		}
		return target, true
	}
	return protocol.ExactSessionTarget{}, false
}

// productionBrokerConnector is every frontend's production broker connector. It
// performs no I/O at construction: Connect connect-or-spawns the per-user
// broker on demand, so a broker that is absent or incompatible is an ordinary
// attempt failure under the supervisor's own backoff instead of a fatal startup
// error. It never dials a daemon and never selects a transport.
//
// It is stateless beyond its connect function: the supervisor owns and closes
// every service it adopts, so the connector keeps no eager connection and no
// close path of its own.
type productionBrokerConnector struct {
	connect func(context.Context) (ports.BrokerService, error)
}

func localBrokerOperationRoute(snapshot ports.BrokerSnapshot) client.BrokerOperationRoute {
	return client.BrokerOperationRoute{
		Epoch:       snapshot.Epoch,
		Destination: ports.BrokerEndpointFence{Local: true},
	}
}

var _ ports.BrokerConnector = (*productionBrokerConnector)(nil)

// newProductionBrokerConnector returns a lazy production connector. The
// connect function is a composition seam for tests; production uses the shared
// connect-or-spawn.
func newProductionBrokerConnector() ports.BrokerConnector {
	return &productionBrokerConnector{connect: func(ctx context.Context) (ports.BrokerService, error) {
		return connectProductionClientBroker(ctx)
	}}
}

// Connect connect-or-spawns one broker connection for the calling attempt,
// including the first one, so every attempt is under the supervisor's retry
// cadence.
func (c *productionBrokerConnector) Connect(ctx context.Context) (ports.BrokerNavigator, error) {
	if c == nil || c.connect == nil {
		return nil, errors.New("broker connector is not configured")
	}
	service, err := c.connect(ctx)
	if err != nil {
		return nil, err
	}
	return service, nil
}

// terminalBrokerSeams are the optional observation callbacks of one terminal
// run. Production supplies none: runBrokerClient reports a failure on the
// terminal itself through the same writer the picker paints with. The terminal
// composition tests substitute every callback to observe the same run's states,
// lifecycle notices, and failures.
type terminalBrokerSeams struct {
	OnState     func(client.State)
	OnLifecycle func(client.LifecycleNotice)
	OnFailure   func(error)
}

// terminalBrokerCallbacks is the composition-root seam producing one terminal
// run's callbacks.
var terminalBrokerCallbacks = func() terminalBrokerSeams { return terminalBrokerSeams{} }

// Composition-root seams for the terminal client. Production supplies the
// production connect-or-spawn, the physical terminal, and the detached local
// creation; tests substitute them so the terminal composition is exercised
// without a production broker process, a real controlling terminal, or a real
// daemon.
var (
	connectProductionClientBroker = connectProductionBroker
	terminalForAttach             = func() ports.Terminal { return term.New() }
	createDetachedTerminalSession = createDetachedLocalSession
)

// terminalAttachmentEnvironment copies the composition-owned process context an
// attachment Hello carries. The supervisor and the broker never inspect the
// process environment themselves.
func terminalAttachmentEnvironment() client.AttachmentEnvironment {
	return client.AttachmentEnvironment{
		TermEnv: os.Getenv("TERM"),
		Cwd:     currentWorkingDirectory(),
		Color:   detectTerminalColor(os.Getenv("TERM"), os.Getenv("COLORTERM"), os.Environ()),
		PID:     uint32(os.Getpid()),
	}
}

// detectTerminalColor derives the color capability from the process
// environment. Explicit TERM/COLORTERM values override env entries.
func detectTerminalColor(termEnv, colorTerm string, env []string) terminalcap.ColorCapabilities {
	detectionEnv := make([]string, 0, len(env)+2)
	detectionEnv = append(detectionEnv, env...)
	detectionEnv = append(detectionEnv, "TERM="+termEnv, "COLORTERM="+colorTerm)
	return terminalcap.Detect(detectionEnv).Color
}

// envColors is the client-side color-mode override. It wins over the
// terminal.colors config key and is read by each client process; the daemon
// never sees it except as the Forced Hello.Color it produces.
const envColors = "VEV_COLORS"

// virtualTerminalColor is the color capability declared by clients whose
// terminal is an in-process RGB-capable VT mirror (the browser terminal and the
// headless UI driver) rather than the gateway process' controlling terminal.
// It is forced so the gateway's own TERM/COLORTERM never downgrades them.
var virtualTerminalColor = terminalcap.ColorCapabilities{Mode: terminalcap.TrueColor, Source: terminalcap.SourceForced}

// virtualTerminalAttachmentEnvironment is terminalAttachmentEnvironment for a
// client that renders into an RGB-capable virtual terminal: it declares forced
// truecolor instead of detecting from the gateway process environment.
func virtualTerminalAttachmentEnvironment() client.AttachmentEnvironment {
	env := terminalAttachmentEnvironment()
	env.Color = virtualTerminalColor
	return env
}

// resolveColorOverride applies the explicit color override on top of the
// detected capability: a valid VEV_COLORS wins over terminal.colors, and
// "auto" at either level means detection. An empty VEV_COLORS is unset, so the
// config value still applies. An invalid VEV_COLORS is reported through log
// and ignored. A forced result carries SourceForced.
func resolveColorOverride(detected terminalcap.ColorCapabilities, envValue string, cfg domain.TerminalConfig, log *slog.Logger) terminalcap.ColorCapabilities {
	if strings.TrimSpace(envValue) != "" {
		mode, auto, err := terminalcap.ParseColorMode(envValue)
		switch {
		case err != nil:
			if log != nil {
				log.Warn("ignoring invalid "+envColors, "value", envValue, "err", err)
			}
		case auto:
			return detected
		default:
			return terminalcap.ColorCapabilities{Mode: mode, Source: terminalcap.SourceForced}
		}
	}
	if cfg.ColorsSet {
		return terminalcap.ColorCapabilities{Mode: cfg.Colors, Source: terminalcap.SourceForced}
	}
	return detected
}

// userTerminalAttachmentEnvironment is terminalAttachmentEnvironment for a
// client whose terminal is the user's real one: the detected color capability
// yields to VEV_COLORS and terminal.colors. The single resolved value feeds
// both the picker and every Hello.
func userTerminalAttachmentEnvironment(log *slog.Logger, cfg domain.TerminalConfig) client.AttachmentEnvironment {
	env := terminalAttachmentEnvironment()
	env.Color = resolveColorOverride(env.Color, os.Getenv(envColors), cfg, log)
	return env
}

// configuredTerminalAttachmentEnvironment loads the user's config and returns
// userTerminalAttachmentEnvironment for it, with the user's echo setting.
func configuredTerminalAttachmentEnvironment(log *slog.Logger) client.AttachmentEnvironment {
	cfg := loadConfigOrDefaults(log, platform.ConfigPath())
	env := userTerminalAttachmentEnvironment(log, cfg.Terminal)
	env.EchoPredict = cfg.Echo.Predict
	env.Glyphs = clientGlyphs(cfg.UI, env.TermEnv)
	env.Agents = &cfg.Agents
	return env
}

// outerTerminalAttachmentEnvironment extends userTerminalAttachmentEnvironment
// for a client that owns a real outer terminal: it probes that terminal once
// and applies the user's keyboard setting. Virtual terminals never probe.
func outerTerminalAttachmentEnvironment(log *slog.Logger) client.AttachmentEnvironment {
	cfg := loadConfigOrDefaults(log, platform.ConfigPath())
	env := userTerminalAttachmentEnvironment(log, cfg.Terminal)
	env.ProbeTerminal = true
	env.KittyKeyboard = cfg.Keyboard.KittyProtocol
	env.EchoPredict = cfg.Echo.Predict
	env.Glyphs = clientGlyphs(cfg.UI, env.TermEnv)
	env.Agents = &cfg.Agents
	return env
}

// clientGlyphs resolves ui.glyphs for this client's own TERM. The daemon
// resolves the same setting from Hello for the bars it renders.
func clientGlyphs(cfg domain.UIConfig, term string) ui.GlyphSet {
	return ui.ResolveGlyphs(cfg.Glyphs, terminalcap.ConsoleTerm(term))
}

// terminalSessionEnvironment captures one LocalCLI process snapshot for
// session creation before NewSupervisor. The supervisor remaps each remote
// request to Remote, so the base provenance stays LocalCLI without branching
// in the app.
func terminalSessionEnvironment() client.SessionEnvironment {
	return client.SessionEnvironment{
		Provenance: client.SessionEnvironmentLocalCLI,
		Env:        append([]string(nil), os.Environ()...),
		Cwd:        currentWorkingDirectory(),
	}
}

func currentWorkingDirectory() string {
	cwd, err := os.Getwd()
	if err != nil {
		return ""
	}
	return cwd
}

//go:build linux

package app

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	muxdaemon "bnema.dev/libnefer/mux/daemon"
	snapcodec "bnema.dev/libnefer/mux/snapshot"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	snapshotstore "bnema.dev/libnefer/mux/snapshot/store"
	vt "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/adapters/clock"
	"bnema.dev/vev/internal/adapters/ipc"
	"bnema.dev/vev/internal/adapters/pty"
	"bnema.dev/vev/internal/adapters/sessionwire"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/persist"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/wire"
	wiremocks "bnema.dev/vev/internal/protocol/wire/mocks"
	"bnema.dev/vev/internal/usecase/daemon"
	"bnema.dev/vev/internal/usecase/recovery"
)

// These integration tests drive the real daemon over a real unix socket with a
// real PTY and the real VT/renderer pipeline. They live in internal/app (which
// is allowed to import adapters) because the layering guard forbids
// internal/usecase from importing internal/adapters, even in tests.

func discardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// startDaemon binds a real listener in a temp dir and serves in the background.
// The returned served channel receives Serve's result exactly once.
func startDaemon(t *testing.T, opts ...daemon.Option) (dir string, served <-chan error) {
	t.Helper()
	return startDaemonInDir(t, filepath.Join(t.TempDir(), "vev"), opts...)
}

func startDaemonInDir(t *testing.T, dir string, opts ...daemon.Option) (string, <-chan error) {
	t.Helper()
	ln, err := ipc.Listen(dir)
	require.NoError(t, err)

	d := daemon.New(pty.NewFactory(), clock.New(), discardLog(), opts...)
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan error, 1)
	go func() { ch <- d.Serve(ctx, sessionwire.NewServerListener(ln)) }()
	t.Cleanup(cancel)
	return dir, ch
}

// pump wires a background Recv pump to a raw transport so tests can await
// envelopes with a timeout (wire.Transport has no read deadline).
type pump struct{ ch chan wire.Envelope }

func recvPump(tr wire.Transport) *pump {
	p := &pump{ch: make(chan wire.Envelope, 128)}
	go func() {
		for {
			f, err := tr.Recv()
			if err != nil {
				close(p.ch)
				return
			}
			p.ch <- f
		}
	}()
	return p
}

// typedPump wires a background ReceiveServer pump to a typed client connection
// so tests can await semantic messages with a timeout.
type typedPump struct{ ch chan protocol.ServerMessage }

func recvTypedPump(conn ports.ClientConnection) *typedPump {
	p := &typedPump{ch: make(chan protocol.ServerMessage, 128)}
	go func() {
		for {
			message, err := conn.ReceiveServer()
			if err != nil {
				close(p.ch)
				return
			}
			p.ch <- message
		}
	}()
	return p
}

// attach dials, handshakes, and returns the typed client connection plus its
// semantic message pump.
func attach(t *testing.T, dir string, intent uint8, name string, sz domain.Size) (ports.ClientConnection, *typedPump) {
	t.Helper()
	return attachWithEnvironment(t, dir, intent, name, sz, nil)
}

// attachWithEnvironment uses real I/O; its waits are wall-clock bounded.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func attachWithEnvironment(t *testing.T, dir string, intent uint8, name string, sz domain.Size, env []string) (ports.ClientConnection, *typedPump) {
	t.Helper()
	raw, err := ipc.DialContext(context.Background(), dir)
	require.NoError(t, err)
	conn := sessionwire.NewClientConnection(raw)
	hello := protocol.Hello{Version: protocol.Version, Intent: intent, Name: name, Size: sz, TermEnv: "xterm-256color", Color: terminalcap.ColorCapabilities{Mode: terminalcap.TrueColor, Source: terminalcap.SourceDeclared}, Env: env}
	require.NoError(t, conn.SendClient(hello))
	p := recvTypedPump(conn)
	select {
	case message, ok := <-p.ch:
		require.True(t, ok, "connection closed before welcome")
		require.IsType(t, protocol.Welcome{}, message)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for welcome")
	}
	return conn, p
}

func listRemoteSessions(t *testing.T, dir string) protocol.Sessions {
	t.Helper()
	raw, err := ipc.DialContext(context.Background(), dir)
	require.NoError(t, err)
	conn := sessionwire.NewClientConnection(raw)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SendClient(protocol.List{}))
	message, err := conn.ReceiveServer()
	require.NoError(t, err)
	sessions, ok := message.(protocol.Sessions)
	require.True(t, ok, "expected session listing, got %T", message)
	return sessions
}

func killAll(dir string) error {
	return requestKill(dir, protocol.KillAll)
}

func killDaemon(dir string) error {
	return requestKill(dir, protocol.KillDaemon)
}

// nextKillRequestID allocates a unique nonzero correlation ID for one control
// request, matching the production caller contract.
var killRequestSeq atomic.Uint64

func nextKillRequestID() uint64 { return killRequestSeq.Add(1) }

// killNamedSession deletes one named live or stopped session over the control
// connection, using the same wire scope the client sends for `kill -s NAME`.
// It sends a unique RequestID and consumes the matching KillResult: a failed
// outcome is an error, and a close without a result is never read as success.
func killNamedSession(dir, name string) error {
	return controlKill(dir, protocol.KillScope(protocol.KillSession), name)
}

func requestKill(dir string, scope protocol.KillScope) error {
	return controlKill(dir, scope, "")
}

func controlKill(dir string, scope protocol.KillScope, name string) error {
	raw, err := ipc.DialContext(context.Background(), dir)
	if err != nil {
		return err
	}
	conn := sessionwire.NewClientConnection(raw)
	defer func() { _ = conn.Close() }()
	requestID := nextKillRequestID()
	if err := conn.SendClient(protocol.Kill{RequestID: requestID, Scope: scope, Name: name}); err != nil {
		return err
	}
	result, err := awaitKillResult(conn, requestID, daemonStopTimeout)
	if err != nil {
		return err
	}
	switch result.Outcome {
	case protocol.KillSucceeded:
		return nil
	case protocol.KillFailed:
		return fmt.Errorf("kill failed: %s", result.Text)
	default:
		return fmt.Errorf("kill outcome unknown: %s", result.Text)
	}
}

// awaitKillResult reads one correlated KillResult with a bounded timeout. A
// close, a wrong type, or a mismatched RequestID is a definite error rather
// than an inferred success, so a lost result is never reported as a kill.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func awaitKillResult(conn ports.ClientConnection, requestID uint64, timeout time.Duration) (protocol.KillResult, error) {
	type result struct {
		message protocol.ServerMessage
		err     error
	}
	received := make(chan result, 1)
	go func() {
		message, err := conn.ReceiveServer()
		received <- result{message: message, err: err}
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var reply result
	select {
	case reply = <-received:
	case <-timer.C:
		_ = conn.Close()
		reply = <-received
		return protocol.KillResult{}, errors.Join(context.DeadlineExceeded, reply.err)
	}
	if reply.err != nil {
		return protocol.KillResult{}, reply.err
	}
	killResult, ok := reply.message.(protocol.KillResult)
	if !ok {
		return protocol.KillResult{}, fmt.Errorf("unexpected reply %T to kill", reply.message)
	}
	if killResult.RequestID != requestID {
		return protocol.KillResult{}, fmt.Errorf("kill result request id %d, want %d", killResult.RequestID, requestID)
	}
	return killResult, nil
}

// newBlockingClientConnection parks ReceiveServer until Close, so a test can
// prove the bounded await returns on timeout rather than hanging.
func newBlockingClientConnection(t *testing.T) *portsmocks.MockClientConnection {
	t.Helper()
	closed := make(chan struct{})
	var once sync.Once
	conn := portsmocks.NewMockClientConnection(t)
	conn.EXPECT().SendClient(mock.Anything).Return(nil).Maybe()
	conn.EXPECT().ReceiveServer().RunAndReturn(func() (protocol.ServerMessage, error) {
		<-closed
		return nil, io.ErrClosedPipe
	}).Maybe()
	conn.EXPECT().Capabilities().Return(protocol.ConnectionCapabilities{}).Maybe()
	conn.EXPECT().LinkState().Return(ports.LinkState(0)).Maybe()
	conn.EXPECT().LinkEvents().Return(nil).Maybe()
	conn.EXPECT().Close().RunAndReturn(func() error {
		once.Do(func() { close(closed) })
		return nil
	}).Maybe()
	return conn
}

// TestAwaitKillResultTimesOut proves the bounded result await reports a timeout
// (never a silent success) and closes the exact connection when no
// KillResult arrives.
func TestAwaitKillResultTimesOut(t *testing.T) {
	conn := newBlockingClientConnection(t)
	_, err := awaitKillResult(conn, 1, 10*time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

// TestAwaitKillResultRejectsUncorrelatedReply proves a reply of the wrong type
// or with a mismatched RequestID is a definite error, so a lost or stale result
// is never mistaken for this request's success.
func TestAwaitKillResultRejectsUncorrelatedReply(t *testing.T) {
	tests := []struct {
		name  string
		reply protocol.ServerMessage
	}{
		{name: "wrong type", reply: protocol.Pong{}},
		{name: "wrong request id", reply: protocol.KillResult{RequestID: 9, Outcome: protocol.KillSucceeded}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := newScriptedKillReplyConnection(t, tt.reply)
			_, err := awaitKillResult(conn, 1, time.Second)
			require.Error(t, err)
		})
	}
}

// newScriptedKillReplyConnection returns exactly one canned server message,
// then EOF.
func newScriptedKillReplyConnection(t *testing.T, reply protocol.ServerMessage) *portsmocks.MockClientConnection {
	t.Helper()
	conn := portsmocks.NewMockClientConnection(t)
	conn.EXPECT().SendClient(mock.Anything).Return(nil).Maybe()
	conn.EXPECT().ReceiveServer().RunAndReturn(func() (protocol.ServerMessage, error) {
		if reply == nil {
			return nil, io.EOF
		}
		message := reply
		reply = nil
		return message, nil
	}).Maybe()
	conn.EXPECT().Capabilities().Return(protocol.ConnectionCapabilities{}).Maybe()
	conn.EXPECT().LinkState().Return(ports.LinkState(0)).Maybe()
	conn.EXPECT().LinkEvents().Return(nil).Maybe()
	conn.EXPECT().Close().Return(nil).Maybe()
	return conn
}

// mustHelloBytes encodes a minimal valid Hello for first-frame shape probes.
func mustHelloBytes() []byte {
	raw, err := sessionwire.EncodeClientMessage(protocol.Hello{
		Version: protocol.Version, Size: domain.Size{Cols: 80, Rows: 24},
	})
	if err != nil {
		panic(err)
	}
	return raw
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_MalformedCommandPreservesVersionAndRequestID(t *testing.T) {
	versionMismatch, err := sessionwire.EncodeClientMessage(protocol.CommandRequest{
		Version: protocol.Version + 1, RequestID: 42, Slug: "list-sessions",
	})
	require.NoError(t, err)
	valid, err := sessionwire.EncodeClientMessage(protocol.CommandRequest{
		Version: protocol.Version, RequestID: 43, Slug: "list-sessions",
	})
	require.NoError(t, err)

	tests := []struct {
		name    string
		payload []byte
		want    protocol.ServerMessage
	}{
		{
			name:    "incompatible version",
			payload: versionMismatch,
			want:    &protocol.CommandResult{Outcome: protocol.CommandFailed, RequestID: 42, Code: protocol.ErrVersionMismatch, Text: "protocol version mismatch"},
		},
		{
			// A single zero byte carries no recoverable envelope tag:
			// the daemon answers the generic hello error.
			name:    "truncated version prefix",
			payload: []byte{0},
			want:    &protocol.ErrorMsg{Code: protocol.ErrInternal, Text: "expected hello"},
		},
		{
			// Scan-level trailing garbage on a one-shot command
			// connection carries no recoverable request: the daemon
			// logs the rejection and closes without a typed refusal,
			// so the client observes EOF.
			name:    "trailing garbage closes without refusal",
			payload: append(append([]byte(nil), valid...), 0xff),
		},
		{
			// A decodable Hello with trailing garbage fails semantic
			// validation after scanning: it is neither a command nor a
			// well-formed attach, so the daemon answers the hello
			// refusal before closing.
			name:    "hello-shaped trailing garbage replies hello error",
			payload: append(append([]byte(nil), mustHelloBytes()...), 0xff),
			want:    &protocol.ErrorMsg{Code: protocol.ErrInternal, Text: "malformed hello"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir, _ := startDaemon(t)
			raw, err := ipc.DialContext(context.Background(), dir)
			require.NoError(t, err)
			defer func() { _ = raw.Close() }()

			preambleRequest, err := sessionwire.EncodePreambleRequestForTest()
			require.NoError(t, err)
			require.NoError(t, raw.Send(wire.Envelope{Payload: preambleRequest}))
			response, err := raw.Recv()
			require.NoError(t, err)
			require.True(t, sessionwire.DecodePreambleAcceptanceForTest(response.Payload))

			require.NoError(t, raw.Send(wire.Envelope{Payload: tt.payload}))
			frame, err := raw.Recv()
			if tt.want == nil {
				require.ErrorIs(t, err, io.EOF)
				return
			}
			require.NoError(t, err)
			message, err := sessionwire.DecodeServerEnvelope(frame.Payload)
			require.NoError(t, err)
			switch want := tt.want.(type) {
			case *protocol.CommandResult:
				result, ok := message.(protocol.CommandResult)
				require.True(t, ok, "expected command result, got %T", message)
				require.Equal(t, *want, result)
			case *protocol.ErrorMsg:
				reply, ok := message.(protocol.ErrorMsg)
				require.True(t, ok, "expected error reply, got %T", message)
				require.Equal(t, *want, reply)
			default:
				t.Fatalf("unsupported want type %T", tt.want)
			}
		})
	}
}

// awaitText decodes MsgOutput frames into a fresh VT screen and returns once
// the reconstructed grid contains want.
func awaitText(t *testing.T, p *typedPump, sz domain.Size, want string) {
	t.Helper()
	_ = awaitScreenText(t, p, sz, want)
}

// requireListedAfterRestart asserts that every wanted named session is listed,
// in name order, as a healthy durable session. A restarted daemon restores
// named sessions in the background, publishing each one atomically from the
// stopped registry (SessionDown) to the live one (SessionUp), so a listing taken
// right after startup legitimately observes either state per session. Only
// SessionBroken, a missing name, or an unexpected extra name is a failure.
func requireListedAfterRestart(t *testing.T, sessions []protocol.SessionInfo, names ...string) {
	t.Helper()
	got := make([]string, 0, len(sessions))
	for _, info := range sessions {
		got = append(got, info.Name)
		require.Contains(t, []protocol.SessionState{protocol.SessionDown, protocol.SessionUp}, info.State,
			"session %q must be stopped or restored, not broken", info.Name)
		require.False(t, info.Ephemeral, "session %q must be a durable named session", info.Name)
		require.False(t, info.Attached, "session %q has no client after restart", info.Name)
	}
	require.Equal(t, names, got)
}

// awaitDetached consumes typed messages until the daemon signals the session's
// end with the expected Detached reason, ignoring interleaved Output frames.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func awaitDetached(t *testing.T, p *typedPump, reason uint8) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case message, ok := <-p.ch:
			if !ok {
				t.Fatal("connection closed before Detached")
			}
			if detached, ok := message.(protocol.Detached); ok {
				require.Equal(t, reason, detached.Reason)
				return
			}
		case <-timeout:
			t.Fatal("timed out waiting for Detached")
		}
	}
}

// awaitScreenText is like awaitText, but returns the reconstructed screen text
// at the point the wanted text appears so callers can make additional checks.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func awaitScreenText(t *testing.T, p *typedPump, sz domain.Size, want string) string {
	t.Helper()
	screen := vt.NewScreen(sz.Cols, sz.Rows)
	timeout := time.After(5 * time.Second)
	for {
		select {
		case message, ok := <-p.ch:
			if !ok {
				t.Fatalf("connection closed before %q appeared; screen=%q", want, screenText(screen))
			}
			if output, ok := message.(protocol.Output); ok {
				screen.Write(output.Data)
				text := screenText(screen)
				if strings.Contains(text, want) {
					return text
				}
			}
		case <-timeout:
			t.Fatalf("timed out waiting for %q; screen=%q", want, screenText(screen))
		}
	}
}

// assertNoTextAfterInput uses real I/O; its waits are wall-clock bounded.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func assertNoTextAfterInput(t *testing.T, p *typedPump, sz domain.Size, absent string) {
	t.Helper()
	screen := vt.NewScreen(sz.Cols, sz.Rows)
	timeout := time.After(300 * time.Millisecond)
	for {
		select {
		case message, ok := <-p.ch:
			if !ok {
				return
			}
			if output, ok := message.(protocol.Output); ok {
				screen.Write(output.Data)
				require.NotContains(t, screenText(screen), absent)
			}
		case <-timeout:
			return
		}
	}
}

func screenText(s *vt.Screen) string {
	var b strings.Builder
	for y := range s.Rows() {
		for x := range s.Columns() {
			r := s.Cell(x, y).Rune
			if r == 0 {
				r = ' '
			}
			b.WriteRune(r)
		}
	}
	return b.String()
}

func shellFixture(t *testing.T, label string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "shell")
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\nprintf 'SHELL_COMMAND="+label+"\\n'\nexec /bin/sh\n"), 0o700))
	return path
}

func assertChildEnvironment(t *testing.T, tr ports.ClientConnection, p *typedPump, sz domain.Size, wantTestEnv, wantShell, wantRuntimeDir, wantWayland string) {
	t.Helper()
	command := "printf '\\033[2J\\033[H'; printf 'VEV_TEST_ENV=%s SHELL=%s XDG_RUNTIME_DIR=%s WAYLAND_DISPLAY=%s TERM=%s COLORTERM=%s TERM_PROGRAM=%s VEV_PREFIX=%.24s\\n' \"$VEV_TEST_ENV\" \"${SHELL##*/}\" \"$XDG_RUNTIME_DIR\" \"$WAYLAND_DISPLAY\" \"$TERM\" \"$COLORTERM\" \"$TERM_PROGRAM\" \"$VEV\"\n"
	require.NoError(t, tr.SendClient(protocol.Input{Data: []byte(command)}))
	text := awaitScreenText(t, p, sz, "TERM_PROGRAM=vev")
	// The concrete PTY adapter selects the profile from host terminfo. Exact
	// direct/fallback behavior is covered by the adapter's hermetic tests.
	require.Regexp(t, `TERM=xterm-(direct|256color)\s`, text)
	for _, want := range []string{
		"VEV_TEST_ENV=" + wantTestEnv,
		"SHELL=" + filepath.Base(wantShell),
		"XDG_RUNTIME_DIR=" + wantRuntimeDir,
		"WAYLAND_DISPLAY=" + wantWayland,
		"COLORTERM=truecolor",
		"TERM_PROGRAM=vev",
		"VEV_PREFIX=session=environment,tab=",
	} {
		require.Contains(t, text, want)
	}
}

// displayShellFixture names each shell after the WAYLAND_DISPLAY it started
// with, so a test can tell which session-bound environment a PTY received.
func displayShellFixture(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "shell")
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\nprintf 'SHELL_COMMAND=%s\\n' \"${WAYLAND_DISPLAY#wayland-}\"\nexec /bin/sh\n"), 0o700))
	return path
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_AttachEnvironmentRefreshesFuturePTYChildren(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	dir, _ := startDaemon(t)
	firstShell := displayShellFixture(t)
	secondShell := shellFixture(t, "second")
	firstEnv := []string{
		"VEV_TEST_ENV=first", "SHELL=" + firstShell, "XDG_RUNTIME_DIR=/run/first", "WAYLAND_DISPLAY=wayland-first",
		"TERM=client", "COLORTERM=client", "TERM_PROGRAM=client", "VEV=client",
	}

	tr1, p1 := attachWithEnvironment(t, dir, protocol.IntentNew, "environment", sz, firstEnv)
	defer func() { _ = tr1.Close() }()
	awaitText(t, p1, sz, "SHELL_COMMAND=first")
	assertChildEnvironment(t, tr1, p1, sz, "first", firstShell, "/run/first", "wayland-first")

	secondEnv := []string{
		"VEV_TEST_ENV=second", "SHELL=" + secondShell, "XDG_RUNTIME_DIR=/run/second", "WAYLAND_DISPLAY=wayland-second",
		"TERM=client", "COLORTERM=client", "TERM_PROGRAM=client", "VEV=client",
	}
	tr2, p2 := attachWithEnvironment(t, dir, protocol.IntentAttach, "environment", sz, secondEnv)
	defer func() { _ = tr2.Close() }()

	// The first shell was already running, so it retains its original environment.
	assertChildEnvironment(t, tr2, p2, sz, "first", firstShell, "/run/first", "wayland-first")

	require.NoError(t, tr2.SendClient(protocol.Input{Data: []byte("\x1b ")}))
	awaitText(t, p2, sz, "Commands")
	require.NoError(t, tr2.SendClient(protocol.Input{Data: []byte("CNT\r")}))
	// The new tab keeps the creator's shell and ordinary variables; only the
	// session-bound desktop variables follow the latest attach.
	awaitText(t, p2, sz, "SHELL_COMMAND=second")
	assertChildEnvironment(t, tr2, p2, sz, "first", firstShell, "/run/second", "wayland-second")
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_TwoAttachmentsReceiveSharedMutationPTYOutput(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	dir, _ := startDaemon(t)
	const sharedOutput = "SECOND_SHARED_PTY_OUTPUT"
	// The session keeps its creator's SHELL, so one script serves both tabs and
	// gates only the PTY opened after the second attach refreshed the display.
	firstShell := filepath.Join(t.TempDir(), "shell")
	require.NoError(t, os.WriteFile(firstShell, []byte("#!/bin/sh\nif [ \"$WAYLAND_DISPLAY\" = wayland-second ]; then\nprintf 'SHELL_COMMAND=second\\n'\nIFS= read -r _\nprintf '"+sharedOutput+"\\n'\nelse\nprintf 'SHELL_COMMAND=first\\n'\nfi\nexec /bin/sh\n"), 0o700))
	secondShell := shellFixture(t, "unused")
	firstEnv := []string{
		"VEV_TEST_ENV=first", "SHELL=" + firstShell, "XDG_RUNTIME_DIR=/run/first", "WAYLAND_DISPLAY=wayland-first",
		"TERM=client", "COLORTERM=client", "TERM_PROGRAM=client", "VEV=client",
	}
	tr1, p1 := attachWithEnvironment(t, dir, protocol.IntentNew, "environment", sz, firstEnv)
	defer func() { _ = tr1.Close() }()
	awaitText(t, p1, sz, "SHELL_COMMAND=first")
	assertChildEnvironment(t, tr1, p1, sz, "first", firstShell, "/run/first", "wayland-first")

	secondEnv := []string{
		"VEV_TEST_ENV=second", "SHELL=" + secondShell, "XDG_RUNTIME_DIR=/run/second", "WAYLAND_DISPLAY=wayland-second",
		"TERM=client", "COLORTERM=client", "TERM_PROGRAM=client", "VEV=client",
	}
	tr2, p2 := attachWithEnvironment(t, dir, protocol.IntentAttach, "environment", sz, secondEnv)
	defer func() { _ = tr2.Close() }()
	assertChildEnvironment(t, tr2, p2, sz, "first", firstShell, "/run/first", "wayland-first")

	// The second attachment mutates shared tab state. Its newly opened PTY must
	// also be rendered to that attachment, not only to the coordinator primary.
	require.NoError(t, tr2.SendClient(protocol.Input{Data: []byte("\x1b ")}))
	awaitText(t, p2, sz, "Commands")
	require.NoError(t, tr2.SendClient(protocol.Input{Data: []byte("CNT\r")}))
	awaitText(t, p2, sz, "SHELL_COMMAND=second")

	// Each attachment owns its selected tab. Move the first attachment to the
	// new PTY before releasing its gate, so the fresh PTY output must reach both
	// views rather than only being recovered by a later first paint.
	require.NoError(t, tr1.SendClient(protocol.Input{Data: []byte("\x1b2")}))
	awaitText(t, p1, sz, "SHELL_COMMAND=second")
	require.NoError(t, tr1.SendClient(protocol.Input{Data: []byte("go\n")}))
	awaitText(t, p2, sz, sharedOutput)
	awaitText(t, p1, sz, sharedOutput)
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_AttachFirstOutput(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	dir, _ := startDaemon(t, daemon.WithShell("/bin/sh", []string{"-c", "printf HELLO; sleep 30"}))

	tr, p := attach(t, dir, protocol.IntentEphemeral, "", sz)
	defer func() { _ = tr.Close() }()

	awaitText(t, p, sz, "HELLO")
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_InputRoundtrip(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	dir, _ := startDaemon(t, daemon.WithShell("/bin/cat", nil))

	tr, p := attach(t, dir, protocol.IntentEphemeral, "", sz)
	defer func() { _ = tr.Close() }()

	require.NoError(t, tr.SendClient(protocol.Input{Data: []byte("PINGPONG\n")}))
	awaitText(t, p, sz, "PINGPONG")
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_CommandPaletteCreatesTab(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	dir, _ := startDaemon(t, daemon.WithShell("/bin/sh", []string{"-c", "printf READY; sleep 30"}))

	tr, p := attach(t, dir, protocol.IntentEphemeral, "", sz)
	defer func() { _ = tr.Close() }()
	awaitText(t, p, sz, "READY")

	require.NoError(t, tr.SendClient(protocol.Input{Data: []byte("\x1b ")}))
	awaitText(t, p, sz, "Commands")

	require.NoError(t, tr.SendClient(protocol.Input{Data: []byte("CNT\r")}))
	// Tab labels are enriched with the focused pane's title; with no process
	// inspector wired in this test, that title falls back to the shell's
	// basename ("sh").
	text := awaitScreenText(t, p, sz, " 1 (sh)  2 (sh) ")
	require.Contains(t, text, " 1 (sh)  2 (sh) ")
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_CommandPaletteRenamesEphemeralSession(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	dir, _ := startDaemon(t, daemon.WithShell("/bin/sh", []string{"-c", "printf READY; sleep 30"}))

	tr, p := attach(t, dir, protocol.IntentEphemeral, "", sz)
	defer func() { _ = tr.Close() }()
	text := awaitScreenText(t, p, sz, "READY")
	require.Contains(t, text, " 0* ")

	require.NoError(t, tr.SendClient(protocol.Input{Data: []byte("\x1b ")}))
	awaitText(t, p, sz, "Commands")

	require.NoError(t, tr.SendClient(protocol.Input{Data: []byte("RNS\r")}))
	awaitText(t, p, sz, "Rename session")

	require.NoError(t, tr.SendClient(protocol.Input{Data: []byte("\x7fwork\r")}))
	text = awaitScreenText(t, p, sz, " work ")
	require.NotContains(t, text, "work*")

	listRaw, err := ipc.DialContext(context.Background(), dir)
	require.NoError(t, err)
	listTr := sessionwire.NewClientConnection(listRaw)
	defer func() { _ = listTr.Close() }()
	require.NoError(t, listTr.SendClient(protocol.List{}))
	message, err := listTr.ReceiveServer()
	require.NoError(t, err)
	sessions, ok := message.(protocol.Sessions)
	require.True(t, ok, "expected session listing, got %T", message)
	require.NotEmpty(t, sessions.Sessions)
	require.Equal(t, "work", sessions.Sessions[0].Name)
	require.False(t, sessions.Sessions[0].Ephemeral)
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_AltCWithoutPaletteDoesNotCreateTab(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	dir, _ := startDaemon(t, daemon.WithShell("/bin/sh", []string{"-c", "printf READY; sleep 30"}))

	tr, p := attach(t, dir, protocol.IntentEphemeral, "", sz)
	defer func() { _ = tr.Close() }()
	text := awaitScreenText(t, p, sz, "READY")
	require.NotContains(t, text, " 1  2 ")

	require.NoError(t, tr.SendClient(protocol.Input{Data: []byte("\x1bc")}))
	assertNoTextAfterInput(t, p, sz, " 1  2 ")
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_EphemeralSurvivesDetachAndReattaches(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	dir, served := startDaemon(t, daemon.WithShell("/bin/sh", []string{"-c", "printf MARKER; sleep 30"}))

	tr1, p1 := attach(t, dir, protocol.IntentEphemeral, "", sz)
	awaitText(t, p1, sz, "MARKER")
	require.NoError(t, tr1.Close())

	select {
	case err := <-served:
		t.Fatalf("daemon shut down while an ephemeral session was alive: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	tr2, p2 := attach(t, dir, protocol.IntentAttach, "0", sz)
	defer func() { _ = tr2.Close() }()
	awaitText(t, p2, sz, "MARKER")

	// An ephemeral session's daemon is ended only by the explicit daemon stop.
	require.NoError(t, killDaemon(dir))
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop after a daemon stop request")
	}
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_EphemeralNotListedAfterDaemonRestart(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	stateRoot, runtimeRoot := t.TempDir(), t.TempDir()
	t.Setenv("XDG_STATE_HOME", stateRoot)
	t.Setenv("XDG_RUNTIME_DIR", runtimeRoot)
	dir := ipc.SocketDir()

	_, served := startDaemonInDir(t, dir, daemon.WithShell("/bin/sh", []string{"-c", "printf TEMP; sleep 30"}))
	tr, p := attach(t, dir, protocol.IntentEphemeral, "", sz)
	awaitText(t, p, sz, "TEMP")
	require.NoError(t, tr.Close())

	// An ephemeral session lives only while its daemon does; the explicit daemon
	// stop over the typed control wire ends that daemon.
	require.NoError(t, killDaemon(dir))
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop after a daemon stop request")
	}

	_, served2 := startDaemonInDir(t, dir, daemon.WithShell("/bin/sh", []string{"-c", "sleep 30"}))
	sessions := listRemoteSessions(t, dir)
	require.Empty(t, sessions.Sessions)

	require.NoError(t, killDaemon(dir))
	select {
	case err := <-served2:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("restarted daemon did not stop after a daemon stop request")
	}
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_KillDaemonPreservesMultipleNamedSessions(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	stateDir := filepath.Join(t.TempDir(), "state")
	dir := filepath.Join(t.TempDir(), "runtime")
	repository, err := snapshotstore.New(filepath.Join(stateDir, "snapshots"), slog.Default())
	require.NoError(t, err)

	start := func() <-chan error {
		opened, err := persist.OpenOrCreate(stateDir)
		require.NoError(t, err)
		coordinator := recovery.NewCoordinator(opened.Catalogue, repository, rand.Reader)
		_, served := startDaemonInDir(t, dir,
			daemon.WithShell("/bin/sh", []string{"-c", "sleep 30"}),
			daemon.WithCatalogue(opened.Catalogue, opened.Records),
			daemon.WithSnapshotRepository(repository),
			daemon.WithRecoveryCoordinator(coordinator),
		)
		return served
	}

	served := start()
	first, _ := attach(t, dir, protocol.IntentNew, "alpha", sz)
	require.NoError(t, first.Close())
	second, _ := attach(t, dir, protocol.IntentNew, "beta", sz)
	require.NoError(t, second.Close())

	require.NoError(t, killDaemon(dir))
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop")
	}

	served = start()
	requireListedAfterRestart(t, listRemoteSessions(t, dir).Sessions, "alpha", "beta")

	// Kill-all purges every durable record but leaves this daemon serving.
	require.NoError(t, killAll(dir))
	require.Empty(t, listRemoteSessions(t, dir).Sessions)
	select {
	case err := <-served:
		t.Fatalf("kill-all stopped the restarted daemon: %v", err)
	default:
	}
	require.NoError(t, killDaemon(dir))
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("restarted daemon did not stop after a daemon stop request")
	}

	served = start()
	require.Empty(t, listRemoteSessions(t, dir).Sessions)
	require.NoError(t, killDaemon(dir))
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("empty daemon did not stop")
	}
}

// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_NamedSurvivesReattach(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	dir, served := startDaemon(t, daemon.WithShell("/bin/sh", []string{"-c", "printf MARKER; sleep 30"}))

	tr1, p1 := attach(t, dir, protocol.IntentNew, "work", sz)
	awaitText(t, p1, sz, "MARKER")

	// Detach: a named session must survive.
	require.NoError(t, tr1.Close())

	// Daemon must still be running (session alive).
	select {
	case err := <-served:
		t.Fatalf("daemon shut down while a named session was alive: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	// Re-attach: the first paint must reproduce the retained screen state.
	tr2, p2 := attach(t, dir, protocol.IntentAttach, "work", sz)
	defer func() { _ = tr2.Close() }()
	awaitText(t, p2, sz, "MARKER")
}

// TestIntegration_NamedSessionLastRemovalKeepsDaemonServing is the P4.1
// app-level contract (P4.1 review GO-003): a named session killed as the last
// registry entry is removed without stopping Serve, and the same daemon process
// accepts the same name again. It runs over the real socket, PTY, and
// catalogue/recovery/snapshot persistence the production composition installs.
// A named session's final live removal is a durable purge, so the re-attached
// name carries a fresh persisted incarnation rather than resuming the deleted
// one.
// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_NamedSessionLastRemovalKeepsDaemonServing(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	stateDir := filepath.Join(t.TempDir(), "state")
	dir := filepath.Join(t.TempDir(), "runtime")
	repository, err := snapshotstore.New(filepath.Join(stateDir, "snapshots"), slog.Default())
	require.NoError(t, err)
	opened, err := persist.OpenOrCreate(stateDir)
	require.NoError(t, err)
	coordinator := recovery.NewCoordinator(opened.Catalogue, repository, rand.Reader)

	_, served := startDaemonInDir(t, dir,
		daemon.WithShell("/bin/cat", nil),
		daemon.WithCatalogue(opened.Catalogue, opened.Records),
		daemon.WithSnapshotRepository(repository),
		daemon.WithRecoveryCoordinator(coordinator),
	)

	first, p1 := attach(t, dir, protocol.IntentNew, "work", sz)
	require.NoError(t, first.SendClient(protocol.Input{Data: []byte("ping\n")}))
	awaitText(t, p1, sz, "ping")
	firstRecord, ok, err := opened.Catalogue.Record("work")
	require.NoError(t, err)
	require.True(t, ok, "a live named session must own a durable record")

	// End it as the last session: the registry empties, but that is not daemon
	// shutdown in the P4.1 model.
	require.NoError(t, killNamedSession(dir, "work"))
	awaitDetached(t, p1, protocol.ReasonSessionKilled)
	// The daemon is reached only through a listing request and publishes no
	// event, so this polls.
	require.True(t, pollUntil(5*time.Second, func() bool { return len(listRemoteSessions(t, dir).Sessions) == 0 }),
		"session was not removed")
	select {
	case err := <-served:
		t.Fatalf("Serve stopped after the last session was removed: %v", err)
	default:
	}
	_, ok, err = opened.Catalogue.Record("work")
	require.NoError(t, err)
	require.False(t, ok, "final live removal purges the durable record")

	// The same daemon process accepts the same name again and can still serve a
	// fresh terminal operation.
	second, p2 := attach(t, dir, protocol.IntentNew, "work", sz)
	require.NoError(t, second.SendClient(protocol.Input{Data: []byte("pong\n")}))
	awaitText(t, p2, sz, "pong")
	sessions := listRemoteSessions(t, dir).Sessions
	require.Len(t, sessions, 1)
	require.Equal(t, "work", sessions[0].Name)
	require.Equal(t, protocol.SessionUp, sessions[0].State)
	secondRecord, ok, err := opened.Catalogue.Record("work")
	require.NoError(t, err)
	require.True(t, ok, "re-attached named session must persist its identity")
	require.NotEqual(t, firstRecord.IncarnationID, secondRecord.IncarnationID,
		"a re-created name must not reuse the purged incarnation")

	require.NoError(t, second.Close())
	require.NoError(t, killDaemon(dir))
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop after a daemon stop request")
	}
}

// TestIntegration_NamedSessionRestoresPersistedIdentity proves a stopped named
// session is restored inside the daemon process that is already serving it,
// keeping its exact persisted identity. The seed daemon stops while holding the
// session as its only registry entry, which preserves it as stopped authority;
// the daemon under test then resumes it over a real socket with the production
// catalogue/recovery/snapshot options and serves a fresh operation.
// real I/O: real unix-socket broker/daemon stack.
func TestIntegration_NamedSessionRestoresPersistedIdentity(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	stateDir := filepath.Join(t.TempDir(), "state")
	repository, err := snapshotstore.New(filepath.Join(stateDir, "snapshots"), slog.Default())
	require.NoError(t, err)
	name := publishRestorableCheckpoint(t, stateDir, repository)

	opened, err := persist.OpenOrCreate(stateDir)
	require.NoError(t, err)
	stopped, ok, err := opened.Catalogue.Record(name)
	require.NoError(t, err)
	require.True(t, ok, "stopped named session must keep its durable record")
	require.NotNil(t, stopped.Committed, "stopped named session must keep its committed checkpoint")

	dir := filepath.Join(t.TempDir(), "runtime")
	coordinator := recovery.NewCoordinator(opened.Catalogue, repository, rand.Reader)
	_, served := startDaemonInDir(t, dir,
		daemon.WithShell("/bin/cat", nil),
		daemon.WithCatalogue(opened.Catalogue, opened.Records),
		daemon.WithSnapshotRepository(repository),
		daemon.WithRecoveryCoordinator(coordinator),
	)
	requireListedAfterRestart(t, listRemoteSessions(t, dir).Sessions, name)
	select {
	case err := <-served:
		t.Fatalf("Serve stopped before the restore: %v", err)
	default:
	}

	conn, p := attach(t, dir, protocol.IntentAttach, name, sz)
	require.NoError(t, conn.SendClient(protocol.Input{Data: []byte("revived\n")}))
	awaitText(t, p, sz, "revived")
	// The daemon is reached only through a listing request and publishes no
	// event, so this polls.
	require.True(t, pollUntil(5*time.Second, func() bool {
		sessions := listRemoteSessions(t, dir).Sessions
		return len(sessions) == 1 && sessions[0].State == protocol.SessionUp
	}), "named session was not restored")

	restored, ok, err := opened.Catalogue.Record(name)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, stopped.IncarnationID, restored.IncarnationID,
		"restore must retain the persisted incarnation")
	require.Equal(t, stopped.CreatedAt, restored.CreatedAt,
		"restore must retain the persisted lifecycle timestamp")

	require.NoError(t, conn.Close())
	select {
	case err := <-served:
		t.Fatalf("Serve stopped while the restored session was live: %v", err)
	default:
	}
	require.NoError(t, killDaemon(dir))
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop after a daemon stop request")
	}
}

// real I/O: real flock lifecycle locks.
func TestMultipleClientsOneLifecycleOwner(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "runtime")
	owner, err := muxdaemon.TryAcquire(lifetimeLockPath(dir))
	require.NoError(t, err)

	ready := make(chan struct{})
	transport := wiremocks.NewMockTransport(t)
	transport.EXPECT().Send(mock.Anything).Return(nil).Maybe()
	transport.EXPECT().Recv().Return(wire.Envelope{}, io.EOF).Maybe()
	transport.EXPECT().Close().Return(nil).Maybe()
	// Every refused dial is an observable retry: the clients keep waiting on the
	// held lifecycle instead of spawning, so the test waits for retries, not time.
	const retriesBeforeRelease = 16
	refused := make(chan struct{}, retriesBeforeRelease)
	dial := func(context.Context, string) (wire.Transport, error) {
		select {
		case <-ready:
			return transport, nil
		default:
			select {
			case refused <- struct{}{}:
			default:
			}
			return nil, os.ErrNotExist
		}
	}
	var spawns atomic.Int32
	cfg := muxdaemon.Backoff{Initial: time.Millisecond, Max: 2 * time.Millisecond, Total: time.Second}

	const clients = 4
	errs := make(chan error, clients)
	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() {
			_, err := ensureDaemonWithLifecycle(context.Background(), dir, dial, func(context.Context) error {
				spawns.Add(1)
				return nil
			}, cfg)
			errs <- err
		})
	}
	for range retriesBeforeRelease {
		<-refused
		require.Zero(t, spawns.Load(), "no client spawns while the lifecycle owner is held")
	}
	close(ready)
	require.NoError(t, owner.Release())
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Zero(t, spawns.Load())
}

// real I/O: real unix-socket broker/daemon stack, a real PTY, real flock lifecycle locks.
func TestLifecycleOwnershipOutlivesMaintenanceWriter(t *testing.T) {
	runtimeDir := filepath.Join(t.TempDir(), "runtime")
	stateDir := filepath.Join(t.TempDir(), "state")
	catalogueClosed := make(chan struct{})
	var catalogueCloseOnce sync.Once
	realCatalogue := newTestPersister(t, stateDir)
	catalogue := newForwardingCatalogue(t, realCatalogue, func(c *portsmocks.MockCatalogue) {
		c.EXPECT().Close().RunAndReturn(func() error {
			err := realCatalogue.Close()
			catalogueCloseOnce.Do(func() { close(catalogueClosed) })
			return err
		}).Maybe()
	})
	require.NoError(t, catalogue.Create(domain.CatalogueRecord{Name: "work", IncarnationID: domain.IncarnationID{1}}))
	repository, err := snapshotstore.New(filepath.Join(stateDir, "snapshots"), slog.Default())
	require.NoError(t, err)
	shutdownClock, _ := newLifecycleShutdownClock(t)
	maintenance := newBlockingRepositoryState()
	maintenanceRepository := newForwardingRepository(t, repository, func(r *portsmocks.MockSnapshotRepository) {
		r.EXPECT().SnapshotIncarnations(mock.Anything).Return([]domain.IncarnationID{{1}}, nil).Maybe()
		r.EXPECT().CollectIncarnationGarbage(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(context.Context, domain.IncarnationID, *domain.CheckpointRef) error {
			maintenance.park()
			return nil
		}).Maybe()
	})
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	var releaseOnce sync.Once
	releaseMaintenance := func() { releaseOnce.Do(func() { close(maintenance.release) }) }
	t.Cleanup(releaseMaintenance)

	callbackReturned := make(chan struct{})
	wrapperReturned := make(chan error, 1)
	go func() {
		wrapperReturned <- runWithLifecycleOwner(ctx, runtimeDir, stateDir, func(ctx context.Context) error {
			defer close(callbackReturned)
			d := daemon.New(
				pty.NewFactory(),
				shutdownClock,
				discardLog(),
				daemon.WithSnapshotShutdownTimeout(lifecycleSnapshotShutdownTimeout),
				daemon.WithSnapshotRepository(repository),
				daemon.WithRecoveryCoordinator(recovery.NewCoordinator(catalogue, maintenanceRepository, nil)),
				daemon.WithSnapshotGarbageCollection(),
				daemon.WithCatalogue(catalogue, nil),
			)
			listener, err := ipc.Listen(runtimeDir)
			if err != nil {
				return err
			}
			return d.Serve(ctx, sessionwire.NewServerListener(listener))
		})
	}()

	awaitLifecycleStage(t, maintenance.entered, "background maintenance repository call")
	cancel()
	select {
	case <-callbackReturned:
		t.Fatal("Serve callback returned after shutdown deadline while maintenance was blocked")
	case <-time.After(100 * time.Millisecond):
	}
	assertLifecycleStagePending(t, catalogueClosed, "catalogue close while maintenance is blocked")
	assertLifecycleResultPending(t, wrapperReturned, "lifecycle wrapper return while maintenance is blocked")
	_, err = muxdaemon.TryAcquire(lifetimeLockPath(runtimeDir))
	require.ErrorIs(t, err, muxdaemon.ErrBusy)

	releaseMaintenance()
	awaitLifecycleStage(t, maintenance.returned, "maintenance repository return")
	awaitLifecycleStage(t, catalogueClosed, "catalogue close after maintenance")
	awaitLifecycleStage(t, callbackReturned, "Serve callback return after catalogue close")
	require.NoError(t, awaitLifecycleResult(t, wrapperReturned, "lifecycle wrapper return"))
	owner, err := muxdaemon.TryAcquire(lifetimeLockPath(runtimeDir))
	require.NoError(t, err)
	require.NoError(t, owner.Release())
}

// real I/O: real flock lifecycle locks.
func TestLifecycleOwnershipOutlivesSnapshotWriter(t *testing.T) {
	result := runBlockedSnapshotWriterShutdown(t)
	assertLifecycleStagePending(t, result.callbackReturned, "Serve callback return while snapshot writer is blocked")
	assertLifecycleResultPending(t, result.wrapperReturned, "lifecycle wrapper return while snapshot writer is blocked")
	_, err := muxdaemon.TryAcquire(lifetimeLockPath(result.runtimeDir))
	require.ErrorIs(t, err, muxdaemon.ErrBusy)

	result.releaseWriter()
	awaitLifecycleStage(t, result.publishReturned, "snapshot writer return")
	require.NoError(t, awaitLifecycleResult(t, result.wrapperReturned, "lifecycle wrapper return"))
	owner, err := muxdaemon.TryAcquire(lifetimeLockPath(result.runtimeDir))
	require.NoError(t, err)
	require.NoError(t, owner.Release())
}

func TestLifecycleCallbackWaitsForEveryWriter(t *testing.T) {
	result := runBlockedSnapshotWriterShutdown(t)
	assertLifecycleStagePending(t, result.callbackReturned, "Serve callback return while snapshot writer is blocked")

	result.releaseWriter()
	awaitLifecycleStage(t, result.publishReturned, "snapshot writer return")
	awaitLifecycleStage(t, result.callbackReturned, "Serve callback return after snapshot writer")
	require.NoError(t, awaitLifecycleResult(t, result.wrapperReturned, "lifecycle wrapper return"))
}

// real I/O: real flock lifecycle locks.
func TestFinalCheckpointTimeoutKeepsOwner(t *testing.T) {
	result := runBlockedSnapshotWriterShutdown(t)
	assertLifecycleResultPending(t, result.wrapperReturned, "ownership release after checkpoint timeout with writer alive")
	_, err := muxdaemon.TryAcquire(lifetimeLockPath(result.runtimeDir))
	require.ErrorIs(t, err, muxdaemon.ErrBusy)

	result.releaseWriter()
	require.NoError(t, awaitLifecycleResult(t, result.wrapperReturned, "lifecycle wrapper return"))
}

// Startup restoration repairs HEADs, promotes fallbacks, and replaces catalogue
// records. Lifecycle ownership must therefore outlive it: releasing the flock
// while a restoration repository call is still running would let a second
// daemon mutate the same durable state.
// real I/O: real unix-socket broker/daemon stack, a real PTY, real flock lifecycle locks.
func TestLifecycleOwnershipOutlivesRestorationWriter(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	repository, err := snapshotstore.New(filepath.Join(stateDir, "snapshots"), slog.Default())
	require.NoError(t, err)
	checkpointed := publishRestorableCheckpoint(t, stateDir, repository)

	runtimeDir := filepath.Join(t.TempDir(), "runtime")
	restore := newBlockingRepositoryState()
	var repairedMu sync.Mutex
	var repaired string
	blocking := newForwardingRepository(t, repository, func(r *portsmocks.MockSnapshotRepository) {
		r.EXPECT().LoadCheckpoint(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, id domain.IncarnationID, name string, ref domain.CheckpointRef) (snapcodec.Generation, error) {
			repairedMu.Lock()
			repaired = name
			repairedMu.Unlock()
			return repository.LoadCheckpoint(ctx, id, name, ref)
		}).Maybe()
		r.EXPECT().ReconcileCheckpoint(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, id domain.IncarnationID, ref domain.CheckpointRef) error {
			restore.park()
			return repository.ReconcileCheckpoint(ctx, id, ref)
		}).Maybe()
	})
	var releaseOnce sync.Once
	releaseRestore := func() { releaseOnce.Do(func() { close(restore.release) }) }
	t.Cleanup(releaseRestore)

	shutdownClock, shutdownTimers := newLifecycleShutdownClock(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	listenerReady := make(chan struct{})
	callbackReturned := make(chan struct{})
	wrapperReturned := make(chan error, 1)
	go func() {
		wrapperReturned <- runWithLifecycleOwner(ctx, runtimeDir, stateDir, func(ctx context.Context) error {
			defer close(callbackReturned)
			opened, err := persist.OpenOrCreate(stateDir)
			if err != nil {
				return err
			}
			listener, err := ipc.Listen(runtimeDir)
			if err != nil {
				return errors.Join(err, opened.Catalogue.Close())
			}
			close(listenerReady)
			d := daemon.New(
				pty.NewFactory(),
				shutdownClock,
				discardLog(),
				daemon.WithSnapshotShutdownTimeout(lifecycleSnapshotShutdownTimeout),
				daemon.WithShell("/bin/cat", nil),
				daemon.WithCatalogue(opened.Catalogue, opened.Records),
				daemon.WithSnapshotRepository(blocking),
			)
			return d.Serve(ctx, sessionwire.NewServerListener(listener))
		})
	}()

	awaitLifecycleStage(t, listenerReady, "daemon listener")
	awaitLifecycleStage(t, restore.entered, "restoration repository call")
	repairedMu.Lock()
	require.Equal(t, checkpointed, repaired, "restoration must target the checkpointed session")
	repairedMu.Unlock()

	cancel()
	shutdownTimers.nextTimer(t).fire()
	select {
	case <-callbackReturned:
		t.Fatal("Serve callback returned after shutdown deadline while restoration was blocked")
	case <-time.After(100 * time.Millisecond):
	}
	assertLifecycleStagePending(t, callbackReturned, "Serve callback return while restoration is blocked")
	assertLifecycleResultPending(t, wrapperReturned, "lifecycle wrapper return while restoration is blocked")
	_, err = muxdaemon.TryAcquire(lifetimeLockPath(runtimeDir))
	require.ErrorIs(t, err, muxdaemon.ErrBusy)

	releaseRestore()
	awaitLifecycleStage(t, restore.returned, "restoration repository return")
	awaitLifecycleStage(t, callbackReturned, "Serve callback return after restoration")
	require.NoError(t, awaitLifecycleResult(t, wrapperReturned, "lifecycle wrapper return"))
	owner, err := muxdaemon.TryAcquire(lifetimeLockPath(runtimeDir))
	require.NoError(t, err)
	require.NoError(t, owner.Release())
}

// publishRestorableCheckpoint runs a complete daemon over the real catalogue and
// repository until one named session owns a committed checkpoint, then shuts it
// down. The returned name is restorable by any later daemon on the same state.
func publishRestorableCheckpoint(t *testing.T, stateDir string, repository *snapshotstore.Repository) string {
	t.Helper()
	const name = "restorable"
	runtimeDir := filepath.Join(t.TempDir(), "seed-runtime")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	opened, err := persist.OpenOrCreate(stateDir)
	require.NoError(t, err)
	coordinator := recovery.NewCoordinator(opened.Catalogue, repository, rand.Reader)
	listener, err := ipc.Listen(runtimeDir)
	require.NoError(t, err)
	d := daemon.New(
		pty.NewFactory(),
		clock.New(),
		discardLog(),
		daemon.WithShell("/bin/cat", nil),
		daemon.WithCatalogue(opened.Catalogue, opened.Records),
		daemon.WithSnapshotRepository(repository),
		daemon.WithRecoveryCoordinator(coordinator),
	)
	served := make(chan error, 1)
	go func() { served <- d.Serve(ctx, sessionwire.NewServerListener(listener)) }()

	tr, _ := attach(t, runtimeDir, protocol.IntentNew, name, domain.Size{Cols: 80, Rows: 24})
	require.NoError(t, tr.SendClient(protocol.Input{Data: []byte("checkpoint me\n")}))
	// The checkpoint lands in the on-disk catalogue, which publishes no event.
	require.True(t, pollUntil(5*time.Second, func() bool {
		record, ok, _ := opened.Catalogue.Record(name)
		return ok && record.Committed != nil && record.DegradedReason == ""
	}), "session never committed a checkpoint")
	require.NoError(t, tr.Close())

	cancel()
	require.NoError(t, awaitLifecycleResult(t, served, "seed daemon shutdown"))
	return name
}

type blockedSnapshotWriterShutdown struct {
	runtimeDir       string
	callbackReturned <-chan struct{}
	wrapperReturned  <-chan error
	publishReturned  <-chan struct{}
	releaseWriter    func()
}

// runBlockedSnapshotWriterShutdown uses real I/O; its waits are wall-clock bounded.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func runBlockedSnapshotWriterShutdown(t *testing.T) blockedSnapshotWriterShutdown {
	t.Helper()
	runtimeDir := filepath.Join(t.TempDir(), "runtime")
	stateDir := filepath.Join(t.TempDir(), "state")
	shutdownClock, shutdownTimers := newLifecycleShutdownClock(t)
	writer := newBlockingRepositoryState()
	repository := portsmocks.NewMockSnapshotRepository(t)
	repository.EXPECT().Publish(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, snapcodec.Publication) error {
		writer.park()
		return nil
	}).Maybe()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	listenerReady := make(chan struct{})
	listenerClosed := make(chan struct{})
	callbackReturned := make(chan struct{})
	wrapperReturned := make(chan error, 1)
	go func() {
		wrapperReturned <- runWithLifecycleOwner(ctx, runtimeDir, stateDir, func(ctx context.Context) error {
			defer close(callbackReturned)
			listener, err := ipc.Listen(runtimeDir)
			if err != nil {
				return err
			}
			var listenerCloseOnce sync.Once
			observed := newForwardingListener(t, listener, func(l *wiremocks.MockListener) {
				l.EXPECT().Close().RunAndReturn(func() error {
					err := listener.Close()
					listenerCloseOnce.Do(func() { close(listenerClosed) })
					return err
				}).Maybe()
			})
			close(listenerReady)
			d := daemon.New(
				pty.NewFactory(),
				shutdownClock,
				discardLog(),
				daemon.WithSnapshotShutdownTimeout(lifecycleSnapshotShutdownTimeout),
				daemon.WithShell("/bin/cat", nil),
				daemon.WithSnapshotRepository(repository),
			)
			return d.Serve(ctx, sessionwire.NewServerListener(observed))
		})
	}()

	awaitLifecycleStage(t, listenerReady, "daemon listener")
	tr, _ := attach(t, runtimeDir, protocol.IntentNew, "work", domain.Size{Cols: 80, Rows: 24})
	require.NoError(t, tr.SendClient(protocol.Input{Data: []byte("dirty state\n")}))
	awaitLifecycleStage(t, writer.entered, "snapshot publication")
	require.NoError(t, tr.Close())
	// The daemon is reached only through a listing request and publishes no
	// event, so this polls.
	require.True(t, pollUntil(time.Second, func() bool {
		sessions := listRemoteSessions(t, runtimeDir)
		return len(sessions.Sessions) == 1 && !sessions.Sessions[0].Attached
	}), "the detached session was never listed as unattached")
	cancel()
	awaitLifecycleStage(t, listenerClosed, "listener close")

	shutdownTimers.nextTimer(t).fire()
	select {
	case <-callbackReturned:
		t.Fatal("Serve callback returned after checkpoint timeout while snapshot writer was blocked")
	case <-time.After(100 * time.Millisecond):
	}
	assertLifecycleStagePending(t, callbackReturned, "Serve callback return after checkpoint timeout")
	assertLifecycleResultPending(t, wrapperReturned, "lifecycle wrapper return after checkpoint timeout")

	var releaseOnce sync.Once
	releaseWriter := func() { releaseOnce.Do(func() { close(writer.release) }) }
	t.Cleanup(releaseWriter)
	return blockedSnapshotWriterShutdown{
		runtimeDir:       runtimeDir,
		callbackReturned: callbackReturned,
		wrapperReturned:  wrapperReturned,
		publishReturned:  writer.returned,
		releaseWriter:    releaseWriter,
	}
}

func TestLifecycleManualTimerRepeatedFireIsNonBlocking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, timer := newLifecycleTimerMock(t)
		timer.fire()

		returned := make(chan struct{})
		go func() {
			timer.fire()
			close(returned)
		}()

		synctest.Wait()
		select {
		case <-returned:
		default:
			t.Fatal("repeated manual timer fire blocked on a pending tick")
		}
	})
}

// real I/O: real unix-socket broker/daemon stack, a real PTY, real flock lifecycle locks.
func TestLifecycleSocketCloseCatalogueRace(t *testing.T) {
	runtimeDir := filepath.Join(t.TempDir(), "runtime")
	stateDir := filepath.Join(t.TempDir(), "state")
	oldOwner, err := muxdaemon.TryAcquire(lifetimeLockPath(runtimeDir))
	require.NoError(t, err)
	oldOpened, err := persist.OpenOrCreate(stateDir)
	require.NoError(t, err)
	oldListener, err := ipc.Listen(runtimeDir)
	require.NoError(t, err)

	socketCloseEntered := make(chan struct{})
	allowSocketClose := make(chan struct{})
	socketClosed := make(chan struct{})
	catalogueCloseEntered := make(chan struct{})
	allowCatalogueClose := make(chan struct{})
	catalogueClosed := make(chan struct{})
	ownerReleaseEntered := make(chan struct{})
	allowOwnerRelease := make(chan struct{})
	ownerReleased := make(chan struct{})
	teardownEvents := make(chan string, 3)

	// Each Close announces itself, parks until the test lets it proceed, closes
	// the real resource once, and reports completion; later calls repeat the
	// first result.
	var socketCloseOnce, catalogueCloseOnce sync.Once
	var socketCloseErr, catalogueCloseErr error
	controlledListener := newForwardingListener(t, oldListener, func(l *wiremocks.MockListener) {
		l.EXPECT().Close().RunAndReturn(func() error {
			socketCloseOnce.Do(func() {
				teardownEvents <- "socket-close"
				close(socketCloseEntered)
				<-allowSocketClose
				socketCloseErr = oldListener.Close()
				close(socketClosed)
			})
			return socketCloseErr
		}).Maybe()
	})
	controlledCatalogue := newForwardingCatalogue(t, oldOpened.Catalogue, func(c *portsmocks.MockCatalogue) {
		c.EXPECT().Close().RunAndReturn(func() error {
			catalogueCloseOnce.Do(func() {
				teardownEvents <- "catalogue-close"
				close(catalogueCloseEntered)
				<-allowCatalogueClose
				catalogueCloseErr = oldOpened.Catalogue.Close()
				close(catalogueClosed)
			})
			return catalogueCloseErr
		}).Maybe()
	})
	oldDaemon := daemon.New(pty.NewFactory(), clock.New(), discardLog(), daemon.WithCatalogue(controlledCatalogue, oldOpened.Records))
	oldCtx, stopOld := context.WithCancel(context.Background())
	oldDone := make(chan error, 1)
	go func() {
		serveErr := oldDaemon.Serve(oldCtx, sessionwire.NewServerListener(controlledListener))
		teardownEvents <- "owner-release"
		close(ownerReleaseEntered)
		<-allowOwnerRelease
		releaseErr := oldOwner.Release()
		close(ownerReleased)
		oldDone <- errors.Join(serveErr, releaseErr)
	}()

	newAcquireAttempted := make(chan struct{})
	newDurableOpen := make(chan struct{})
	newListen := make(chan struct{})
	startupEvents := make(chan string, 3)
	newDone := make(chan error, 1)
	go func() {
		newDone <- runWithLifecycleOwnerDeps(context.Background(), runtimeDir, stateDir, func(ctx context.Context) error {
			close(newDurableOpen)
			opened, err := persist.OpenOrCreate(stateDir)
			if err != nil {
				return err
			}
			startupEvents <- "durable-open"

			close(newListen)
			listener, err := ipc.Listen(runtimeDir)
			if err != nil {
				return errors.Join(err, opened.Catalogue.Close())
			}
			startupEvents <- "listen"
			return errors.Join(listener.Close(), opened.Catalogue.Close())
		}, lifecycleStartupDeps{
			ensurePrivate: func(string) error { return nil },
			acquire: func(ctx context.Context, dir string, retry time.Duration) (lifecycleOwnership, error) {
				close(newAcquireAttempted)
				owner, err := muxdaemon.Acquire(ctx, lifetimeLockPath(dir), retry)
				if err != nil {
					return nil, err
				}
				<-ownerReleased
				startupEvents <- "owner-acquired"
				return owner, nil
			},
		})
	}()

	awaitLifecycleStage(t, newAcquireAttempted, "new lifecycle acquisition attempt")
	assertLifecycleStagePending(t, newDurableOpen, "new durable open before old teardown")
	assertLifecycleStagePending(t, newListen, "new listen before old teardown")

	stopOld()
	awaitLifecycleStage(t, socketCloseEntered, "old socket close")
	assertNewDaemonStartupPending(t, newDurableOpen, newListen, "socket close")
	close(allowSocketClose)
	awaitLifecycleStage(t, socketClosed, "old socket closed")

	awaitLifecycleStage(t, catalogueCloseEntered, "old catalogue close")
	assertNewDaemonStartupPending(t, newDurableOpen, newListen, "catalogue close")
	close(allowCatalogueClose)
	awaitLifecycleStage(t, catalogueClosed, "old catalogue closed")

	awaitLifecycleStage(t, ownerReleaseEntered, "old lifecycle owner release")
	assertNewDaemonStartupPending(t, newDurableOpen, newListen, "owner release")
	close(allowOwnerRelease)
	awaitLifecycleStage(t, ownerReleased, "old lifecycle owner released")

	require.NoError(t, awaitLifecycleResult(t, oldDone, "old daemon teardown"))
	require.NoError(t, awaitLifecycleResult(t, newDone, "new daemon startup"))
	require.Equal(t, []string{"socket-close", "catalogue-close", "owner-release"}, []string{
		<-teardownEvents,
		<-teardownEvents,
		<-teardownEvents,
	})
	require.Equal(t, []string{"owner-acquired", "durable-open", "listen"}, []string{
		<-startupEvents,
		<-startupEvents,
		<-startupEvents,
	})
}

// awaitLifecycleStage uses real I/O; its waits are wall-clock bounded.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func awaitLifecycleStage(t *testing.T, stage <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-stage:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", name)
	}
}

// awaitLifecycleResult uses real I/O; its waits are wall-clock bounded.
//
//testpolicy:realtime real unix-socket broker/daemon stack and subprocesses
func awaitLifecycleResult(t *testing.T, result <-chan error, name string) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", name)
		return nil
	}
}

func assertLifecycleStagePending(t *testing.T, stage <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-stage:
		t.Fatalf("unexpected %s", name)
	default:
	}
}

func assertLifecycleResultPending(t *testing.T, result <-chan error, name string) {
	t.Helper()
	select {
	case err := <-result:
		t.Fatalf("unexpected %s: %v", name, err)
	default:
	}
}

func assertNewDaemonStartupPending(t *testing.T, durableOpen, listen <-chan struct{}, heldAt string) {
	t.Helper()
	assertLifecycleStagePending(t, durableOpen, "new durable open while old daemon held at "+heldAt)
	assertLifecycleStagePending(t, listen, "new listen while old daemon held at "+heldAt)
}

// TestIntegration_KillSessionsPurgesSessionsAndKeepsDaemon is the P4.2 app-level
// contract: `kill --sessions` removes every live and stopped session but leaves the
// daemon serving, and the same process accepts fresh named and ephemeral
// sessions that start PTYs, forward input, and open a tab through the ordinary
// command palette. Only the distinct explicit daemon stop ends it.
// real I/O: real unix-socket broker/daemon stack, a real PTY.
func TestIntegration_KillSessionsPurgesSessionsAndKeepsDaemon(t *testing.T) {
	sz := domain.Size{Cols: 80, Rows: 24}
	dir, served := startDaemon(t, daemon.WithShell("/bin/cat", nil))

	first, firstPump := attach(t, dir, protocol.IntentNew, "one", sz)
	require.NoError(t, first.SendClient(protocol.Input{Data: []byte("alpha\n")}))
	awaitText(t, firstPump, sz, "alpha")
	// A detached named session becomes stopped authority, so kill-all must purge
	// both the live and the stopped record in one operation.
	second, _ := attach(t, dir, protocol.IntentNew, "two", sz)
	require.NoError(t, second.Close())
	require.Len(t, listRemoteSessions(t, dir).Sessions, 2)

	require.NoError(t, killAll(dir))
	// The daemon survives the purge: Serve has not returned and the registry is
	// empty.
	select {
	case err := <-served:
		t.Fatalf("KillAll stopped Serve: %v", err)
	default:
	}
	// The daemon is reached only through a listing request and publishes no
	// event, so this polls.
	require.True(t, pollUntil(5*time.Second, func() bool { return len(listRemoteSessions(t, dir).Sessions) == 0 }),
		"kill-all did not purge every session")

	// Reuse: a fresh named session starts its PTY and forwards input.
	third, thirdPump := attach(t, dir, protocol.IntentNew, "again", sz)
	require.NoError(t, third.SendClient(protocol.Input{Data: []byte("beta\n")}))
	awaitText(t, thirdPump, sz, "beta")
	// A fresh ephemeral session is admitted too.
	fourth, fourthPump := attach(t, dir, protocol.IntentEphemeral, "", sz)
	require.NoError(t, fourth.SendClient(protocol.Input{Data: []byte("gamma\n")}))
	awaitText(t, fourthPump, sz, "gamma")

	// A tab opened after the purge is real, live topology.
	require.NoError(t, third.SendClient(protocol.Input{Data: []byte("\x1b ")}))
	awaitText(t, thirdPump, sz, "Commands")
	require.NoError(t, third.SendClient(protocol.Input{Data: []byte("CNT\r")}))
	// The daemon is reached only through a listing request and publishes no
	// event, so this polls.
	require.True(t, pollUntil(5*time.Second, func() bool {
		for _, info := range listRemoteSessions(t, dir).Sessions {
			if info.Name == "again" {
				return info.Tabs == 2
			}
		}
		return false
	}), "a tab created after the purge was not published")

	_ = first.Close()
	require.NoError(t, third.Close())
	require.NoError(t, fourth.Close())

	// Only the distinct explicit daemon stop ends the daemon.
	require.NoError(t, killDaemon(dir))
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop after a daemon stop request")
	}
}

package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	muxdaemon "bnema.dev/libnefer/mux/daemon"
	"bnema.dev/vev/internal/adapters/daemonmux"
	"bnema.dev/vev/internal/adapters/ipc"
	"bnema.dev/vev/internal/platform"
	"bnema.dev/vev/internal/protocol/wire"
)

// ErrDaemonUnreachable is returned when the daemon socket never becomes
// dialable within the retry budget, despite a spawn attempt.
var ErrDaemonUnreachable = errors.New("daemon did not become reachable")

// ErrLifecycleHeldByOther reports that another process kept the daemon
// lifecycle lock for the whole start budget without publishing the carriage,
// for example a vev daemon from an older build. Spawning cannot recover this.
var ErrLifecycleHeldByOther = errors.New("a vev daemon holds the lifecycle lock but did not answer within the start budget; if it is from an older build, run `vev kill --all` and retry")

// spawnLockName is the mkdir-based lock directory guarding daemon spawn, so
// concurrent first-clients elect a single spawner instead of racing to
// re-exec multiple daemons.
const spawnLockName = "spawn.lock"

// lifetimeLockPath is the lock a daemon or a broker holds in its runtime
// directory for its whole life.
func lifetimeLockPath(runtimeDir string) string {
	return filepath.Join(runtimeDir, "lifecycle.lock")
}

// dialFunc dials the daemon socket in dir. Injected so tests can drive the
// spawn/backoff logic without a real socket.
type dialFunc func(ctx context.Context, dir string) (wire.Transport, error)

// spawnFunc launches a detached daemon process. Injected so tests never
// re-exec a real binary.
type spawnFunc func(context.Context) error

// ensureDaemonWithLifecycle never elects a spawner while another lifecycle
// owner may still be initializing or tearing down durable state. It is the
// session-transport spelling of ensureTargetWithLifecycle.
func ensureDaemonWithLifecycle(ctx context.Context, dir string, dial dialFunc, spawn spawnFunc, backoff muxdaemon.Backoff) (wire.Transport, error) {
	return ensureTargetWithLifecycle(ctx, dir, func(ctx context.Context) (wire.Transport, error) { return dial(ctx, dir) }, spawn, backoff)
}

// ensureMuxDaemon returns a raw framed carriage to a running daemon, electing
// exactly one spawner under the same lifecycle and spawn-lock discipline the
// public session socket already uses. lockDir owns the daemon's lifecycle and
// spawn locks; carriage is the private daemonmux endpoint the dial closure
// reaches. Its readiness proof is the carriage itself: it never dials a
// session, opens a session control stream, or otherwise asks the daemon a
// session question.
func ensureMuxDaemon(ctx context.Context, lockDir, carriage string, dial func(ctx context.Context, carriage string) (daemonmux.RawFramedTransport, error), spawn spawnFunc, backoff muxdaemon.Backoff) (daemonmux.RawFramedTransport, error) {
	return ensureTargetWithLifecycle(ctx, lockDir, func(ctx context.Context) (daemonmux.RawFramedTransport, error) { return dial(ctx, carriage) }, spawn, backoff)
}

// ensureTargetWithLifecycle connects or spawns under the election of
// mux/daemon, with the lifetime and spawn locks in lockDir, and reports its
// failures as vev's errors. A zero backoff is the production schedule.
func ensureTargetWithLifecycle[T any](ctx context.Context, lockDir string, dial func(ctx context.Context) (T, error), spawn spawnFunc, backoff muxdaemon.Backoff) (T, error) {
	var lastDialErr error
	target, err := muxdaemon.Ensure(ctx, muxdaemon.Options[T]{
		LockPath:      lifetimeLockPath(lockDir),
		StartLockPath: filepath.Join(lockDir, spawnLockName),
		Backoff:       backoff,
		Dial: func(ctx context.Context) (T, error) {
			target, err := dial(ctx)
			if err != nil {
				lastDialErr = err
			}
			return target, err
		},
		Start: spawn,
		Log:   slog.Default(),
	})
	switch {
	case errors.Is(err, muxdaemon.ErrLockHeld):
		err = fmt.Errorf("%w (%w)", ErrLifecycleHeldByOther, ErrDaemonUnreachable)
	case errors.Is(err, muxdaemon.ErrUnreachable):
		// The last dial error is text only: callers classify dial errors, and
		// an unreachable daemon is not the absence one of them reported.
		err = fmt.Errorf("%w: last dial: %v", ErrDaemonUnreachable, lastDialErr)
	}
	return target, err
}

// realDial is the production dialer.
func realDial(ctx context.Context, dir string) (wire.Transport, error) {
	return ipc.DialContext(ctx, dir)
}

// realSpawn re-execs this binary through a short-lived launcher. Waiting for
// that launcher to exit ensures the daemon has been re-parented before the
// client continues, keeping process-tree termination from reaching it.
func realSpawn(ctx context.Context) error {
	command, err := selfCommand("--daemon-launcher")
	if err != nil {
		return err
	}
	if err := muxdaemon.RunLauncher(ctx, command); err != nil {
		return err
	}
	slog.Info("daemon process detached")
	return nil
}

// selfCommand runs this binary with arg.
func selfCommand(arg string) (muxdaemon.Command, error) {
	exePath, err := selfExePath()
	if err != nil {
		return muxdaemon.Command{}, fmt.Errorf("resolving executable path: %w", err)
	}
	return muxdaemon.Command{
		Path: exePath,
		Args: []string{arg},
		Env:  withoutPerformanceTraceEnv(os.Environ()),
		Dir:  platform.DirOrHome(""),
	}, nil
}

func withoutPerformanceTraceEnv(env []string) []string {
	filtered := make([]string, 0, len(env))
	for _, entry := range env {
		name, _, _ := strings.Cut(entry, "=")
		switch name {
		case "VEV_PERF_TRACE", "VEV_PERF_PROCESS_ID", "VEV_PERF_SCENARIO", "VEV_PERF_RUN":
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered
}

// runDaemonLauncher is the intermediate half of the double-fork. It starts
// the long-lived daemon in a new session and exits immediately; realSpawn
// waits for this exit so the daemon is no longer descended from the client.
func runDaemonLauncher() error {
	command, err := selfCommand("--daemon")
	if err != nil {
		return err
	}
	return muxdaemon.StartDetached(command)
}

package app

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	muxdaemon "bnema.dev/libnefer/mux/daemon"
	"bnema.dev/libnefer/mux/safedir"
	"github.com/stretchr/testify/require"
)

// Older builds lock these two paths: under another name, an old and a new vev
// could each start a daemon.
func TestEnsureTargetUsesTheLockPathsOfOlderBuilds(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "runtime")
	spawned := false

	_, err := ensureTargetWithLifecycle(t.Context(), dir,
		func(context.Context) (struct{}, error) {
			if !spawned {
				return struct{}{}, errors.New("no carriage")
			}
			return struct{}{}, nil
		},
		func(context.Context) error {
			require.FileExists(t, filepath.Join(dir, "lifecycle.lock"))
			require.DirExists(t, filepath.Join(dir, "spawn.lock"))
			spawned = true
			return nil
		}, muxdaemon.Backoff{})

	require.NoError(t, err)
	require.True(t, spawned)
	require.Equal(t, filepath.Join(dir, "lifecycle.lock"), lifetimeLockPath(dir), "the path the daemon holds")
}

func TestEnsureTargetNamesItsFailures(t *testing.T) {
	backoff := muxdaemon.Backoff{Initial: time.Millisecond, Max: 2 * time.Millisecond, Total: 200 * time.Millisecond}
	refused := errors.New("no carriage")
	tests := []struct {
		name       string
		held       bool
		release    bool
		wantHeld   bool
		wantSpawns int
		wantErr    string
	}{
		{name: "lock held by a silent owner", held: true, wantHeld: true, wantErr: ErrLifecycleHeldByOther.Error() + " (daemon did not become reachable)"},
		{name: "free lock is spawned", wantSpawns: 1, wantErr: "daemon did not become reachable: last dial: no carriage"},
		{name: "lock released during the budget is spawned", held: true, release: true, wantSpawns: 1, wantErr: "daemon did not become reachable: last dial: no carriage"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir() + "/runtime"
				require.NoError(t, safedir.EnsurePrivate(dir))
				if tt.held {
					owner, err := muxdaemon.TryAcquire(lifetimeLockPath(dir))
					require.NoError(t, err)
					if tt.release {
						time.AfterFunc(5*time.Millisecond, func() { _ = owner.Release() })
					} else {
						t.Cleanup(func() { _ = owner.Release() })
					}
				}
				spawns := 0

				_, err := ensureTargetWithLifecycle(context.Background(), dir,
					func(context.Context) (struct{}, error) { return struct{}{}, refused },
					func(context.Context) error { spawns++; return nil }, backoff)

				require.EqualError(t, err, tt.wantErr)
				require.ErrorIs(t, err, ErrDaemonUnreachable)
				require.Equal(t, tt.wantHeld, errors.Is(err, ErrLifecycleHeldByOther))
				require.NotErrorIs(t, err, refused)
				require.Equal(t, tt.wantSpawns, spawns)
			})
		})
	}
}

//go:build linux

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"bnema.dev/libnefer/mux/safedir"
)

// fakeVev is a public CLI whose daemon never serves: it blocks on a FIFO before
// publishing anything, and the stop command finds no daemon. A stubborn daemon
// also ignores SIGTERM, and says so on a second FIFO once it does.
const fakeVev = `#!/bin/sh
case "$1" in
  --daemon)
    case "$XDG_RUNTIME_DIR" in */peer-runtime) kind=peer ;; *) kind=daemon ;; esac
    if [ -e "$0.stubborn-$kind" ]; then
      trap '' TERM
      : > "$0.stubborn-$kind"
    fi
    read -r _ < "$0.fifo" ;;
  _broker-production-serve)
    [ ! -e "$0.starts-daemon" ] || { setsid "$0" --daemon >/dev/null 2>&1 & }
    exec sleep 300 ;;
  _broker-ready) echo '{"status":"ready"}' ;;
  _daemon-stop) echo 'vev: no daemon running' >&2; exit 1 ;;
  *) exit 0 ;;
esac
`

// shortRunDir keeps Unix socket paths under the platform limit and makes the
// launcher create its runtime directories inside the returned directory.
func shortRunDir(t *testing.T) (runDir, bin string) {
	t.Helper()
	runDir, err := os.MkdirTemp("", "vh-")
	if err != nil {
		t.Fatal(err)
	}
	removeTestTree(t, runDir)
	t.Setenv("TMPDIR", runDir)
	bin = filepath.Join(runDir, "fake-vev")
	if err := os.WriteFile(bin, []byte(fakeVev), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(bin+".fifo", 0o600); err != nil {
		t.Fatal(err)
	}
	// Runs before the directory is removed. Renaming first leaves a daemon that
	// has not opened the FIFO yet nothing to block on; opening it then releases
	// those that wait.
	t.Cleanup(func() {
		released := bin + ".released"
		if err := os.Rename(bin+".fifo", released); err != nil {
			t.Error(err)
			return
		}
		f, err := os.OpenFile(released, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		if errors.Is(err, syscall.ENXIO) {
			return // no daemon waits
		}
		if err != nil {
			t.Error(err)
			return
		}
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	})
	return runDir, bin
}

func runProcesses(t *testing.T, runtimeDir string) []int {
	t.Helper()
	pids, err := processesUsing(runtimeDir)
	if err != nil {
		t.Fatal(err)
	}
	return pids
}

func daemonMapping(runDir, role string) processMapping {
	return processMapping{ProcessID: role, TracePath: filepath.Join(runDir, role+".jsonl"), Role: role, Scenario: "fake", Run: 1}
}

// prepareFakePeer prepares the peer role and listens where its daemon would:
// the fake publishes nothing itself.
func prepareFakePeer(t *testing.T, launcher *cliLauncher, runDir string) launchedProcess {
	t.Helper()
	peer, err := launcher.Launch(daemonMapping(runDir, "ssh_stdio_peer"), roleCommand{Args: []string{"_broker-mux-stdio", "--production"}, Transport: transport{ID: "ssh_stdio", Kind: "ssh_stdio"}})
	if err != nil {
		t.Fatal(err)
	}
	socketDir := filepath.Join(runDir, "peer-runtime", "vev")
	if err := safedir.EnsurePrivate(socketDir); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", filepath.Join(socketDir, "daemonmux.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	// A test that fails early must not leave the role open.
	t.Cleanup(func() { _ = peer.Close() })
	return peer
}

// real I/O: launches processes and inspects them through /proc.
func TestDaemonRoleCloseEndsDaemonThatNeverServes(t *testing.T) {
	tests := []struct {
		name          string
		brokerStarted bool
		remote        bool   // the peer role created the shared runtime directory
		stubborn      string // the harness daemon that ignores SIGTERM
		wantErr       string
		wantKept      bool // the runtime directory stays
	}{
		{name: "started by the harness"},
		{name: "daemon ignores SIGTERM", stubborn: "daemon", wantErr: "did not exit after SIGTERM; killed"},
		{name: "peer ignores SIGTERM", remote: true, stubborn: "peer", wantErr: "did not exit after SIGTERM; killed"},
		// The harness does not own this daemon: it must report it and keep the
		// directory through which it can still be reached.
		{name: "started by the broker", brokerStarted: true, wantErr: "are still alive", wantKept: true},
		{name: "started by the broker on a remote route", brokerStarted: true, remote: true, wantErr: "are still alive", wantKept: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runDir, bin := shortRunDir(t)
			if tt.brokerStarted {
				if err := os.WriteFile(bin+".starts-daemon", nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			stubborn := bin + ".stubborn-" + tt.stubborn
			if tt.stubborn != "" {
				if err := syscall.Mkfifo(stubborn, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			launcher := &cliLauncher{bin: bin}
			var peer launchedProcess
			if tt.remote {
				peer = prepareFakePeer(t, launcher, runDir)
			}
			process, err := launcher.Launch(daemonMapping(runDir, "daemon"), roleCommand{Args: []string{"_broker-production-serve"}})
			if err != nil {
				t.Fatal(err)
			}
			// A test that fails early must not leave the role open.
			t.Cleanup(func() { _ = process.Close() })
			runtimeDir := launcher.runtimes[runDir]
			server := process.(*cliProcess)
			// The fake broker ignores the stop command: do not wait long for it.
			server.waitTimeout = func() <-chan time.Time { return time.After(200 * time.Millisecond) }
			if err := server.WaitReady(); err != nil {
				t.Fatal(err)
			}
			if tt.stubborn != "" {
				// Returns once the daemon ignores SIGTERM.
				if _, err := os.ReadFile(stubborn); err != nil {
					t.Fatal(err)
				}
			}
			closeErr := process.Close()
			if peer != nil {
				// The peer closes last, as closeLaunchedRoles orders it.
				if err := peer.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if tt.wantErr == "" && closeErr != nil {
				t.Fatalf("close = %v", closeErr)
			}
			if tt.wantErr != "" && (closeErr == nil || !strings.Contains(closeErr.Error(), tt.wantErr)) {
				t.Fatalf("close = %v, want %q", closeErr, tt.wantErr)
			}
			if _, err := os.Stat(runtimeDir); tt.wantKept != (err == nil) {
				t.Fatalf("runtime directory stat = %v, want kept = %t", err, tt.wantKept)
			}
			if tt.wantKept {
				return
			}
			for _, dir := range []string{runtimeDir, filepath.Join(runDir, "peer-runtime")} {
				if left := runProcesses(t, dir); len(left) != 0 {
					t.Fatalf("processes left = %v", left)
				}
			}
		})
	}
}

// real I/O: launches a fake peer daemon that never publishes its socket.
func TestLaunchStopsPeerWhenInterrupted(t *testing.T) {
	runDir, bin := shortRunDir(t)
	interrupted := make(chan struct{})
	close(interrupted)
	launcher := &cliLauncher{bin: bin, interrupted: interrupted}
	peer, err := launcher.Launch(daemonMapping(runDir, "ssh_stdio_peer"), roleCommand{Args: []string{"_broker-mux-stdio", "--production"}, Transport: transport{ID: "ssh_stdio", Kind: "ssh_stdio"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	_, err = launcher.Launch(daemonMapping(runDir, "daemon"), roleCommand{Args: []string{"_broker-production-serve"}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Launch = %v, want context.Canceled", err)
	}
	if left := runProcesses(t, filepath.Join(runDir, "peer-runtime")); len(left) != 0 {
		t.Fatalf("peer daemon left running: %v", left)
	}
}

// The scans of a run can miss a process that is being handed over, so one empty
// scan does not end it.
func TestWaitRuntimeUnusedWantsThreeEmptyScans(t *testing.T) {
	tests := []struct {
		name      string
		scans     []int // processes seen by each scan; the last one repeats
		wantScans int
		wantErr   bool
	}{
		{name: "unused", scans: []int{0}, wantScans: 3},
		{name: "process missed twice", scans: []int{0, 0, 1, 0}, wantScans: 6},
		{name: "process stays", scans: []int{1}, wantScans: 102, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				scans := 0
				err := waitRuntimeUnused(func() ([]int, error) {
					seen := tt.scans[min(scans, len(tt.scans)-1)]
					scans++
					return make([]int, seen), nil
				}, time.Second)
				if (err != nil) != tt.wantErr || scans != tt.wantScans {
					t.Fatalf("wait = %v after %d scans, want error = %t after %d", err, scans, tt.wantErr, tt.wantScans)
				}
			})
		})
	}
}

// real I/O: launches processes and listens on a Unix socket.
func TestLaunchFailureLeavesNoPeerNorRuntime(t *testing.T) {
	tests := []struct {
		name string
		role string
		peer bool
	}{
		{name: "daemon role after its peer started", role: "daemon", peer: true},
		{name: "daemon role alone", role: "daemon"},
		{name: "client role alone", role: "client"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runDir, bin := shortRunDir(t)
			launcher := &cliLauncher{bin: bin}
			peerRuntime := filepath.Join(runDir, "peer-runtime")
			if tt.peer {
				prepareFakePeer(t, launcher, runDir)
			}
			// exec rejects a NUL byte, so starting the role itself fails.
			if _, err := launcher.Launch(daemonMapping(runDir, tt.role), roleCommand{Args: []string{"x\x00"}}); err == nil {
				t.Fatal("Launch succeeded")
			}
			if left := runProcesses(t, peerRuntime); len(left) != 0 {
				t.Fatalf("peer daemon left running: %v", left)
			}
			paths, err := filepath.Glob(filepath.Join(runDir, "vev-harness-runtime-*"))
			if err != nil {
				t.Fatal(err)
			}
			// A runtime directory that the peer created stays until it closes.
			if !tt.peer && len(paths) != 0 {
				t.Fatalf("failed launch left runtime directories %q", paths)
			}
		})
	}
}

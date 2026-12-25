//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestClientTracePairsAfterPTYHangup drives the real teardown escalation: a
// live client is severed by closing its controlling PTY master (the harness
// hangup stage) with no graceful "exit\n". A client that dies from the default
// SIGHUP disposition truncates its receive pump's in-flight span, so its trace
// merge fails with an unpaired adapter_receive_start. A client that survives the
// hangup closes its transport and serializes the matching receive-end first, so
// the merge pairs.
// real I/O: launches public CLI processes with PTYs and process groups.
func TestClientTracePairsAfterPTYHangup(t *testing.T) {
	if testing.Short() {
		t.Skip("public CLI hangup lifecycle")
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	// Keep the run directory (and thus the Unix socket path) short: MkdirTemp in
	// the system temp root stays well under the platform socket-path limit.
	runDir, err := os.MkdirTemp("", "vev-hangup-")
	if err != nil {
		t.Fatal(err)
	}
	removeTestTree(t, runDir)
	bin := filepath.Join(runDir, "vev")
	build := exec.Command("go", "build", "-o", bin, "./")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build public CLI: %v\n%s", err, output)
	}

	s := scenario{ID: "hangup-local", Transport: "local", Workload: "idle", Roles: []string{"daemon", "client"}}
	selected, err := manifestTransport(manifest{}, s.Transport)
	if err != nil {
		t.Fatal(err)
	}

	maps := make([]processMapping, 0, len(s.Roles))
	for i, role := range s.Roles {
		pid := fmt.Sprintf("%s-r%03d-%s-%02d", safeName(s.ID), 1, safeName(role), i+1)
		path := filepath.Join(runDir, pid+".jsonl")
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		maps = append(maps, processMapping{ProcessID: pid, ClockDomain: pid, TracePath: path, Role: role, Scenario: s.ID, Run: 1, Identity: "harness-assigned:" + pid})
	}

	launcher := &cliLauncher{bin: bin}
	var daemonProc launchedProcess
	var client *cliProcess
	var clientMapping processMapping
	var launched []launchedRole
	// Runs last: stops whatever was launched when the test fails part way.
	defer func() {
		if err := closeLaunchedRoles(launched); err != nil {
			t.Errorf("close launched roles: %v", err)
		}
	}()
	for _, pm := range launchOrder(maps) {
		p, err := launcher.Launch(pm, routeRoleArgs(s, pm, selected))
		if err != nil {
			t.Fatalf("launch %s: %v", pm.Role, err)
		}
		launched = append(launched, launchedRole{mapping: pm, process: p})
		switch pm.Role {
		case "daemon":
			daemonProc = p
			ready, ok := p.(interface{ WaitReady() error })
			if !ok {
				t.Fatal("daemon role does not expose WaitReady")
			}
			if err := ready.WaitReady(); err != nil {
				t.Fatalf("daemon readiness: %v", err)
			}
		case "client":
			cp, ok := p.(*cliProcess)
			if !ok {
				t.Fatalf("client role is %T, want *cliProcess", p)
			}
			client, clientMapping = cp, pm
		}
	}
	if client == nil || daemonProc == nil {
		t.Fatal("did not launch both roles")
	}
	// Wait until the broker-backed client reaches a real attached shell before
	// severing its terminal. Session carriage tracing now belongs to the broker,
	// not the thin client process.
	if err := client.waitForTerminalReady(); err != nil {
		t.Fatalf("client never reached an attached shell: %v", err)
	}

	requireDaemonsStopped(t, bin)

	// Sever the controlling terminal with no graceful exit. This is the harness
	// hangup escalation stage, delivering SIGHUP to the client session leader.
	if err := client.pty.Close(); err != nil {
		t.Fatalf("close client PTY master: %v", err)
	}
	// Close runs the bounded escalation ladder; the hangup above already severed
	// the PTY, so this should reap gracefully without reaching SIGTERM/SIGKILL.
	if err := client.Close(); err != nil {
		t.Fatalf("client did not exit cleanly after PTY hangup: %v", err)
	}

	// The severed client's trace must pair. On the unfixed client this fails with
	// "missing process-local span pair" for the truncated adapter_receive span.
	if _, err := mergeProcessTraces([]processMapping{clientMapping}); err != nil {
		t.Fatalf("client trace did not pair after PTY hangup: %v", err)
	}
}

// TestDaemonRoleCloseStopsDaemonAfterServerExit ends the foreground server
// behind the harness's back: its detached daemon must still be stopped.
// real I/O: launches public CLI processes and process groups.
func TestDaemonRoleCloseStopsDaemonAfterServerExit(t *testing.T) {
	if testing.Short() {
		t.Skip("public CLI early server exit")
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	runDir, err := os.MkdirTemp("", "vev-early-exit-")
	if err != nil {
		t.Fatal(err)
	}
	removeTestTree(t, runDir)
	bin := filepath.Join(runDir, "vev")
	build := exec.Command("go", "build", "-o", bin, "./")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build public CLI: %v\n%s", err, output)
	}
	m := processMapping{ProcessID: "early-exit", ClockDomain: "early-exit", TracePath: filepath.Join(runDir, "daemon.jsonl"), Role: "daemon", Scenario: "early-exit", Run: 1, Identity: "harness-assigned:early-exit"}
	process, err := (&cliLauncher{bin: bin}).Launch(m, routeRoleArgs(scenario{ID: m.Scenario}, m, transport{}))
	if err != nil {
		t.Fatal(err)
	}
	server, ok := process.(*cliProcess)
	if !ok {
		t.Fatalf("daemon role is %T, want *cliProcess", process)
	}
	defer func() {
		if err := server.Close(); err != nil {
			t.Errorf("close daemon role: %v", err)
		}
	}()
	if err := server.WaitReady(); err != nil {
		t.Fatalf("daemon readiness: %v", err)
	}
	requireDaemonsStopped(t, bin)
	if err := server.cmd.Process.Kill(); err != nil {
		t.Fatalf("end server early: %v", err)
	}
	// Keep the exit result available to Close, which owns reaping.
	server.waitErr <- <-server.waitErr
}

// TestClientGracefulShutdownDrainsTracedStdioDescendant proves the launcher's
// normal client stop exits the attached shell before sending any signal. The
// client then closes and waits for its ssh transport, giving the traced broker mux stdio
// descendant time to serialize its blocked receive's end mark and exit before
// the client is reaped.
// real I/O: launches public CLI processes with PTYs and process groups.
func TestClientGracefulShutdownDrainsTracedStdioDescendant(t *testing.T) {
	if testing.Short() {
		t.Skip("public CLI stdio descendant lifecycle")
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	runDir, err := os.MkdirTemp("", "vev-stdio-drain-")
	if err != nil {
		t.Fatal(err)
	}
	removeTestTree(t, runDir)
	bin := filepath.Join(runDir, "vev")
	build := exec.Command("go", "build", "-o", bin, "./")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build public CLI: %v\n%s", err, output)
	}

	s := scenario{ID: "stdio-drain", Roles: []string{"daemon", "ssh_stdio_peer", "client"}}
	maps := make([]processMapping, 0, len(s.Roles))
	for i, role := range s.Roles {
		id := fmt.Sprintf("%s-r001-%s-%02d", safeName(s.ID), safeName(role), i+1)
		path := filepath.Join(runDir, id+".jsonl")
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		maps = append(maps, processMapping{ProcessID: id, ClockDomain: id, TracePath: path, Role: role, Scenario: s.ID, Run: 1, Identity: "harness-assigned:" + id})
	}

	launcher := &cliLauncher{bin: bin}
	var daemon, peer launchedProcess
	var client *cliProcess
	var peerMapping processMapping
	var launched []launchedRole
	// Runs last: stops whatever was launched when the test fails part way.
	defer func() {
		if err := closeLaunchedRoles(launched); err != nil {
			t.Errorf("close launched roles: %v", err)
		}
	}()
	for _, pm := range launchOrder(maps) {
		var command roleCommand
		switch pm.Role {
		case "daemon":
			command = routeRoleArgs(s, pm, transport{})
		case "ssh_stdio_peer":
			// The broker mux stdio helper carries the remote daemon connection.
			command = roleCommand{Args: []string{"_broker-mux-stdio", "--production"}, Transport: transport{ID: "ssh_stdio", Kind: "ssh_stdio"}}
		case "client":
			command = roleCommand{Args: []string{"attach", "harness@127.0.0.1"}}
		}
		process, err := launcher.Launch(pm, command)
		if err != nil {
			t.Fatalf("launch %s: %v", pm.Role, err)
		}
		launched = append(launched, launchedRole{mapping: pm, process: process})
		switch pm.Role {
		case "daemon":
			daemon = process
			readyProcess, ok := process.(interface{ WaitReady() error })
			if !ok {
				t.Fatalf("daemon process type %T does not support readiness", process)
			}
			if err := readyProcess.WaitReady(); err != nil {
				t.Fatalf("daemon readiness: %v", err)
			}
		case "ssh_stdio_peer":
			peer, peerMapping = process, pm
		case "client":
			var ok bool
			client, ok = process.(*cliProcess)
			if !ok {
				t.Fatalf("client process type = %T, want *cliProcess", process)
			}
		}
	}
	if daemon == nil || peer == nil || client == nil {
		t.Fatal("did not launch complete stdio process tree")
	}
	if err := client.waitForTerminalReady(); err != nil {
		t.Fatalf("stdio client never reached an attached shell: %v", err)
	}
	requireDaemonsStopped(t, bin)
	processGroup := client.cmd.Process.Pid
	if err := client.Close(); err != nil {
		t.Fatalf("graceful client close: %v", err)
	}
	if _, err := mergeProcessTraces([]processMapping{peerMapping}); err != nil {
		t.Fatalf("stdio descendant trace did not drain: %v", err)
	}
	if err := waitForProcessGroupGone(processGroup, 10*time.Second); err != nil {
		t.Fatal(err)
	}
}

// requireDaemonsStopped fails the test if a daemon running this test's own
// binary outlives the role closers. It checks as a cleanup, after the deferred
// closes and before the run directory is removed. It only observes: it never
// signals a process.
func requireDaemonsStopped(t *testing.T, bin string) {
	t.Helper()
	if len(daemonsRunning(t, bin)) == 0 {
		t.Fatalf("no daemon runs %s; the leak check would prove nothing", bin)
	}
	t.Cleanup(func() {
		for _, pid := range daemonsRunning(t, bin) {
			// Waiting on the process group is only meaningful for its leader.
			if pgid, err := syscall.Getpgid(pid); err == nil && pgid != pid {
				t.Errorf("daemon %d does not lead its process group %d", pid, pgid)
				continue
			}
			if err := waitForProcessGroupGone(pid, 10*time.Second); err != nil {
				t.Errorf("daemon %d left running: %v", pid, err)
			}
		}
	})
}

func daemonsRunning(t *testing.T, bin string) []int {
	t.Helper()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	var daemons []int
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		// A process may exit, or belong to another user, while being listed.
		if exe, err := os.Readlink(filepath.Join("/proc", entry.Name(), "exe")); err != nil || exe != bin {
			continue
		}
		cmdline, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "cmdline"))
		if err == nil && strings.HasSuffix(string(cmdline), "\x00--daemon\x00") {
			daemons = append(daemons, pid)
		}
	}
	return daemons
}

func waitForProcessGroupGone(pgid int, timeout time.Duration) error {
	return pollUntil(timeout, func() (bool, error) {
		err := syscall.Kill(-pgid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("probe process group %d: %w", pgid, err)
		}
		return false, nil
	})
}

// pollUntil is only for kernel process-group disappearance: descendants are not
// owned waitable children and kill(0) has no portable notification source.
//
//testpolicy:realtime kernel process-group disappearance has no notification source
func pollUntil(timeout time.Duration, ready func() (bool, error)) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		done, err := ready()
		if done || err != nil {
			return err
		}
		select {
		case <-ticker.C:
		case <-deadline.C:
			return fmt.Errorf("process group remained after shutdown")
		}
	}
}

//go:build linux

package main

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
)

func TestSystemClockSleepEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		err := systemClock{start}.Sleep(ctx, time.Hour)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Fatalf("Sleep = %v after %v", err, time.Since(start))
		}
	})
}

func TestCLIProcessWaitsEndWhenInterrupted(t *testing.T) {
	tests := []struct {
		name string
		wait func(*cliProcess) error
	}{
		{name: "readiness output", wait: (*cliProcess).waitForTerminalReady},
		{name: "application output", wait: func(p *cliProcess) error { return p.waitForTerminalMarker([]byte("marker"), nil) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				p := &cliProcess{interrupted: ctx.Done(), chunks: make(chan []byte), waitErr: make(chan error)}
				if err := tt.wait(p); !errors.Is(err, context.Canceled) {
					t.Fatalf("wait = %v, want context.Canceled", err)
				}
			})
		})
	}
}

// real I/O: interrupts the wait on a readiness probe process.
func TestCLIProcessWaitReadyEndsWhenInterrupted(t *testing.T) {
	interrupted := make(chan struct{})
	close(interrupted)
	// The probe outlasts any reasonable test, but not a broken one forever.
	p := &cliProcess{interrupted: interrupted, readyCommand: exec.Command("sleep", "10"), waitErr: make(chan error, 1)}
	if err := p.WaitReady(); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitReady() = %v, want context.Canceled", err)
	}
	if p.readyCommand.ProcessState == nil {
		t.Fatal("readiness probe was not reaped")
	}
}

// real I/O: exercises file-backed run evidence.
func TestRunOneGivesItsLauncherTheInterrupt(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	h := defaultHarness()
	// Cancelled before the first launch: no process starts.
	_, err := h.runOne(ctx, options{out: t.TempDir()}, manifest{}, scenario{ID: "interrupted", Roles: []string{"daemon"}}, 1, io.Discard)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("runOne = %v, want context.Canceled", err)
	}
	launcher, ok := h.launcher.(*cliLauncher)
	if !ok || launcher.interrupted != ctx.Done() {
		t.Fatalf("launcher = %#v, want one interrupted by the run context", h.launcher)
	}
}

// real I/O: exercises file-backed run evidence.
func TestRunOneClosesRolesWhenInterrupted(t *testing.T) {
	tests := []struct {
		name  string
		sleep int // the sleep during which the run is interrupted
	}{
		{name: "warmup", sleep: 1},
		{name: "measurement", sleep: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			clock := newMockclock(t)
			var tick int64
			sleeps := 0
			clock.EXPECT().Now().RunAndReturn(func() int64 { tick += 10; return tick })
			clock.EXPECT().Sleep(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, d time.Duration) error {
				if sleeps++; sleeps == tt.sleep {
					cancel()
				}
				tick += d.Nanoseconds()
				return ctx.Err()
			})
			state := &launcherState{}
			h := defaultHarness()
			h.clock, h.launcher = clock, newLauncherMock(t, state)
			_, err := h.runOne(ctx, options{out: t.TempDir(), warmup: time.Second, duration: minimumDuration}, manifest{}, scenario{ID: "interrupted", Roles: []string{"daemon", "client"}}, 1, io.Discard)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("runOne = %v, want context.Canceled", err)
			}
			if len(state.process) != 2 || !state.process[0].closed || !state.process[1].closed {
				t.Fatalf("roles left open: %+v", state.process)
			}
		})
	}
}

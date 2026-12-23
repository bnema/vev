//go:build linux

package pty_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"bnema.dev/vev/internal/adapters/pty"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"github.com/stretchr/testify/require"
)

// readAll drains p until EOF or the deadline, returning what was read.
//
//testpolicy:realtime real PTY and child process
func readAll(t *testing.T, p ports.PTY, deadline time.Duration) []byte {
	t.Helper()
	type res struct {
		b   []byte
		err error
	}
	ch := make(chan res, 1)
	go func() {
		var buf bytes.Buffer
		_, err := io.Copy(&buf, p)
		ch <- res{buf.Bytes(), err}
	}()
	select {
	case r := <-ch:
		require.NoError(t, r.err)
		return r.b
	case <-time.After(deadline):
		t.Fatal("timed out reading from pty")
		return nil
	}
}

func newFactory() ports.PTYFactory { return pty.NewFactory() }

func TestFactory_ImplementsPort(t *testing.T) {
	var _ ports.PTYFactory = pty.NewFactory()
}

// real I/O: opens PTYs and runs child processes.
func TestOpen_EchoRoundtrip(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping pty integration test in -short mode")
	}
	f := newFactory()
	p, err := f.Open(context.Background(), "cat", nil, os.Environ(), "", domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })

	_, err = io.WriteString(p, "roundtrip\n")
	require.NoError(t, err)

	// cat echoes input back on the master; read until we see it.
	buf := make([]byte, 256)
	deadline := time.Now().Add(5 * time.Second)
	var got string
	for !strings.Contains(got, "roundtrip") {
		if time.Now().After(deadline) {
			t.Fatalf("did not read echoed data, got %q", got)
		}
		n, rerr := p.Read(buf)
		got += string(buf[:n])
		if rerr != nil {
			require.ErrorIs(t, rerr, io.EOF)
			break
		}
	}
	require.Contains(t, got, "roundtrip")

	// Close terminates the still-running cat.
	require.NoError(t, p.Close())
}

// real I/O: opens PTYs and runs child processes.
func TestForegroundPgid(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping pty integration test in -short mode")
	}
	f := newFactory()
	p, err := f.Open(context.Background(), "sh", []string{"-c", "sleep 2"}, os.Environ(), "", domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })

	pgid, err := p.ForegroundPgid()
	require.NoError(t, err)
	require.Greater(t, pgid, 0)
}

// real I/O: opens PTYs and runs child processes.
func TestResize_SttySize(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping pty integration test in -short mode")
	}
	tests := []struct {
		name    string
		initial domain.Size
		resize  *domain.Size
		script  string
		want    string
	}{
		{
			name:    "initial size honored before spawn",
			initial: domain.Size{Cols: 80, Rows: 24},
			script:  "stty size",
			want:    "24 80",
		},
		{
			name:    "resize before child reads size",
			initial: domain.Size{Cols: 80, Rows: 24},
			resize:  &domain.Size{Cols: 120, Rows: 40},
			script:  "sleep 0.2; stty size",
			want:    "40 120",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFactory()
			p, err := f.Open(context.Background(), "sh", []string{"-c", tt.script}, os.Environ(), "", domain.Geometry{Size: tt.initial})
			require.NoError(t, err)
			t.Cleanup(func() { _ = p.Close() })

			if tt.resize != nil {
				require.NoError(t, p.Resize(domain.Geometry{Size: *tt.resize}))
			}

			out := readAll(t, p, 5*time.Second)
			require.Equal(t, tt.want, strings.TrimSpace(string(out)))
		})
	}
}

// The child outlives the test unless Open hands its live context to the PTY.
//
// real I/O: opens a PTY and runs a child process.
func TestOpen_CancellationEndsChild(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping pty integration test in -short mode")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p, err := newFactory().Open(ctx, "sleep", []string{"60"}, os.Environ(), "", domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })

	cancel()
	readAll(t, p, 5*time.Second)
}

//go:build linux || darwin

package pty_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"bnema.dev/libnefer/mux/rawterm"
	"bnema.dev/vev/internal/adapters/pty"
	"bnema.dev/vev/internal/domain"
	"github.com/stretchr/testify/require"
)

const winsizeHelperEnv = "VEV_PTY_TEST_WINSIZE_HELPER"

// TestWinsizeHelper is the child of TestOpen_Geometry: stty cannot report pixel
// dimensions, so the test binary reads its own terminal.
func TestWinsizeHelper(t *testing.T) {
	if os.Getenv(winsizeHelperEnv) == "" {
		t.Skip("helper process only")
	}
	ws, err := rawterm.GetWinsize(int(os.Stdin.Fd()))
	require.NoError(t, err)
	fmt.Printf("winsize=%d,%d,%d,%d;", ws.Col, ws.Row, ws.Xpixel, ws.Ypixel)
}

// real I/O: opens PTYs and runs child processes.
func TestOpen_Geometry(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping pty integration test in -short mode")
	}
	cells := domain.Size{Cols: 80, Rows: 24}
	tests := []struct {
		name     string
		geometry domain.Geometry
		want     string
	}{
		{name: "cells and pixels", geometry: domain.Geometry{Size: cells, PixelWidth: 640, PixelHeight: 384}, want: "winsize=80,24,640,384;"},
		{name: "lone pixel width", geometry: domain.Geometry{Size: cells, PixelWidth: 640}, want: "winsize=80,24,0,0;"},
		{name: "lone pixel height", geometry: domain.Geometry{Size: cells, PixelHeight: 384}, want: "winsize=80,24,0,0;"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := append(os.Environ(), winsizeHelperEnv+"=1")
			p, err := pty.NewFactory().Open(context.Background(), os.Args[0], []string{"-test.run=^TestWinsizeHelper$"}, env, "", tt.geometry)
			require.NoError(t, err)
			t.Cleanup(func() { _ = p.Close() })

			output := make(chan string, 1)
			go func() {
				var b strings.Builder
				_, _ = io.Copy(&b, p)
				output <- b.String()
			}()
			select {
			case got := <-output:
				require.Contains(t, got, tt.want)
			case <-time.After(10 * time.Second):
				t.Fatal("timed out reading from pty")
			}
		})
	}
}

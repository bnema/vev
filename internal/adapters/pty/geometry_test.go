//go:build linux || darwin

package pty_test

import (
	"bufio"
	"context"
	"fmt"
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

// TestWinsizeHelper is the child of TestGeometry: stty cannot report pixel
// dimensions, so the test binary reads its own terminal, before and after a
// line of input.
func TestWinsizeHelper(t *testing.T) {
	if os.Getenv(winsizeHelperEnv) == "" {
		t.Skip("helper process only")
	}
	for _, when := range []string{"open", "resized"} {
		ws, err := rawterm.GetWinsize(int(os.Stdin.Fd()))
		require.NoError(t, err)
		fmt.Printf("%s=%d,%d,%d,%d;", when, ws.Col, ws.Row, ws.Xpixel, ws.Ypixel)
		if when == "open" {
			_, err = bufio.NewReader(os.Stdin).ReadString('\n')
			require.NoError(t, err)
		}
	}
}

// real I/O: opens PTYs and runs child processes.
func TestGeometry(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping pty integration test in -short mode")
	}
	cells, resized := domain.Size{Cols: 80, Rows: 24}, domain.Size{Cols: 100, Rows: 30}
	tests := []struct {
		name     string
		geometry domain.Geometry
		resize   domain.Geometry
		want     []string
	}{
		{name: "cells and pixels", geometry: domain.Geometry{Size: cells, PixelWidth: 640, PixelHeight: 384}, resize: domain.Geometry{Size: resized, PixelWidth: 800, PixelHeight: 480}, want: []string{"open=80,24,640,384;", "resized=100,30,800,480;"}},
		{name: "lone pixel width", geometry: domain.Geometry{Size: cells, PixelWidth: 640}, resize: domain.Geometry{Size: resized, PixelWidth: 800}, want: []string{"open=80,24,0,0;", "resized=100,30,0,0;"}},
		{name: "lone pixel height", geometry: domain.Geometry{Size: cells, PixelHeight: 384}, resize: domain.Geometry{Size: resized, PixelHeight: 480}, want: []string{"open=80,24,0,0;", "resized=100,30,0,0;"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := append(os.Environ(), winsizeHelperEnv+"=1")
			p, err := pty.NewFactory().Open(context.Background(), os.Args[0], []string{"-test.run=^TestWinsizeHelper$"}, env, "", tt.geometry)
			require.NoError(t, err)
			t.Cleanup(func() { _ = p.Close() })

			opened, output := make(chan struct{}), make(chan string, 1)
			go func() {
				var got strings.Builder
				seen, buf := false, make([]byte, 1024)
				for {
					n, err := p.Read(buf)
					got.Write(buf[:n])
					if !seen && strings.Contains(got.String(), ";") {
						seen = true
						close(opened)
					}
					if err != nil {
						output <- got.String()
						return
					}
				}
			}()
			deadline := time.After(10 * time.Second)
			select {
			case <-opened:
			case got := <-output:
				t.Fatalf("child ended early: %q", got)
			case <-deadline:
				t.Fatal("timed out waiting for the child")
			}
			require.NoError(t, p.Resize(tt.resize))
			_, err = p.Write([]byte("\n"))
			require.NoError(t, err)
			select {
			case got := <-output:
				for _, want := range tt.want {
					require.Contains(t, got, want)
				}
			case <-deadline:
				t.Fatal("timed out reading from pty")
			}
		})
	}
}

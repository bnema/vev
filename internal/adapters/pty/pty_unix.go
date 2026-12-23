//go:build linux || darwin

package pty

import (
	"context"

	muxpty "bnema.dev/libnefer/mux/pty"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/platform"
	"bnema.dev/vev/internal/ports"
)

// Factory implements ports.PTYFactory on supported Unix platforms.
type Factory struct{}

// NewFactory returns a Unix PTY factory.
func NewFactory() *Factory { return &Factory{} }

// Open spawns command with args attached to a freshly allocated pseudo-terminal
// and returns the master side as a ports.PTY. env supplies the child environment
// (nil means inherit the current process environment). TERM is selected from
// the host's available terminfo entries; other entries are preserved. geometry
// sets the terminal window geometry before the child's first query.
func (Factory) Open(ctx context.Context, command string, args []string, env []string, dir string, geometry domain.Geometry) (ports.PTY, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir = platform.DirOrHome(dir)
	env = paneEnvironment(ctx, env, dir)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p, err := muxpty.Start(ctx, muxpty.Options{
		Command: command,
		Args:    args,
		Env:     env,
		Dir:     dir,
		Size:    size(geometry),
	})
	if err != nil {
		return nil, err
	}
	return &unixPTY{p}, nil
}

// unixPTY adapts a mux PTY to ports.PTY, which resizes by domain geometry.
type unixPTY struct{ *muxpty.PTY }

var _ ports.PTY = (*unixPTY)(nil)

// Resize updates the terminal window geometry.
func (p *unixPTY) Resize(geometry domain.Geometry) error {
	return p.PTY.Resize(size(geometry))
}

func size(geometry domain.Geometry) muxpty.Size {
	return muxpty.Size{
		Cols:        geometry.Cols,
		Rows:        geometry.Rows,
		PixelWidth:  geometry.PixelWidth,
		PixelHeight: geometry.PixelHeight,
	}
}

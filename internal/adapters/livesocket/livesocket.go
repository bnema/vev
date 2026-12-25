// Package livesocket implements ports.LiveSockets with the live sockets of
// bnema.dev/libnefer/mux/livesocket under the name "vev":
// <dir>/live/<session incarnation>/{wayland,ssh-agent,env}, and
// <dir>/live/vev.fish, the fish prompt hook that reads env.
package livesocket

import (
	"errors"
	"fmt"

	muxlivesocket "bnema.dev/libnefer/mux/livesocket"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
)

// programName names the hook script and its fish variables, and the variable
// that must stay ports.ShellEnvironmentVariable.
const programName = "vev"

// Sockets manages the live socket links of one daemon.
type Sockets struct{ sockets *muxlivesocket.Sockets }

var _ ports.LiveSockets = (*Sockets)(nil)

// New returns the live sockets rooted in dir, the daemon's socket directory.
// Nothing is created until the first write.
func New(dir string) (*Sockets, error) {
	sockets, err := muxlivesocket.New(dir, programName)
	if err != nil {
		return nil, err
	}
	return &Sockets{sockets: sockets}, nil
}

// FishQuote quotes value as one fish word.
func FishQuote(value string) string { return muxlivesocket.FishQuote(value) }

// librarySocket maps a port socket; an unknown one maps to zero, which the
// library rejects.
func librarySocket(socket ports.LiveSocket) muxlivesocket.Socket {
	switch socket {
	case ports.LiveSocketWayland:
		return muxlivesocket.Wayland
	case ports.LiveSocketSSHAgent:
		return muxlivesocket.SSHAgent
	default:
		return 0
	}
}

// Link implements ports.LiveSockets.
func (s *Sockets) Link(session domain.IncarnationID, socket ports.LiveSocket, runtimeDir, value string) (string, error) {
	address, err := s.sockets.Link(session, librarySocket(socket), runtimeDir, value)
	if errors.Is(err, muxlivesocket.ErrDeadAddress) {
		err = fmt.Errorf("%w: %w", ports.ErrDeadLiveAddress, err)
	}
	return address, err
}

// Unlink implements ports.LiveSockets.
func (s *Sockets) Unlink(session domain.IncarnationID, socket ports.LiveSocket) error {
	return s.sockets.Unlink(session, librarySocket(socket))
}

// DiscoverWayland implements ports.LiveSockets.
func (s *Sockets) DiscoverWayland(runtimeDir string) (string, bool, error) {
	return s.sockets.DiscoverWayland(runtimeDir)
}

// PublishEnvironment implements ports.LiveSockets.
func (s *Sockets) PublishEnvironment(session domain.IncarnationID, data []byte) error {
	return s.sockets.PublishEnvironment(session, data)
}

// FishHook implements ports.LiveSockets.
func (s *Sockets) FishHook(session domain.IncarnationID) (string, bool) {
	return s.sockets.FishHook(session)
}

// WriteFishHook publishes the fish prompt hook. Call it at daemon startup;
// FishHook reports no hook until it succeeded.
func (s *Sockets) WriteFishHook() error { return s.sockets.WriteFishHook() }

// Prune removes what earlier daemons left behind. Call it only at daemon
// startup, under the daemon's lifetime lock, before any link is made.
func (s *Sockets) Prune() error { return s.sockets.Prune() }

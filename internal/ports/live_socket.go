package ports

import (
	"errors"

	"bnema.dev/vev/internal/domain"
)

// ErrDeadLiveAddress reports that a value is a live address leading nowhere. It
// must not be handed to any program.
var ErrDeadLiveAddress = errors.New("ports: live socket address leads nowhere")

// LiveSocket names one of the stable socket addresses of a session.
type LiveSocket uint8

const (
	// LiveSocketWayland is the session's Wayland compositor address.
	LiveSocketWayland LiveSocket = iota + 1
	// LiveSocketSSHAgent is the session's SSH agent address.
	LiveSocketSSHAgent
)

// ShellEnvironmentVariable hands a shell running the FishHook the values it was
// launched with, in the format of PublishEnvironment.
const ShellEnvironmentVariable = "VEV_SHELL_ENV"

// LiveSockets owns the per-session state that running programs follow: stable
// socket addresses that can be repointed, and an environment file that shells
// reread. Calls for one session must be serialized by the caller.
type LiveSockets interface {
	// Link points the session's address for socket at value and returns that
	// absolute address. A relative value is resolved against runtimeDir. A
	// value that is itself a live address is resolved to its real target. When
	// that target is missing behind the session's own address, an existing link
	// is kept and its address returned; a live address otherwise leading
	// nowhere, including in a cycle, returns ErrDeadLiveAddress. Any other failure returns an error and no address.
	Link(session domain.IncarnationID, socket LiveSocket, runtimeDir, value string) (string, error)
	// Unlink removes the session's address for socket, if any.
	Unlink(session domain.IncarnationID, socket LiveSocket) error
	// DiscoverWayland returns the compositor socket with the lowest display
	// number in runtimeDir, if there is one.
	DiscoverWayland(runtimeDir string) (path string, found bool, err error)
	// PublishEnvironment atomically replaces the session's environment file
	// with data, one KEY=value line per variable.
	PublishEnvironment(session domain.IncarnationID, data []byte) error
	// FishHook returns the fish command that installs a prompt hook following
	// the session's environment file, if the hook is available.
	FishHook(session domain.IncarnationID) (command string, ok bool)
}

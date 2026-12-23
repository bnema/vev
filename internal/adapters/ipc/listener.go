package ipc

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"

	"bnema.dev/libnefer/mux/safedir"
	"bnema.dev/libnefer/mux/unixsock"
	"bnema.dev/vev/internal/protocol/wire"
)

// socketFileName is the fixed name of the daemon's listening socket within
// its socket directory.
const socketFileName = "daemon.sock"

// ErrDaemonRunning is returned by Listen when the socket path is already
// bound by a live daemon (a dial-probe against it succeeded).
var ErrDaemonRunning = errors.New("ipc: a daemon is already listening on this socket")

// unixListener implements wire.Listener over an AF_UNIX SOCK_STREAM
// listener.
type unixListener struct {
	ln   *net.UnixListener
	addr string
	opts []Option
}

// Listen creates the socket directory (0700) if needed and starts
// listening on dir/daemon.sock (chmod 0600 after bind).
//
// If the socket path is already bound (EADDRINUSE), Listen dial-probes it:
// a failed dial (connection refused, or the file having vanished) means
// the previous owner died without cleaning up, so the stale socket file is
// unlinked and bind is retried (race-safely, never unlinking a socket a
// racing owner rebound in the probe window). A successful dial means a live
// daemon owns the socket, and Listen returns ErrDaemonRunning.
func Listen(dir string, opts ...Option) (wire.Listener, error) {
	if err := safedir.EnsurePrivate(dir); err != nil {
		return nil, fmt.Errorf("ipc: securing socket directory: %w", err)
	}

	sockPath := filepath.Join(dir, socketFileName)

	ln, err := unixsock.Bind(sockPath)
	if err != nil {
		switch {
		case errors.Is(err, unixsock.ErrInUse):
			err = ErrDaemonRunning
		case errors.Is(err, unixsock.ErrForeignPath):
			// The public endpoint never classified this as ErrMuxForeignPath.
			err = fmt.Errorf("ipc: %s exists and is not a socket", sockPath)
		}
		return nil, fmt.Errorf("ipc: listen on %s: %w", sockPath, err)
	}

	if err := os.Chmod(sockPath, 0o600); err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("ipc: chmod %s: %w", sockPath, err)
	}

	return &unixListener{ln: ln, addr: sockPath, opts: opts}, nil
}

// Accept waits for and returns the next connection, wrapped as a
// wire.Transport.
func (l *unixListener) Accept() (wire.Transport, error) {
	conn, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	return NewTransport(conn, l.opts...), nil
}

// Close stops accepting connections. The underlying net.UnixListener
// unlinks the socket file on close (default behavior for listeners it
// created).
func (l *unixListener) Close() error {
	return l.ln.Close()
}

// Addr returns the filesystem path of the listening socket.
func (l *unixListener) Addr() string {
	return l.addr
}

// SocketDir returns the directory vev's daemon should place its socket in:
// $XDG_RUNTIME_DIR/vev if set, else /run/user/<uid>/vev if that directory
// exists, else /tmp/vev-<uid>. An XDG root too long for the longest
// production endpoint (broker/broker.sock) uses a deterministic, per-user
// private directory in /tmp instead. Hash the complete root so isolated
// environments never fall back to the ordinary user's daemon. Listeners and
// lifecycle locks still validate ownership and mode; no symlink is introduced.
func SocketDir() string {
	return SocketDirFor(os.Getenv("XDG_RUNTIME_DIR"), os.Getuid())
}

// SocketDirFor is SocketDir for a given XDG_RUNTIME_DIR value and uid.
func SocketDirFor(xdg string, uid int) string {
	if xdg != "" {
		dir := filepath.Join(xdg, "vev")
		if len(filepath.Join(dir, "broker", "broker.sock")) > unixsock.MaxPathLen {
			return fmt.Sprintf("/tmp/vev-%d-%x", uid, sha256.Sum256([]byte(dir)))
		}
		return dir
	}

	runUser := fmt.Sprintf("/run/user/%d", uid)
	if fi, err := os.Stat(runUser); err == nil && fi.IsDir() {
		return filepath.Join(runUser, "vev")
	}

	return fmt.Sprintf("/tmp/vev-%d", uid)
}

// Private daemonmux Unix carriage.
//
// This file adapts the private Unix sockets of libnefer/mux/unixsock, which own
// path validation, parent directory and socket modes, stale recovery, peer
// credential verification, and inode-scoped unlink, to the raw bounded
// transport that internal/adapters/daemonmux runs over. It is deliberately
// separate from the daemon's public Listen/DialContext pair: the mux carriage
// is bound at a caller-supplied, isolated path, never the live production
// daemon.sock.

package ipc

import (
	"context"
	"errors"
	"fmt"
	"net"

	"bnema.dev/libnefer/mux/unixsock"
	"bnema.dev/vev/internal/protocol/wire"
)

// Mux carriage sentinels. They are typed so a caller can classify a path,
// platform, or peer-credential outcome without matching on message text.
var (
	// ErrMuxPath reports an invalid caller-supplied carriage path: empty,
	// relative, unclean, too long, containing a NUL, or naming a connection
	// that is not a Unix socket.
	ErrMuxPath = unixsock.ErrPath
	// ErrMuxForeignPath reports a mux path that already exists and is not a
	// socket. ListenMux refuses it without removing the caller's file.
	ErrMuxForeignPath = unixsock.ErrForeignPath
	// ErrMuxUnsupported reports a same-user peer-credential check on a
	// platform or build that has none. The carriage fails closed: it never
	// admits an unverified peer.
	ErrMuxUnsupported = unixsock.ErrUnsupported
	// ErrMuxPeerRejected reports a connected AF_UNIX peer whose kernel
	// credentials are not the current effective user, or could not be read.
	ErrMuxPeerRejected = unixsock.ErrPeerRejected
)

// PeerVerifier checks one connected AF_UNIX peer's kernel credentials. It
// returns nil only for a peer proven to be the current effective user. It is a
// function type so a caller (or test) can inject an observable refusal without
// root; SameUserPeerVerifier returns the platform default.
type PeerVerifier = unixsock.PeerVerifier

// SameUserPeerVerifier returns this build's default same-user peer verifier:
// kernel peer credentials on Linux and darwin, or a fail-closed refusal on a
// platform or build without them.
func SameUserPeerVerifier() PeerVerifier { return unixsock.SameUser() }

// MuxListener is the listener half of a private daemonmux Unix carriage. Accept
// returns a raw bounded transport (Send/RecvBounded/Close) ready for the
// daemonmux FramedCarrierBridge, and verifies same-user peer credentials before
// handing it out. Close unblocks a blocked Accept and removes only the socket
// inode this listener created.
type MuxListener interface {
	Accept() (wire.BoundedTransport, error)
	Close() error
	Addr() string
}

// muxListener implements MuxListener over one private Unix socket.
type muxListener struct {
	ln   *unixsock.Listener
	opts []Option
}

var _ MuxListener = (*muxListener)(nil)

// ListenMux binds the private daemonmux carriage at exactly path and returns a
// listener that verifies same-user peer credentials before handing out a raw
// bounded transport.
//
// path is caller-supplied and isolation is the caller's responsibility: it must
// be an absolute, cleaned path inside an owner-only directory and must not be
// the daemon's public daemon.sock. ListenMux creates or validates the parent
// directory as 0700 (safedir.EnsurePrivate), refuses a path that already exists
// and is not a socket without removing it, recovers race-safely from a stale
// socket left by a dead owner, and tightens the bound socket to 0600. A live
// owner already bound at path is reported as ErrDaemonRunning.
func ListenMux(path string, opts ...Option) (MuxListener, error) {
	return ListenMuxWithPeerVerifier(path, nil, opts...)
}

// ListenMuxWithPeerVerifier binds the private carriage exactly like ListenMux
// but admits peers with an injected verifier instead of the platform default.
// It exists so a caller or test can supply an explicit admission policy (or
// observe a deterministic refusal without root); a nil verifier falls back to
// the platform default. Every other security property - owner-only parent,
// 0600 socket, race-safe stale recovery, foreign-path refusal, inode-scoped
// unlink on Close - is unchanged.
func ListenMuxWithPeerVerifier(path string, verify PeerVerifier, opts ...Option) (MuxListener, error) {
	ln, err := unixsock.Listen(path, verify)
	if err != nil {
		if errors.Is(err, unixsock.ErrInUse) {
			return nil, fmt.Errorf("ipc: listen on mux socket %s: %w", path, ErrDaemonRunning)
		}
		return nil, err
	}
	return &muxListener{ln: ln, opts: opts}, nil
}

// DialMuxContext connects to the private daemonmux carriage at exactly path and
// returns a raw bounded transport (Send/RecvBounded/Close) ready for the
// daemonmux FramedCarrierBridge. The peer's kernel credentials are verified as
// the current effective user before the transport is returned; a peer that
// cannot be proven same-user is refused and its connection closed.
//
// A dial failure (no carriage bound, or a stale path) is wrapped so callers can
// distinguish it; cancellation and deadline errors are preserved for
// classification.
func DialMuxContext(ctx context.Context, path string, opts ...Option) (wire.BoundedTransport, error) {
	return DialMuxContextWithPeerVerifier(ctx, path, nil, opts...)
}

// DialMuxContextWithPeerVerifier connects to the private carriage exactly like
// DialMuxContext but verifies the accepted peer with an injected verifier
// instead of the platform default. A nil verifier falls back to the platform
// default; a peer the verifier refuses is closed without being handed out.
func DialMuxContextWithPeerVerifier(ctx context.Context, path string, verify PeerVerifier, opts ...Option) (wire.BoundedTransport, error) {
	conn, err := unixsock.Dial(ctx, path, verify)
	if err != nil {
		return nil, err
	}
	return newBoundedTransport(conn, opts...), nil
}

// newBoundedTransport wraps a verified Unix connection. NewTransport always
// returns a unixTransport, which is statically bounded.
func newBoundedTransport(conn *net.UnixConn, opts ...Option) wire.BoundedTransport {
	return NewTransport(conn, opts...).(wire.BoundedTransport)
}

// Accept waits for the next connection on the bound socket. A peer that fails
// verification is closed and the refusal returned, so an unverified carriage is
// never admitted. Accept fails once the listener is closed (Close unblocks it).
func (l *muxListener) Accept() (wire.BoundedTransport, error) {
	conn, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	return newBoundedTransport(conn, l.opts...), nil
}

// Addr returns the bound filesystem path.
func (l *muxListener) Addr() string { return l.ln.Addr() }

// Close stops accepting, unblocking a blocked Accept, and removes the socket
// only if the pathname still names the inode this listener created. A caller
// replacement is preserved. Close is idempotent and concurrent-safe.
func (l *muxListener) Close() error {
	if l == nil {
		return nil
	}
	return l.ln.Close()
}

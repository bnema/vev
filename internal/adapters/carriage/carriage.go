// Package carriage carries wire envelopes over the SSH and QUIC connections of
// libnefer/mux. The library owns the connections and their framing; this package
// owns what is specific to vev: the envelope type, the QUIC names and the exit
// code of the remote helper.
package carriage

import (
	"bnema.dev/libnefer/mux/quic"

	"bnema.dev/vev/internal/protocol/wire"
)

// The QUIC names are part of the wire contract: a peer with another ALPN does
// not connect.
const (
	quicProtocol   = "vev/1"
	quicServerName = "vev-bootstrap"
)

// ExitNoDaemon is the exit code of the remote helper when its host has no
// daemon to reach. OpenSSH uses 255 for its own failures.
const ExitNoDaemon = 73

// QUICConfig returns the QUIC settings that every vev peer uses.
func QUICConfig() quic.Config {
	return quic.Config{Protocol: quicProtocol, ServerName: quicServerName}
}

// Conn is a message connection of libnefer/mux: an *ssh.Conn or a *quic.Conn.
type Conn interface {
	Send([]byte) error
	Recv() ([]byte, error)
	RecvBounded(limit uint64) ([]byte, error)
	Close() error
}

type transport struct{ conn Conn }

// NewTransport returns conn as a transport of envelopes. Errors are those of
// conn, unchanged. Closing the transport closes conn; a caller that needs more
// than the transport, such as (*quic.Conn).WaitClosed, keeps conn.
func NewTransport(conn Conn) wire.BoundedTransport { return transport{conn: conn} }

func (t transport) Send(envelope wire.Envelope) error { return t.conn.Send(envelope.Payload) }

func (t transport) Recv() (wire.Envelope, error) {
	payload, err := t.conn.Recv()
	return wire.Envelope{Payload: payload}, err
}

func (t transport) RecvBounded(limit uint64) (wire.Envelope, error) {
	payload, err := t.conn.RecvBounded(limit)
	return wire.Envelope{Payload: payload}, err
}

func (t transport) Close() error { return t.conn.Close() }

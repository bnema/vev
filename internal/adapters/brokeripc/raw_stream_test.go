package brokeripc

import (
	"context"
	"encoding/binary"
	"io"
	"sync"
	"testing"
	"testing/synctest"

	"bnema.dev/vev/internal/adapters/brokerwire"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// rawRelayState is the plain state behind the relay core mock: it records the
// opaque envelopes the stream relays toward the daemon.
type rawRelayState struct {
	received chan []byte
	done     chan struct{}
	once     sync.Once
}

func newRawRelayCoreMock(t *testing.T, opts ...func(*portsmocks.MockBrokerEnvelopeStream, *rawRelayState)) (*portsmocks.MockBrokerEnvelopeStream, *rawRelayState) {
	t.Helper()
	state := &rawRelayState{received: make(chan []byte, 1), done: make(chan struct{})}
	m := portsmocks.NewMockBrokerEnvelopeStream(t)
	for _, opt := range opts {
		opt(m, state)
	}
	m.EXPECT().SendEnvelope(mock.Anything).RunAndReturn(func(payload []byte) error {
		state.received <- append([]byte(nil), payload...)
		return nil
	}).Maybe()
	m.EXPECT().RecvEnvelope().RunAndReturn(func() ([]byte, error) { <-state.done; return nil, io.EOF }).Maybe()
	m.EXPECT().Done().RunAndReturn(func() <-chan struct{} { return state.done }).Maybe()
	m.EXPECT().Err().Return(nil).Maybe()
	m.EXPECT().Close().RunAndReturn(func() error {
		state.once.Do(func() { close(state.done) })
		return nil
	}).Maybe()
	return m, state
}

func TestServerStreamRelaysOpaqueEnvelopes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		coreMock, core := newRawRelayCoreMock(t)
		session := &serverSession{ctx: context.Background(), cfg: Config{}.withDefaults()}
		stream, err := newServerStream(session, 1, coreMock)
		require.NoError(t, err)
		session.wg.Add(1)
		go stream.relayClient()
		payload := []byte{0xff, 0xfe, 0xfd, 0x80}
		frame := make([]byte, 4+len(payload))
		binary.BigEndian.PutUint32(frame[:4], uint32(len(payload)))
		copy(frame[4:], payload)
		require.NoError(t, stream.deliver(frame[:2]))
		require.NoError(t, stream.deliver(frame[2:]))
		synctest.Wait()
		select {
		case got := <-core.received:
			require.Equal(t, payload, got)
		default:
			t.Fatal("opaque envelope not relayed")
		}
		stream.close(nil)
		session.wg.Wait()
	})
}

// TestServerStreamDeliversLastEnvelopeAfterDaemonClose ends the daemon stream
// in order while a client envelope is on its way: the refused envelope must not
// settle the stream before the daemon's last envelope reached the client.
func TestServerStreamDeliversLastEnvelopeAfterDaemonClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		last := make(chan []byte, 1)
		coreMock, _ := newRawRelayCoreMock(t, func(m *portsmocks.MockBrokerEnvelopeStream, state *rawRelayState) {
			m.EXPECT().SendEnvelope(mock.Anything).Return(io.EOF).Maybe()
			m.EXPECT().RecvEnvelope().RunAndReturn(func() ([]byte, error) {
				select {
				case payload := <-last:
					return payload, nil
				case <-state.done:
					return nil, io.EOF
				}
			}).Maybe()
		})
		session := &serverSession{ctx: context.Background(), cfg: Config{}.withDefaults(), ceilings: brokerwire.DefaultCeilings()}
		stream, err := newServerStream(session, 1, coreMock)
		require.NoError(t, err)
		var sent []byte
		stream.pipe.sendFrame = func(data []byte) error {
			sent = append(sent, data...)
			return nil
		}
		stream.start()
		require.NoError(t, stream.deliver([]byte{0, 0, 0, 1, 0xff}))
		synctest.Wait()

		last <- []byte("why")
		synctest.Wait()
		require.Equal(t, append([]byte{0, 0, 0, 3}, "why"...), sent)
		stream.close(nil)
		session.wg.Wait()
	})
}

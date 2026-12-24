package client

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/protocol"
)

// gatedSessionStream blocks every write until release is closed, like a
// carriage stalled on a dead link, and can fail writes after release.
type gatedSessionStream struct {
	*streamLog
	release chan struct{}
	fail    error
}

func (s *gatedSessionStream) send(message protocol.ClientMessage) error {
	select {
	case <-s.release:
	case <-s.closed:
		return errSessionTestClosed
	}
	if s.fail != nil {
		return s.fail
	}
	return s.streamLog.recordSend(message)
}

func TestAttachmentOutbox(t *testing.T) {
	writeErr := errors.New("link lost")
	tests := []struct {
		name    string
		fail    error
		wantErr error
	}{
		{name: "stalled link does not block enqueue and preserves order"},
		{name: "write failure is sticky and signalled", fail: writeErr, wantErr: writeErr},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stream := newGatedSessionStream(t, tt.fail)
				outbox := newAttachmentOutbox(stream.conn)
				defer outbox.stop()

				messages := []protocol.ClientMessage{
					protocol.Input{InputSeq: 1, Data: []byte("a")},
					protocol.Input{InputSeq: 2, Data: []byte("b")},
					protocol.Input{InputSeq: 3, Data: []byte("c")},
				}
				enqueued := make(chan struct{})
				go func() {
					for _, m := range messages {
						if err := outbox.SendClient(m); err != nil {
							t.Errorf("SendClient: %v", err)
						}
					}
					close(enqueued)
				}()
				select {
				case <-enqueued:
				case <-time.After(5 * time.Second):
					t.Fatal("SendClient blocked on a stalled link")
				}

				close(stream.release)
				if tt.wantErr != nil {
					<-outbox.Failed()
					require.ErrorIs(t, outbox.failure(), tt.wantErr)
					require.ErrorIs(t, outbox.SendClient(protocol.Detach{}), tt.wantErr)
					return
				}
				<-outbox.Idle()
				stream.mu.Lock()
				defer stream.mu.Unlock()
				require.Equal(t, messages, stream.sent)
			})
		})
	}
}

func TestAttachmentOutboxCloseUnblocksStalledWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := newGatedSessionStream(t, nil)
		outbox := newAttachmentOutbox(stream.conn)
		require.NoError(t, outbox.SendClient(protocol.Detach{}))

		require.NoError(t, outbox.Close())
		select {
		case <-outbox.done:
		case <-time.After(5 * time.Second):
			t.Fatal("sender did not exit after Close")
		}
	})
}

// TestResumeWatch proves the resume backoff reads the terminal: Ctrl-C or a
// lone Esc cancels, anything else is replayed to the next owner in order.
func TestResumeWatch(t *testing.T) {
	tests := []struct {
		name         string
		reads        []string
		wantCancel   bool
		fireEscape   bool
		wantResidual string
	}{
		{name: "ctrl-c cancels and drops held keys", reads: []string{"ls", "\x03"}, wantCancel: true},
		{name: "lone esc cancels", reads: []string{"\x1b"}, wantCancel: true, fireEscape: true},
		{name: "kitty esc cancels", reads: []string{"\x1b[27u"}, wantCancel: true},
		{name: "kitty ctrl-c cancels", reads: []string{"\x1b[99;5u"}, wantCancel: true},
		{name: "kitty ctrl-c with lock bits cancels", reads: []string{"\x1b[99;69u"}, wantCancel: true},
		{name: "escape sequence is kept", reads: []string{"\x1b[A"}, wantResidual: "\x1b[A"},
		{name: "typed keys are kept in order", reads: []string{"l", "s", "\r"}, wantResidual: "ls\r"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reader := &inputTestReader{chunks: make(chan []byte, len(tt.reads))}
				pump := newTerminalInputPump(reader)
				pump.start()
				t.Cleanup(func() {
					pump.stop()
					close(reader.chunks)
				})
				lifetime := &terminalInputLifetime{eof: make(chan error, 1), pump: pump}
				clock := newSupervisorTestClock(t)
				watch := lifetime.watchResume(clock.port, nil)
				for _, read := range tt.reads {
					reader.chunks <- []byte(read)
				}
				if tt.wantCancel {
					if tt.fireEscape {
						clock.awaitTimer(t).fire()
					}
					select {
					case <-watch.cancelled:
					case <-time.After(5 * time.Second):
						t.Fatal("cancel key ignored")
					}
				} else {
					synctest.Wait()
					require.True(t, watch.heldLen() == len(tt.wantResidual))
				}
				watch.release()
				pump.mu.Lock()
				defer pump.mu.Unlock()
				require.Equal(t, tt.wantResidual, string(pump.residual))
				require.Zero(t, pump.consumer, "release returns the claim")
			})
		})
	}
}

// TestResumeWatchKeepsBacklogVerbatim starts a watch while session input the
// lost attachment kept is still waiting: a Ctrl-C or trailing Esc in it was
// typed for the remote shell, so it is replayed, not read as a cancel key.
// Keys typed after the watch started still cancel.
func TestResumeWatchKeepsBacklogVerbatim(t *testing.T) {
	for _, tt := range []struct {
		name, residual, pending, typed string
		wantCancel                     bool
		wantResidual                   string
	}{
		{name: "kept ctrl-c", residual: "\x03", wantResidual: "\x03"},
		{name: "kept trailing esc", residual: "ihello\x1b", wantResidual: "ihello\x1b"},
		{name: "pending ctrl-c", pending: "x\x03", wantResidual: "x\x03"},
		{name: "residual then pending", residual: "a", pending: "\x03", wantResidual: "a\x03"},
		{name: "new ctrl-c still cancels", residual: "\x03", typed: "\x03", wantCancel: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reader := &inputTestReader{chunks: make(chan []byte, 2)}
				pump := newTerminalInputPump(reader)
				pump.start()
				t.Cleanup(func() {
					pump.stop()
					close(reader.chunks)
				})
				pump.mu.Lock()
				pump.residual = []byte(tt.residual)
				pump.mu.Unlock()
				if tt.pending != "" {
					reader.chunks <- []byte(tt.pending)
					synctest.Wait()
					require.True(t, func() bool {
						pump.mu.Lock()
						defer pump.mu.Unlock()
						return pump.pending != nil
					}())
				}
				lifetime := &terminalInputLifetime{eof: make(chan error, 1), pump: pump}
				watch := lifetime.watchResume(newSupervisorTestClock(t).port, nil)
				synctest.Wait()
				require.True(t, watch.heldLen() == len(tt.residual)+len(tt.pending))
				if tt.typed != "" {
					reader.chunks <- []byte(tt.typed)
				}
				if tt.wantCancel {
					select {
					case <-watch.cancelled:
					case <-time.After(5 * time.Second):
						t.Fatal("new cancel key ignored")
					}
				}
				watch.release()
				select {
				case <-watch.cancelled:
					require.True(t, tt.wantCancel, "backlog cancelled the resume")
				default:
				}
				pump.mu.Lock()
				defer pump.mu.Unlock()
				require.Equal(t, tt.wantResidual, string(pump.residual))
			})
		})
	}
}

// TestResumeWatchResolvesEscapeAtRelease presses Esc just before the phase
// ends: release waits for the escape delay, so a lone Esc still cancels and an
// escape sequence completed in time is kept for the session.
func TestResumeWatchResolvesEscapeAtRelease(t *testing.T) {
	for _, tt := range []struct {
		name, after  string
		wantCancel   bool
		wantResidual string
	}{
		{name: "lone esc cancels", wantCancel: true},
		{name: "arrow key is kept", after: "[A", wantResidual: "\x1b[A"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reader := &inputTestReader{chunks: make(chan []byte, 2)}
				pump := newTerminalInputPump(reader)
				pump.start()
				t.Cleanup(func() {
					pump.stop()
					close(reader.chunks)
				})
				lifetime := &terminalInputLifetime{eof: make(chan error, 1), pump: pump}
				clock := newSupervisorTestClock(t)
				watch := lifetime.watchResume(clock.port, nil)
				reader.chunks <- []byte("\x1b")
				escape := clock.awaitTimer(t)
				released := make(chan struct{})
				go func() { watch.release(); close(released) }()
				select {
				case <-released:
					t.Fatal("release returned before the escape was resolved")
				case <-time.After(50 * time.Millisecond):
				}
				if tt.after != "" {
					reader.chunks <- []byte(tt.after)
				} else {
					escape.fire()
				}
				select {
				case <-released:
				case <-time.After(5 * time.Second):
					t.Fatal("release never returned")
				}
				select {
				case <-watch.cancelled:
					require.True(t, tt.wantCancel, "escape sequence cancelled the resume")
				default:
					require.False(t, tt.wantCancel, "lone esc at release did not cancel")
				}
				pump.mu.Lock()
				defer pump.mu.Unlock()
				require.Equal(t, tt.wantResidual, string(pump.residual))
			})
		})
	}
}

func TestResumeWatchHeldOverflowIsSticky(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lifetime := &terminalInputLifetime{}
		w := &resumeWatch{lifetime: lifetime}
		w.hold(bytes.Repeat([]byte("a"), resumeHeldInputLimit-1))
		w.hold([]byte("bb"))
		w.hold([]byte("c"))
		require.Equal(t, resumeHeldInputLimit-1, w.heldLen(), "keys after an overflow must be dropped too")

		// The next resume phase of the same outage starts a new watch; it must
		// keep dropping so the session never receives input with a gap.
		next := &resumeWatch{lifetime: lifetime}
		next.hold([]byte("d"))
		require.Zero(t, next.heldLen(), "a later phase must not accept keys after an overflow")
	})
}

// TestResumeWatchOverflowKeepsHeldPrefix overflows one phase and checks the
// next phase still replays the gap-free prefix the first phase handed back.
// TestResumeWatchHeldOverflowIsSticky covers dropping keys typed after it.
func TestResumeWatchOverflowKeepsHeldPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := &inputTestReader{chunks: make(chan []byte, 2)}
		pump := newTerminalInputPump(reader)
		pump.start()
		t.Cleanup(func() {
			pump.stop()
			close(reader.chunks)
		})
		lifetime := &terminalInputLifetime{eof: make(chan error, 1), pump: pump}
		clock := newSupervisorTestClock(t)

		first := lifetime.watchResume(clock.port, nil)
		reader.chunks <- []byte("ls")
		synctest.Wait()
		require.True(t, first.heldLen() == 2)
		first.hold(bytes.Repeat([]byte("x"), resumeHeldInputLimit))
		require.True(t, lifetime.resumeOverflowed.Load())
		first.release()

		second := lifetime.watchResume(clock.port, nil)
		synctest.Wait()
		require.True(t, second.heldLen() == 2)
		second.release()

		pump.mu.Lock()
		defer pump.mu.Unlock()
		require.Equal(t, "ls", string(pump.residual))
	})
}

// stallingSessionStream passes writes through until stall is set; stalled
// writes block until release closes, then fail with failErr when set.
type stallingSessionStream struct {
	*streamLog
	stall   atomic.Bool
	entered chan struct{}
	release chan struct{}
	failErr error
}

func (s *stallingSessionStream) send(message protocol.ClientMessage) error {
	if s.stall.Load() {
		select {
		case s.entered <- struct{}{}:
		default:
		}
		select {
		case <-s.release:
		case <-s.closed:
			return errSessionTestClosed
		}
		if s.failErr != nil {
			return s.failErr
		}
	}
	return s.streamLog.recordSend(message)
}

// TestAttachmentWorkerStalledLink drives the real worker over a link that
// stops accepting writes after attach.
func TestAttachmentWorkerStalledLink(t *testing.T) {
	linkErr := errors.New("link lost")
	tests := []struct {
		name string
		run  func(t *testing.T, h *inputHarness, s *stallingSessionStream)
	}{
		{
			name: "output keeps painting while a write is stalled",
			run: func(t *testing.T, h *inputHarness, s *stallingSessionStream) {
				h.send("a")
				<-s.entered
				later := sessionTestOutput(2, "\x1b[Hlater")
				later.Epoch = 2
				h.stream.deliver(later)
				synctest.Wait()
				require.True(t, strings.Contains(h.term.written(), "later"), "a stalled write blocked painting")
				close(s.release)
				require.Equal(t, []string{"a"}, h.awaitInputs(t, 1))
				h.end(t)
			},
		},
		{
			name: "a read that queues nothing is acked while an earlier write is stalled",
			run: func(t *testing.T, h *inputHarness, s *stallingSessionStream) {
				// A queued output Ack stalls behind the link.
				next := sessionTestOutput(2, "\x1b[Hmore")
				next.Epoch = 2
				h.stream.deliver(next)
				<-s.entered
				// An open bracketed paste is held by the coalescer and queues
				// nothing, so there is no write to wait for.
				h.send("\x1b[200~abc")
				h.send("def")
				synctest.Wait()
				require.True(t, func() bool {
					h.pump.mu.Lock()
					defer h.pump.mu.Unlock()
					return h.pump.pending == nil && h.pump.delivering == 0 && len(h.reader.chunks) == 0
				}(), "an unqueued read held the pump behind a stalled write")
				close(s.release)
				h.end(t)
			},
		},
		{
			name: "keys behind a failed write are preserved for the next attempt",
			run: func(t *testing.T, h *inputHarness, s *stallingSessionStream) {
				s.failErr = linkErr
				h.send("a")
				<-s.entered
				close(s.release)
				synctest.Wait()
				select {
				case event := <-h.events:
					require.Equal(t, AttachmentEventFailed, event.Kind)
					require.ErrorIs(t, event.Err, linkErr)
				default:
					t.Fatal("the failed write never settled the run")
				}
				h.pump.mu.Lock()
				defer h.pump.mu.Unlock()
				require.Equal(t, "a", string(h.pump.residual), "the unsent key is kept for the resume")
			},
		},
		{
			name: "detach on a stalled link is bounded",
			run: func(t *testing.T, h *inputHarness, s *stallingSessionStream) {
				h.send("a")
				<-s.entered
				h.stream.deliver(protocol.Detached{Reason: protocol.ReasonDetach})
				synctest.Wait()
				select {
				case event := <-h.events:
					require.Equal(t, AttachmentEventEnded, event.Kind)
				default:
					t.Fatal("the daemon-confirmed detach never settled")
				}
				h.pump.mu.Lock()
				defer h.pump.mu.Unlock()
				require.Equal(t, "a", string(h.pump.residual), "a key the link never took is not lost")
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				base := newSessionStream(t)
				s := newStallingSessionStream(t, base)
				h := startInputHarnessOn(t, nil, sessionTestRequest(true), nil, base, s.conn)
				synctest.Wait()
				require.True(t, strings.Contains(h.term.written(), "ready"))
				// Let the initial Ack and focus report through, then stall.
				synctest.Wait()
				require.True(t, len(base.messages()) >= 2)
				s.stall.Store(true)
				tt.run(t, h, s)
			})
		})
	}
}

// TestAttachmentWorkerReportsWhyStreamEnded fails a write because the daemon
// ended the stream, before the worker read the daemon's last messages: the
// reason among them still decides the outcome. Without a reason, a requested
// detach decides it, unless a loss was published.
func TestAttachmentWorkerReportsWhyStreamEnded(t *testing.T) {
	loss := testStreamLoss()
	for _, tt := range []struct {
		name string
		last []protocol.ServerMessage
		lost bool
		// lostOnClose publishes the loss only once the worker closes the stream,
		// after a write already failed.
		lostOnClose bool
		// detach, when set, is requested before the stream ends.
		detach   AttachmentLifecycleActionKind
		wantKind AttachmentEventKind
		wantErr  error
	}{
		{name: "session removed during a detach", last: []protocol.ServerMessage{protocol.Detached{Reason: protocol.ReasonSessionKilled}}, detach: AttachmentDetachToPicker, wantKind: AttachmentEventEnded, wantErr: errDetachToPicker},
		{name: "session removed", last: []protocol.ServerMessage{protocol.UIReceipt{}, protocol.Detached{Reason: protocol.ReasonSessionKilled}}, wantKind: AttachmentEventEnded, wantErr: errSessionGone},
		{name: "detach confirmed", last: []protocol.ServerMessage{protocol.Detached{Reason: protocol.ReasonDetach}}, detach: AttachmentDetachToPicker, wantKind: AttachmentEventEnded, wantErr: errDetachToPicker},
		{name: "detach never confirmed", detach: AttachmentDetachToPicker, wantKind: AttachmentEventEnded, wantErr: errDetachToPicker},
		{name: "detach and exit never confirmed", detach: AttachmentDetachAndExit, wantKind: AttachmentEventEnded, wantErr: errDetachAndExit},
		{name: "lost stream during a detach", lost: true, detach: AttachmentDetachToPicker, wantKind: AttachmentEventLost, wantErr: loss},
		{name: "loss published after a detach failed", lostOnClose: true, detach: AttachmentDetachToPicker, wantKind: AttachmentEventFailed, wantErr: errors.ErrUnsupported},
		{name: "no reason", wantKind: AttachmentEventFailed, wantErr: errSessionTestClosed},
		{name: "lost stream", last: []protocol.ServerMessage{protocol.Detached{Reason: protocol.ReasonSessionKilled}}, lost: true, wantKind: AttachmentEventLost, wantErr: loss},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gate := make(chan struct{})
				last := tt.last
				base := newSessionStream(t)
				s := &stallingSessionStream{streamLog: base, entered: make(chan struct{}, 1), release: make(chan struct{})}
				base.conn = configureSessionStream(t, base, func(m *portsmocks.MockBrokerLogicalConnection, _ *streamLog) {
					m.EXPECT().SendClient(mock.Anything).RunAndReturn(s.send).Maybe()
					m.EXPECT().ReceiveServer().RunAndReturn(func() (protocol.ServerMessage, error) {
						select {
						case message := <-base.incoming:
							return message, nil
						case <-base.closed:
						}
						<-gate
						if len(last) == 0 {
							return nil, io.EOF
						}
						message := last[0]
						last = last[1:]
						return message, nil
					}).Maybe()
				}).conn
				h := startInputHarnessOn(t, nil, sessionTestRequest(true), nil, base, base.conn)
				synctest.Wait()
				s.stall.Store(true)
				h.send("a")
				<-s.entered
				if tt.detach != 0 {
					h.host.internalActions <- AttachmentLifecycleAction{Token: AttachmentToken{Generation: 4, Attempt: 1}, Kind: tt.detach}
					synctest.Wait()
				}
				switch {
				case tt.lost:
					base.fail(loss)
				case tt.lostOnClose:
					base.closeHook = func() {
						base.mu.Lock()
						defer base.mu.Unlock()
						base.err = loss
					}
					s.failErr = errors.ErrUnsupported
					close(s.release)
				default:
					require.NoError(t, base.conn.Close())
				}
				synctest.Wait()
				close(gate)
				event := <-h.events
				require.Equal(t, tt.wantKind, event.Kind)
				require.ErrorIs(t, event.Err, tt.wantErr)
			})
		})
	}
}

func newGatedSessionStream(t *testing.T, fail error) *gatedSessionStream {
	base := newSessionStream(t)
	s := &gatedSessionStream{streamLog: base, release: make(chan struct{}), fail: fail}
	configured := configureSessionStream(t, base, func(m *portsmocks.MockBrokerLogicalConnection, _ *streamLog) {
		m.EXPECT().SendClient(mock.Anything).RunAndReturn(s.send).Maybe()
	})
	base.conn = configured.conn
	return s
}

func newStallingSessionStream(t *testing.T, base *streamLog) *stallingSessionStream {
	s := &stallingSessionStream{streamLog: base, entered: make(chan struct{}, 1), release: make(chan struct{})}
	configured := configureSessionStream(t, base, func(m *portsmocks.MockBrokerLogicalConnection, _ *streamLog) {
		m.EXPECT().SendClient(mock.Anything).RunAndReturn(s.send).Maybe()
	})
	base.conn = configured.conn
	return s
}

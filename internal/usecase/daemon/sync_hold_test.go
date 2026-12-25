package daemon

import (
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	vt "bnema.dev/libnefer/vt"
	renderer "bnema.dev/libnefer/vt/ansi"
	"bnema.dev/vev/internal/adapters/clock"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"github.com/stretchr/testify/require"
)

// syncHold is one attached pane on the production coordinator. The real clock
// is faked by the synctest bubble, so it drives the sync watchdog.
type syncHold struct {
	d     *Daemon
	sess  *session
	p     *pane
	start time.Time
	// frames is the first pane row on the client's screen after each output frame.
	frames []string
	// frameAt is the offset from start at which each frame arrived.
	frameAt []time.Duration
}

// newSyncHold must be called inside a synctest bubble.
func newSyncHold(t *testing.T) *syncHold {
	t.Helper()
	d, sess, ac, sends := newManualSessionWithPTYsClock(t, clock.New(), newQuietPTY(t), newQuietPTY(t))
	sess.tabs[0].stableID = "held-tab"
	tb := testAttachmentTab(sess)
	tb.mu.Lock()
	tb.size = tabSize(ac.geometry.Size)
	tb.bumpLayoutGenerationLocked()
	tb.mu.Unlock()
	_, committed := sess.geometry.applyTabLayoutTransaction(d, sess, tb)
	require.True(t, committed)
	d.attachCoordinator(sess, nil, ac, true)
	h := &syncHold{d: d, sess: sess, p: tb.focusedPane(), start: time.Now()}
	done := make(chan struct{})
	t.Cleanup(func() {
		require.NoError(t, d.killSession(sess, protocol.ReasonServerShutdown, false))
		d.serveCancel()
		d.hardCancel()
		close(done)
		synctest.Wait()
	})
	outer := vt.NewScreen(80, 24)
	go func() {
		for {
			select {
			case <-done:
				return
			case frame := <-sends:
				if envelopeMessageName(t, frame.Payload) != "Output" {
					continue
				}
				output := unmarshalTestOutput(t, frame.Payload)
				outer.Write(output.Data)
				h.frames = append(h.frames, strings.TrimRight(rowText(outer.RowCells(1)), " \x00"))
				h.frameAt = append(h.frameAt, time.Since(h.start))
				if output.New != 0 {
					ac.ackOutputState(output.Epoch, output.New)
				}
			}
		}
	}()
	return h
}

// at advances fake time to offset from the start of the test.
func (h *syncHold) at(offset time.Duration) {
	//testpolicy:sleep fake-time helper called from bubbles
	time.Sleep(time.Until(h.start.Add(offset)))
	synctest.Wait()
}

func (h *syncHold) write(data string) {
	h.d.processPanePTYData(h.p, []byte(data), false)
	synctest.Wait()
}

func (h *syncHold) held() bool {
	h.p.mu.Lock()
	defer h.p.mu.Unlock()
	return h.p.screen.SyncUpdateActive()
}

// requireReleaseAt checks that the hold ends exactly at offset.
func (h *syncHold) requireReleaseAt(t *testing.T, offset time.Duration) {
	t.Helper()
	h.at(offset - time.Millisecond)
	require.True(t, h.held(), "released before %v", offset)
	h.at(offset)
	require.False(t, h.held(), "still held at %v", offset)
}

// prepareMove returns a function that moves the held pane to a second session.
func (h *syncHold) prepareMove(t *testing.T) func() {
	t.Helper()
	destination := addMoveTabTestSession(t, h.d, "destination", "destination-tab")
	coordinator := h.d.ensureRenderCoordinator(destination)
	t.Cleanup(func() {
		coordinator.beginSessionTeardown().finish()
		coordinator.waitForTimerWorkers()
	})
	return func() {
		require.NoError(t, h.d.moveTab(moveTabRequest{
			Source: moveSessionLocator{ID: h.sess.id, Incarnation: h.sess.incarnation}, SourceTabID: domain.TabStableID(h.sess.tabs[0].stableID),
			Destination: moveSessionLocator{ID: destination.id, Incarnation: destination.incarnation},
		}))
	}
}

// stream writes output every 400ms from from to to inclusive.
func (h *syncHold) stream(from, to time.Duration) {
	for offset := from; offset <= to; offset += 400 * time.Millisecond {
		h.at(offset)
		h.write("x")
	}
}

func TestSyncHoldRelease(t *testing.T) {
	const begin, end = renderer.SyncStartCSI, renderer.SyncEndCSI
	tests := []struct {
		name string
		run  func(*testing.T, *syncHold)
	}{
		{"silent program releases after idle limit", func(t *testing.T, h *syncHold) {
			h.write(begin)
			h.requireReleaseAt(t, 500*time.Millisecond)
		}},
		{"output postpones idle release", func(t *testing.T, h *syncHold) {
			h.write(begin)
			h.stream(400*time.Millisecond, 1200*time.Millisecond)
			h.requireReleaseAt(t, 1700*time.Millisecond)
		}},
		{"continuous output is released at the ceiling", func(t *testing.T, h *syncHold) {
			h.write(begin)
			h.stream(400*time.Millisecond, 2800*time.Millisecond)
			h.requireReleaseAt(t, 3*time.Second)
		}},
		{"output and late end after a forced end render normally", func(t *testing.T, h *syncHold) {
			h.write(begin + "partial")
			h.requireReleaseAt(t, 500*time.Millisecond)
			h.at(600 * time.Millisecond)
			h.write("\r\x1b[2Klate" + end)
			h.at(700 * time.Millisecond)
			require.False(t, h.held())
			require.Equal(t, "late", h.frames[len(h.frames)-1])
			h.write(begin)
			h.stream(1100*time.Millisecond, 3500*time.Millisecond)
			h.requireReleaseAt(t, 3700*time.Millisecond)
		}},
		{"update right after an end gets its own limits", func(t *testing.T, h *syncHold) {
			h.write(begin)
			h.stream(400*time.Millisecond, 2800*time.Millisecond)
			h.write(end)
			h.write(begin)
			h.stream(3200*time.Millisecond, 5600*time.Millisecond)
			h.requireReleaseAt(t, 5800*time.Millisecond)
		}},
		{"back-to-back updates cannot hold past the idle limit", func(t *testing.T, h *syncHold) {
			h.write(begin)
			for offset := 100 * time.Millisecond; offset <= 400*time.Millisecond; offset += 100 * time.Millisecond {
				h.at(offset)
				h.write("x" + end + begin)
			}
			h.requireReleaseAt(t, 500*time.Millisecond)
		}},
		{"pane move does not restart the idle limit", func(t *testing.T, h *syncHold) {
			move := h.prepareMove(t)
			h.write(begin)
			h.at(400 * time.Millisecond)
			h.write("x")
			h.at(600 * time.Millisecond)
			move()
			h.requireReleaseAt(t, 900*time.Millisecond)
		}},
		{"pane move keeps the ceiling", func(t *testing.T, h *syncHold) {
			move := h.prepareMove(t)
			h.write(begin)
			h.stream(400*time.Millisecond, 2000*time.Millisecond)
			h.at(2200 * time.Millisecond)
			move()
			h.stream(2400*time.Millisecond, 2800*time.Millisecond)
			h.requireReleaseAt(t, 3*time.Second)
		}},
		{"an update begun by the read that ended one is not postponed", func(t *testing.T, h *syncHold) {
			h.write(begin)
			h.at(400 * time.Millisecond)
			h.write("x" + end + begin)
			h.at(450 * time.Millisecond)
			h.write("more of the second update")
			h.requireReleaseAt(t, 500*time.Millisecond)
		}},
		{"a held update that ends and restarts late is released at once", func(t *testing.T, h *syncHold) {
			h.write(begin)
			h.stream(400*time.Millisecond, 2000*time.Millisecond)
			h.write(end + begin)
			require.False(t, h.held())
		}},
		{"an end cut between reads is caught by the next one", func(t *testing.T, h *syncHold) {
			h.write(begin)
			h.at(200 * time.Millisecond)
			h.write("x" + end[:3])
			h.write(end[3:] + begin)
			h.at(400 * time.Millisecond)
			h.write("x" + end + begin)
			h.requireReleaseAt(t, 500*time.Millisecond)
		}},
		{"pane move keeps the limit of a restarted update", func(t *testing.T, h *syncHold) {
			move := h.prepareMove(t)
			h.write(begin)
			h.at(100 * time.Millisecond)
			h.write("x" + end + begin)
			h.at(200 * time.Millisecond)
			move()
			h.at(400 * time.Millisecond)
			h.write("x")
			h.requireReleaseAt(t, 500*time.Millisecond)
		}},
		{"a restart after a pane move shortens the armed watchdog", func(t *testing.T, h *syncHold) {
			move := h.prepareMove(t)
			h.write(begin)
			h.at(200 * time.Millisecond)
			h.write("x")
			h.at(300 * time.Millisecond)
			move()
			h.at(400 * time.Millisecond)
			h.write("x" + end + begin)
			h.requireReleaseAt(t, 500*time.Millisecond)
		}},
		{"pane removal stops a rearmed watchdog", func(t *testing.T, h *syncHold) {
			h.write(begin)
			h.stream(400*time.Millisecond, 800*time.Millisecond)
			coordinator := h.sess.renderCoordinator()
			coordinator.mu.Lock()
			batch := coordinator.syncBatches[h.p]
			coordinator.mu.Unlock()
			require.NotNil(t, batch, "the update must still be held")
			coordinator.mu.Lock()
			done := batch.lane.token.done
			coordinator.mu.Unlock()
			coordinator.noteSyncPaneRemoved(h.p)
			synctest.Wait()
			requireWorkerExit(t, done)
		}},
		{"teardown stops a rearmed watchdog", func(t *testing.T, h *syncHold) {
			h.write(begin)
			h.stream(400*time.Millisecond, 800*time.Millisecond)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { tc.run(t, newSyncHold(t)) })
		})
	}
}

// A synchronized update that outlasts the idle limit but keeps delivering
// bytes must not show its half-written state.
func TestSyncReplayShowsNoPartialFrame(t *testing.T) {
	for _, spread := range []time.Duration{400 * time.Millisecond, 2 * time.Second} {
		t.Run(spread.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newSyncHold(t)
				h.write("old")
				h.at(100 * time.Millisecond)
				h.frames = nil
				const reads = 10
				h.write(renderer.SyncStartCSI + "\x1b[2J\x1b[H")
				for i := range reads {
					h.at(100*time.Millisecond + spread*time.Duration(i+1)/reads)
					h.write(fmt.Sprintf("\x1b[Hline %d", i))
				}
				h.write(renderer.SyncEndCSI)
				h.at(spread + 200*time.Millisecond)
				require.NotEmpty(t, h.frames)
				for _, frame := range h.frames {
					require.Equal(t, fmt.Sprintf("line %d", reads-1), frame)
				}
			})
		})
	}
}

// A program printing short synchronized frames without pause leaves most reads
// inside the next update. Those updates must not keep postponing one hold.
func TestSyncFrameStreamKeepsRefreshing(t *testing.T) {
	const interval, total = 50 * time.Millisecond, 4 * time.Second
	for _, size := range []int{1 << 10, 4 << 10, 8 << 10, 32 << 10} {
		t.Run(fmt.Sprintf("%d byte reads", size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newSyncHold(t)
				var stream strings.Builder
				reads := int(total / interval)
				for i := 0; stream.Len() < reads*size; i++ {
					fmt.Fprintf(&stream, "%s\x1b[Hframe %d\r\n%s%s", renderer.SyncStartCSI, i, strings.Repeat("\x1b[m", 500), renderer.SyncEndCSI)
				}
				data := stream.String()
				h.frames, h.frameAt = nil, nil
				for i := range reads {
					h.at(time.Duration(i) * interval)
					h.write(data[i*size : (i+1)*size])
				}
				last := time.Duration(0)
				for _, at := range append(h.frameAt, total) {
					require.LessOrEqual(t, at-last, syncIdleTimeout+interval, "no frame between %v and %v", last, at)
					last = at
				}
			})
		})
	}
}

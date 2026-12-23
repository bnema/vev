package client

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
)

// TestSupervisorRemovesKittyImagesOfThePreviousAttachment pins that the client
// frees the outer terminal's images right before the first frame of every new
// attachment, or when it returns to the picker without one. It needs no help
// from the daemon it leaves, and never does it while an attachment keeps
// running: its daemon believes those images are still there.
func TestSupervisorRemovesKittyImagesOfThePreviousAttachment(t *testing.T) {
	// The exact record, so a change to what kitty receives is deliberate.
	const wipe = "\x1b_Ga=d,d=A,q=2\x1b\\"
	const frame = "\x1b[Hready"
	local, remote := returnTestRequest(true, returnAlpha), returnTestRequest(false, returnRemote)
	sibling := returnTestRequest(true, returnBeta)
	newStream := func(to ports.BrokerOpenStreamRequest) func(*returnHarness) {
		return func(h *returnHarness) { h.visit(to) }
	}
	lose := func(h *returnHarness) {
		before := h.current()
		before.fail(testStreamLoss())
		// The harness jitter is zero, so this is the first resume backoff.
		backoff := supervisorBackoffDelay(1, func() float64 { return 0 })
		for {
			if timer := h.clock.awaitTimer(h.t); timer.delay == backoff {
				timer.fire()
				break
			}
		}
		synctest.Wait()
		require.NotSame(h.t, before, h.current(), "the lost attachment never resumed")
		h.ready()
	}
	failedSwitch := func(h *returnHarness) {
		h.mu.Lock()
		h.openErr[remote.Target.SessionName] = errors.New("destination refused")
		h.mu.Unlock()
		h.openPicker()
		h.picker.recordOp(pickerOp{commit: true}, "row", remote)
		synctest.Wait()
		require.Equal(h.t, PresentPicker, h.sup.State().Presentation)
	}
	inPlace := func(h *returnHarness) {
		stream := h.current()
		h.openPicker()
		h.picker.recordOp(pickerOp{commit: true}, "row", sibling)
		synctest.Wait()
		awaitSent(h.t, stream, "SamePeerSwitchRequest", isSent[protocol.SamePeerSwitchRequest])
		stream.deliver(returnTestOutput(2, sibling.Target))
		synctest.Wait()
		require.Same(h.t, stream, h.current())
	}

	tests := []struct {
		name     string
		graphics bool
		from     ports.BrokerOpenStreamRequest
		change   func(*returnHarness)
		// want is the number of wipes the change writes.
		want int
		// noFrame is set when no attachment draws after the change.
		noFrame bool
	}{
		{name: "local to another daemon", graphics: true, from: local, change: newStream(remote), want: 1},
		{name: "another daemon to local", graphics: true, from: remote, change: newStream(local), want: 1},
		{name: "resume after a lost link", graphics: true, from: remote, change: lose, want: 1},
		{name: "back to the picker after a failed switch", graphics: true, from: local, change: failedSwitch, want: 1, noFrame: true},
		{name: "back to the picker without graphics", from: local, change: failedSwitch, noFrame: true},
		{name: "switch in place on the same daemon", graphics: true, from: local, change: inPlace},
		{name: "terminal without graphics", from: local, change: newStream(remote)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newReturnHarness(t, tt.from)
				synctest.Wait()
				h.sup.capabilities.KittyGraphics = tt.graphics
				// The first switch applies the capability to a live attachment.
				other := local
				if tt.from.Local {
					other = remote
				}
				h.visit(other)
				h.visit(tt.from)
				written := len(h.terminal.written())

				tt.change(h)

				got := h.terminal.written()[written:]
				require.Equal(t, tt.want, strings.Count(got, wipe))
				if tt.noFrame {
					require.NotContains(t, got, frame)
					return
				}
				require.Contains(t, got, frame)
				if tt.want != 0 {
					require.Contains(t, got, wipe+frame, "nothing may come between the wipe and the first frame")
				}
			})
		})
	}
}

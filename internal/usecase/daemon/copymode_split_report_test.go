package daemon

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	vt "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/adapters/clock"
	"bnema.dev/vev/internal/domain"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/usecase/keys"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const wheelUpReport = "\x1b[<64;10;10M"

// newScrollableCopyMode enters copy mode over enough history to wheel through.
// It must be called inside a synctest bubble.
func newScrollableCopyMode(t *testing.T) (*Daemon, *session, *attachedClient) {
	t.Helper()
	p, release := newBlockingPTY(t)
	t.Cleanup(release)
	d, sess, ac, _ := newManualSessionWithPTYs(t, p)
	stopOverlayTimersAtCleanup(t, ac)
	pane := sess.tabs[0].focusedPane()
	installTestHistory(pane, vt.HistoryConfig{MaxRows: 100})
	for range 100 {
		appendHistoryRow(t, pane.history, testRow("old     "))
	}
	d.enterCopyMode(sess, ac)
	require.True(t, ac.overlays.copyActive())
	return d, sess, ac
}

// A wheel report cut anywhere must scroll as a whole one and keep copy mode.
func TestCopyModeSplitWheelReport(t *testing.T) {
	var cases [][]string
	for i := 1; i < len(wheelUpReport); i++ {
		cases = append(cases, []string{wheelUpReport[:i], wheelUpReport[i:]})
		for j := i + 1; j < len(wheelUpReport); j++ {
			cases = append(cases, []string{wheelUpReport[:i], wheelUpReport[i:j], wheelUpReport[j:]})
		}
	}
	// A report cut after a whole one in the same read.
	cases = append(cases,
		[]string{wheelUpReport + "\x1b", wheelUpReport[1:]},
		[]string{wheelUpReport + "\x1b[", wheelUpReport[2:]},
	)
	for _, reads := range cases {
		t.Run(fmt.Sprintf("%q", reads), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, sess, ac := newScrollableCopyMode(t)
				updateRuntimeConfig(d, func(rc *runtimeConfig) { rc.copy = domain.CopyConfig{ReduceMotion: true} })
				total := 0
				for _, read := range reads {
					total += len(read)
				}
				start := ac.overlays.copyMode.ViewportTop
				d.handleInput(sess, ac, []byte(wheelUpReport))
				step := start - ac.overlays.copyMode.ViewportTop
				require.Positive(t, step)
				start = ac.overlays.copyMode.ViewportTop

				for _, read := range reads {
					d.handleInput(sess, ac, []byte(read))
				}

				require.True(t, ac.overlays.copyActive(), "split report left copy mode")
				require.Equal(t, start-step*(total/len(wheelUpReport)), ac.overlays.copyMode.ViewportTop)
				ac.overlays.copyMu.Lock()
				defer ac.overlays.copyMu.Unlock()
				require.Empty(t, ac.overlays.copyPending)
				require.Nil(t, ac.overlays.copyESC.timer, "a completed report left the escape delay armed")
			})
		})
	}
}

// A report that arrives whole after a typed Escape does not restart its delay.
func TestCopyModeWheelKeepsPendingEscapeDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, ac := newScrollableCopyMode(t)
		updateRuntimeConfig(d, func(rc *runtimeConfig) { rc.copy = domain.CopyConfig{ReduceMotion: true} })
		clk, timers := newSignalClock(t, 1)
		d.clock = clk
		d.handleInput(sess, ac, []byte("\x1b"))
		timer := requireReceived(t, timers, "copy escape did not arm its timer")

		d.handleInput(sess, ac, []byte(wheelUpReport))
		require.Empty(t, timers, "the wheel report rearmed the escape delay")

		timer.fire()
		synctest.Wait()
		require.False(t, ac.overlays.copyActive(), "the pending escape did not close copy mode")
	})
}

// A cut report must not drop the rows a smooth scroll still owes.
func TestCopyModeSplitWheelReportKeepsSmoothScroll(t *testing.T) {
	for cut := 1; cut < len(wheelUpReport); cut++ {
		t.Run(fmt.Sprintf("cut at %d", cut), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				scroll := func(reads ...string) (int, int) {
					d, sess, ac := newScrollableCopyMode(t)
					for _, read := range reads {
						d.handleInput(sess, ac, []byte(read))
					}
					ac.overlays.copyMu.Lock()
					defer ac.overlays.copyMu.Unlock()
					require.NotNil(t, ac.overlays.copyMode, "split report left copy mode")
					return ac.overlays.copyMode.ViewportTop, ac.overlays.copyScroll.remaining
				}
				wantTop, wantRemaining := scroll(wheelUpReport, wheelUpReport)
				require.NotZero(t, wantRemaining)

				top, remaining := scroll(wheelUpReport+wheelUpReport[:cut], wheelUpReport[cut:])

				require.Equal(t, wantTop, top)
				require.Equal(t, wantRemaining, remaining)
			})
		})
	}
}

// A downward scroll closes copy mode at the bottom. If that happened between the
// two parts of a report, the second one would be typed into the pane.
func TestCopyModeSplitWheelDownNeverReachesPane(t *testing.T) {
	const wheelDownReport = "\x1b[<65;10;10M"
	for cut := 1; cut < len(wheelDownReport); cut++ {
		t.Run(fmt.Sprintf("cut at %d", cut), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := portsmocks.NewMockPTY(t)
				var typed []byte
				p.EXPECT().Write(mock.Anything).RunAndReturn(func(data []byte) (int, error) {
					typed = append(typed, data...)
					return len(data), nil
				}).Maybe()
				d, sess, ac, _ := newManualSessionWithPTYsClock(t, clock.New(), p)
				stopOverlayTimersAtCleanup(t, ac)
				pane := sess.tabs[0].focusedPane()
				installTestHistory(pane, vt.HistoryConfig{MaxRows: 100})
				for range 100 {
					appendHistoryRow(t, pane.history, testRow("old     "))
				}
				d.enterCopyMode(sess, ac)
				ac.overlays.copyMu.Lock()
				ac.overlays.copyMode.ScrollRows(-3)
				ac.overlays.copyMu.Unlock()

				d.handleInput(sess, ac, []byte(wheelDownReport+wheelDownReport+wheelDownReport[:cut]))
				//testpolicy:sleep fake time inside the bubble: one scroll frame passes
				time.Sleep(17 * time.Millisecond)
				synctest.Wait()
				d.handleInput(sess, ac, []byte(wheelDownReport[cut:]))
				//testpolicy:sleep fake time inside the bubble: the key router's delay passes
				time.Sleep(time.Second)
				synctest.Wait()

				require.Empty(t, string(typed))
			})
		})
	}
}

// Outside copy mode the pane gets a lone Escape or Alt+[ after the key router's
// own delay and no longer.
func TestEscapeOutsideCopyModeIsNotDelayedFurther(t *testing.T) {
	for _, input := range []string{"\x1b", "\x1b["} {
		t.Run(fmt.Sprintf("%q", input), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := portsmocks.NewMockPTY(t)
				written := make(chan string, 1)
				p.EXPECT().Write(mock.Anything).RunAndReturn(func(data []byte) (int, error) {
					written <- string(data)
					return len(data), nil
				}).Once()
				d, sess, ac, _ := newManualSessionWithPTYsClock(t, clock.New(), p)
				start := time.Now()

				d.handleInput(sess, ac, []byte(input))

				require.Equal(t, input, <-written)
				require.Equal(t, keys.ESCDelay, time.Since(start))
			})
		})
	}
}

// Search ignores the wheel; a report cut after ESC[ leaves it open and still.
// (A lone ESC closes search at once, so a cut right after it does too.)
func TestCopySearchSplitWheelReport(t *testing.T) {
	for cut := 2; cut < len(wheelUpReport); cut++ {
		t.Run(fmt.Sprintf("cut at %d", cut), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, sess, ac := newScrollableCopyMode(t)
				d.handleInput(sess, ac, []byte("/"))
				start := ac.overlays.copyMode.ViewportTop

				d.handleInput(sess, ac, []byte(wheelUpReport[:cut]))
				d.handleInput(sess, ac, []byte(wheelUpReport[cut:]))

				require.NotNil(t, ac.overlays.copySearch)
				require.Equal(t, start, ac.overlays.copyMode.ViewportTop)
			})
		})
	}
}

// Bytes left pending by a copy mode that has since closed belong to nobody.
func TestClosedCopyModeDoesNotPrefixLaterInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, ac := newScrollableCopyMode(t)
		d.handleInput(sess, ac, []byte("\x1b["))
		ac.overlays.copyMu.Lock()
		ac.overlays.clearCopyModeLocked()
		ac.overlays.copyMu.Unlock()

		require.Equal(t, []byte("<x"), ac.resumeCopyMouseReport([]byte("<x")))
	})
}

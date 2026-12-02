package daemon

import (
	"regexp"
	"testing"
	"testing/synctest"

	vt "bnema.dev/vev-vt"
	"bnema.dev/vev-vt/graphics"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	scopy "bnema.dev/vev/internal/usecase/copy"
	"github.com/stretchr/testify/require"
)

var (
	// scrollRegionSequence is the DECSTBM set-region the ANSI scroll emitter
	// writes before a scroll hint; the bare reset CSI r does not match.
	scrollRegionSequence = regexp.MustCompile(`\x1b\[\d+;\d+r`)
	kittyUploadSequence  = regexp.MustCompile(`\x1b_Ga=t,`)
)

// copyWheelReplay is what the replayed Output frames of one step did.
type copyWheelReplay struct {
	scrolledRegion, uploaded bool
}

// TestCopyWheelKeepsOneOuterKittyPlacement drives copy-mode wheel scrolling
// through the real render pipeline and replays every Output frame into a
// Kitty-capable outer screen. With a selection the renderer repaints without
// the scroll-region hint, so only placement deletes remove the old image; with
// none it scrolls the region first. Either way the outer terminal must show
// one image that follows the scroll in both directions.
func TestCopyWheelKeepsOneOuterKittyPlacement(t *testing.T) {
	const cellWidth, cellHeight = 10, 20
	tests := []struct {
		name             string
		selection        bool
		wantScrollRegion bool
	}{
		{name: "scroll region hint", wantScrollRegion: true},
		{name: "repaint with selection", selection: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// The performance fixture starts the snapshot encode worker.
			synctest.Test(t, func(t *testing.T) {
				size := domain.Size{Cols: 80, Rows: 24}
				f := newPerformanceFixture(t, performanceConfig{size: size, panes: 1, historyRows: 100})
				// Its clock is an allocation-budget double; this test needs no
				// budget, so it uses the generated mock. The mock timer's nil
				// channel still runs coordinator work inline.
				f.d.clock = newStubClock(t)
				tr, sends := newCapturingTransport(t)
				f.ac.tr = tr
				f.ac.terminalCapabilities = terminalcap.Capabilities{KittyGraphics: true}
				f.ac.output.graphicsOutput = newGraphicsOutputState()

				p := f.activePane
				p.mu.Lock()
				cols, rows := p.screen.Columns(), p.screen.Rows()
				p.screen.SetGeometry(vt.Geometry{Cols: cols, Rows: rows, PixelWidth: cols * cellWidth, PixelHeight: rows * cellHeight})
				// A 2x2-cell image a few rows above the bottom of the live screen.
				writePaneScreenLocked(p, []byte("\x1b[18;1H\x1b_Ga=T,f=24,s=1,v=1,c=2,r=2,C=1;AAAA\x1b\\\x1b[1;1H"))
				p.mu.Unlock()

				outer := vt.NewScreen(size.Cols, size.Rows)
				outer.SetGeometry(vt.Geometry{Cols: size.Cols, Rows: size.Rows, PixelWidth: size.Cols * cellWidth, PixelHeight: size.Rows * cellHeight})
				// flush replays pending Output into the outer screen, then
				// acknowledges the last state-bearing frame it replayed. Ordered
				// side effects carry no state (New == 0) and are not acknowledged.
				flush := func() copyWheelReplay {
					t.Helper()
					synctest.Wait()
					var replay copyWheelReplay
					var last *uint64
					var epoch uint64
					for {
						select {
						case frame := <-sends:
							if envelopeMessageName(t, frame.Payload) != "Output" {
								continue
							}
							output := unmarshalTestOutput(t, frame.Payload)
							replay.scrolledRegion = replay.scrolledRegion || scrollRegionSequence.Match(output.Data)
							replay.uploaded = replay.uploaded || kittyUploadSequence.Match(output.Data)
							outer.Write(output.Data)
							if output.New != 0 {
								epoch, last = output.Epoch, &output.New
							}
						default:
							require.NotNil(t, last, "the step must emit a state-bearing Output frame")
							require.True(t, f.ac.ackOutputState(epoch, *last), "the replayed frame must be acknowledgeable")
							return replay
						}
					}
				}
				destination := func(step string) graphics.PixelRect {
					t.Helper()
					placements := outer.GraphicsSnapshot().Placements()
					require.Len(t, placements, 1, "%s: a scrolled image must replace, not duplicate, the old one", step)
					return placements[0].Destination()
				}

				f.d.enterCopyMode(f.sess, f.ac)
				flush()
				// Pane row 18 (index 17) lands on outer row index 18, below the tab bar.
				start := destination("entry")
				require.Equal(t, graphics.PixelRect{Y: 18 * cellHeight, Width: 2 * cellWidth, Height: 2 * cellHeight}, start, "copy mode entry keeps the live position")
				if test.selection {
					f.ac.overlays.copyMu.Lock()
					started := f.ac.overlays.copyMode.StartCharacterSelection(scopy.Pos{Row: f.ac.overlays.copyMode.Cursor().Row})
					f.ac.overlays.copyMu.Unlock()
					require.True(t, started)
				}
				// Up three rows, then back down one; the last step stays in copy mode.
				offset := 0
				for i, delta := range []int{-1, -1, -1, 1} {
					f.d.copyWheel(f.sess, f.ac, delta)
					replay := flush()
					offset -= delta
					step := "step " + string(rune('0'+i))
					require.Equal(t, test.wantScrollRegion, replay.scrolledRegion, "%s: renderer path", step)
					require.False(t, replay.uploaded, "%s: scrolling must move the placement, not re-upload the image", step)
					want := start
					want.Y += int64(offset * cellHeight)
					require.Equal(t, want, destination(step), "%s: the image follows the scroll", step)
				}
			})
		})
	}
}

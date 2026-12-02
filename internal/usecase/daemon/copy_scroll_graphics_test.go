package daemon

import (
	"regexp"
	"testing"

	vt "bnema.dev/vev-vt"
	"bnema.dev/vev-vt/graphics"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	scopy "bnema.dev/vev/internal/usecase/copy"
	"github.com/stretchr/testify/require"
)

// TestCopyWheelKeepsOneOuterKittyPlacement drives copy-mode wheel scrolling
// through the real render pipeline and replays every Output frame into a
// Kitty-capable outer screen. With a selection the renderer repaints without
// the scroll-region hint, so only placement deletes remove the old image; with
// none it scrolls the region first. Either way the outer terminal must show
// one image that follows the scroll.
var scrollRegionSequence = regexp.MustCompile(`\x1b\[\d+;\d+r`)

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
			size := domain.Size{Cols: 80, Rows: 24}
			f := newPerformanceFixture(t, performanceConfig{size: size, panes: 1, historyRows: 100})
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
			// flush replays pending Output into the outer screen and reports
			// whether any frame scrolled a region instead of repainting it.
			flush := func() (scrolledRegion bool) {
				t.Helper()
				for {
					select {
					case frame := <-sends:
						if envelopeMessageName(t, frame.Payload) == "Output" {
							data := unmarshalTestOutput(t, frame.Payload).Data
							scrolledRegion = scrolledRegion || scrollRegionSequence.Match(data)
							outer.Write(data)
						}
					default:
						f.ac.ackOutputState(f.ac.output.currentEpoch(), f.ac.output.next)
						return scrolledRegion
					}
				}
			}
			placements := func() []graphics.PlacementView {
				t.Helper()
				return outer.GraphicsSnapshot().Placements()
			}

			f.d.enterCopyMode(f.sess, f.ac)
			flush()
			require.Len(t, placements(), 1, "copy mode entry shows the image once")
			if test.selection {
				f.ac.overlays.copyMu.Lock()
				require.True(t, f.ac.overlays.copyMode.StartCharacterSelection(scopy.Pos{Row: f.ac.overlays.copyMode.Cursor().Row}))
				f.ac.overlays.copyMu.Unlock()
			}
			last := placements()[0].Destination()
			for step := range 3 {
				f.d.copyWheel(f.sess, f.ac, -1)
				require.Equal(t, test.wantScrollRegion, flush(), "step %d: renderer path", step)
				got := placements()
				require.Len(t, got, 1, "step %d: a scrolled image must replace, not duplicate, the old one", step)
				require.Equal(t, last.Y+cellHeight, got[0].Destination().Y, "step %d: the image follows the scroll", step)
				last = got[0].Destination()
			}
		})
	}
}

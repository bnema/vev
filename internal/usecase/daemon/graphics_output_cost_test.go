package daemon

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"runtime"
	"testing"

	"bnema.dev/libnefer/mux/layout"
	vt "bnema.dev/libnefer/vt"
	"bnema.dev/libnefer/vt/graphics"
	"bnema.dev/vev/internal/domain"
	"github.com/stretchr/testify/require"
)

const costImageBytes = 64 << 10

// scrollbackScene holds one visible image and offScreen images above the screen.
func scrollbackScene(t *testing.T, offScreen int) *graphics.Snapshot {
	t.Helper()
	scene := graphics.NewScene(graphics.Limits{})
	// Oldest first, as a terminal places them: the visible image comes last.
	for i := offScreen; i >= 0; i-- {
		asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: bytes.Repeat([]byte{byte(i)}, costImageBytes), Format: graphics.AssetFormatPNG, Width: 10, Height: 20})
		require.NoError(t, err)
		_, err = scene.Place(graphics.PlacementSpec{
			Asset:       asset,
			Destination: graphics.PixelRect{Y: int64(-20 * i), Width: 10, Height: 20},
			Cells:       graphics.CellRect{Width: 1, Height: 1},
		})
		require.NoError(t, err)
	}
	return scene.Snapshot()
}

func costState(snapshot *graphics.Snapshot) *capturedRenderState {
	return graphicsPaneTestState("tab-a", capturedPaneRenderState{
		id:               "pane",
		graphics:         snapshot,
		graphicsGeometry: domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}, PixelWidth: 800, PixelHeight: 480},
		placement:        layout.Placement{ID: "pane", Content: domain.Rect{Width: 80, Height: 24}},
	})
}

func allocatedBytes(runs int, fn func()) uint64 {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range runs {
		fn()
	}
	runtime.ReadMemStats(&after)
	return (after.TotalAlloc - before.TotalAlloc) / uint64(runs)
}

// unchangedFrameBytes is the allocation of a frame after its image was uploaded.
func unchangedFrameBytes(t *testing.T, state *capturedRenderState) uint64 {
	t.Helper()
	ac := graphicsPaneTestClient()
	first, err := graphicsOutputData(state, ac, false)
	require.NoError(t, err)
	require.Len(t, first.state.assets, 1, "only the visible image is uploaded")
	first.commit()
	return allocatedBytes(20, func() {
		next, err := graphicsOutputData(state, ac, false)
		require.NoError(t, err)
		require.Empty(t, next.data)
		next.commit()
	})
}

func TestGraphicsOutputFrameCostFollowsVisibleImages(t *testing.T) {
	copyState := func(offScreen int) *capturedRenderState {
		scrolled := vt.NewScreenWithHistory(4, 4, vt.HistoryConfig{MaxRows: 4096, MaxBytes: 1 << 24, ChunkRows: 4})
		scrolled.SetGeometry(vt.Geometry{Cols: 4, Rows: 4, PixelWidth: 40, PixelHeight: 80})
		for i := range offScreen + 1 {
			scrolled.Write(largeImageSequence(i))
			if i < offScreen {
				scrolled.Write([]byte("\x1b[4;1H\n\n\n\n"))
			}
		}
		require.Equal(t, uint64(offScreen+1), scrolled.GraphicsSnapshot().Usage().Placements)
		return copyGraphicsTestState(scrolled, copyGraphicsTestMode(scrolled, scrolled.History().Len()))
	}
	tests := []struct {
		name  string
		state func(int) *capturedRenderState
	}{
		{name: "live pane", state: func(n int) *capturedRenderState { return costState(scrollbackScene(t, n)) }},
		{name: "copy mode", state: copyState},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			const few, many = 10, 200
			base := unchangedFrameBytes(t, test.state(0))
			require.Less(t, base, uint64(costImageBytes/2), "an unchanged image must not be copied again")
			small := unchangedFrameBytes(t, test.state(few))
			large := unchangedFrameBytes(t, test.state(many))
			// The library still lists every placement; their images cost nothing.
			require.Less(t, large, small+(many-few)*1024, "off-screen images must cost placement metadata only")
		})
	}
}

// Asset IDs start again when a pane's scene is replaced. An image with the same
// ID, size and length must still be uploaded as a new one.
func TestGraphicsOutputReplacedSceneIsNotTakenForTheUploadedImage(t *testing.T) {
	ac := graphicsPaneTestClient()
	screen := vt.NewScreen(80, 24)
	screen.SetGeometry(vt.Geometry{Cols: 80, Rows: 24, PixelWidth: 800, PixelHeight: 480})
	frame := func() *preparedGraphicsOutput {
		prepared, err := graphicsOutputData(costState(screen.GraphicsSnapshot()), ac, false)
		require.NoError(t, err)
		prepared.commit()
		return prepared
	}
	screen.Write([]byte("\x1b_Ga=T,f=24,s=1,v=1,c=1,r=1,C=1;AAAA\x1b\\"))
	ids := screen.GraphicsSnapshot().Assets()[0].ID()
	require.Contains(t, string(frame().data), ";AAAA\x1b\\")
	require.Empty(t, frame().data)

	screen.Write([]byte("\x1bc\x1b_Ga=T,f=24,s=1,v=1,c=1,r=1,C=1;////\x1b\\"))
	require.Equal(t, ids, screen.GraphicsSnapshot().Assets()[0].ID(), "the scenario needs a reused asset ID")
	replaced := string(frame().data)
	require.Contains(t, replaced, ";////\x1b\\")
	require.Regexp(t, imageDeleteRecord, replaced)
}

// largeImageSequence shows a distinct costImageBytes image at the second row.
func largeImageSequence(seed int) []byte {
	pixels := bytes.Repeat([]byte{byte(seed), byte(seed >> 8), 1}, costImageBytes/3)
	payload := base64.StdEncoding.EncodeToString(pixels)
	var out bytes.Buffer
	for first := true; payload != ""; first = false {
		n := min(len(payload), 4096)
		chunk := payload[:n]
		payload = payload[n:]
		more := 0
		if payload != "" {
			more = 1
		}
		if first {
			fmt.Fprintf(&out, "\x1b[2;1H\x1b_Ga=T,f=24,s=%d,v=1,c=2,r=2,C=1,m=%d;%s\x1b\\", len(pixels)/3, more, chunk)
		} else {
			fmt.Fprintf(&out, "\x1b_Gm=%d;%s\x1b\\", more, chunk)
		}
	}
	return out.Bytes()
}

func TestGraphicsOutputDigestCacheHoldsOnlyVisibleAssets(t *testing.T) {
	ac := graphicsPaneTestClient()
	prepared, err := graphicsOutputData(costState(scrollbackScene(t, 5)), ac, false)
	require.NoError(t, err)
	prepared.commit()
	require.Len(t, ac.output.graphicsOutput.digests, 1)
	for key := range prepared.state.placements {
		require.Contains(t, key, "o00000000:00000005:", "order counts the off-screen placements")
	}

	// Another image is visible now: the first one must not stay behind.
	prepared, err = graphicsOutputData(costState(scrollbackScene(t, 2)), ac, false)
	require.NoError(t, err)
	prepared.commit()
	require.Len(t, ac.output.graphicsOutput.digests, 1)

	prepared, err = graphicsOutputData(costState(nil), ac, false)
	require.NoError(t, err)
	prepared.commit()
	require.Empty(t, ac.output.graphicsOutput.digests)
}

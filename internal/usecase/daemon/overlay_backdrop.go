package daemon

import (
	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	themeui "bnema.dev/vev/internal/usecase/theme"
)

// applyOverlayBackdrop dims every cell already composed into the complete
// renderer frame. Modal composition calls it immediately before painting each
// active layer so bars, panes, toasts, and lower overlays share one backdrop.
func applyOverlayBackdrop(frame renderer.Frame, dimmer themeui.Dimmer) {
	dimFrameRect(frame, domain.Rect{Width: frame.Width, Height: frame.Height}, dimmer)
}

func dimFrameRect(frame renderer.Frame, rect domain.Rect, dimmer themeui.Dimmer) {
	x0 := max(rect.X, 0)
	y0 := max(rect.Y, 0)
	x1 := min(rect.X+rect.Width, frame.Width)
	y1 := min(rect.Y+rect.Height, frame.Height)
	for y := y0; y < y1; y++ {
		for x := x0; x < x1; x++ {
			cell := frame.At(x, y)
			cell.Style = dimmer.Dim(cell.Style)
			frame.Set(x, y, cell)
		}
	}
}

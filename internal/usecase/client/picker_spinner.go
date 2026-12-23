package client

import (
	"time"

	"bnema.dev/vev/internal/ports"
)

// pickerAnimator is the optional animation surface of the real picker.
type pickerAnimator interface {
	spinnerVisible() bool
	advanceSpinner()
}

// spinnerWake is one serialized wait's picker animation timer. It is armed only
// while the picker's last frame holds an animating cell; the wait stops it when
// it fires, so the next arm starts a fresh frame interval.
type spinnerWake struct {
	clock ports.Clock
	timer ports.Timer
}

// arm returns a channel that fires at the next frame, or nil, stopping the
// timer, when picker has nothing to animate. A nil picker is one not shown.
func (w *spinnerWake) arm(picker pickerHost) <-chan time.Time {
	host, ok := picker.(pickerAnimator)
	if !ok || supervisorNil(w.clock) || !host.spinnerVisible() {
		w.stop()
		return nil
	}
	if w.timer == nil {
		w.timer = w.clock.NewTimer(SpinnerInterval)
	}
	return w.timer.C()
}

func (w *spinnerWake) stop() {
	stopSupervisorTimer(w.timer)
	w.timer = nil
}

// advancePickerSpinner advances the picker's spinner frame ahead of a repaint.
// It does nothing while the picker is not the presentation: the next picker
// frame must then redraw its whole box over whatever replaced it.
func (s *Supervisor) advancePickerSpinner() {
	if host, ok := s.cfg.Picker.(pickerAnimator); ok && PickerPresentation(s.State()) {
		host.advanceSpinner()
	}
}

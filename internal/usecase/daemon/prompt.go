package daemon

import (
	"errors"
	"strings"

	"bnema.dev/vev/internal/domain"
	promptui "bnema.dev/vev/internal/usecase/prompt"
	"bnema.dev/vev/internal/usecase/ui"
)

// promptModalFor sizes the prompt: input, optional choice row, error row.
func promptModalFor(title string, choices bool) ui.Modal {
	height := 4
	if choices {
		height = 5
	}
	return ui.Modal{WidthPct: 100, MinWidth: 32, FixedHeight: height, Title: title, Anchor: domain.AnchorBottom, Margins: ui.Margins{Bottom: 1}}
}

func (d *Daemon) enterPrompt(sess *session, ac *attachedClient, title, initial string, submit func(string) error) {
	d.closePrompt(ac)
	ac.overlays.promptMu.Lock()
	ac.overlays.prompt = promptui.New(title, initial)
	ac.overlays.promptSubmit = submit
	ac.overlays.promptPending = nil
	ac.overlays.promptMu.Unlock()
	d.invalidateRender(sess, ac, true, "prompt.go")
}

// enterMarkPrompt opens a prompt with a note and a row of mark colors.
func (d *Daemon) enterMarkPrompt(sess *session, ac *attachedClient, title, note string, color domain.MarkColor, submit func(string, domain.MarkColor) error) {
	// The choice index equals the MarkColor value; Enter maps Selected() back.
	glyphs := d.glyphsFor(ac).OrNerd()
	choices := make([]promptui.Choice, 0, domain.MarkColorCount)
	for c := domain.MarkColorNone; c < domain.MarkColorCount; c++ {
		if c == domain.MarkColorNone {
			choices = append(choices, promptui.Choice{Glyph: glyphs.SwatchNone, Label: "theme color"})
			continue
		}
		choices = append(choices, promptui.Choice{Glyph: glyphs.Swatch, Label: c.String()})
	}
	d.closePrompt(ac)
	ac.overlays.promptMu.Lock()
	ac.overlays.prompt = promptui.NewWithChoices(title, note, choices, int(validMarkColor(color)))
	ac.overlays.promptMarkSubmit = submit
	ac.overlays.promptPending = nil
	ac.overlays.promptMu.Unlock()
	d.invalidateRender(sess, ac, true, "prompt.go")
}

func (d *Daemon) enterTransitionPrompt(sess *session, ac *attachedClient, title, initial string, submit func(string, *attachmentEffect) error) {
	d.closePrompt(ac)
	ac.overlays.promptMu.Lock()
	ac.overlays.prompt = promptui.New(title, initial)
	ac.overlays.promptTransitionSubmit = submit
	ac.overlays.promptPending = nil
	ac.overlays.promptMu.Unlock()
	d.invalidateRender(sess, ac, true, "prompt.go")
}

func (d *Daemon) closePrompt(ac *attachedClient) {
	ac.overlays.promptMu.Lock()
	ac.overlays.prompt = nil
	ac.overlays.promptSubmit = nil
	ac.overlays.promptMarkSubmit = nil
	ac.overlays.promptTransitionSubmit = nil
	ac.overlays.promptPending = nil
	ac.overlays.promptMu.Unlock()
}

// promptValidationError identifies expected prompt feedback that should stay
// inline rather than creating a history entry or toast.
func promptValidationError(err error) bool {
	return errors.Is(err, domain.ErrInvalidSessionName) ||
		errors.Is(err, errSessionNameRequired) ||
		errors.Is(err, errSessionNameInUse)
}

func (d *Daemon) handlePromptInput(ac *attachedClient, data []byte, effects ...*attachmentEffect) {
	sess := ac.currentAttachmentSession()
	if sess == nil {
		return
	}

	ac.overlays.promptMu.Lock()
	if ac.overlays.prompt == nil {
		ac.overlays.promptPending = nil
		ac.overlays.promptMu.Unlock()
		return
	}

	changed := false
	exit := false
	var submit func(string) error
	var transitionSubmit func(string, *attachmentEffect) error
	var submittedPrompt *promptui.Model
	var value string

	routeOverlayBytes(data, &ac.overlays.promptPending, overlayEvents{
		rune: func(r rune) {
			ac.overlays.prompt.Insert(r)
			changed = true
		},
		backspace: func() {
			ac.overlays.prompt.Backspace()
			changed = true
		},
		enter: func() {
			submit = ac.overlays.promptSubmit
			if markSubmit := ac.overlays.promptMarkSubmit; markSubmit != nil {
				color := domain.MarkColor(ac.overlays.prompt.Selected())
				submit = func(note string) error { return markSubmit(note, color) }
			}
			transitionSubmit = ac.overlays.promptTransitionSubmit
			submittedPrompt = ac.overlays.prompt
			value = strings.TrimSpace(ac.overlays.prompt.Value())
		},
		tab: func() {
			if ac.overlays.prompt.HasChoices() {
				ac.overlays.prompt.CycleChoice(1)
				changed = true
			}
		},
		backtab: func() {
			if ac.overlays.prompt.HasChoices() {
				ac.overlays.prompt.CycleChoice(-1)
				changed = true
			}
		},
		cancel: func() { exit = true },
		up:     func() {},
		down:   func() {},
	})
	ac.overlays.promptMu.Unlock()

	if submit != nil || transitionSubmit != nil {
		var err error
		if transitionSubmit != nil {
			var effect *attachmentEffect
			if len(effects) != 0 {
				effect = effects[0]
			}
			err = transitionSubmit(value, effect)
		} else {
			err = submit(value)
		}
		if errors.Is(err, errAttachmentTransition) {
			return
		}
		if err != nil {
			ac.overlays.promptMu.Lock()
			if ac.overlays.prompt == submittedPrompt {
				ac.overlays.prompt.SetError(err.Error())
			}
			ac.overlays.promptMu.Unlock()
			if !promptValidationError(err) {
				d.reportAttachmentError(sess, err)
			}
			d.invalidateRender(sess, ac, true, "prompt.go")
			return
		}
		d.closePrompt(ac)
		if current := ac.currentAttachmentSession(); current != nil {
			d.invalidateRender(current, ac, true, "prompt.go")
		}
		return
	}
	if exit {
		d.closePrompt(ac)
		d.invalidateRender(sess, ac, true, "prompt.go")
		return
	}
	if changed {
		d.invalidateRender(sess, ac, true, "prompt.go")
	}
}

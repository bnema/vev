package daemon

import (
	"testing"
	"testing/synctest"

	"bnema.dev/vev/internal/domain"
	"github.com/stretchr/testify/require"
)

func TestMarkPromptColorKeys(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  domain.MarkColor
	}{
		{"enter keeps none", "\r", domain.MarkColorNone},
		{"tab cycles forward", "\t\r", domain.MarkColorRed},
		{"two tabs", "\t\t\r", domain.MarkColorGreen},
		{"shift-tab wraps back", "\x1b[Z\r", domain.MarkColorCyan},
		{"tab then shift-tab", "\t\x1b[Z\r", domain.MarkColorNone},
		{"seven tabs wrap", "\t\t\t\t\t\t\t\r", domain.MarkColorNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, sess, ac, _, releases := newManualTabSession(t, 1)
				defer releases[0]()
				stopOverlayTimersAtCleanup(t, ac)
				require.NoError(t, (paletteExec{d: d, sess: sess, ac: ac}).ToggleMark())
				require.True(t, ac.overlays.prompt.HasChoices())
				d.handlePromptInput(ac, []byte(tt.input))
				require.True(t, sess.tabs[0].marked)
				require.Equal(t, tt.want, sess.tabs[0].markColor)
			})
		})
	}
}

func TestEditMarkPromptPreselects(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		wantNote  string
		wantColor domain.MarkColor
	}{
		{"enter keeps both", "\r", "old", domain.MarkColorBlue},
		{"tab changes color", "\t\r", "old", domain.MarkColorMagenta},
		{"note and color", "!\x1b[Z\r", "old!", domain.MarkColorYellow},
		{"escape keeps both", "\t\x1b", "old", domain.MarkColorBlue},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, sess, ac, _, releases := newManualTabSession(t, 1)
				defer releases[0]()
				stopOverlayTimersAtCleanup(t, ac)
				sess.tabs[0].marked, sess.tabs[0].markNote, sess.tabs[0].markColor = true, "old", domain.MarkColorBlue
				sess.mu.Lock()
				d.publishSessionMarkLocked(sess)
				sess.mu.Unlock()
				require.NoError(t, (paletteExec{d: d, sess: sess, ac: ac}).EditMark())
				require.Equal(t, "old", ac.overlays.prompt.Value())
				require.Equal(t, int(domain.MarkColorBlue), ac.overlays.prompt.Selected())
				d.handlePromptInput(ac, []byte(tt.input))
				require.Equal(t, tt.wantNote, sess.tabs[0].markNote)
				require.Equal(t, tt.wantColor, sess.tabs[0].markColor)
				_, ok := d.sessionMarks.Load(sess.incarnation)
				require.True(t, ok)
			})
		})
	}
}

func TestPlainPromptIgnoresTab(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, ac, _, releases := newManualTabSession(t, 1)
		defer releases[0]()
		stopOverlayTimersAtCleanup(t, ac)
		d.enterPrompt(sess, ac, " Rename ", "x", func(string) error { return nil })
		d.handlePromptInput(ac, []byte("\t\x1b[Z"))
		require.False(t, ac.overlays.prompt.HasChoices())
		require.Equal(t, 0, ac.overlays.prompt.Selected())
		require.Equal(t, "x", ac.overlays.prompt.Value())
	})
}

func TestPromptModalHeight(t *testing.T) {
	for _, tt := range []struct {
		choices bool
		want    int
	}{{false, 4}, {true, 5}} {
		require.Equal(t, tt.want, promptModalFor(" p ", tt.choices).FixedHeight)
	}
}

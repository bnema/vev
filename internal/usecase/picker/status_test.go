package picker

import (
	"strings"
	"testing"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/ui"
	"github.com/stretchr/testify/require"
)

func TestRenderStatusCell(t *testing.T) {
	const (
		none    = domain.AgentActivityNone
		working = domain.AgentActivityWorking
		done    = domain.AgentActivityDone
		blocked = domain.AgentActivityBlocked
	)
	custom := &domain.AgentsConfig{Activity: true, Spinner: []rune("xy"), SpinnerSet: true}
	spinnerOff := &domain.AgentsConfig{Activity: true, SpinnerSet: true}
	activityOff := &domain.AgentsConfig{}
	attentionGlyph := func(g ui.GlyphSet) rune { return g.Attention }
	doneGlyph := func(g ui.GlyphSet) rune { return g.Done }

	states := []struct {
		name      string
		attention bool
		agent     domain.AgentActivity
		agents    *domain.AgentsConfig
		frame     uint64
		want      func(ui.GlyphSet) rune // nil draws no cell
	}{
		{name: "quiet", agent: none},
		{name: "attention", attention: true, want: attentionGlyph},
		{name: "blocked", agent: blocked, want: attentionGlyph},
		{name: "attention over done", attention: true, agent: done, want: attentionGlyph},
		{name: "attention over working", attention: true, agent: working, want: attentionGlyph},
		{name: "done", agent: done, want: doneGlyph},
		{name: "working", agent: working, want: func(g ui.GlyphSet) rune { return g.Spinner[0] }},
		{name: "working next frame", agent: working, frame: 1, want: func(g ui.GlyphSet) rune { return g.Spinner[1] }},
		{name: "working frame wraps", agent: working, frame: 1 << 40, want: func(g ui.GlyphSet) rune { return g.Spinner[uint64(1<<40)%uint64(len(g.Spinner))] }},
		{name: "configured spinner", agent: working, agents: custom, frame: 1, want: func(ui.GlyphSet) rune { return 'y' }},
		{name: "spinner off", agent: working, agents: spinnerOff},
		{name: "spinner off keeps done", agent: done, agents: spinnerOff, want: doneGlyph},
		{name: "activity off hides working", agent: working, agents: activityOff},
		{name: "activity off hides done", agent: done, agents: activityOff},
		{name: "activity off hides blocked", agent: blocked, agents: activityOff},
		{name: "activity off keeps attention", attention: true, agent: done, agents: activityOff, want: attentionGlyph},
	}
	sets := []struct {
		name   string
		glyphs ui.GlyphSet
	}{{"zero", ui.GlyphSet{}}, {"nerd", ui.NerdGlyphs()}, {"unicode", ui.UnicodeGlyphs()}, {"ascii", ui.ASCIIGlyphs()}}
	kinds := []struct {
		name string
		kind protocol.PickerLineKind
	}{{"header", protocol.PickerLineSession}, {"tab", protocol.PickerLineTab}}

	for _, set := range sets {
		for _, kind := range kinds {
			for _, tt := range states {
				t.Run(set.name+"/"+kind.name+"/"+tt.name, func(t *testing.T) {
					m := New([]protocol.PickerLine{{Key: "k", Kind: kind.kind, Label: "work", Attention: tt.attention, Agent: tt.agent}}, Config{Intent: protocol.PickerIntentNavigation})
					m.SetStatusGlyphs(set.glyphs, tt.agents)
					m.SetSpinnerFrame(tt.frame)
					text := rowText(m.Render(domain.Size{Cols: 60, Rows: 6}, Preview{}).Row(listTop))
					_, after, found := strings.Cut(text, "work")
					require.True(t, found, "row %q", text)
					want := ""
					if tt.want != nil {
						want = string(tt.want(set.glyphs.OrNerd()))
					}
					require.Equal(t, want, strings.TrimSpace(after), "row %q", text)
				})
			}
		}
	}
}

func TestRenderStatusCellNarrowWidth(t *testing.T) {
	tests := []struct {
		name string
		kind protocol.PickerLineKind
		cols int
		want string
	}{
		{name: "tab fits", kind: protocol.PickerLineTab, cols: 12, want: "   └─ work *"},
		{name: "tab clips the cell", kind: protocol.PickerLineTab, cols: 10, want: "   └─ work"},
		{name: "tab truncates the name", kind: protocol.PickerLineTab, cols: 9, want: "   └─ wo…"},
		{name: "header fits", kind: protocol.PickerLineSession, cols: 9, want: "└─ work *"},
		{name: "header clips the cell", kind: protocol.PickerLineSession, cols: 7, want: "└─ work"},
		{name: "header truncates the name", kind: protocol.PickerLineSession, cols: 6, want: "└─ wo…"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := New([]protocol.PickerLine{{Key: "k", Kind: tt.kind, Label: "work", Agent: domain.AgentActivityDone}}, Config{Intent: protocol.PickerIntentNavigation})
			m.SetStatusGlyphs(ui.ASCIIGlyphs(), nil)
			frame := renderer.NewFrame(tt.cols, 1)
			m.renderList(frame, domain.Rect{Width: tt.cols, Height: 1}, DefaultRenderStyles(false))
			require.Equal(t, tt.want, strings.TrimRight(rowText(frame.Row(0)), " "))
		})
	}
}

func TestSpinnerDrawnNeedsTheGlyphOnScreen(t *testing.T) {
	tests := []struct {
		name string
		cols int
		want bool
	}{
		{name: "glyph fits", cols: 12, want: true},
		{name: "glyph clipped", cols: 11},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := New([]protocol.PickerLine{{Key: "k", Kind: protocol.PickerLineTab, Label: "work", Agent: domain.AgentActivityWorking}}, Config{Intent: protocol.PickerIntentNavigation})
			m.SetStatusGlyphs(ui.ASCIIGlyphs(), nil)
			m.Render(domain.Size{Cols: tt.cols, Rows: 6}, Preview{})
			require.Equal(t, tt.want, m.SpinnerDrawn())
		})
	}
}

func TestRenderDoneColor(t *testing.T) {
	tests := []struct {
		name       string
		monochrome bool
		selected   bool
		agent      domain.AgentActivity
		glyph      rune
		wantGreen  bool
	}{
		{name: "done", agent: domain.AgentActivityDone, glyph: '*', wantGreen: true},
		{name: "selected done", agent: domain.AgentActivityDone, glyph: '*', selected: true},
		{name: "monochrome done", agent: domain.AgentActivityDone, glyph: '*', monochrome: true},
		{name: "working", agent: domain.AgentActivityWorking, glyph: '|'},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			line := protocol.PickerLine{Key: "k", Kind: protocol.PickerLineTab, Label: "work", Agent: tt.agent}
			if tt.selected {
				line.Focusable, line.Actions = true, protocol.PickerCanNavigate
			}
			m := New([]protocol.PickerLine{line}, Config{Intent: protocol.PickerIntentNavigation})
			m.SetStatusGlyphs(ui.ASCIIGlyphs(), nil)
			row := m.Render(domain.Size{Cols: 60, Rows: 6}, Preview{}, DefaultRenderStyles(tt.monochrome)).Row(listTop)
			found := false
			for _, cell := range row {
				if cell.Rune == tt.glyph {
					found = true
					require.Equal(t, tt.wantGreen, cell.Style.Foreground == 2)
				}
			}
			require.True(t, found, "row %q", rowText(row))
		})
	}
}

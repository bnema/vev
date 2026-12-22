package daemon

import (
	"testing"

	"github.com/stretchr/testify/require"

	renderer "bnema.dev/vev-vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/layout"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/protocol"
	themeui "bnema.dev/vev/internal/usecase/theme"
	"bnema.dev/vev/internal/usecase/ui"
)

func cacheTheme() themeui.TerminalColors {
	palette := [16]renderer.RGB{}
	palette[2] = renderer.RGB{R: 30, G: 190, B: 150}
	palette[10] = palette[2]
	return themeui.TerminalColors{
		Foreground: renderer.RGB{R: 230, G: 230, B: 230}, Background: renderer.RGB{R: 8, G: 9, B: 10},
		HasFG: true, HasBG: true, Known: true,
		Palette: palette, PaletteKnown: 1<<2 | 1<<10,
	}
}

func TestThemeAccentHotReloadRebuildsAppliedSnapshot(t *testing.T) {
	d, sess, ac, _ := newManualSessionWithPTYs(t)
	raw := cacheTheme()
	d.applyTheme(sess, ac, protocol.Theme{Foreground: raw.Foreground, Background: raw.Background, HasForeground: true, HasBackground: true, Palette: raw.Palette, PaletteKnown: raw.PaletteKnown})
	before := ac.getAppliedTheme()

	cfg := domain.Defaults()
	cfg.ThemeAccent = domain.ThemeAccent{Mode: domain.ThemeAccentSlot, Slot: 2}
	d.ApplyConfig(cfg)
	after := ac.getAppliedTheme()

	require.Equal(t, before.Terminal, after.Terminal, "an accent-only reload retains the definitive client palette")
	require.Greater(t, after.Generation, before.Generation)
	require.Equal(t, themeui.Resolve(after.Terminal, themeui.ChromePolicy{Mode: cfg.Theme, PaletteOff: !cfg.ThemePalette, Accent: cfg.ThemeAccent}), after.Resolved)
	require.Equal(t, uint8(2), after.Resolved.Accent.Slot)
}

func TestComposeCacheInvalidatesOnStyleGenerationWithoutPaneRecoloring(t *testing.T) {
	raw := cacheTheme()
	first := themeui.Resolve(raw, themeui.ChromePolicy{Accent: domain.ThemeAccent{Mode: domain.ThemeAccentAuto}})
	second := themeui.Resolve(raw, themeui.ChromePolicy{Accent: domain.ThemeAccent{Mode: domain.ThemeAccentSlot, Slot: 2}})
	pane := renderer.NewFrame(4, 1)
	pane.Set(0, 0, renderer.Cell{Rune: 'P', Style: renderer.Style{Foreground: 196}})
	state := capturedRenderState{
		reset: false, dim: raw, styles: first.Styles, styleGeneration: 1,
		layout: capturedTabLayout{area: domain.Rect{Width: 4, Height: 1}, focus: "p", valid: true, fingerprint: "same", placements: []layout.Placement{{ID: "p", Content: domain.Rect{Width: 4, Height: 1}}}},
		panes:  []capturedPaneRenderState{{id: "p", frame: pane, focused: true, placement: layout.Placement{ID: "p", Content: domain.Rect{Width: 4, Height: 1}}, damage: []renderer.Damage{renderer.FullRedraw()}}},
	}
	committed := composeFrame(state, composeCacheInput{})
	state.reset, state.styles, state.styleGeneration, state.panes[0].damage = false, second.Styles, 2, nil
	out := composeFrame(state, committed.cache, composeCacheInput{})

	require.Equal(t, []renderer.Damage{renderer.FullRedraw()}, out.damage)
	require.Equal(t, pane.At(0, 0), out.frame.At(0, 1), "captured application cells must not receive chrome styles")
}

func TestComposeCacheInvalidatesWhenDimPolicyChanges(t *testing.T) {
	raw := cacheTheme()
	rgb := themeui.Resolve(raw, themeui.ChromePolicy{Accent: domain.ThemeAccent{Mode: domain.ThemeAccentAuto}})
	reduced := themeui.ResolveForColor(raw, themeui.ChromePolicy{Accent: domain.ThemeAccent{Mode: domain.ThemeAccentAuto}}, terminalcap.ColorCapabilities{Mode: terminalcap.ANSI16})

	for _, tt := range []struct {
		name     string
		from, to themeui.ResolvedTheme
		wantDim  bool
	}{
		{name: "RGB to reduced", from: rgb, to: reduced},
		{name: "reduced to RGB", from: reduced, to: rgb, wantDim: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			state := cachedSplitState("dim-policy", "left", layout.Horizontal, raw)
			state.styles, state.styleGeneration = tt.from.Styles, 1
			committed := composeFrame(state, composeCacheInput{})
			inactive := state.panes[1].frame.At(0, 0)

			state.reset = false
			state.styles, state.styleGeneration = tt.to.Styles, 2
			state.panes[0].damage, state.panes[1].damage = nil, nil
			out := composeFrame(state, committed.cache)

			x := state.panes[1].placement.Content.X
			y := state.panes[1].placement.Content.Y
			want := inactive.Style
			if tt.wantDim {
				want = themeui.NewDimmer(raw, themeui.WithForegroundDimming(inactivePaneForegroundDimming)).Dim(want)
			}
			require.Equal(t, want.Canonical(), out.frame.At(x, y+1).Style.Canonical())
			require.Equal(t, []renderer.Damage{renderer.FullRedraw()}, out.damage)
		})
	}
}

func TestAppliedThemeKeepsDimmerOutsideResolvedChrome(t *testing.T) {
	raw := cacheTheme()
	resolved := themeui.Resolve(raw, themeui.ChromePolicy{Accent: domain.ThemeAccent{Mode: domain.ThemeAccentSlot, Slot: 2}})
	cell := renderer.Cell{Rune: 'X', Style: renderer.Style{Foreground: 196}}
	focused, inactive := renderer.NewFrame(2, 1), renderer.NewFrame(2, 1)
	focused.Set(0, 0, cell)
	inactive.Set(0, 0, cell)
	placements := []layout.Placement{{ID: "focused", Content: domain.Rect{Width: 2, Height: 1}}, {ID: "inactive", Content: domain.Rect{X: 2, Width: 2, Height: 1}}}
	state := capturedRenderState{
		reset: true, dim: raw, styles: resolved.Styles, styleGeneration: 1,
		layout: capturedTabLayout{area: domain.Rect{Width: 4, Height: 1}, focus: "focused", valid: true, placements: placements},
		panes:  []capturedPaneRenderState{{id: "focused", frame: focused, focused: true, placement: placements[0], damage: []renderer.Damage{renderer.FullRedraw()}}, {id: "inactive", frame: inactive, placement: placements[1], damage: []renderer.Damage{renderer.FullRedraw()}}},
	}
	out := composeFrame(state, composeCacheInput{})
	require.Equal(t, cell, out.frame.At(0, 1))
	require.Equal(t, themeui.NewDimmer(raw, themeui.WithForegroundDimming(inactivePaneForegroundDimming)).Dim(cell.Style).Canonical(), out.frame.At(2, 1).Style.Canonical())
}

func TestConfiguredChromeDimsIndexedPaneWithReportedPalette(t *testing.T) {
	reported := renderer.RGB{R: 0xb3, G: 0xb4, B: 0x98}
	black := renderer.RGB{}
	blend := func(a, b renderer.RGB, percent int) renderer.RGB {
		channel := func(a, b uint8) uint8 { return uint8((int(a)*(100-percent) + int(b)*percent + 50) / 100) }
		return renderer.RGB{R: channel(a.R, b.R), G: channel(a.G, b.G), B: channel(a.B, b.B)}
	}
	darkBackground := renderer.RGB{R: 0x18, G: 0x18, B: 0x18}
	wantBackdrop := blend(reported, black, 35)
	dimmedDefaultBackground := blend(black, darkBackground, 35)
	wantBackdropWithoutDefaults := blend(reported, dimmedDefaultBackground, 35)
	// Inactive content fades 55% from the reported slot toward the dimmed background.
	wantInactive := blend(reported, black, 55)
	wantInactiveWithoutDefaults := blend(reported, dimmedDefaultBackground, 55)
	xtermBlue := renderer.RGB{B: 0xff}

	for _, tt := range []struct {
		name           string
		mode           domain.ThemeMode
		palette        bool
		noDefaults     bool
		wantInactive   renderer.RGB
		wantBackdrop   renderer.RGB
		wantBackground renderer.RGB
	}{
		{name: "palette off", palette: false, wantInactive: wantInactive, wantBackdrop: wantBackdrop, wantBackground: black},
		{name: "forced dark", mode: domain.ThemeDark, palette: true, wantInactive: wantInactive, wantBackdrop: wantBackdrop, wantBackground: black},
		{name: "forced light", mode: domain.ThemeLight, palette: true, wantInactive: wantInactive, wantBackdrop: wantBackdrop, wantBackground: black},
		{name: "forced dark without reported defaults", mode: domain.ThemeDark, palette: true, noDefaults: true, wantInactive: wantInactiveWithoutDefaults, wantBackdrop: wantBackdropWithoutDefaults, wantBackground: dimmedDefaultBackground},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, sess, ac, _ := newManualSessionWithPTYs(t)
			cfg := domain.Defaults()
			cfg.Theme = tt.mode
			cfg.ThemePalette = tt.palette
			d.ApplyConfig(cfg)

			msg := protocol.Theme{PaletteKnown: 1 << 12}
			msg.Palette[12] = reported
			if !tt.noDefaults {
				msg.HasForeground, msg.HasBackground = true, true
				msg.Foreground = renderer.RGB{R: 0xee, G: 0xee, B: 0xee}
				msg.Background = black
			}
			d.applyTheme(sess, ac, msg)
			applied := ac.getAppliedTheme()
			require.Equal(t, reported, applied.Terminal.Palette[12])
			require.Equal(t, uint16(1<<12), applied.Terminal.PaletteKnown)
			require.Equal(t, reported, applied.Resolved.Dim.Palette[12])
			require.Equal(t, uint16(1<<12), applied.Resolved.Dim.PaletteKnown)
			require.NotEqual(t, xtermBlue, applied.Resolved.Dim.Palette[12])

			state := cachedSplitState("reported-dim-palette", "left", layout.Horizontal, applied.Resolved.Dim)
			state.styles, state.styleGeneration = applied.Resolved.Styles, applied.Generation
			cell := renderer.Cell{Rune: 'I', Style: renderer.Style{Foreground: 12}}
			state.panes[0].frame.Set(0, 0, cell)
			state.panes[1].frame.Set(0, 0, cell)
			base := composeFrame(state, composeCacheInput{})
			inactiveX := state.panes[1].placement.Content.X
			inactiveY := state.panes[1].placement.Content.Y + 1
			require.Equal(t, 'I', base.frame.At(inactiveX, inactiveY).Rune)
			require.Equal(t, tt.wantInactive, base.frame.At(inactiveX, inactiveY).Style.ForegroundRGB)
			require.NotEqual(t, xtermBlue, base.frame.At(inactiveX, inactiveY).Style.ForegroundRGB)

			state.reset = false
			state.panes[0].damage, state.panes[1].damage = nil, nil
			state.overlays.promptActive = true
			state.overlays.prompt = capturedModal{
				active: true, focused: true,
				presentation: ui.Presentation{
					Bounds: domain.Rect{X: 2, Y: 1, Width: 8, Height: 2},
					Inner:  domain.Rect{X: 3, Y: 2, Width: 6, Height: 1},
				},
				inner: renderer.NewFrame(6, 1),
			}
			composed := composeFrame(state, base.cache)
			backdrop := composed.frame.At(0, inactiveY).Style
			require.Equal(t, tt.wantBackdrop, backdrop.ForegroundRGB)
			require.Equal(t, tt.wantBackground, backdrop.BackgroundRGB)
			require.NotEqual(t, xtermBlue, backdrop.ForegroundRGB)
		})
	}
}

func TestChromeDimmersUseNeutralInputsOutsideAccentRamp(t *testing.T) {
	raw := cacheTheme()
	resolved := themeui.Resolve(raw, themeui.ChromePolicy{Accent: domain.ThemeAccent{Mode: domain.ThemeAccentSlot, Slot: 2}})
	neutral := renderer.DefaultStyle()
	neutral.HasForegroundRGB = true
	neutral.ForegroundRGB = themeui.Blend(raw.Foreground, raw.Background, 0.40)
	want := themeui.NewDimmer(raw).Dim(neutral).Canonical()
	accentDerived := themeui.NewDimmer(raw).Dim(resolved.Styles.BorderMuted).Canonical()

	split := cachedSplitState("neutral-divider", "left", layout.Horizontal, raw)
	split.styles = resolved.Styles
	splitOut := composeFrame(split, composeCacheInput{})
	require.Equal(t, 'L', splitOut.frame.At(0, 1).Rune, "split geometry and pane content must remain unchanged")
	require.Equal(t, 'R', splitOut.frame.At(21, 1).Rune, "split geometry and pane content must remain unchanged")
	require.Equal(t, want, splitOut.frame.At(20, 1).Style, "divider must dim a neutral input")
	require.NotEqual(t, accentDerived, splitOut.frame.At(20, 1).Style, "divider must exclude accent-ramp styles from Dimmer")

	titles := cachedStackTitleState("inactive", 1, true)
	titles.dim, titles.styles = raw, resolved.Styles
	titleOut := composeFrame(titles, composeCacheInput{})
	require.Equal(t, 'i', titleOut.frame.At(0, 1).Rune, "inactive title geometry must remain unchanged")
	require.Equal(t, want, titleOut.frame.At(0, 1).Style, "inactive title must dim a neutral input")
	require.NotEqual(t, accentDerived, titleOut.frame.At(0, 1).Style, "inactive title must exclude accent-ramp styles from Dimmer")
	require.Equal(t, 'E', titleOut.frame.At(0, 2).Rune, "pane content must remain unchanged")
}

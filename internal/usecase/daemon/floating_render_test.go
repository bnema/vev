package daemon

import (
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/layout"
	renderer "bnema.dev/libnefer/vt/ansi"
	"bnema.dev/vev/internal/domain"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	themeui "bnema.dev/vev/internal/usecase/theme"
	"bnema.dev/vev/internal/usecase/ui"
)

// applyFloatingResizePlanForTest exercises the transactional apply primitive.
func applyFloatingResizePlanForTest(d *Daemon, p *pane, geometry floatingGeometry) bool {
	if p == nil || !geometry.valid() {
		return false
	}
	plan := preparedTabLayout{members: []resizeMember{{pane: p, rect: geometry.Inner, floating: geometry, isFloating: true}}}
	geometryModule := &sharedPTYGeometry{}
	geometryModule.applyPreparedTabMembers(d, &plan)
	member := plan.members[0]
	if !member.ok {
		return false
	}
	p.mu.Lock()
	p.rect = geometry.Inner
	p.popupGeometry = geometry
	p.screen.Resize(geometry.Inner.Width, geometry.Inner.Height)
	p.mu.Unlock()
	p.resizeMu.Lock()
	d.replayResizePending(member.session, member.tab, p, false, member.rect)
	p.resizeMu.Unlock()
	return true
}

func TestFloatingGeometryTranslate(t *testing.T) {
	geometry := floatingGeometry{
		Mode:   ui.PresentationDrawer,
		Bounds: domain.Rect{X: 3, Y: 5, Width: 10, Height: 8},
		Inner:  domain.Rect{X: 4, Y: 6, Width: 8, Height: 6},
	}

	translated := geometry.translate(11, 13)
	require.Equal(t, floatingGeometry{
		Mode:   ui.PresentationDrawer,
		Bounds: domain.Rect{X: 14, Y: 18, Width: 10, Height: 8},
		Inner:  domain.Rect{X: 15, Y: 19, Width: 8, Height: 6},
	}, translated)
	require.Equal(t, floatingGeometry{
		Mode:   ui.PresentationDrawer,
		Bounds: domain.Rect{X: 3, Y: 5, Width: 10, Height: 8},
		Inner:  domain.Rect{X: 4, Y: 6, Width: 8, Height: 6},
	}, geometry)
}

func TestResponsiveFloatingGeometry(t *testing.T) {
	cfg := domain.FloatingConfig{Width: 100, Height: 100}
	tests := []struct {
		name    string
		content domain.Size
		want    floatingGeometry
	}{
		{
			name:    "narrow full height becomes content-relative drawer",
			content: domain.Size{Cols: 79, Rows: 22},
			want: floatingGeometry{
				Mode:   ui.PresentationDrawer,
				Bounds: domain.Rect{X: 0, Y: 2, Width: 79, Height: 20},
				Inner:  domain.Rect{X: 0, Y: 3, Width: 79, Height: 19},
			},
		},
		{
			name:    "breakpoint preserves centered floating geometry",
			content: domain.Size{Cols: 80, Rows: 22},
			want: floatingGeometry{
				Mode:   ui.PresentationFloating,
				Bounds: domain.Rect{Width: 80, Height: 22},
				Inner:  domain.Rect{X: 1, Y: 1, Width: 78, Height: 20},
			},
		},
		{
			name:    "tiny narrow frame retains zero-content drawer",
			content: domain.Size{Cols: 79, Rows: 2},
			want: floatingGeometry{
				Mode:   ui.PresentationDrawer,
				Bounds: domain.Rect{X: 0, Y: 2, Width: 79, Height: 0},
				Inner:  domain.Rect{X: 0, Y: 2, Width: 79, Height: 0},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, calculateContentFloatingGeometry(tt.content, cfg))
		})
	}
}

func TestFloatingFrameGeometryPreservesBorderRules(t *testing.T) {
	const frameX, frameY = 7, 3
	tests := []struct {
		name                  string
		content               domain.Size
		cfg                   domain.FloatingConfig
		tinyWidth, tinyHeight bool
	}{
		{name: "normal", content: domain.Size{Cols: 80, Rows: 24}, cfg: domain.FloatingConfig{Width: 80, Height: 75}},
		{name: "tiny width omits horizontal borders", content: domain.Size{Cols: 2, Rows: 20}, cfg: domain.FloatingConfig{Width: 100, Height: 100}, tinyWidth: true},
		{name: "tiny height omits vertical borders", content: domain.Size{Cols: 20, Rows: 2}, cfg: domain.FloatingConfig{Width: 100, Height: 100}, tinyHeight: true},
		{name: "full size", content: domain.Size{Cols: 80, Rows: 24}, cfg: domain.FloatingConfig{Width: 100, Height: 100}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			contentGeometry := calculateContentFloatingGeometry(tt.content, tt.cfg)
			frameGeometry := contentGeometry.translate(frameX, frameY)

			require.Equal(t, contentGeometry.Bounds.X+frameX, frameGeometry.Bounds.X)
			require.Equal(t, contentGeometry.Bounds.Y+frameY, frameGeometry.Bounds.Y)
			require.Equal(t, contentGeometry.Inner.X+frameX, frameGeometry.Inner.X)
			require.Equal(t, contentGeometry.Inner.Y+frameY, frameGeometry.Inner.Y)
			require.Equal(t, contentGeometry.Bounds.Width, frameGeometry.Bounds.Width)
			require.Equal(t, contentGeometry.Bounds.Height, frameGeometry.Bounds.Height)
			require.Equal(t, contentGeometry.Inner.Width, frameGeometry.Inner.Width)
			require.Equal(t, contentGeometry.Inner.Height, frameGeometry.Inner.Height)

			if tt.tinyWidth {
				require.Equal(t, frameGeometry.Bounds.X, frameGeometry.Inner.X)
				require.Equal(t, frameGeometry.Bounds.Width, frameGeometry.Inner.Width)
			}
			if tt.tinyHeight {
				require.Equal(t, frameGeometry.Bounds.Y, frameGeometry.Inner.Y)
				require.Equal(t, frameGeometry.Bounds.Height, frameGeometry.Inner.Height)
			}
		})
	}
}

func TestCalculatePreferredFloatingGeometry(t *testing.T) {
	tests := []struct {
		name    string
		content domain.Size
		cfg     domain.FloatingConfig
		want    floatingGeometry
	}{
		{"eighty percent centered", domain.Size{Cols: 101, Rows: 51}, domain.FloatingConfig{Width: 80, Height: 80}, floatingGeometry{Mode: ui.PresentationFloating, Bounds: domain.Rect{X: 10, Y: 5, Width: 80, Height: 40}, Inner: domain.Rect{X: 11, Y: 6, Width: 78, Height: 38}}},
		{"one percent clamps to one", domain.Size{Cols: 100, Rows: 20}, domain.FloatingConfig{Width: 1, Height: 1}, floatingGeometry{Mode: ui.PresentationFloating, Bounds: domain.Rect{X: 49, Y: 9, Width: 1, Height: 1}, Inner: domain.Rect{X: 49, Y: 9, Width: 1, Height: 1}}},
		{"full size", domain.Size{Cols: 100, Rows: 20}, domain.FloatingConfig{Width: 100, Height: 100}, floatingGeometry{Mode: ui.PresentationFloating, Bounds: domain.Rect{Width: 100, Height: 20}, Inner: domain.Rect{X: 1, Y: 1, Width: 98, Height: 18}}},
		{"tiny axes omit borders", domain.Size{Cols: 2, Rows: 1}, domain.FloatingConfig{Width: 100, Height: 100}, floatingGeometry{Mode: ui.PresentationFloating, Bounds: domain.Rect{Width: 2, Height: 1}, Inner: domain.Rect{Width: 2, Height: 1}}},
		{"percent clamps", domain.Size{Cols: 10, Rows: 10}, domain.FloatingConfig{Width: 101, Height: -1}, floatingGeometry{Mode: ui.PresentationFloating, Bounds: domain.Rect{Width: 10, Height: 1, Y: 4}, Inner: domain.Rect{X: 1, Width: 8, Y: 4, Height: 1}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, calculatePreferredFloatingGeometry(tt.content, tt.cfg))
		})
	}
}

func TestResponsiveFloatingZeroContentDrawerRemainsCommittedAndTargeted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := domain.FloatingConfig{Width: 100, Height: 100}
		geometry := calculateContentFloatingGeometry(domain.Size{Cols: 79, Rows: 2}, cfg)
		require.False(t, geometry.valid())
		require.True(t, geometry.committable())
		require.Equal(t, domain.Rect{Width: 1, Height: 1}, geometry.ptyRect())

		d := newTestDaemon(t, nil, newStubClock(t))
		d.ApplyConfig(domain.Config{Floating: cfg})
		tb := newTab(nil, domain.Size{Cols: 79, Rows: 2})
		sess := &session{sessionCore: sessionCore{name: "test"}, tabs: []*tab{tb}, ctx: t.Context()}
		spec, err := d.newFloatingLaunchSpec(sess, tb, cfg, true)
		require.NoError(t, err)
		require.Equal(t, geometry, spec.geometry, "the 1x1 PTY fallback must not replace drawer presentation")
		require.Equal(t, domain.Size{Cols: 1, Rows: 1}, spec.size)

		floating := newPane("floating", nil, spec.size)
		floating.popupGeometry = spec.geometry
		installTestFloating(tb, floating, true)
		tb.mu.Lock()
		gotPane, gotGeometry, visible := tb.visibleFloatingSnapshotLocked(cfg)
		require.Same(t, floating, tb.terminalTargetLocked())
		tb.mu.Unlock()
		require.True(t, visible)
		require.Same(t, floating, gotPane)
		require.Equal(t, geometry, gotGeometry)
	})
}

func TestResponsiveFloatingResizeCommitsZeroContentDrawerWithoutPhysicalResize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := domain.FloatingConfig{Width: 100, Height: 100}
		initial := calculateContentFloatingGeometry(domain.Size{Cols: 80, Rows: 22}, cfg)
		requested := calculateContentFloatingGeometry(domain.Size{Cols: 79, Rows: 2}, cfg)
		ptyMock, pty := newResizePTY(t, &resizeState{})
		floating := newPane("floating", ptyMock, rectSize(initial.Inner))
		floating.rect = initial.Inner
		floating.popupGeometry = initial
		tb := newTab(nil, domain.Size{Cols: 79, Rows: 2})
		installTestFloating(tb, floating, true)
		d := newTestDaemon(t, nil, newStubClock(t))
		d.ApplyConfig(domain.Config{Floating: cfg})

		sess := &session{tabs: []*tab{tb}}
		failed, ok := sess.geometry.applyVisibleFloatingLayout(d, sess, tb, nil)
		require.True(t, ok)
		require.Empty(t, failed)
		require.Empty(t, pty.sizes(), "a zero-inner drawer must not issue a synthetic PTY resize")
		require.Equal(t, requested, floating.popupGeometry)
		require.Equal(t, initial.Inner, floating.rect, "physical geometry remains at the last usable size")
		require.Equal(t, initial.Inner.Width, floating.screen.Columns())
		require.Equal(t, initial.Inner.Height, floating.screen.Rows())
	})
}

func TestFloatingAxisGeometryEndpointsAndTinyBorders(t *testing.T) {
	tests := []struct {
		name               string
		available, percent int
		want               floatingAxisGeometry
	}{
		{name: "one percent", available: 100, percent: 1, want: floatingAxisGeometry{BoundsSize: 1, InnerSize: 1}},
		{name: "full size reserves borders", available: 100, percent: 100, want: floatingAxisGeometry{BoundsSize: 100, InnerSize: 98, BorderOffset: 1}},
		{name: "two cells omits borders", available: 2, percent: 100, want: floatingAxisGeometry{BoundsSize: 2, InnerSize: 2}},
		{name: "three cells leaves one inner cell", available: 3, percent: 100, want: floatingAxisGeometry{BoundsSize: 3, InnerSize: 1, BorderOffset: 1}},
		{name: "percentage clamps", available: 10, percent: 101, want: floatingAxisGeometry{BoundsSize: 10, InnerSize: 8, BorderOffset: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, calculateFloatingAxisGeometry(tt.available, tt.percent))
		})
	}
}

func TestComposeCapturedFloatingFrameDoesNotMutateSourceAndDamagesTitle(t *testing.T) {
	for _, tt := range []struct {
		name   string
		dimmer themeui.Dimmer
	}{
		{name: "RGB", dimmer: themeui.NewDimmer(backdropTheme())},
		{name: "reduced", dimmer: themeui.NewAttributeDimmer()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			base := renderer.NewFrame(80, 12)
			original := renderer.Cell{Rune: 'B', Style: renderer.DefaultStyle()}
			base.Set(2, 2, original)
			content := domain.Rect{Y: 1, Width: 80, Height: 10}
			geometry := calculateContentFloatingGeometry(domain.Size{Cols: content.Width, Rows: content.Height}, domain.FloatingConfig{Width: 80, Height: 80})
			paneFrame := renderer.NewFrame(6, 3)
			paneFrame.Set(0, 0, renderer.Cell{Rune: 'F'})
			floating := capturedFloatingRenderState{
				visible:         true,
				pane:            capturedPaneRenderState{frame: paneFrame, title: "nvim: project/main.go", titleGeneration: 1},
				geometry:        geometry,
				title:           "nvim: project/main.go",
				generation:      1,
				titleGeneration: 1,
			}
			frame, _ := composeCapturedFloatingFrame(floatingComposeInput{
				baseFrame: base,
				floating:  floating,
				content:   content,
				dimmer:    tt.dimmer,
			})
			require.Equal(t, original, base.At(2, 2), "backdrop must only touch the composed destination")
			require.Equal(t, tt.dimmer.Dim(original.Style).Canonical(), frame.At(2, 2).Style.Canonical())
			frameGeometry := geometry.translate(content.X, content.Y)
			require.Equal(t, '┌', frame.At(frameGeometry.Bounds.X, frameGeometry.Bounds.Y).Rune)
			require.Equal(t, 'F', frame.At(frameGeometry.Inner.X, frameGeometry.Inner.Y).Rune)
			var gotTitle strings.Builder
			for x := frameGeometry.Bounds.X + 2; x < frameGeometry.Bounds.X+frameGeometry.Bounds.Width-2; x++ {
				gotTitle.WriteRune(frame.At(x, frameGeometry.Bounds.Y).Rune)
			}
			require.Equal(t, "nvim: project/main.go", strings.TrimRight(gotTitle.String(), "─"))

			floating.titleGeneration++
			_, damage := composeCapturedFloatingFrame(floatingComposeInput{
				baseFrame: base,
				floating:  floating,
				content:   content,
				dimmer:    tt.dimmer,
				cache: composeCacheInput{
					valid:                   true,
					floatingGeneration:      1,
					floatingGeometry:        frameGeometry,
					floatingTitleGeneration: 1,
				},
			})
			require.Len(t, damage, 1)
			require.Equal(t, frameGeometry.Bounds.Y, damage[0].Y)
			require.Equal(t, 1, damage[0].Height)
		})
	}
}

func TestComposeCapturedFloatingFrameClipsRetainedGeometryAfterFailedShrink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := renderer.NewFrame(15, 7)
		for y := range base.Height {
			for x := range base.Width {
				base.Set(x, y, renderer.Cell{Rune: '·'})
			}
		}
		content := domain.Rect{Y: 1, Width: 15, Height: 5}
		retained := calculateContentFloatingGeometry(
			domain.Size{Cols: 100, Rows: 30},
			domain.FloatingConfig{Width: 80, Height: 80},
		)
		ptyMock, _ := newResizePTY(t, &resizeState{err: errors.New("resize failed")})
		floatingPane := newPane("floating", ptyMock, rectSize(retained.Inner))
		floatingPane.rect = retained.Inner
		floatingPane.popupGeometry = retained
		seed := renderer.NewFrame(floatingPane.screen.Columns(), floatingPane.screen.Rows())
		for y := range seed.Height {
			for x := range seed.Width {
				seed.Set(x, y, renderer.Cell{Rune: rune('a' + y*10 + x)})
			}
		}
		writeTestFrame(t, floatingPane.screen, seed)
		requested := calculateContentFloatingGeometry(rectSize(content), domain.FloatingConfig{Width: 80, Height: 80})
		d := newTestDaemon(t, nil, newStubClock(t))
		require.False(t, applyFloatingResizePlanForTest(d, floatingPane, requested))
		require.Equal(t, retained, floatingPane.popupGeometry, "failed resize must retain the committed geometry")
		floatingPane.mu.Lock()
		captured := capturePaneRenderStateLockedInto(floatingPane, retained.Inner, capturedPaneRenderState{})
		floatingPane.mu.Unlock()

		var frame renderer.Frame
		require.NotPanics(t, func() {
			frame, _ = composeCapturedFloatingFrame(floatingComposeInput{
				baseFrame: base,
				floating: capturedFloatingRenderState{
					visible:    true,
					pane:       captured,
					geometry:   retained,
					generation: 1,
				},
				content: content,
				full:    true,
			})
		})

		for y := range 4 {
			require.Equal(t, "···············", rowText(frame.Row(y)), "preserved frame row %d must remain outside the retained popup", y)
		}
		require.Equal(t, "··········┌────", rowText(frame.Row(4)), "only the visible top-border intersection is painted")
		require.Equal(t, "··········│abcd", rowText(frame.Row(5)), "visible pane cells retain their source coordinates")
		require.Equal(t, "··········│klmn", rowText(frame.Row(6)), "bottom clipping must not shift the retained source")
	})
}

func TestComposeCapturedFloatingFrameOffsetsSourceForClippedTopLeft(t *testing.T) {
	base := renderer.NewFrame(4, 4)
	pane := renderer.NewFrame(5, 5)
	for y, text := range []string{"ABCDE", "FGHIJ", "KLMNO", "PQRST", "UVWXY"} {
		for x, r := range text {
			pane.Set(x, y, renderer.Cell{Rune: r})
		}
	}
	geometry := floatingGeometry{
		Mode:   ui.PresentationFloating,
		Bounds: domain.Rect{X: -2, Y: -2, Width: 7, Height: 7},
		Inner:  domain.Rect{X: -1, Y: -1, Width: 5, Height: 5},
	}

	frame, _ := composeCapturedFloatingFrame(floatingComposeInput{
		baseFrame: base,
		floating: capturedFloatingRenderState{
			visible:    true,
			pane:       capturedPaneRenderState{frame: pane},
			geometry:   geometry,
			generation: 1,
		},
		full: true,
	})

	require.Equal(t, []string{"GHIJ", "LMNO", "QRST", "VWXY"}, []string{
		rowText(frame.Row(0)), rowText(frame.Row(1)), rowText(frame.Row(2)), rowText(frame.Row(3)),
	})
}

func TestDrawFloatingBorderClipsEveryEdge(t *testing.T) {
	tests := []struct {
		name     string
		geometry floatingGeometry
		want     []string
	}{
		{
			name: "negative top and left retain bottom and right edges",
			geometry: floatingGeometry{
				Mode:   ui.PresentationFloating,
				Bounds: domain.Rect{X: -2, Y: -1, Width: 6, Height: 5},
			},
			want: []string{"···│", "···│", "···│", "───┘"},
		},
		{
			name: "overflowing bottom and right retain top and left edges",
			geometry: floatingGeometry{
				Mode:   ui.PresentationFloating,
				Bounds: domain.Rect{X: 2, Y: 2, Width: 5, Height: 4},
			},
			want: []string{"····", "····", "··┌─", "··│·"},
		},
		{
			name: "drawer clips its separator",
			geometry: floatingGeometry{
				Mode:   ui.PresentationDrawer,
				Bounds: domain.Rect{X: -2, Y: 2, Width: 6, Height: 3},
			},
			want: []string{"····", "····", "xy──", "····"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame := renderer.NewFrame(4, 4)
			for y := range frame.Height {
				for x := range frame.Width {
					frame.Set(x, y, renderer.Cell{Rune: '·'})
				}
			}

			require.NotPanics(t, func() {
				drawFloatingBorder(frame, tt.geometry, "xy", renderer.Style{})
			})
			for y, want := range tt.want {
				require.Equal(t, want, rowText(frame.Row(y)), "row %d", y)
			}
		})
	}
}

func TestComposeCapturedFloatingFrameUsesSemanticBorderWithoutTintingPaneCells(t *testing.T) {
	base := renderer.NewFrame(20, 9)
	content := domain.Rect{Y: 1, Width: 20, Height: 7}
	geometry := floatingGeometry{
		Bounds: domain.Rect{X: 3, Y: 1, Width: 8, Height: 5},
		Inner:  domain.Rect{X: 4, Y: 2, Width: 6, Height: 3},
	}
	active := renderer.Style{Foreground: 2, Background: 3}
	muted := renderer.Style{Foreground: 4, Background: 5}
	pane := renderer.NewFrame(6, 3)
	for y := range pane.Height {
		for x := range pane.Width {
			pane.Set(x, y, renderer.Cell{Rune: rune('a' + y*pane.Width + x), Style: renderer.Style{Foreground: x + y*10, Background: x + y*10 + 1}})
		}
	}

	frame, _ := composeCapturedFloatingFrame(floatingComposeInput{
		baseFrame: base,
		floating: capturedFloatingRenderState{
			visible: true, focused: true, pane: capturedPaneRenderState{frame: pane}, geometry: geometry, title: "float", generation: 1,
		},
		content:      content,
		borderActive: active,
		borderMuted:  muted,
		full:         true,
	})
	bounds := geometry.translate(content.X, content.Y)
	require.Equal(t, active, frame.At(bounds.Bounds.X, bounds.Bounds.Y).Style, "focused floating border must use BorderActive")
	require.NotEqual(t, muted, frame.At(bounds.Bounds.X, bounds.Bounds.Y).Style)
	for y := range bounds.Inner.Height {
		for x := range bounds.Inner.Width {
			require.Equal(t, pane.At(x, y), frame.At(bounds.Inner.X+x, bounds.Inner.Y+y), "pane cell (%d,%d) must remain byte-identical", x, y)
		}
	}
}

func TestComposeCapturedFloatingFrameUsesMutedBorderWhenUnfocused(t *testing.T) {
	base := renderer.NewFrame(12, 7)
	content := domain.Rect{Y: 1, Width: 12, Height: 5}
	geometry := floatingGeometry{Bounds: domain.Rect{X: 2, Y: 1, Width: 6, Height: 3}, Inner: domain.Rect{X: 3, Y: 2, Width: 4, Height: 1}}
	active, muted := renderer.Style{Foreground: 2}, renderer.Style{Foreground: 4}

	frame, _ := composeCapturedFloatingFrame(floatingComposeInput{
		baseFrame:    base,
		floating:     capturedFloatingRenderState{visible: true, pane: capturedPaneRenderState{frame: renderer.NewFrame(4, 1)}, geometry: geometry, title: "float", generation: 1},
		content:      content,
		borderActive: active,
		borderMuted:  muted,
		full:         true,
	})
	bounds := geometry.translate(content.X, content.Y)
	require.Equal(t, muted, frame.At(bounds.Bounds.X, bounds.Bounds.Y).Style)
}

func TestComposeCapturedFloatingFrameFocusChangeInvalidatesCache(t *testing.T) {
	content := domain.Rect{Y: 1, Width: 12, Height: 5}
	geometry := floatingGeometry{Bounds: domain.Rect{X: 2, Y: 1, Width: 6, Height: 3}, Inner: domain.Rect{X: 3, Y: 2, Width: 4, Height: 1}}
	frame, damage := composeCapturedFloatingFrame(floatingComposeInput{
		baseFrame: renderer.NewFrame(12, 7),
		floating: capturedFloatingRenderState{
			visible: true, focused: true, pane: capturedPaneRenderState{frame: renderer.NewFrame(4, 1)}, geometry: geometry, generation: 1,
		},
		content: content,
		cache: composeCacheInput{
			valid: true, floatingGeneration: 1, floatingGeometry: geometry.translate(content.X, content.Y),
		},
	})
	require.NotNil(t, frame)
	require.Equal(t, []renderer.Damage{renderer.FullRedraw()}, damage, "a focused border role change must redraw the popup")
}

func TestComposeCapturedFloatingFrameGeometryChangesInvalidateCache(t *testing.T) {
	initial := floatingGeometry{
		Bounds: domain.Rect{X: 4, Y: 2, Width: 8, Height: 5},
		Inner:  domain.Rect{X: 5, Y: 3, Width: 6, Height: 3},
	}
	tests := []struct {
		name string
		next floatingGeometry
	}{
		{
			name: "position change",
			next: floatingGeometry{Bounds: domain.Rect{X: 12, Y: 4, Width: 8, Height: 5}, Inner: domain.Rect{X: 13, Y: 5, Width: 6, Height: 3}},
		},
		{
			name: "bounds change with same inner size",
			next: floatingGeometry{Bounds: domain.Rect{X: 10, Y: 2, Width: 10, Height: 7}, Inner: domain.Rect{X: 12, Y: 4, Width: 6, Height: 3}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			base := renderer.NewFrame(30, 12)
			content := domain.Rect{Y: 1, Width: 30, Height: 10}
			pane := capturedPaneRenderState{frame: renderer.NewFrame(6, 3), titleGeneration: 1}
			initialInput := floatingComposeInput{
				baseFrame: base,
				floating:  capturedFloatingRenderState{visible: true, pane: pane, geometry: initial, generation: 1, titleGeneration: 1},
				content:   content,
				dimmer:    themeui.NewDimmer(themeui.TerminalColors{}),
			}
			_, damage := composeCapturedFloatingFrame(initialInput)
			require.Equal(t, []renderer.Damage{renderer.FullRedraw()}, damage)

			initialInput.floating.geometry = tt.next
			initialInput.cache = composeCacheInput{
				valid:                   true,
				floatingGeneration:      1,
				floatingGeometry:        initial.translate(content.X, content.Y),
				floatingTitleGeneration: 1,
			}
			_, damage = composeCapturedFloatingFrame(initialInput)
			require.Equal(t, []renderer.Damage{renderer.FullRedraw()}, damage)
		})
	}
}

func TestResizeFloatingPaneCommitsSameSizeGeometryWithoutPTYResize(t *testing.T) {
	initial := floatingGeometry{
		Bounds: domain.Rect{X: 1, Y: 1, Width: 8, Height: 5},
		Inner:  domain.Rect{X: 2, Y: 2, Width: 6, Height: 3},
	}
	tests := []struct {
		name string
		next floatingGeometry
	}{
		{
			name: "position change",
			next: floatingGeometry{Bounds: domain.Rect{X: 9, Y: 4, Width: 8, Height: 5}, Inner: domain.Rect{X: 10, Y: 5, Width: 6, Height: 3}},
		},
		{
			name: "bounds change",
			next: floatingGeometry{Bounds: domain.Rect{X: 3, Y: 1, Width: 10, Height: 7}, Inner: domain.Rect{X: 5, Y: 3, Width: 6, Height: 3}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ptyMock, pty := newResizePTY(t, &resizeState{})
				p := newPane("floating", ptyMock, rectSize(initial.Inner))
				p.rect, p.popupGeometry = initial.Inner, initial
				d := newTestDaemon(t, nil, newStubClock(t))

				require.True(t, applyFloatingResizePlanForTest(d, p, tt.next))
				require.Empty(t, pty.sizes(), "same-size geometry must not resize the PTY")
				require.Equal(t, tt.next.Inner, p.rect)
				require.Equal(t, tt.next, p.popupGeometry)
				require.Equal(t, 6, p.screen.Columns())
				require.Equal(t, 3, p.screen.Rows())
			})
		})
	}
}

func TestComposeFloatingFrameRendersPaneOwnedCommandFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		d.shell = "/usr/bin/fish"
		p := newPane("floating", nil, domain.Size{Cols: 6, Rows: 3})
		p.title.displayFallback = floatingCommandFallback("btop --utf", d.shell)
		require.Equal(t, "btop", d.refreshPaneDisplayTitle(nil, p, true))

		base := renderer.NewFrame(40, 12)
		content := domain.Rect{Y: 1, Width: 40, Height: 10}
		cfg := domain.FloatingConfig{Width: 80, Height: 80}
		geometry := calculateContentFloatingGeometry(domain.Size{Cols: content.Width, Rows: content.Height}, cfg)
		captured := capturedPaneRenderState{frame: renderer.NewFrame(geometry.Inner.Width, geometry.Inner.Height), title: "btop", titleGeneration: 1}
		frame, _ := composeCapturedFloatingFrame(floatingComposeInput{
			baseFrame: base,
			floating: capturedFloatingRenderState{
				visible: true, pane: captured, geometry: geometry, title: captured.title, generation: 1, titleGeneration: captured.titleGeneration,
			},
			content: content,
			dimmer:  themeui.NewDimmer(themeui.TerminalColors{}),
		})
		geometry = geometry.translate(content.X, content.Y)
		var gotTitle strings.Builder
		for x := geometry.Bounds.X + 2; x < geometry.Bounds.X+geometry.Bounds.Width-2; x++ {
			gotTitle.WriteRune(frame.At(x, geometry.Bounds.Y).Rune)
		}
		require.Equal(t, "btop", strings.TrimRight(gotTitle.String(), "─"))
	})
}

func TestCaptureAndComposeFloatingFrameSynchronizesWithPTYReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPane("floating", nil, domain.Size{Cols: 80, Rows: 24})
		tb := newTab(nil, domain.Size{Cols: 80, Rows: 24})
		installTestFloating(tb, p, true)
		ac := &attachedClient{}
		ac.initOverlays()
		stopOverlayTimersAtCleanup(t, ac)
		sess := &session{sessionCore: sessionCore{attachments: map[*attachedClient]struct{}{ac: {}}}, tabs: []*tab{tb}}
		base := barState{}
		cfg := domain.FloatingConfig{Width: 100, Height: 100}

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			for range 500 {
				p.mu.Lock()
				p.screen.Write([]byte("\x1b[Hreader"))
				p.mu.Unlock()
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			cache := composeCacheInput{}
			for range 500 {
				ac.sendMu.Lock()
				state, ok := captureRenderState(sess, ac, renderCaptureRequest{bars: base, floatingCfg: cfg})
				ac.sendMu.Unlock()
				require.True(t, ok)
				out := composeFrame(*state, cache)
				cache = out.cache
			}
		}()
		close(start)
		wg.Wait()
	})
}

func TestDrawFloatingBorderOmitsTinyAxes(t *testing.T) {
	frame := renderer.NewFrame(2, 1)
	drawFloatingBorder(frame, floatingGeometry{Mode: ui.PresentationFloating, Bounds: domain.Rect{Width: 2, Height: 1}}, "title", renderer.Style{})
	for _, cell := range frame.Row(0) {
		require.Equal(t, renderer.BlankCell().Rune, cell.Rune)
	}
}

func TestResponsiveFloatingDrawerDrawsOnlyTopSeparator(t *testing.T) {
	frame := renderer.NewFrame(12, 6)
	geometry := floatingGeometry{
		Mode:   ui.PresentationDrawer,
		Bounds: domain.Rect{Y: 2, Width: 12, Height: 4},
		Inner:  domain.Rect{Y: 3, Width: 12, Height: 3},
	}
	drawFloatingBorder(frame, geometry, "float", renderer.Style{})

	require.Equal(t, "──float─────", rowText(frame.Row(2)))
	for y := 3; y < frame.Height; y++ {
		require.Equal(t, "            ", rowText(frame.Row(y)), "drawer must not draw side or bottom borders")
	}
}

func TestResponsiveFloatingPresentationModeInvalidatesCache(t *testing.T) {
	content := domain.Rect{Y: 1, Width: 12, Height: 5}
	bounds := domain.Rect{X: 2, Y: 1, Width: 6, Height: 3}
	inner := domain.Rect{X: 3, Y: 2, Width: 4, Height: 1}
	floating := floatingGeometry{Mode: ui.PresentationDrawer, Bounds: bounds, Inner: inner}
	_, damage := composeCapturedFloatingFrame(floatingComposeInput{
		baseFrame: renderer.NewFrame(12, 7),
		floating: capturedFloatingRenderState{
			visible:    true,
			pane:       capturedPaneRenderState{frame: renderer.NewFrame(4, 1)},
			geometry:   floating,
			generation: 1,
		},
		content: content,
		cache: composeCacheInput{
			valid:              true,
			floatingGeneration: 1,
			floatingGeometry: floatingGeometry{
				Mode:   ui.PresentationFloating,
				Bounds: bounds,
				Inner:  inner,
			}.translate(content.X, content.Y),
		},
	})
	require.Equal(t, []renderer.Damage{renderer.FullRedraw()}, damage)
}

func TestComposeCapturedFloatingFrameCachedAllocationsAreOnlyFrameClone(t *testing.T) {
	base := renderer.NewFrame(80, 24)
	content := domain.Rect{Y: 1, Width: 80, Height: 22}
	geometry := calculateContentFloatingGeometry(domain.Size{Cols: content.Width, Rows: content.Height}, domain.FloatingConfig{Width: 80, Height: 80})
	input := floatingComposeInput{
		baseFrame: base,
		floating: capturedFloatingRenderState{
			visible:  true,
			pane:     capturedPaneRenderState{frame: renderer.NewFrame(62, 18), title: "float", titleGeneration: 1},
			geometry: geometry, title: "float", generation: 1, titleGeneration: 1,
		},
		content: content,
		cache: composeCacheInput{
			valid: true, floatingGeneration: 1, floatingGeometry: geometry.translate(content.X, content.Y), floatingTitleGeneration: 1,
		},
	}

	allocs := testing.AllocsPerRun(100, func() { composeCapturedFloatingFrame(input) })
	// Compare with the actual compact clone rather than assuming the old two
	// dense slices. One additional allocation permits the first style insertion.
	cloneAllocs := testing.AllocsPerRun(100, func() { benchmarkComposeSink.frame = base.Clone() })
	require.LessOrEqual(t, allocs, cloneAllocs+1)
	if copyEnterAllocationBudgetEnabled {
		assertRenderByteBudget(t, func() { benchmarkComposeSink.frame, _ = composeCapturedFloatingFrame(input) }, 40<<10)
	}
}

// TestComposeCapturedFloatingFrameScratchReusesPopupPage pins that a primed
// scratch page removes the per-frame base clone, leaves the base untouched,
// and yields exactly the frame an unscratched composition builds.
func TestComposeCapturedFloatingFrameScratchReusesPopupPage(t *testing.T) {
	base := renderer.NewFrame(80, 24)
	for y := range base.Height {
		for x := range base.Width {
			base.Set(x, y, renderer.Cell{Rune: rune('a' + (x+y)%26), Style: renderer.DefaultStyle()})
		}
	}
	content := domain.Rect{Y: 1, Width: 80, Height: 22}
	geometry := calculateContentFloatingGeometry(domain.Size{Cols: content.Width, Rows: content.Height}, domain.FloatingConfig{Width: 80, Height: 80})
	input := floatingComposeInput{
		baseFrame: base,
		floating: capturedFloatingRenderState{
			visible:         true,
			pane:            capturedPaneRenderState{frame: renderer.NewFrame(62, 18), title: "float", titleGeneration: 1},
			geometry:        geometry,
			title:           "float",
			generation:      1,
			titleGeneration: 1,
		},
		content: content,
		cache: composeCacheInput{
			valid: true, floatingGeneration: 1, floatingGeometry: geometry.translate(content.X, content.Y), floatingTitleGeneration: 1,
		},
	}
	baseBefore := frameRows(base)
	want, wantDamage := composeCapturedFloatingFrame(input)

	var popup renderer.Frame
	input.scratch = &popup
	got, gotDamage := composeCapturedFloatingFrame(input) // sizes the scratch page
	require.Equal(t, frameRows(want), frameRows(got))
	require.Equal(t, wantDamage, gotDamage)
	require.False(t, framesShareStorage(got, base), "popup frame must not alias the base page")
	require.Equal(t, baseBefore, frameRows(base), "base must stay free of popup cells")

	allocs := testing.AllocsPerRun(100, func() { composeCapturedFloatingFrame(input) })
	cloneAllocs := testing.AllocsPerRun(100, func() { benchmarkComposeSink.frame = base.Clone() })
	require.Less(t, allocs, cloneAllocs, "scratch composition must allocate less than a clone")
	if copyEnterAllocationBudgetEnabled {
		assertRenderByteBudget(t, func() { benchmarkComposeSink.frame, _ = composeCapturedFloatingFrame(input) }, 1<<10)
	}
}

var (
	benchmarkComposeSink composedRenderFrame
	benchmarkOutputSink  []byte
)

// benchmarkCapturedRenderState is a stable, post-capture production input: one
// 80x24 pane, both chrome bars, and no pending pane damage. The primed cache
// below makes each benchmark operation exercise the cached compose path.
func benchmarkCapturedRenderState() capturedRenderState {
	pane := renderer.NewFrame(80, 24)
	for y := range pane.Height {
		for x := range pane.Width {
			pane.Set(x, y, renderer.Cell{Rune: rune('a' + (x+y)%26)})
		}
	}
	terminalTheme := themeui.TerminalColors{
		Foreground: renderer.RGB{R: 0xd8, G: 0xdc, B: 0xe8},
		Background: renderer.RGB{R: 0x08, G: 0x09, B: 0x0a},
		Palette: [16]renderer.RGB{
			2:  {R: 0x7d, G: 0xb5, B: 0xb5},
			4:  {R: 0x6c, G: 0x9b, B: 0xd9},
			10: {R: 0x7d, G: 0xb5, B: 0xb5},
			12: {R: 0x6c, G: 0x9b, B: 0xd9},
			14: {R: 0x7d, G: 0xb5, B: 0xb5},
		},
		PaletteKnown: 1<<2 | 1<<4 | 1<<10 | 1<<12 | 1<<14,
		HasFG:        true,
		HasBG:        true,
		Known:        true,
		SchemeKnown:  true,
	}
	placement := layout.Placement{ID: "benchmark-pane", Content: domain.Rect{Width: 80, Height: 24}}
	return capturedRenderState{
		layout: capturedTabLayout{
			area:        domain.Rect{Width: 80, Height: 24},
			focus:       placement.ID,
			placements:  []layout.Placement{placement},
			fingerprint: "benchmark-one-pane",
			valid:       true,
		},
		panes: []capturedPaneRenderState{{id: placement.ID, frame: pane, placement: placement, focused: true}},
		bars: barState{
			status:      statusSnapshot{session: "main", tabs: []statusTab{{name: "main", paneTitle: "shell", active: true}}},
			topRight:    "vev",
			bottomRight: "main",
			mru:         []recentRouteDisplay{{name: "work"}, {name: "logs"}},
		},
		dim: terminalTheme,
	}
}

func benchmarkComposeCacheInput(state capturedRenderState) composeCacheInput {
	priming := state
	priming.reset = true
	priming.panes = append([]capturedPaneRenderState(nil), state.panes...)
	priming.panes[0].damage = []renderer.Damage{renderer.FullRedraw()}
	return composeFrame(priming, composeCacheInput{}).cache
}

func BenchmarkComposeIdleBell(b *testing.B) {
	state := benchmarkCapturedRenderState()
	state.bars.status.tabs[0].attention = true
	cache := composeFrame(state, composeCacheInput{}).cache
	var spare composeCacheInput
	b.ReportAllocs()
	for b.Loop() {
		state.bars.attentionFrame = (state.bars.attentionFrame + 1) % pulseFrameCount
		composed := composeFrame(state, cache, spare)
		spare, cache = cache, composed.cache
	}
}

func BenchmarkComposeCapturedFrame(b *testing.B) {
	state := benchmarkCapturedRenderState()
	cache := benchmarkComposeCacheInput(state)
	scratch := composeCacheInput{}
	draw := renderer.New(renderer.Capabilities{})
	var totalBytes int64

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		composed := composeFrame(state, cache, scratch)
		scratch = composed.cache
		draw.Reset()
		out, err := draw.Draw(composed.frame, composed.damage)
		if err != nil {
			b.Fatal(err)
		}
		totalBytes += int64(len(out))
		benchmarkComposeSink, benchmarkOutputSink = composed, out
	}
	b.ReportMetric(float64(totalBytes)/float64(b.N), "output-bytes/op")
}

func BenchmarkComposeCapturedFloatingFrameCached(b *testing.B) {
	base := renderer.NewFrame(80, 24)
	content := domain.Rect{Y: 1, Width: 80, Height: 22}
	geometry := calculateContentFloatingGeometry(domain.Size{Cols: content.Width, Rows: content.Height}, domain.FloatingConfig{Width: 80, Height: 80})
	input := floatingComposeInput{
		baseFrame: base,
		floating: capturedFloatingRenderState{
			visible:         true,
			pane:            capturedPaneRenderState{frame: renderer.NewFrame(62, 18), title: "float", titleGeneration: 1},
			geometry:        geometry,
			title:           "float",
			generation:      1,
			titleGeneration: 1,
		},
		content: content,
		dimmer:  themeui.NewDimmer(themeui.TerminalColors{}),
		cache: composeCacheInput{
			valid:                   true,
			floatingGeneration:      1,
			floatingGeometry:        geometry.translate(content.X, content.Y),
			floatingTitleGeneration: 1,
		},
	}

	// Production passes the attachment's reusable popup page.
	var popup renderer.Frame
	input.scratch = &popup

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		composeCapturedFloatingFrame(input)
	}
}

func TestToggleFloatingResizesHiddenPaneOnShowAndRetriesFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		d.ApplyConfig(domain.Config{Floating: domain.FloatingConfig{Width: 50, Height: 50}})
		tb := newTab(nil, domain.Size{Cols: 80, Rows: 24})
		sess := &session{tabs: []*tab{tb}}

		initialGeometry := calculateContentFloatingGeometry(domain.Size{Cols: 80, Rows: 24}, d.currentFloatingConfig())
		currentGeometry := calculateContentFloatingGeometry(domain.Size{Cols: 100, Rows: 40}, d.currentFloatingConfig())
		initial := initialGeometry.Inner
		current := currentGeometry.Inner
		ptyMock, pty := newResizePTY(t, &resizeState{errs: []error{errors.New("first show fails"), nil}})
		floating := newPane("floating", ptyMock, rectSize(initial))
		floating.rect = initial
		floating.popupGeometry = initialGeometry

		// Prewarming installs a hidden pane at the initial geometry.
		tb.mu.Lock()
		generation := tb.beginFloatingWarmLocked(false)
		require.True(t, tb.installFloatingLocked(floating, generation))
		require.Equal(t, floatingHidden, tb.floating.state)
		require.False(t, tb.floating.desiredVisible)
		tb.mu.Unlock()
		// A client resize changes tab geometry but must leave the hidden PTY alone.
		d.resize(sess, nil, domain.Size{Cols: 100, Rows: 42})
		require.Empty(t, pty.sizes())

		// Showing attempts the current size before paint. A failed resize retains
		// the complete previously committed render and input geometry.
		require.NoError(t, d.toggleFloating(sess, nil))
		require.Equal(t, []domain.Size{rectSize(current)}, pty.sizes())
		require.Equal(t, initial, floating.rect)
		require.Equal(t, initial.Width, floating.screen.Columns())
		require.Equal(t, initial.Height, floating.screen.Rows())
		require.Equal(t, initialGeometry, floating.popupGeometry)

		require.NoError(t, d.toggleFloating(sess, nil)) // hide
		require.NoError(t, d.toggleFloating(sess, nil)) // retry show
		require.Equal(t, []domain.Size{rectSize(current), rectSize(current)}, pty.sizes())
		require.Equal(t, current, floating.rect)
		require.Equal(t, current.Width, floating.screen.Columns())
		require.Equal(t, current.Height, floating.screen.Rows())
		require.Equal(t, currentGeometry, floating.popupGeometry)
	})
}

func TestFailedFloatingResizeKeepsCommittedRenderAndInputGeometry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := domain.FloatingConfig{Width: 50, Height: 50}
		oldContent := domain.Rect{Width: 80, Height: 24}
		newContent := domain.Rect{Y: 1, Width: 100, Height: 40}
		oldGeometry := calculateContentFloatingGeometry(domain.Size{Cols: oldContent.Width, Rows: oldContent.Height}, cfg)
		newGeometry := calculateContentFloatingGeometry(domain.Size{Cols: newContent.Width, Rows: newContent.Height}, cfg)
		ptyMock, _ := newResizePTY(t, &resizeState{err: errors.New("resize failed")})
		p := newPane("floating", ptyMock, rectSize(oldGeometry.Inner))
		p.rect = oldGeometry.Inner
		p.popupGeometry = oldGeometry
		tb := newTab(nil, domain.Size{Cols: newContent.Width, Rows: newContent.Height})
		installTestFloating(tb, p, true)
		d := newTestDaemon(t, nil, newStubClock(t))
		d.ApplyConfig(domain.Config{Floating: cfg})

		require.False(t, applyFloatingResizePlanForTest(d, p, newGeometry))
		tb.mu.Lock()
		_, inputGeometry, visible := tb.visibleFloatingSnapshotLocked(cfg)
		tb.mu.Unlock()
		require.True(t, visible)
		require.Equal(t, oldGeometry, inputGeometry)

		p.mu.Lock()
		captured := capturePaneRenderStateLockedInto(p, oldGeometry.Inner, capturedPaneRenderState{})
		p.mu.Unlock()
		base := renderer.NewFrame(newContent.Width, newContent.Height+2)
		frame, _ := composeCapturedFloatingFrame(floatingComposeInput{
			baseFrame: base,
			floating: capturedFloatingRenderState{
				visible:         true,
				pane:            captured,
				geometry:        oldGeometry,
				title:           captured.title,
				generation:      1,
				titleGeneration: captured.titleGeneration,
			},
			content: newContent,
			dimmer:  themeui.NewDimmer(themeui.TerminalColors{}),
			full:    true,
		})
		oldFrameGeometry := oldGeometry.translate(newContent.X, newContent.Y)
		newFrameGeometry := newGeometry.translate(newContent.X, newContent.Y)
		require.Equal(t, '┌', frame.At(oldFrameGeometry.Bounds.X, oldFrameGeometry.Bounds.Y).Rune)
		if newFrameGeometry.Bounds.X != oldFrameGeometry.Bounds.X || newFrameGeometry.Bounds.Y != oldFrameGeometry.Bounds.Y {
			require.NotEqual(t, '┌', frame.At(newFrameGeometry.Bounds.X, newFrameGeometry.Bounds.Y).Rune)
		}
	})
}

func TestFloatingLayoutRejectsStaleResizeBeforePublishing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := domain.FloatingConfig{Width: 50, Height: 50}
		oldSize := domain.Size{Cols: 80, Rows: 24}
		newSize := domain.Size{Cols: 100, Rows: 40}
		previousGeometry := calculateContentFloatingGeometry(domain.Size{Cols: 60, Rows: 20}, cfg)
		oldGeometry := calculateContentFloatingGeometry(oldSize, cfg)
		newGeometry := calculateContentFloatingGeometry(newSize, cfg)
		ptyMock, pty := newResizePTY(t, &resizeState{entered: make(chan struct{}), release: make(chan struct{})})
		p := newPane("floating", ptyMock, rectSize(previousGeometry.Inner))
		p.rect = previousGeometry.Inner
		p.popupGeometry = previousGeometry
		tb := newTab(nil, oldSize)
		installTestFloating(tb, p, true)
		d := newTestDaemon(t, nil, newStubClock(t))
		d.ApplyConfig(domain.Config{Floating: cfg})
		sess := &session{tabs: []*tab{tb}}

		done := make(chan bool, 1)
		go func() {
			_, ok := sess.geometry.applyVisibleFloatingLayout(d, sess, tb, nil)
			done <- ok
		}()
		<-pty.entered
		tb.mu.Lock()
		tb.size = newSize
		tb.bumpLayoutGenerationLocked()
		tb.mu.Unlock()
		close(pty.release)
		require.True(t, <-done)

		p.mu.Lock()
		require.Equal(t, previousGeometry.Inner, p.rect, "a stale floating apply must not publish its rectangle")
		require.Equal(t, previousGeometry, p.popupGeometry, "a stale floating apply must not publish its geometry")
		require.Equal(t, previousGeometry.Inner.Width, p.screen.Columns(), "a stale floating apply must not resize the screen")
		require.Equal(t, previousGeometry.Inner.Height, p.screen.Rows(), "a stale floating apply must not resize the screen")
		require.False(t, p.resizeApplying, "a stale floating apply must release its parser gate")
		p.mu.Unlock()

		_, ok := sess.geometry.applyVisibleFloatingLayout(d, sess, tb, nil)
		require.True(t, ok)
		require.Equal(t, []domain.Size{rectSize(oldGeometry.Inner), rectSize(newGeometry.Inner)}, pty.sizes())
		require.Equal(t, newGeometry.Inner, p.rect)
		require.Equal(t, newGeometry, p.popupGeometry)
		require.Equal(t, newGeometry.Inner.Width, p.screen.Columns())
		require.Equal(t, newGeometry.Inner.Height, p.screen.Rows())
	})
}

func TestResizeFloatingPaneFailureAndSerialization(t *testing.T) {
	t.Run("failure preserves state", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ptyMock, _ := newResizePTY(t, &resizeState{err: errors.New("nope")})
			p := newPane("floating", ptyMock, domain.Size{Cols: 5, Rows: 4})
			p.rect = domain.Rect{X: 8, Y: 3, Width: 5, Height: 4}
			d := newTestDaemon(t, nil, newStubClock(t))
			requested := floatingGeometry{Bounds: domain.Rect{X: 1, Y: 1, Width: 11, Height: 9}, Inner: domain.Rect{X: 2, Y: 2, Width: 9, Height: 7}}
			require.False(t, applyFloatingResizePlanForTest(d, p, requested))
			require.Equal(t, domain.Rect{X: 8, Y: 3, Width: 5, Height: 4}, p.rect)
			require.Equal(t, floatingGeometry{}, p.popupGeometry)
			require.Equal(t, 5, p.screen.Columns())
			require.Equal(t, 4, p.screen.Rows())
		})
	})

	t.Run("competing resizes serialize", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ptyMock, pty := newResizePTY(t, &resizeState{entered: make(chan struct{}), release: make(chan struct{})})
			p := newPane("floating", ptyMock, domain.Size{Cols: 2, Rows: 2})
			d := newTestDaemon(t, nil, newStubClock(t))
			first := floatingGeometry{Bounds: domain.Rect{Width: 6, Height: 5}, Inner: domain.Rect{X: 1, Y: 1, Width: 4, Height: 3}}
			second := floatingGeometry{Bounds: domain.Rect{Width: 10, Height: 8}, Inner: domain.Rect{X: 1, Y: 1, Width: 8, Height: 6}}
			done1 := make(chan bool, 1)
			done2 := make(chan bool, 1)
			secondStarted := make(chan struct{})
			go func() { done1 <- applyFloatingResizePlanForTest(d, p, first) }()
			<-pty.entered
			go func() {
				close(secondStarted)
				done2 <- applyFloatingResizePlanForTest(d, p, second)
			}()
			<-secondStarted
			close(pty.release)
			require.True(t, <-done1)
			require.True(t, <-done2)
			// Only the PTY phase is serialized. The helper publishes the rectangle
			// without revalidating, so either call may publish last; see
			// TestFloatingLayoutRejectsStaleResizeBeforePublishing for that part.
			require.Equal(t, 1, pty.maxConcurrentCalls())
			require.Equal(t, []domain.Size{{Cols: 4, Rows: 3}, {Cols: 8, Rows: 6}}, pty.sizes())
			p.mu.Lock()
			applying, pending := p.resizeApplying, append([]byte(nil), p.resizePending...)
			p.mu.Unlock()
			require.False(t, applying, "successful helper apply must release its parser gate")
			require.Empty(t, pending, "successful helper apply must drain pending parser bytes")
		})
	})
}

// resizeState is the observable state behind newResizePTY's mock.
type resizeState struct {
	mu            sync.Mutex
	resizes       []domain.Size
	err           error
	errs          []error
	entered       chan struct{}
	release       chan struct{}
	activeCalls   int
	maxConcurrent int
}

func newResizePTY(t testing.TB, p *resizeState) (*portsmocks.MockPTY, *resizeState) {
	t.Helper()
	m := portsmocks.NewMockPTY(t)
	m.EXPECT().Resize(mock.Anything).RunAndReturn(func(geometry domain.Geometry) error {
		p.mu.Lock()
		p.resizes = append(p.resizes, geometry.Size)
		p.activeCalls++
		p.maxConcurrent = max(p.maxConcurrent, p.activeCalls)
		n := len(p.resizes)
		err := p.err
		if n <= len(p.errs) {
			err = p.errs[n-1]
		}
		p.mu.Unlock()
		if n == 1 && p.entered != nil {
			close(p.entered)
			<-p.release
		}
		p.mu.Lock()
		p.activeCalls--
		p.mu.Unlock()
		return err
	}).Maybe()
	m.EXPECT().Read(mock.Anything).Return(0, io.EOF).Maybe()
	m.EXPECT().Write(mock.Anything).RunAndReturn(func(b []byte) (int, error) { return len(b), nil }).Maybe()
	m.EXPECT().Close().Return(nil).Maybe()
	m.EXPECT().Pid().Return(0).Maybe()
	m.EXPECT().ForegroundPgid().Return(0, nil).Maybe()
	return m, p
}

func (p *resizeState) maxConcurrentCalls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.maxConcurrent
}

func (p *resizeState) sizes() []domain.Size {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]domain.Size(nil), p.resizes...)
}

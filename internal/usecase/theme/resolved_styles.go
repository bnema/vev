package theme

import (
	renderer "bnema.dev/libnefer/vt"
)

const neutralAccentBlend = 0.25

// ResolvedTheme is the immutable, complete chrome style snapshot produced from
// terminal colors and the user's chrome policy.
type ResolvedTheme struct {
	// Chrome holds the colors vev's own UI was built from.
	Chrome TerminalColors
	// Dim holds the colors dimming blends with: the terminal's own whenever it
	// reported its defaults, whatever the policy, so faded content keeps its hue.
	Dim    TerminalColors
	Accent Accent
	Ramp   Ramp
	Styles Styles
}

// Resolve is the single entry point for policy-selected chrome construction.
func Resolve(t TerminalColors, policy ChromePolicy) ResolvedTheme {
	chrome := policy.Colors(t)
	dim := t
	if !usable(dim) && usable(chrome) {
		dim = chrome
		dim.Palette, dim.PaletteKnown = t.Palette, t.PaletteKnown
	}
	accent := ResolveAccent(chrome, policy)
	ramp := BuildRamp(chrome, accent)
	styles := stylesFromRamp(chrome, policy, accent, ramp)
	return ResolvedTheme{Chrome: chrome, Dim: dim, Accent: accent, Ramp: ramp, Styles: styles}
}

func stylesFromRamp(t TerminalColors, policy ChromePolicy, accent Accent, ramp Ramp) Styles {
	if !accent.Known || accent.IndexedOnly || !usable(t) || !ramp.rgb {
		styles := neutralStyles(t, policy, ramp)
		if accent.IndexedOnly {
			styles = indexedStyles(styles, accent.Slot)
		}
		return styles
	}

	inactiveTitle := secondarySurface(ramp.SurfaceInactive)
	activeTitle := secondarySurface(ramp.SurfaceActive)
	overlayDescription := overlaySecondaryText(t)
	styles := Styles{
		SurfaceBar:      ramp.SurfaceBar,
		SurfaceInactive: ramp.SurfaceInactive,
		SurfaceRecent:   ramp.SurfaceRecent,
		SurfaceActive:   ramp.SurfaceActive,
		BorderMuted:     ramp.BorderMuted,
		BorderActive:    ramp.BorderActive,
		BorderWarn:      ramp.BorderWarn,
		NeutralBorder:   structuralBorder(t),

		TabInactive:      ramp.SurfaceInactive,
		TabInactiveTitle: inactiveTitle,
		TabActive:        EmphasisStyle(ramp.SurfaceActive, t),
		TabActiveTitle:   activeTitle,
		MRURecent:        ramp.SurfaceRecent,

		PickerBase:        renderer.DefaultStyle(),
		PickerSelection:   EmphasisStyle(ramp.SurfaceActive, t),
		HintKey:           EmphasisStyle(ramp.SurfaceActive, t),
		PickerDescription: overlayDescription,
		// Separators are secondary text on the terminal background, not
		// non-text borders; they therefore require the normal 4.5:1 contrast.
		PickerSeparator: overlayDescription,
		PromptBase:      renderer.DefaultStyle(),
		CopyStatus:      ramp.SurfaceBar,
		SearchSelection: EmphasisStyle(ramp.SurfaceActive, t),
		AgentDone:       agentDoneStyle(t, policy, ramp.SurfaceBar),
	}
	return withMarkColors(withMRUStyles(withLegacyAliases(styles, t), ramp), t, policy, true)
}

func overlaySecondaryText(t TerminalColors) renderer.Style {
	if !usable(t) {
		return renderer.DefaultStyle()
	}
	foreground, ok := secondaryText(t.Foreground, t.Background)
	if !ok {
		return foregroundStyle(t.Foreground)
	}
	return foregroundStyle(foreground)
}

func secondarySurface(base renderer.Style) renderer.Style {
	if !base.HasForegroundRGB || !base.HasBackgroundRGB {
		return base
	}
	foreground, ok := secondaryText(base.ForegroundRGB, base.BackgroundRGB)
	if !ok {
		return base
	}
	base.ForegroundRGB = foreground
	return base
}

func indexedStyles(styles Styles, slot uint8) Styles {
	styles.BorderMuted = indexedForeground(styles.BorderMuted, slot)
	styles.BorderActive = indexedForeground(styles.BorderActive, slot)
	styles.BorderWarn = indexedForeground(styles.BorderWarn, slot)
	styles.TabInactiveTitle = indexedForeground(styles.TabInactiveTitle, slot)
	// On the full-strength neutral surface an indexed title color cannot be
	// kept readable, so the active title keeps its RGB secondary text.
	if !styles.TabActiveTitle.HasBackgroundRGB {
		styles.TabActiveTitle = indexedForeground(styles.TabActiveTitle, slot)
	}
	styles.PickerDescription = indexedForeground(styles.PickerDescription, slot)
	styles.PickerSeparator = indexedForeground(styles.PickerSeparator, slot)

	// Compatibility aliases historically received the scheme-aware indexed
	// blue fallback too. Keep the strict explicit index on each foreground
	// decoration without changing any neutral surface background.
	styles.Border = styles.BorderMuted
	styles.PaletteDesc = indexedForeground(styles.PaletteDesc, slot)
	styles.TabTitle = styles.TabInactiveTitle
	styles.TabTitleActive = styles.TabActiveTitle
	styles.PickerSelectionMuted = indexedForeground(styles.PickerSelectionMuted, slot)
	return styles
}

func indexedForeground(style renderer.Style, slot uint8) renderer.Style {
	style.HasForegroundRGB = false
	style.Foreground = int(slot)
	style.Inverse = false
	return style
}

// neutralStyles uses full-strength session surfaces and softer overlay selections.
// It is used for palette-off, forced themes, incomplete defaults, and RGB-less
// indexed fallbacks. Surfaces, text, and borders never use a palette slot; only
// the mark flags and the agent Done cell may, as the policy allows. ramp is
// t's neutralRamp.
func neutralStyles(t TerminalColors, policy ChromePolicy, ramp Ramp) Styles {
	status, border := ramp.SurfaceBar, ramp.BorderMuted
	accent := inverseStyle()
	overlayDescription := renderer.DefaultStyle()
	if usable(t) {
		accent = rgbSurface(t.Foreground, Blend(t.Background, t.Foreground, neutralAccentBlend))
		overlayDescription = overlaySecondaryText(t)
	}
	styles := Styles{
		SurfaceBar:      status,
		SurfaceInactive: status,
		SurfaceRecent:   status,
		SurfaceActive:   accent,
		BorderMuted:     border,
		BorderActive:    border,
		BorderWarn:      border,
		NeutralBorder:   structuralBorder(t),

		TabInactive:      EmphasisStyle(status, t),
		TabInactiveTitle: MutedVariantStyle(status, t),
		TabActive:        EmphasisStyle(accent, t),
		TabActiveTitle:   MutedVariantStyle(accent, t),
		MRURecent:        status,

		PickerBase:        renderer.DefaultStyle(),
		PickerSelection:   EmphasisStyle(accent, t),
		HintKey:           EmphasisStyle(accent, t),
		PickerDescription: overlayDescription,
		PickerSeparator:   overlayDescription,
		PromptBase:        renderer.DefaultStyle(),
		CopyStatus:        accent,
		SearchSelection:   accent,
		AgentDone:         agentDoneStyle(t, policy, status),
	}
	styles = withLegacyAliases(styles, t)
	// PaletteDesc is a Phase 3 compatibility alias. It retains its legacy
	// foreground-only bytes; rendered palette descriptions use PickerDescription.
	styles.PaletteDesc = legacyMutedText(t)
	styles = withMRUStyles(styles, Ramp{SurfaceBar: styles.SurfaceBar, SurfaceRecent: styles.SurfaceRecent})
	if usable(t) {
		// Sessions share the full-strength neutral endpoint with active tabs;
		// overlay selections retain their softer neutral surface.
		styles.SurfaceActive = ramp.SurfaceActive
		styles.Accent = styles.SurfaceActive
		styles.TabActive = EmphasisStyle(styles.SurfaceActive, t)
		styles.TabNameActive = styles.TabActive
		styles.TabActiveTitle = MutedVariantStyle(styles.SurfaceActive, t)
		styles.TabTitleActive = styles.TabActiveTitle
		// Without a palette accent the history uses the same mruWeight
		// placement as MRUStyle, between the active tab and the bar.
		for count := 1; count <= len(styles.mruStyles); count++ {
			for index := range count {
				amount := 1 - mruWeight(index, count)
				background := Blend(t.Foreground, status.BackgroundRGB, amount)
				foreground, ok := primaryText(t, background)
				if !ok {
					foreground, _ = primaryText(TerminalColors{Foreground: renderer.RGB{R: 255, G: 255, B: 255}}, background)
				}
				styles.mruStyles[count-1][index] = rgbSurface(foreground, background)
			}
		}
	}
	return withMarkColors(styles, t, policy, false)
}

func withMRUStyles(styles Styles, ramp Ramp) Styles {
	for count := 1; count <= len(styles.mruStyles); count++ {
		for index := 0; index < count; index++ {
			styles.mruStyles[count-1][index] = MRUStyle(ramp, index, count)
		}
	}
	return styles
}

// neutralBorder is the existing non-accent structural border input for pane
// chrome. It intentionally does not consume a resolved accent and is called
// only while resolving an immutable style snapshot.
func neutralBorder(t TerminalColors) renderer.Style {
	if !usable(t) {
		return renderer.DefaultStyle()
	}
	return foregroundStyle(Blend(t.Foreground, t.Background, 0.40))
}

// structuralBorder is neutralBorder faded into the chrome background, for the
// pane dividers and unfocused titles that stay behind the focused pane.
func structuralBorder(t TerminalColors) renderer.Style {
	return NewDimmer(t).Dim(neutralBorder(t))
}

func legacyMutedText(t TerminalColors) renderer.Style {
	if !usable(t) {
		return renderer.DefaultStyle()
	}
	return foregroundStyle(Blend(t.Foreground, t.Background, 0.45))
}

func withLegacyAliases(styles Styles, t TerminalColors) Styles {
	styles.StatusBar = styles.SurfaceBar
	styles.Accent = styles.SurfaceActive
	styles.Border = styles.BorderMuted
	styles.Selection = styles.SurfaceActive
	styles.PaletteDesc = styles.PickerDescription
	styles.TabName = styles.TabInactive
	styles.TabNameActive = styles.TabActive
	styles.TabTitle = styles.TabInactiveTitle
	styles.TabTitleActive = styles.TabActiveTitle
	// These aliases retain their pre-semantic-role contracts for render paths
	// that have not migrated yet.
	styles.PickerName = EmphasisStyle(renderer.DefaultStyle(), t)
	styles.PickerSelectionName = EmphasisStyle(styles.Selection, t)
	styles.PickerSelectionMuted = MutedVariantStyle(styles.Selection, t)
	return styles
}

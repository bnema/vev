package theme

import (
	"testing"

	renderer "bnema.dev/libnefer/vt"
	"github.com/stretchr/testify/require"
)

func TestNeutralHistoryGradient(t *testing.T) {
	theme := TerminalColors{Foreground: renderer.RGB{R: 216, G: 216, B: 216}, Background: renderer.RGB{R: 16, G: 16, B: 16}, HasFG: true, HasBG: true, Known: true}
	styles := NewStyles(theme)
	require.Equal(t, theme.Foreground, styles.TabActive.BackgroundRGB)
	for count := 1; count <= 9; count++ {
		previous := styles.TabActive.BackgroundRGB.R
		for index := 0; index < count; index++ {
			style := styles.MRUStyle(index, count)
			require.Less(t, style.BackgroundRGB.R, previous)
			previous = style.BackgroundRGB.R
		}
		require.Greater(t, styles.MRUStyle(count-1, count).BackgroundRGB.R, styles.SurfaceBar.BackgroundRGB.R, "oldest stays one step above the bar")
	}
}

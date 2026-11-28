package domain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMarkColor(t *testing.T) {
	tests := []struct {
		color MarkColor
		valid bool
		slot  int
		name  string
	}{
		{MarkColorNone, true, -1, ""},
		{MarkColorRed, true, 1, "red"},
		{MarkColorGreen, true, 2, "green"},
		{MarkColorYellow, true, 3, "yellow"},
		{MarkColorBlue, true, 4, "blue"},
		{MarkColorMagenta, true, 5, "magenta"},
		{MarkColorCyan, true, 6, "cyan"},
		{MarkColor(7), false, -1, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.valid, tt.color.Valid())
			require.Equal(t, tt.slot, tt.color.Slot())
			require.Equal(t, tt.name, tt.color.String())
		})
	}
}

func TestMarkColorCycle(t *testing.T) {
	tests := []struct {
		from  MarkColor
		delta int
		want  MarkColor
	}{
		{MarkColorNone, 1, MarkColorRed},
		{MarkColorCyan, 1, MarkColorNone},
		{MarkColorNone, -1, MarkColorCyan},
		{MarkColorRed, -1, MarkColorNone},
		{MarkColorBlue, 7, MarkColorBlue},
		{MarkColorBlue, -9, MarkColorGreen},
		{MarkColorGreen, 0, MarkColorGreen},
	}
	for _, tt := range tests {
		require.Equal(t, tt.want, tt.from.Cycle(tt.delta), "%v %d", tt.from, tt.delta)
	}
}

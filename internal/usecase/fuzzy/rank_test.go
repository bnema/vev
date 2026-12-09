package fuzzy

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRank(t *testing.T) {
	tests := []struct {
		name      string
		text      string
		needle    string
		ok        bool
		positions []int
	}{
		{name: "empty needle", text: "work", needle: "", ok: true},
		{name: "no match", text: "work", needle: "z"},
		{name: "out of order", text: "ab", needle: "ba"},
		{name: "longer than text", text: "a", needle: "ab"},
		{name: "prefix", text: "workspace", needle: "wor", ok: true, positions: []int{0, 1, 2}},
		{name: "prefers the word start", text: "my-api api", needle: "api", ok: true, positions: []int{3, 4, 5}},
		{name: "prefers the tight window", text: "a-x-p-i api", needle: "api", ok: true, positions: []int{8, 9, 10}},
		{name: "initials", text: "dev server", needle: "ds", ok: true, positions: []int{0, 4}},
		{name: "runes not bytes", text: "été-x", needle: "x", ok: true, positions: []int{4}},
		{name: "repetitive text keeps the tight window", text: "aaaab", needle: "aab", ok: true, positions: []int{2, 3, 4}},
		{name: "later window after a skip", text: "aab-x-aab", needle: "ab", ok: true, positions: []int{1, 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, positions, ok := Rank([]rune(tt.text), []rune(tt.needle), nil)
			require.Equal(t, tt.ok, ok)
			if tt.ok && tt.needle != "" {
				require.Equal(t, tt.positions, positions)
			}
		})
	}
}

func TestRankOrdersBetterMatchesFirst(t *testing.T) {
	tests := []struct {
		name          string
		needle        string
		better, worse string
	}{
		{name: "word over spread initials", needle: "log", better: "logs", worse: "l-o-g"},
		{name: "word start over initials", needle: "api", better: "x api", worse: "a-x-p-i"},
		{name: "word start over middle", needle: "db", better: "api db", worse: "fdb"},
		{name: "consecutive over scattered", needle: "srv", better: "srv-1", worse: "s-r-v"},
		{name: "boundary after separator", needle: "mig", better: "apply-migrations", worse: "pmigr"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			better, _, ok := Rank([]rune(tt.better), []rune(tt.needle), nil)
			require.True(t, ok)
			worse, _, ok := Rank([]rune(tt.worse), []rune(tt.needle), nil)
			require.True(t, ok)
			require.Greater(t, better, worse)
		})
	}
}

func TestRankDoesNotAllocateWithABuffer(t *testing.T) {
	text := []rune("work › apply-migrations (nvim ~/dev/projects/vev)")
	needle := []rune("vev")
	buf := make([]int, RankBufferLen(len(needle)))
	allocs := testing.AllocsPerRun(100, func() {
		_, _, _ = Rank(text, needle, buf)
	})
	require.Zero(t, allocs)
}

func BenchmarkRank(b *testing.B) {
	text := []rune("work › apply-migrations (nvim ~/dev/projects/vev/internal/usecase/picker)")
	needle := []rune("picker")
	buf := make([]int, RankBufferLen(len(needle)))
	b.ReportAllocs()
	for b.Loop() {
		_, _, _ = Rank(text, needle, buf)
	}
}

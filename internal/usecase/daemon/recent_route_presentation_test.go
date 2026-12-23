package daemon

import (
	"testing"

	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/command"
	"bnema.dev/vev/internal/usecase/palette"
	"github.com/stretchr/testify/require"
)

func TestFormatRecentRoutePresentations(t *testing.T) {
	tests := []struct {
		name  string
		input []recentRoutePresentation
		want  []recentRouteDisplay
	}{
		{
			name: "unique local name stays compact",
			input: []recentRoutePresentation{{
				name: "editor", kind: recentRouteLocal,
			}},
			want: []recentRouteDisplay{{
				name: "editor", kind: recentRouteLocal,
			}},
		},
		{
			name: "remote name is host qualified",
			input: []recentRoutePresentation{{
				name: "logs", hostLabel: "edge", kind: recentRouteRemote,
			}},
			want: []recentRouteDisplay{{
				name: "logs@edge", kind: recentRouteRemote,
			}},
		},
		{
			name: "duplicate local and remote names keep local compact",
			input: []recentRoutePresentation{
				{name: "logs", kind: recentRouteLocal},
				{name: "logs", hostLabel: "edge", kind: recentRouteRemote},
			},
			want: []recentRouteDisplay{
				{name: "logs", kind: recentRouteLocal},
				{name: "logs@edge", kind: recentRouteRemote},
			},
		},
		{
			name: "duplicate local generations stay compact",
			input: []recentRoutePresentation{
				{name: "logs", kind: recentRouteLocal},
				{name: "logs", kind: recentRouteLocal},
			},
			want: []recentRouteDisplay{
				{name: "logs", kind: recentRouteLocal},
				{name: "logs", kind: recentRouteLocal},
			},
		},
		{
			name: "missing host uses kind fallback",
			input: []recentRoutePresentation{{
				name: "logs", kind: recentRouteRemote,
			}},
			want: []recentRouteDisplay{{
				name: "logs@remote", kind: recentRouteRemote,
			}},
		},
		{
			name: "authoritative markers survive formatting",
			input: []recentRoutePresentation{{
				name: "scratch", kind: recentRouteLocal, ephemeral: true, attention: true,
			}},
			want: []recentRouteDisplay{{
				name: "scratch*", kind: recentRouteLocal, ephemeral: true, attention: true,
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := append([]recentRoutePresentation(nil), tt.input...)
			got := formatRecentRoutePresentations(input)

			require.Equal(t, tt.want, got)
			require.Equal(t, input, tt.input, "formatting must not mutate the source snapshot")
		})
	}
}

func TestRecentSessionHintsAndRankedRenderingShareCanonicalLabels(t *testing.T) {
	snapshot := protocol.RecentRouteSnapshot{
		Generation: 1,
		Entries: []protocol.RecentRouteEntry{
			{Key: 1, Generation: 1, Target: testRouteTarget("logs", 1), Name: "logs", Kind: protocol.RouteKindLocal, Attention: true, Visited: true},
			testRouteEntry(2, 1, "logs", 2, protocol.RouteKindLocal),
		},
	}

	hints := recentRouteHints(historyRouteSnapshot(snapshot, true), nil)
	require.Equal(t, []palette.RecentSessionHint{
		{Rank: 1, Name: "logs", SnapshotGeneration: 1, Key: 1, Generation: 1},
		{Rank: 2, Name: "logs", SnapshotGeneration: 1, Key: 2, Generation: 1},
	}, hints.Recent)

	hints = palette.ContextualHints{
		Kind:         command.ContextHintRecentSessions,
		SelectedRank: 9,
		Recent: []palette.RecentSessionHint{
			{Rank: 4, Name: "stale-label"},
			{Rank: 9, Name: "stale-label"},
		},
	}
	ranked := rankedRecentForHints(&hints, formatHistory(historyRouteSnapshot(snapshot, true)))

	require.Equal(t, []rankedRecent{
		{rank: 4, name: "logs", kind: recentRouteLocal, attention: true},
		{rank: 9, name: "logs", kind: recentRouteLocal, selected: true},
	}, ranked)
}

func TestFitRecentRouteEntriesKeepsWholeWideAndAttentionEntries(t *testing.T) {
	tests := []struct {
		name    string
		entries []recentRouteDisplay
		width   int
		want    []string
	}{
		{
			name: "wide rune consumes its full cell width",
			entries: []recentRouteDisplay{
				{name: "界"},
				{name: "b"},
			},
			width: 12,
			want:  []string{"界"},
		},
		{
			name: "attention bell is part of the entry width",
			entries: []recentRouteDisplay{
				{name: "a", attention: true},
				{name: "b"},
			},
			width: 12,
			want:  []string{"a"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := fitMRU(tt.entries, tt.width, 0, "copy", false)
			names := make([]string, len(got))
			for i, entry := range got {
				names[i] = entry.name
			}
			require.Equal(t, tt.want, names)
		})
	}
}

func TestRankedRecentKeepsCapturedRanksWhenFitting(t *testing.T) {
	entries := []rankedRecent{
		{rank: 3, name: "wide界"},
		{rank: 7, name: "next"},
	}

	got := fitRankedRecent(entries, 17, 0, "")

	require.Equal(t, []rankedRecent{{rank: 3, name: "wide界"}}, got)
}

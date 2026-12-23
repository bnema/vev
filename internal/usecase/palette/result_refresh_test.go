package palette

import (
	"testing"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/command"
)

// TestReplaceResultsMatchesRoutesAcrossSnapshots pins that a selected route
// row is identified by its route reference, not by the snapshot that listed it.
func TestReplaceResultsMatchesRoutesAcrossSnapshots(t *testing.T) {
	recent := func(snapshot, key, generation uint64, name string) Result {
		return NewRecentRouteResult(name, name, protocol.RouteNavigationAction{SnapshotGeneration: snapshot, Key: key, Generation: generation})
	}
	destination := func(snapshot, key uint64, origin string) Result {
		return NewCreateSessionDestination(CreateSessionOnRemoteHost, origin, "", protocol.RouteRef{Key: key, Generation: 1}, snapshot)
	}
	newSession := NewCommandResult(command.Command{Code: "CNS", Slug: "new-session", Arguments: command.ArgumentsOptional})
	tests := []struct {
		name          string
		query         string
		downs         int
		before, after []Result
		want          string
		wantSelection bool
	}{
		{
			name:   "recent route keeps the selection",
			downs:  1,
			before: []Result{recent(1, 1, 1, "a"), recent(1, 2, 1, "b")},
			after:  []Result{recent(2, 3, 1, "new"), recent(2, 1, 1, "a"), recent(2, 2, 1, "b")},
			want:   "Switch to session b", wantSelection: true,
		},
		{
			name:   "another route generation is another target",
			before: []Result{recent(1, 1, 1, "a")},
			after:  []Result{recent(2, 3, 1, "new"), recent(2, 1, 2, "a")},
			want:   "Switch to session new", wantSelection: true,
		},
		{
			name:   "create destination keeps the selection",
			query:  "CNS",
			downs:  2,
			before: []Result{newSession, destination(1, 1, "a"), destination(1, 2, "b")},
			after:  []Result{newSession, destination(2, 3, "new"), destination(2, 1, "a"), destination(2, 2, "b")},
			want:   "Create session on b…", wantSelection: true,
		},
		{
			name:   "removed create destination clears the selection",
			query:  "CNS",
			downs:  2,
			before: []Result{newSession, destination(1, 1, "a"), destination(1, 2, "b")},
			after:  []Result{newSession, destination(2, 1, "a"), destination(2, 3, "c")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			model := New(tt.before)
			for _, r := range tt.query {
				model.Insert(r)
			}
			for range tt.downs {
				model.Down()
			}

			model.ReplaceResults(tt.after)

			selected, ok := model.Selected()
			require.Equal(t, tt.wantSelection, ok)
			if ok {
				require.Equal(t, tt.want, selected.DisplayText())
			}
			require.Equal(t, tt.query, model.Query())
		})
	}
}

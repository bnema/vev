package palette

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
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
		again         []Result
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
		},
		{
			name:   "a removed session with no other row stays unselected when rows return",
			before: []Result{recent(1, 1, 1, "a")},
			after:  nil,
			again:  []Result{recent(3, 2, 1, "b")},
		},
		{
			name:   "a command replaced by the first matching session leaves nothing selected",
			query:  "s logs",
			before: []Result{newSession},
			after:  []Result{newSession, recent(2, 1, 1, "logs-a")},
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
			if tt.again != nil {
				model.ReplaceResults(tt.again)
			}

			selected, ok := model.Selected()
			require.Equal(t, tt.wantSelection, ok)
			if ok {
				require.Equal(t, tt.want, selected.DisplayText())
			}
			require.Equal(t, tt.query, model.Query())
		})
	}
}

// TestRenderShowsFeedbackOnAnUnselectedFirstCommand pins that a refused Enter
// stays visible when the cleared list starts with a command.
func TestRenderShowsFeedbackOnAnUnselectedFirstCommand(t *testing.T) {
	gone := NewRecentRouteResult("a", "a", protocol.RouteNavigationAction{SnapshotGeneration: 1, Key: 1, Generation: 1})
	first := NewCommandResult(command.Command{Code: "CNS", Slug: "new-session"})
	model := New([]Result{first, gone})
	model.Down()
	model.ReplaceResults([]Result{first})

	frame := model.Render(domain.Size{Cols: 40, Rows: 3}, RenderOptions{Feedback: "Choose a session"})

	var row strings.Builder
	for x := range frame.Width {
		row.WriteRune(frame.At(x, 1).Rune)
	}
	require.Contains(t, row.String(), "Choose a session")
}

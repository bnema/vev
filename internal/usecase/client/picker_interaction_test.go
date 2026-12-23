package client

import (
	"fmt"
	"strings"
	"testing"
	"testing/synctest"

	renderer "bnema.dev/libnefer/vt"
	ansirenderer "bnema.dev/libnefer/vt/ansi"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/picker"
	"bnema.dev/vev/internal/usecase/ui"
	"github.com/stretchr/testify/require"
)

func TestPickerRendererClearsPreviousBoundsAcrossResizes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loop := pickerLoopFixture(t)
		r := newPickerRenderer(ansirenderer.ColorProfileTrueColor)
		screen := renderer.NewScreen(100, 30)
		paintScreen(screen, domain.Size{Cols: 100, Rows: 30}, 'S')

		screen.Write(r.render(loop, domain.Size{Cols: 100, Rows: 30}, emptyPickerPreview()))
		require.NotNil(t, r.prevBounds)
		oldBounds := *r.prevBounds

		screen.Resize(80, 30)
		screen.Write(r.render(loop, domain.Size{Cols: 80, Rows: 30}, emptyPickerPreview()))
		require.NotNil(t, r.prevBounds)
		newBounds := *r.prevBounds

		require.Greater(t, oldBounds.X+oldBounds.Width, newBounds.X+newBounds.Width)
		snapshot := screen.Snapshot()
		for y := oldBounds.Y; y < min(oldBounds.Y+oldBounds.Height, snapshot.Rows()); y++ {
			for x := newBounds.X + newBounds.Width; x < min(oldBounds.X+oldBounds.Width, snapshot.Columns()); x++ {
				require.Equal(t, ' ', snapshot.Row(y)[x].Rune, "stale modal cell at (%d,%d)", x, y)
			}
		}
		require.Equal(t, 'S', snapshot.Row(0)[0].Rune, "render must preserve session content outside picker damage")
		require.Equal(t, '┌', snapshot.Row(newBounds.Y)[newBounds.X].Rune, "new picker border must be rendered")
	})
}

func TestPickerRendererPreservesANSI256ProfileAcrossResize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loop := pickerLoopFixture(t)
		styles := picker.RenderStyles{
			Selection: rgbPickerStyle(), SelectionName: rgbPickerStyle(), SelectionMuted: rgbPickerStyle(),
			Name: rgbPickerStyle(), Detail: rgbPickerStyle(), Background: rgbPickerStyle(), Base: rgbPickerStyle(),
			Stopped: rgbPickerStyle(), Separator: rgbPickerStyle(), Tree: rgbPickerStyle(), Status: rgbPickerStyle(),
			SearchMatch: rgbPickerStyle(), SelectionMatch: rgbPickerStyle(),
		}

		indexed := newPickerRenderer(ansirenderer.ColorProfileANSI256)
		indexed.renderStyles = []picker.RenderStyles{styles}
		for _, size := range []domain.Size{{Cols: 100, Rows: 30}, {Cols: 80, Rows: 24}} {
			output := string(indexed.render(loop, size, emptyPickerPreview()))
			require.Regexp(t, `(?:38|48);5;`, output, "picker did not emit indexed color at %v", size)
			require.NotRegexp(t, `(?:38|48|58);2;`, output, "picker emitted truecolor at %v", size)
		}

		truecolor := newPickerRenderer(ansirenderer.ColorProfileTrueColor)
		truecolor.renderStyles = []picker.RenderStyles{styles}
		require.Regexp(t, `(?:38|48);2;`, string(truecolor.render(loop, domain.Size{Cols: 100, Rows: 30}, emptyPickerPreview())))
	})
}

// TestPickerRenderersFollowTerminalColorProfile guards #280 on the broker
// client: both the session picker and the move picker render with the
// terminal's detected color profile, so an ANSI-256 terminal never receives
// RGB SGR sequences from a picker box.
func TestPickerRenderersFollowTerminalColorProfile(t *testing.T) {
	loop := pickerLoopFixture(t)
	styles := picker.RenderStyles{
		Selection: rgbPickerStyle(), SelectionName: rgbPickerStyle(), SelectionMuted: rgbPickerStyle(),
		Name: rgbPickerStyle(), Detail: rgbPickerStyle(), Background: rgbPickerStyle(), Base: rgbPickerStyle(),
		Stopped: rgbPickerStyle(), Separator: rgbPickerStyle(), Tree: rgbPickerStyle(), Status: rgbPickerStyle(),
		SearchMatch: rgbPickerStyle(), SelectionMatch: rgbPickerStyle(),
	}
	renderers := map[string]func(color terminalcap.ColorCapabilities) *pickerRenderer{
		"session picker": func(color terminalcap.ColorCapabilities) *pickerRenderer {
			return NewPicker(nil, 0, color).controller.renderer
		},
		"move picker": func(color terminalcap.ColorCapabilities) *pickerRenderer {
			return newMovePickerOverlay(color, ui.GlyphSet{}).renderer
		},
	}
	for name, build := range renderers {
		for _, tc := range []struct {
			color     terminalcap.ColorCapabilities
			profile   ansirenderer.ColorProfile
			want      string
			forbidden string
		}{
			{color: terminalcap.ColorCapabilities{Mode: terminalcap.ANSI256}, profile: ansirenderer.ColorProfileANSI256, want: `(?:38|48);5;`, forbidden: `(?:38|48|58);2;`},
			{color: terminalcap.ColorCapabilities{Mode: terminalcap.TrueColor}, profile: ansirenderer.ColorProfileTrueColor, want: `(?:38|48);2;`, forbidden: `(?:38|48);5;`},
		} {
			t.Run(fmt.Sprintf("%s/truecolor=%v", name, tc.color.RGB()), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					r := build(tc.color)
					require.Equal(t, tc.profile, r.profile)
					r.renderStyles = []picker.RenderStyles{styles}
					output := string(r.render(loop, domain.Size{Cols: 100, Rows: 30}, emptyPickerPreview()))
					require.Regexp(t, tc.want, output)
					require.NotRegexp(t, tc.forbidden, output)
				})
			})
		}
	}
}

func rgbPickerStyle() renderer.Style {
	style := renderer.DefaultStyle()
	style.HasForegroundRGB = true
	style.ForegroundRGB = renderer.RGB{R: 12, G: 120, B: 231}
	style.HasBackgroundRGB = true
	style.BackgroundRGB = renderer.RGB{R: 23, G: 45, B: 67}
	return style
}

func paintScreen(screen *renderer.Screen, size domain.Size, fill rune) {
	for y := 0; y < size.Rows; y++ {
		screen.Write([]byte(fmt.Sprintf("\x1b[%d;1H%s", y+1, strings.Repeat(string(fill), size.Cols))))
	}
}

func pickerSnapshotFixture() protocol.PickerSnapshot {
	return protocol.PickerSnapshot{
		InteractionID: 11, SourceID: "serving", SourceRevision: 3, Status: protocol.PickerSourceOK,
		Lines: []protocol.PickerLine{
			{Key: "aa/work", Kind: protocol.PickerLineSession, Label: "work", Detail: "2 tabs", Focusable: true, Actions: protocol.PickerCanNavigate | protocol.PickerCanKill},
			{Key: "bb/perso", Kind: protocol.PickerLineSession, Label: "perso", Detail: "stopped", Stopped: true, Focusable: true, Actions: protocol.PickerCanNavigate},
			{Key: "cc/remote", Kind: protocol.PickerLineSession, Label: "remote@host", Focusable: true, Actions: protocol.PickerCanNavigate},
		},
		Cursor: protocol.PickerCursor{Key: "aa/work", Index: 0},
	}
}

func pickerLoopFixture(t *testing.T) *pickerLoop {
	t.Helper()
	return pickerLoopFromSnapshot(pickerSnapshotFixture(), protocol.PickerIntentNavigation, picker.SortRecent)
}

// pickerKeys is the production automation batch for keys.
func pickerKeys(keys ...string) []pickerEvent { return automationEvents(keys, "") }

// pickerPaste is the event one bracketed paste decodes to.
func pickerPaste(text string) pickerEvent { return pickerEvent{kind: pickerEventPaste, text: text} }

func pickedKey(t *testing.T, loop *pickerLoop) string {
	t.Helper()
	selection, ok := loop.selection(protocol.PickerActionNavigate, 0)
	require.True(t, ok)
	return selection.Key
}

func TestPickerInteractionAdmitsLatestSourceRevision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rel *pickerInteraction
		require.False(t, rel.admitSnapshot(pickerSnapshotFixture(), false))

		rel = &pickerInteraction{}
		snapshot := pickerSnapshotFixture()
		require.False(t, rel.admitSnapshot(snapshot, false), "closed interaction must not admit")

		rel.setOpen(true, snapshot.InteractionID)
		require.True(t, rel.admitSnapshot(snapshot, false))
		require.Equal(t, snapshot.SourceRevision, rel.sourceRevisions[snapshot.SourceID])

		older := snapshot
		older.SourceRevision = snapshot.SourceRevision - 1
		require.False(t, rel.admitSnapshot(older, false), "stale source revision must not step backward")

		foreign := snapshot
		foreign.InteractionID = snapshot.InteractionID + 1
		require.False(t, rel.admitSnapshot(foreign, false), "foreign interaction must drop")

		rel.setOpen(false, snapshot.InteractionID)
		require.False(t, rel.admitSnapshot(snapshot, false), "closed interaction drops late snapshots")
	})
}

func TestPickerInteractionKeepsPerSourceRevisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rel := &pickerInteraction{}
		snapshot := pickerSnapshotFixture()
		rel.setOpen(true, snapshot.InteractionID)
		require.True(t, rel.admitSnapshot(snapshot, false))

		// Another source publishes its own first revision: it must be admitted
		// even though the serving source is far ahead.
		other := snapshot
		other.SourceID = "host-2"
		other.SourceRevision = 1
		require.True(t, rel.admitSnapshot(other, false))
		require.Equal(t, uint64(3), rel.sourceRevisions["serving"])
		require.Equal(t, uint64(1), rel.sourceRevisions["host-2"])
	})
}

func TestPickerLoopMergesSourcesAndCommitsOwningIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local := pickerSnapshotFixture()
		local.SourceID = "authority/local"
		local.Lines = local.Lines[:1]
		local.Cursor = protocol.PickerCursor{Key: "aa/work", Index: 0}
		loop := pickerLoopFromSnapshot(local, protocol.PickerIntentNavigation, picker.SortRecent)

		remote := local
		remote.SourceID = "authority/remote-a"
		remote.SourceRevision = 1
		remote.Lines = []protocol.PickerLine{{Key: "aa/work", Kind: protocol.PickerLineSession, Label: "work@remote-a", Focusable: true, Actions: protocol.PickerCanNavigate}}
		remote.Cursor = protocol.PickerCursor{Key: "aa/work", Index: 0}
		loop.replaceLines(remote)

		loop.model.Down()
		selection, ok := loop.selection(protocol.PickerActionNavigate, 9)
		require.True(t, ok)
		require.Equal(t, "authority/remote-a", selection.SourceID)
		require.Equal(t, uint64(1), selection.SourceRevision)
		require.Equal(t, "aa/work", selection.Key)
	})
}

func TestPickerLoopRefreshesOneSourceWithoutInvalidatingAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local := pickerSnapshotFixture()
		local.SourceID = "authority/local"
		local.Lines = local.Lines[:1]
		local.Cursor = protocol.PickerCursor{Key: "aa/work", Index: 0}
		loop := pickerLoopFromSnapshot(local, protocol.PickerIntentNavigation, picker.SortRecent)

		remote := local
		remote.SourceID = "authority/remote-a"
		remote.SourceRevision = 1
		remote.Lines = []protocol.PickerLine{{Key: "remote/session", Kind: protocol.PickerLineSession, Label: "remote", Focusable: true, Actions: protocol.PickerCanNavigate}}
		remote.Cursor = protocol.PickerCursor{Key: "remote/session", Index: 0}
		loop.replaceLines(remote)
		loop.model.Down()

		local.SourceRevision++
		local.Lines[0].Detail = "refreshed"
		loop.replaceLines(local)
		selection, ok := loop.selection(protocol.PickerActionNavigate, 0)
		require.True(t, ok)
		require.Equal(t, "authority/remote-a", selection.SourceID)
		require.Equal(t, uint64(1), selection.SourceRevision)
	})
}

func TestPickerInteractionRetirementIsPermanent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		snapshot := pickerSnapshotFixture()
		var rel pickerInteraction
		rel.setOpen(true, snapshot.InteractionID)
		require.True(t, rel.admitSnapshot(snapshot, false))

		// Closing retires the namespace: an in-flight snapshot for the same
		// interaction can never reopen it.
		rel.setOpen(false, snapshot.InteractionID)
		require.Equal(t, snapshot.InteractionID, rel.retired)
		require.False(t, rel.admitSnapshot(snapshot, false))
		rel.setOpen(true, snapshot.InteractionID)
		require.False(t, rel.admitSnapshot(snapshot, false), "a retired interaction is never reopened")

		// A newer interaction is a new namespace and admits normally.
		next := snapshot
		next.InteractionID = snapshot.InteractionID + 1
		next.SourceRevision = 1
		rel.setOpen(true, next.InteractionID)
		require.True(t, rel.admitSnapshot(next, false))
		require.False(t, rel.admitSnapshot(snapshot, false), "the retired namespace stays closed")
	})
}

func TestPickerLoopCursorSearchCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loop := pickerLoopFixture(t)
		require.NotNil(t, loop.model)

		// Cursor starts at the published cursor key (first row).
		require.Equal(t, "aa/work", pickedKey(t, loop))

		// Cursor movement selects the non-initial row: the committed key follows
		// the client cursor, never the daemon cursor.
		loop.model.Down()
		require.Equal(t, "bb/perso", pickedKey(t, loop))
		loop.model.Down()
		require.Equal(t, "cc/remote", pickedKey(t, loop))
		loop.model.Up()
		require.Equal(t, "bb/perso", pickedKey(t, loop))
	})
}

// TestPickerLoopEscapeLadder pins the Escape order: leave the query line and
// keep the filter, then clear the filter, then close.
func TestPickerLoopEscapeLadder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loop := pickerLoopFixture(t)

		op, _ := loop.apply(pickerKeys("/", "w", "o"))
		require.False(t, op.close)
		require.True(t, loop.model.SearchActive())
		require.Equal(t, "wo", loop.model.Query())

		op, _ = loop.apply(pickerKeys("Escape"))
		require.False(t, op.close, "the first Escape leaves the query line")
		require.False(t, loop.model.SearchActive())
		require.Equal(t, "wo", loop.model.Query(), "the filter stays")
		require.True(t, loop.model.Filtered())

		op, _ = loop.apply(pickerKeys("Escape"))
		require.False(t, op.close, "the second Escape clears the filter")
		require.Empty(t, loop.model.Query())

		op, _ = loop.apply(pickerKeys("Escape"))
		require.True(t, op.close, "an idle Escape closes")
	})
}

// TestPickerLoopSearchKeysAreText pins that command letters type while the
// query line has focus, and that the editing keys edit at the caret. Each
// case ends by typing "|", so the query shows where the caret was.
func TestPickerLoopSearchKeysAreText(t *testing.T) {
	tests := []struct {
		name      string
		keys      []string
		paste     string
		wantQuery string
	}{
		{name: "command letters type", keys: []string{"/", "s", "x", "q", "j", "k", "r"}, wantQuery: "sxqjkr|"},
		{name: "backspace deletes before the caret", keys: []string{"/", "a", "b", "Backspace"}, wantQuery: "a|"},
		{name: "left then insert", keys: []string{"/", "a", "c", "Left", "b"}, wantQuery: "ab|c"},
		{name: "home and delete", keys: []string{"/", "x", "a", "Home", "Delete"}, wantQuery: "|a"},
		{name: "ctrl+w deletes a word", keys: []string{"/", "a", " ", "b", "c", "Ctrl+W"}, wantQuery: "a |"},
		{name: "ctrl+u deletes to start", keys: []string{"/", "a", "b", "Left", "Ctrl+U"}, wantQuery: "|b"},
		{name: "paste inserts one line", keys: []string{"/"}, paste: "a\nb", wantQuery: "a b|"},
		{name: "paste in the list starts a search", paste: "wo", wantQuery: "wo|"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				loop := pickerLoopFixture(t)
				events := pickerKeys(tt.keys...)
				if tt.paste != "" {
					events = append(events, pickerPaste(tt.paste))
				}
				events = append(events, automationEvents(nil, "|")...)
				op, _ := loop.apply(events)
				require.Equal(t, pickerOp{}, op)
				require.True(t, loop.model.SearchActive())
				require.Equal(t, tt.wantQuery, loop.model.Query())
			})
		})
	}
}

func TestPickerLoopKillRequiresAuthorisedRow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loop := pickerLoopFixture(t)

		// The first row authorises destruction; its typed kill carries the
		// displayed source revision and the fatal action.
		selection, ok := loop.selection(protocol.PickerActionKill, 0)
		require.True(t, ok)
		require.Equal(t, protocol.PickerActionKill, selection.Action)
		require.Equal(t, "aa/work", selection.Key)
		require.Equal(t, uint64(3), selection.SourceRevision)

		// The stopped row is navigable but not destructible from here.
		loop.model.Down()
		require.Equal(t, "bb/perso", pickedKey(t, loop))
		_, ok = loop.selection(protocol.PickerActionKill, 0)
		require.False(t, ok, "a row without the kill action must not be destroyed")
	})
}

// TestPickerDecisionCapturesRowWithDecision proves the key handed to a driver
// is the row selected when the decision was recorded, and that a commit wins
// over a kill in the same accumulated decision.
func TestPickerDecisionCapturesRowWithDecision(t *testing.T) {
	tests := []struct {
		name       string
		ops        []pickerOp
		moveAfter  bool
		wantKey    string
		wantAction bool
	}{
		{name: "no decision", ops: []pickerOp{{}}},
		{name: "commit captures cursor row", ops: []pickerOp{{commit: true}}, moveAfter: true, wantKey: "aa/work", wantAction: true},
		{name: "kill captures the confirmed row", ops: []pickerOp{{kill: true, killKey: "7:serving:aa/work"}}, moveAfter: true, wantKey: "aa/work", wantAction: true},
		{name: "close carries no row", ops: []pickerOp{{close: true}}, wantAction: true},
		{name: "commit wins over kill", ops: []pickerOp{{kill: true, killKey: "7:serving:bb/perso"}, {commit: true}}, wantKey: "aa/work", wantAction: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				loop := pickerLoopFixture(t)
				var decision pickerDecision
				for _, op := range tt.ops {
					decision.record(op, loop)
				}
				if tt.moveAfter {
					loop.model.Down()
				}
				require.Equal(t, tt.wantAction, decision.actionable())
				require.Equal(t, tt.wantKey, decision.key())
			})
		})
	}
}

func TestPickerLoopKeepsPublishedLineOrderAndKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		snapshot := pickerSnapshotFixture()
		loop := pickerLoopFromSnapshot(snapshot, protocol.PickerIntentNavigation, picker.SortRecent)

		// Every published line commits its own opaque key without parsing display
		// text, in published order.
		loop.model.SelectNearestRow(0)
		keys := []string{pickedKey(t, loop)}
		for range len(snapshot.Lines) - 1 {
			loop.model.Down()
			keys = append(keys, pickedKey(t, loop))
		}
		require.Equal(t, []string{"aa/work", "bb/perso", "cc/remote"}, keys)
	})
}

func TestPickerDriverOpReportsActionsAndLocalSort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loop := pickerLoopFixture(t)

		// Normal mode: arrows and j/k move; Enter asks to commit; x asks to kill.
		op, changed := loop.apply(pickerKeys("Down"))
		require.False(t, op.commit)
		require.False(t, op.close)
		require.True(t, changed)
		require.Equal(t, "bb/perso", pickedKey(t, loop))
		op, _ = loop.apply(pickerKeys("k"))
		require.False(t, op.commit)
		require.Equal(t, "aa/work", pickedKey(t, loop))

		op, _ = loop.apply(pickerKeys("Enter"))
		require.True(t, op.commit)

		// x asks for confirmation; any key but y cancels, y deletes.
		op, _ = loop.apply(pickerKeys("x"))
		require.False(t, op.kill)
		require.Equal(t, picker.ModeConfirmDelete, loop.model.Mode())
		op, _ = loop.apply(pickerKeys("n"))
		require.False(t, op.kill)
		require.Equal(t, picker.ModeList, loop.model.Mode())
		op, _ = loop.apply(pickerKeys("x", "y"))
		require.True(t, op.kill)
		require.Equal(t, "aa/work", loop.sourceKey(op.killKey))
		require.False(t, op.close)

		// q and Ctrl+C close in normal mode.
		for _, key := range []string{"q", "Ctrl+C"} {
			op, _ = loop.apply(pickerKeys(key))
			require.True(t, op.close, "%s must close the picker", key)
		}

		// s reorders locally without asking the daemon, and keeps the selection.
		op, changed = loop.apply(pickerKeys("s"))
		require.False(t, op.commit)
		require.False(t, op.kill)
		require.False(t, op.close)
		require.True(t, changed)
		require.Equal(t, picker.SortGrouped, loop.model.SortMode())
		require.Equal(t, "aa/work", pickedKey(t, loop))

		// While searching, Enter still commits and printable keys are text.
		_, changed = loop.apply(pickerKeys("/", "w", "o", "r"))
		require.True(t, changed)
		require.Equal(t, "wor", loop.model.Query())
		op, _ = loop.apply(pickerKeys("Enter"))
		require.True(t, op.commit)
	})
}

// TestPickerDriverRename pins the rename flow: r opens the field prefilled
// with the session name, Enter reports the rename, Escape cancels it.
func TestPickerDriverRename(t *testing.T) {
	tests := []struct {
		name     string
		keys     []string
		wantName string
	}{
		{name: "append to the name", keys: []string{"r", "-", "2", "Enter"}, wantName: "work-2"},
		{name: "replace the name", keys: []string{"r", "Ctrl+U", "a", "p", "i", "Enter"}, wantName: "api"},
		{name: "empty name keeps the field open", keys: []string{"r", "Ctrl+U", "Enter", "o", "k", "Enter"}, wantName: "ok"},
		{name: "escape cancels", keys: []string{"r", "x", "Escape"}},
		{name: "unchanged name renames nothing", keys: []string{"r", "Enter"}},
		{name: "spaces are refused", keys: []string{"r", " ", "Enter"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				loop := pickerLoopFixture(t)
				op, _ := loop.apply(pickerKeys(tt.keys...))
				require.Equal(t, picker.ModeList, loop.model.Mode())
				if tt.wantName == "" {
					require.Nil(t, op.rename)
					return
				}
				require.NotNil(t, op.rename)
				require.Equal(t, tt.wantName, op.rename.name)
				require.Equal(t, "aa/work", loop.sourceKey(op.rename.key))
			})
		})
	}
}

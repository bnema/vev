package daemon

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/protocol"
)

// TestPaletteRouteSnapshotRefresh pins that an open palette follows the route
// snapshots the client publishes after it opened.
func TestPaletteRouteSnapshotRefresh(t *testing.T) {
	remote := func(key uint64, name string) protocol.RecentRouteEntry {
		entry := testRouteEntry(key, 1, name, byte(key), protocol.RouteKindRemote)
		entry.HostLabel = "edge"
		return entry
	}
	first, second := remote(8, "logs-a"), remote(9, "logs-b")
	const rowA, rowB = "Switch to session logs-a@edge", "Switch to session logs-b@edge"
	third := remote(10, "logs-c")
	tests := []struct {
		name         string
		closed       bool
		before       []protocol.RecentRouteEntry
		after        []protocol.RecentRouteEntry
		wantRows     []string
		wantSelected string // empty: the refresh must leave no selection
		wantKey      uint64
	}{
		{
			name:     "the first match of a query that had none is selected",
			after:    []protocol.RecentRouteEntry{second},
			wantRows: []string{rowB}, wantSelected: rowB, wantKey: 9,
		},
		{
			name:     "a row added before the selection does not move it",
			before:   []protocol.RecentRouteEntry{second},
			after:    []protocol.RecentRouteEntry{first, second},
			wantRows: []string{rowA, rowB}, wantSelected: rowB, wantKey: 9,
		},
		{
			name:     "a removed selected session leaves nothing selected",
			before:   []protocol.RecentRouteEntry{first, second},
			after:    []protocol.RecentRouteEntry{second},
			wantRows: []string{rowB}, wantKey: 9,
		},
		{
			name:   "no open palette stays closed",
			closed: true,
			after:  []protocol.RecentRouteEntry{second},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p, release := newBlockingPTY(t)
				defer release()
				d, sess, ac, sends := newManualSessionWithPTYs(t, p)
				stopOverlayTimersAtCleanup(t, ac)
				effect := beginRecentRoutePaletteEffect(t, d, sess, ac)
				snapshot := func(generation uint64, entries []protocol.RecentRouteEntry) protocol.RecentRouteSnapshot {
					active := protocol.RouteRef{Key: 1, Generation: 1}
					return protocol.RecentRouteSnapshot{
						Generation: generation, Active: active, Home: active,
						ActiveEntry: testRouteEntry(1, 1, sess.name, 1, protocol.RouteKindLocal),
						Entries:     entries,
					}
				}
				ac.setRouteSnapshot(snapshot(1, tt.before))
				if !tt.closed {
					d.enterPalette(sess, ac)
					d.handlePaletteInput(ac, []byte("logs"), effect)
				}

				require.False(t, d.handleAttachmentClientFrame(effect.capability(), mustClientEnvelope(snapshot(2, tt.after))))

				if tt.closed {
					ac.overlays.paletteMu.Lock()
					defer ac.overlays.paletteMu.Unlock()
					require.Nil(t, ac.overlays.palette)
					return
				}
				ac.overlays.paletteMu.Lock()
				query := ac.overlays.palette.Query()
				var rows []string
				for _, match := range ac.overlays.palette.Matches() {
					rows = append(rows, match.Result.DisplayText())
				}
				selected, ok := ac.overlays.palette.Selected()
				ac.overlays.paletteMu.Unlock()
				require.Equal(t, "logs", query)
				require.Equal(t, tt.wantRows, rows)
				require.Equal(t, tt.wantSelected != "", ok)

				generation, enter := uint64(2), "\r"
				if ok {
					require.Equal(t, tt.wantSelected, selected.DisplayText())
				} else {
					d.handlePaletteInput(ac, []byte("\r"), effect)
					synctest.Wait()
					for len(sends) > 0 {
						require.NotEqual(t, "RouteNavigationAction", envelopeMessageName(t, (<-sends).Payload))
					}
					ac.overlays.paletteMu.Lock()
					require.Equal(t, "Choose a session", ac.overlays.paletteFeedback)
					ac.overlays.paletteMu.Unlock()

					generation, enter = 3, "\x1b[B\r"
					again := append(append([]protocol.RecentRouteEntry(nil), tt.after...), third)
					require.False(t, d.handleAttachmentClientFrame(effect.capability(), mustClientEnvelope(snapshot(generation, again))))
					ac.overlays.paletteMu.Lock()
					_, ok = ac.overlays.palette.Selected()
					ac.overlays.paletteMu.Unlock()
					require.False(t, ok, "a later refresh must not select a row again")
				}

				d.handlePaletteInput(ac, []byte(enter), effect)

				action := decodeServerMessage(t, requireFrame(t, sends, "RouteNavigationAction")).(protocol.RouteNavigationAction)
				require.Equal(t, protocol.RouteNavigationAction{SnapshotGeneration: generation, Key: tt.wantKey, Generation: 1}, action)
			})
		})
	}
}

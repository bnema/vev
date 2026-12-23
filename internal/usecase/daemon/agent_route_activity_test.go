package daemon

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	renderer "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/agentactivity"
	"bnema.dev/vev/internal/usecase/ui"
)

// foreignRoute is a route of a session this daemon does not hold.
func foreignRoute(key uint64, name string, visited bool, agent domain.AgentActivity) protocol.RecentRouteEntry {
	entry := testRouteEntry(key, 1, name, byte(100+key), protocol.RouteKindLocal)
	entry.Visited, entry.Agent = visited, agent
	return entry
}

func foreignSnapshot(generation uint64, entries ...protocol.RecentRouteEntry) protocol.RecentRouteSnapshot {
	return protocol.RecentRouteSnapshot{Generation: generation, Entries: entries}
}

func applyAgentsConfig(d *Daemon, activity, spinner bool) {
	cfg := domain.Defaults()
	cfg.Agents.Activity = activity
	if !spinner {
		cfg.Agents.Spinner, cfg.Agents.SpinnerSet = nil, true
	}
	d.ApplyConfig(cfg)
}

func TestBottomBarAgentOwnership(t *testing.T) {
	spinner := domain.DefaultAgentSpinner()
	tests := []struct {
		name string
		// owned registers the listed session on this daemon, published with
		// status; removed then unregisters it.
		owned, removed bool
		status         *agentPaneStatus
		reported       domain.AgentActivity
		off, noSpinner bool
		want           rune
	}{
		{name: "foreign working", reported: domain.AgentActivityWorking, want: spinner[1]},
		{name: "foreign done", reported: domain.AgentActivityDone, want: ui.DoneGlyph},
		{name: "foreign blocked", reported: domain.AgentActivityBlocked, want: ui.AttentionGlyph},
		{name: "foreign none", want: ' '},
		{name: "foreign with activity off", reported: domain.AgentActivityBlocked, off: true, want: ' '},
		{name: "foreign working without spinner", reported: domain.AgentActivityWorking, noSpinner: true, want: ' '},
		{name: "foreign done without spinner", reported: domain.AgentActivityDone, noSpinner: true, want: ui.DoneGlyph},
		{name: "owned shows its publication", owned: true, status: &agentPaneStatus{state: agentactivity.Blocked}, reported: domain.AgentActivityWorking, want: ui.AttentionGlyph},
		{name: "owned ignores a stale report with an empty index", owned: true, reported: domain.AgentActivityBlocked, want: ' '},
		{name: "owned idle ignores a stale report", owned: true, status: &agentPaneStatus{state: agentactivity.Idle}, reported: domain.AgentActivityDone, want: ' '},
		{name: "removed session stays owned", owned: true, removed: true, reported: domain.AgentActivityBlocked, want: ' '},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, sess, ac, _, releases := newManualTabSession(t, 1)
			defer releases[0]()
			entry := foreignRoute(1, "other", true, tt.reported)
			if tt.owned {
				other, _ := addAgentTestSession(t, d, "other")
				other.name = "other"
				d.mu.Lock()
				delete(d.sessions, other.id)
				require.True(t, d.registerSessionLocked(other))
				d.mu.Unlock()
				entry.Target = protocol.ExactSessionTarget{LifecycleID: other.incarnation, SessionName: "other"}
				if tt.status != nil {
					seedAgentStatus(d, other, other.tabs[0], other.tabs[0].focusedPane(), *tt.status)
				}
				if tt.removed {
					d.mu.Lock()
					require.True(t, d.unregisterSessionLocked(other))
					d.mu.Unlock()
				}
			}
			if tt.off || tt.noSpinner {
				applyAgentsConfig(d, !tt.off, !tt.noSpinner)
			}
			ac.setRouteSnapshot(foreignSnapshot(1, entry))
			// Frame 1 is a visible bell beat; tick 1 the second spinner frame.
			d.setAttentionFrame(1)

			bars := d.barStateForAttachmentPaletteHintsFor(sess, ac, "", nil, protocol.RecentRouteSnapshot{})
			row := make([]renderer.Cell, 60)
			drawStatusBarState(row, bars, resolveStyles(nil))
			require.Equal(t, " work  other", rowText(row)[:sessionCellIndex-1], rowText(row))
			require.Equal(t, tt.want, row[sessionCellIndex].Rune, rowText(row))
		})
	}
}

func TestHistoryRanksUnvisitedAgentRoutes(t *testing.T) {
	tests := []struct {
		name  string
		agent domain.AgentActivity
		off   bool
		want  []string
	}{
		{name: "none", agent: domain.AgentActivityNone, want: []string{"seen"}},
		{name: "working never adds", agent: domain.AgentActivityWorking, want: []string{"seen"}},
		{name: "done", agent: domain.AgentActivityDone, want: []string{"seen", "new"}},
		{name: "blocked", agent: domain.AgentActivityBlocked, want: []string{"seen", "new"}},
		{name: "blocked with activity off", agent: domain.AgentActivityBlocked, off: true, want: []string{"seen"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, sess, ac, _ := newManualSessionWithPTYs(t, nil)
				if tt.off {
					applyAgentsConfig(d, false, true)
				}
				agents := !tt.off
				snapshot := foreignSnapshot(2, foreignRoute(1, "seen", true, domain.AgentActivityNone), foreignRoute(2, "new", false, tt.agent))
				ac.setRouteSnapshot(snapshot)

				state := d.barStateForAttachmentPaletteHintsFor(sess, ac, "", nil, protocol.RecentRouteSnapshot{})
				var drawn []string
				for _, entry := range state.mru {
					drawn = append(drawn, entry.name)
				}
				require.Equal(t, tt.want, drawn)

				hints := recentRouteHints(historyRouteSnapshot(snapshot, agents), nil)
				var ranked []string
				for _, hint := range hints.Recent {
					ranked = append(ranked, hint.Name)
				}
				require.Equal(t, drawn, ranked, "jump-recent ranks the drawn list")
				history := historyRouteSnapshot(snapshot, agents)
				require.Len(t, history.Entries, len(drawn))
				for i, entry := range history.Entries {
					require.Equal(t, drawn[i], entry.Name)
					require.Equal(t, entry.Key, hints.Recent[i].Key)
				}
			})
		})
	}
}

func TestAnimatorFollowsForeignAgentEntries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, ac, sends, releases := newManualTabSession(t, 1)
		defer releases[0]()
		bystander, bystanderSends := addAgentTestSession(t, d, "bystander")
		clk, clkTimers := newSignalClock(t, 8)
		d.clock = clk
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			d.attentionAnimator(ctx)
			close(done)
		}()
		defer func() {
			cancel()
			<-done
		}()
		synctest.Wait()
		require.Empty(t, clkTimers)

		ac.setRouteSnapshot(foreignSnapshot(1, foreignRoute(1, "far", true, domain.AgentActivityWorking)))
		d.pokeAttentionTicker()
		timer := requireReceived(t, clkTimers, "animator never armed its pulse timer")
		targets := d.animationTargets()
		require.False(t, targets.all)
		require.Len(t, targets.sessions, 1)
		require.True(t, targets.sessions[0] == sess)
		require.False(t, targets.sessions[0] == bystander)
		for want := uint64(1); want <= 2; want++ {
			timer.fire()
			_ = mustOutputData(t, sends)
			require.Equal(t, want, d.animationTick())
		}
		require.Empty(t, drainAllFrames(bystanderSends))

		ac.setRouteSnapshot(foreignSnapshot(2, foreignRoute(1, "far", true, domain.AgentActivityNone)))
		d.pokeAttentionTicker()
		synctest.Wait()
		require.False(t, d.animatorActive())
		require.Equal(t, uint64(0), d.animationTick())
	})
}

// ringingRoute is a visited foreign route with a pending bell.
func ringingRoute(key uint64, name string) protocol.RecentRouteEntry {
	entry := foreignRoute(key, name, true, domain.AgentActivityNone)
	entry.Attention, entry.AttentionSeq = true, key
	return entry
}

func TestForeignAgentAnimation(t *testing.T) {
	tests := []struct {
		name    string
		entry   protocol.RecentRouteEntry
		also    []protocol.RecentRouteEntry
		settled bool
		spinner bool
		want    bool
	}{
		{name: "working", entry: foreignRoute(1, "a", true, domain.AgentActivityWorking), spinner: true, want: true},
		{name: "working settled", entry: foreignRoute(1, "a", true, domain.AgentActivityWorking), spinner: true, settled: true, want: true},
		{name: "working without spinner", entry: foreignRoute(1, "a", true, domain.AgentActivityWorking)},
		{name: "unvisited working is not shown", entry: foreignRoute(1, "a", false, domain.AgentActivityWorking), spinner: true},
		{name: "unvisited done", entry: foreignRoute(1, "a", false, domain.AgentActivityDone), spinner: true, want: true},
		{name: "done settled", entry: foreignRoute(1, "a", true, domain.AgentActivityDone), spinner: true, settled: true},
		{name: "blocked", entry: foreignRoute(1, "a", true, domain.AgentActivityBlocked), want: true},
		{name: "blocked settled", entry: foreignRoute(1, "a", true, domain.AgentActivityBlocked), settled: true},
		{name: "settled bell beside a working entry", entry: ringingRoute(1, "a"), also: []protocol.RecentRouteEntry{foreignRoute(2, "b", true, domain.AgentActivityWorking)}, spinner: true, settled: true, want: true},
		{name: "none", entry: foreignRoute(1, "a", true, domain.AgentActivityNone), spinner: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, sess, ac, _, releases := newManualTabSession(t, 1)
			defer releases[0]()
			ac.setRouteSnapshot(foreignSnapshot(1, append([]protocol.RecentRouteEntry{tt.entry}, tt.also...)...))
			require.Equal(t, tt.want, sessionViewsAgent(sess, d.routeAgentLookup(), tt.spinner, tt.settled))
		})
	}
}

func TestRaisesRouteAgent(t *testing.T) {
	tests := []struct {
		name      string
		old, next domain.AgentActivity
		off       bool
		want      bool
	}{
		{name: "working", next: domain.AgentActivityWorking},
		{name: "done", old: domain.AgentActivityWorking, next: domain.AgentActivityDone, want: true},
		{name: "blocked", old: domain.AgentActivityDone, next: domain.AgentActivityBlocked, want: true},
		{name: "activity off", next: domain.AgentActivityBlocked, off: true},
		{name: "unchanged", old: domain.AgentActivityDone, next: domain.AgentActivityDone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, _, _, _, releases := newManualTabSession(t, 1)
			defer releases[0]()
			if tt.off {
				applyAgentsConfig(d, false, true)
			}
			old := foreignSnapshot(1, foreignRoute(1, "a", true, tt.old))
			next := foreignSnapshot(2, foreignRoute(1, "a", true, tt.next))
			require.Equal(t, tt.want, d.raisesRouteAgent(old, next))
			d.noteOwnedLifecycle(next.Entries[0].Target.LifecycleID)
			require.False(t, d.raisesRouteAgent(old, next), "own sessions restart the pulse on publication")
		})
	}
}

func TestStoppedRecordsAreOwnedFromStartup(t *testing.T) {
	lifecycle := domain.IncarnationID{9}
	d := New(nil, newStubClock(t), nil, WithCatalogue(nil, []domain.CatalogueRecord{{Name: "old", IncarnationID: lifecycle}}))
	lookup := d.routeAgentLookup()
	require.Equal(t, agentactivity.IndicatorNone, lookup(lifecycle, domain.AgentActivityBlocked))
	require.Equal(t, agentactivity.IndicatorBlocked, lookup(domain.IncarnationID{10}, domain.AgentActivityBlocked))
}

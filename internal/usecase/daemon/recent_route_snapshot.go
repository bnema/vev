package daemon

import (
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
)

func activeRouteEntryForLifecycle(snapshot protocol.RecentRouteSnapshot, lifecycle domain.SessionLifecycleID) (protocol.RecentRouteEntry, bool) {
	active := snapshot.ActiveEntry
	activeRef := protocol.RouteRef{Key: active.Key, Generation: active.Generation}
	if lifecycle == (domain.SessionLifecycleID{}) || active.Target.LifecycleID != lifecycle || snapshot.Active != activeRef {
		return protocol.RecentRouteEntry{}, false
	}
	return active, true
}

func recentRoutePresentationsFromSnapshot(snapshot protocol.RecentRouteSnapshot) []recentRoutePresentation {
	if snapshot.Entries == nil {
		return nil
	}
	out := make([]recentRoutePresentation, len(snapshot.Entries))
	for i, entry := range snapshot.Entries {
		kind := recentRouteLocal
		if entry.Kind == protocol.RouteKindRemote {
			kind = recentRouteRemote
		}
		out[i] = recentRoutePresentation{
			name:      entry.Name,
			hostLabel: domain.RemoteDisplayOrigin(entry.HostLabel),
			kind:      kind,
			ephemeral: entry.Ephemeral,
			attention: entry.Attention,
			lifecycle: entry.Target.LifecycleID,
			agent:     entry.Agent,
		}
	}
	return out
}

// historyRouteSnapshot keeps the routes the status-bar history and
// jump-recent ranks show (see historyShowsRoute). Visited routes lead the
// snapshot, so their ranks are unaffected by the others. The palette and
// attention jumps keep the full snapshot.
func historyRouteSnapshot(snapshot protocol.RecentRouteSnapshot, agents bool) protocol.RecentRouteSnapshot {
	if snapshot.Entries == nil {
		return snapshot
	}
	history := make([]protocol.RecentRouteEntry, 0, len(snapshot.Entries))
	for _, entry := range snapshot.Entries {
		if historyShowsRoute(entry, agents) {
			history = append(history, entry)
		}
	}
	snapshot.Entries = history
	return snapshot
}

// historyShowsRoute reports whether the history lists entry: every route
// this client attached to, plus every route that rings and, with agents on,
// every route whose agent is Done or Blocked. Those are shared by all
// clients, so a fresh client still sees them on a session it never visited.
// The list changes with the snapshot and the config, so a jump ranks what was
// drawn (drawnRouteHistory) or captured with the palette, not a fresh one.
func historyShowsRoute(entry protocol.RecentRouteEntry, agents bool) bool {
	return entry.Visited || entry.Attention || agents && entry.Agent >= domain.AgentActivityDone
}

func formatRecentRouteSnapshot(snapshot protocol.RecentRouteSnapshot) []recentRouteDisplay {
	return formatRecentRoutePresentations(recentRoutePresentationsFromSnapshot(snapshot))
}

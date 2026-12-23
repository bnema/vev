package daemon

import "bnema.dev/vev/internal/protocol"

// drawnRouteHistory is the recent-session history of the last bar an
// attachment was sent: the ranks its user sees. Ctrl+N resolves from it, so a
// route joining or leaving the history, or a config reload, cannot shift ranks
// under the user before the next frame. The client resolves a reference
// against its live ledger, so one that is gone is refused, never redirected.
type drawnRouteHistory struct {
	// sess is the session the bar was drawn for.
	sess *session
	// generation is the drawn snapshot's; zero means no history was drawn.
	generation uint64
	refs       []protocol.RouteRef
}

// recordDrawnHistory records the history of a bar just published for sess. It
// allocates only when the list grows.
func (ac *attachedClient) recordDrawnHistory(sess *session, history protocol.RecentRouteSnapshot) {
	ac.routeMu.Lock()
	defer ac.routeMu.Unlock()
	drawn := &ac.drawnHistory
	drawn.sess, drawn.generation = sess, history.Generation
	drawn.refs = drawn.refs[:0]
	for _, entry := range history.Entries {
		drawn.refs = append(drawn.refs, protocol.RouteRef{Key: entry.Key, Generation: entry.Generation})
	}
}

// clearDrawnHistory forgets the drawn bar once the attachment left it.
func (ac *attachedClient) clearDrawnHistory() {
	ac.routeMu.Lock()
	defer ac.routeMu.Unlock()
	ac.drawnHistory.sess, ac.drawnHistory.generation = nil, 0
}

// directRecentHistory is the history Ctrl+N ranks: the one ac's bar shows, or
// the current one before a bar of its session was published. Only the route
// references and the generation of the result are meaningful.
func (d *Daemon) directRecentHistory(ac *attachedClient) protocol.RecentRouteSnapshot {
	sess := ac.currentAttachmentSession()
	ac.routeMu.RLock()
	drawn := ac.drawnHistory
	if drawn.generation != 0 && drawn.sess == sess {
		history := protocol.RecentRouteSnapshot{Generation: drawn.generation, Entries: make([]protocol.RecentRouteEntry, len(drawn.refs))}
		for i, ref := range drawn.refs {
			history.Entries[i] = protocol.RecentRouteEntry{Key: ref.Key, Generation: ref.Generation}
		}
		ac.routeMu.RUnlock()
		return history
	}
	ac.routeMu.RUnlock()
	return historyRouteSnapshot(ac.routeSnapshotCopy(), d.currentRuntimeConfig().agents.Activity)
}

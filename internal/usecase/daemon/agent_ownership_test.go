package daemon

import (
	"testing"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/protocol"
)

// TestRouteAttentionSkipsOwnedLifecycles proves Alt+a never asks the client to
// open a session of this daemon, including a removed one that a lagging
// catalogue still lists as ringing.
func TestRouteAttentionSkipsOwnedLifecycles(t *testing.T) {
	tests := []struct {
		name            string
		owned, removed  bool
		wantRouteTarget bool
	}{
		{name: "foreign session", wantRouteTarget: true},
		{name: "live local session", owned: true},
		{name: "removed local session still listed", owned: true, removed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, _, _, _, releases := newManualTabSession(t, 1)
			defer releases[0]()
			entry := testRouteEntry(1, 1, "other", 101, protocol.RouteKindLocal)
			entry.Attention, entry.AttentionSeq = true, 1
			if tt.owned {
				other, _ := addAgentTestSession(t, d, "other")
				d.mu.Lock()
				delete(d.sessions, other.id)
				require.True(t, d.registerSessionLocked(other))
				if tt.removed {
					require.True(t, d.unregisterSessionLocked(other))
				}
				d.mu.Unlock()
				entry.Target = protocol.ExactSessionTarget{LifecycleID: other.incarnation, SessionName: "other"}
			}

			_, ok := oldestRouteAttention(protocol.RecentRouteSnapshot{Generation: 1, Entries: []protocol.RecentRouteEntry{entry}}, d.ownsLifecycle)

			require.Equal(t, tt.wantRouteTarget, ok)
		})
	}
}

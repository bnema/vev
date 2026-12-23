package daemon

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
)

const (
	ctrl1 = "\x1b[49;5u"
	ctrl2 = "\x1b[50;5u"
	ctrl3 = "\x1b[51;5u"
)

// rankFixture is a visited route followed by an unvisited Done one and an
// unvisited ringing one, so ranks 2 and 3 depend on what the history lists.
func rankFixture() (first, done, ringing protocol.RecentRouteEntry) {
	first = testRouteEntry(2, 1, "first", 2, protocol.RouteKindLocal)
	done = foreignRoute(7, "done", false, domain.AgentActivityDone)
	ringing = foreignRoute(9, "ringing", false, domain.AgentActivityNone)
	ringing.Attention, ringing.AttentionSeq = true, 1
	return first, done, ringing
}

// recentJump is an attached client that can press keys and receive the
// navigation they ask for.
type recentJump struct {
	d    *Daemon
	sess *session
	ac   *attachedClient
	log  *connLog
	// press dispatches input and returns the navigation actions it sent.
	press func(t *testing.T, input string) []protocol.RouteNavigationAction
}

func newRecentJump(t *testing.T) *recentJump {
	t.Helper()
	d, sess, ac, _, releases := newManualTabSession(t, 1)
	t.Cleanup(releases[0])
	transport, log := newTrackedConnection(t)
	ac.replaceTransport(transport)
	rc := d.attachCoordinator(sess, nil, ac, true)
	token := sess.captureAttachmentCapability(ac, transport)
	token.lease = rc.attachmentLease(ac)
	ac.installTestAttachmentCapability(token)
	ac.keys.SetKittyKeyboard(true)
	j := &recentJump{d: d, sess: sess, ac: ac, log: log}
	seen := 0
	j.press = func(t *testing.T, input string) []protocol.RouteNavigationAction {
		t.Helper()
		effect, admitted := ac.beginAttachmentEffect(token)
		require.True(t, admitted)
		defer effect.End()
		d.handleInputForAttachment(effect, []byte(input))
		var actions []protocol.RouteNavigationAction
		for _, frame := range log.Sends()[seen:] {
			if action, ok := decodeServerMessage(t, frame).(protocol.RouteNavigationAction); ok {
				actions = append(actions, action)
			}
		}
		seen = len(log.Sends())
		return actions
	}
	return j
}

func (j *recentJump) paint(t *testing.T) {
	t.Helper()
	require.Equal(t, paintEmitted, j.d.paint(j.sess, j.ac, true, nil))
}

func sentRoute(generation, key uint64) []protocol.RouteNavigationAction {
	return []protocol.RouteNavigationAction{{SnapshotGeneration: generation, Key: key, Generation: 1}}
}

func TestDirectRecentJumpFollowsDrawnBar(t *testing.T) {
	first, done, ringing := rankFixture()
	doneCleared := done
	doneCleared.Agent = domain.AgentActivityNone
	bellCleared := ringing
	bellCleared.Attention, bellCleared.AttentionSeq = false, 0
	added := foreignRoute(11, "added", false, domain.AgentActivityBlocked)
	tests := []struct {
		name string
		// next replaces the snapshot after the bar was drawn; activityOff
		// stores a reloaded config that no repaint has drawn yet.
		next        []protocol.RecentRouteEntry
		activityOff bool
		input       string
		// drawn is sent before a repaint, repainted after it; nil is refused.
		drawn, repainted []protocol.RouteNavigationAction
	}{
		{name: "done cleared", next: []protocol.RecentRouteEntry{first, doneCleared, ringing}, input: ctrl2, drawn: sentRoute(4, 7), repainted: sentRoute(5, 9)},
		{name: "bell cleared", next: []protocol.RecentRouteEntry{first, done, bellCleared}, input: ctrl3, drawn: sentRoute(4, 9)},
		{name: "route added", next: []protocol.RecentRouteEntry{first, added, done, ringing}, input: ctrl2, drawn: sentRoute(4, 7), repainted: sentRoute(5, 11)},
		// The client refuses the drawn reference once it is gone.
		{name: "route removed", next: []protocol.RecentRouteEntry{first, ringing}, input: ctrl2, drawn: sentRoute(4, 7), repainted: sentRoute(5, 9)},
		{name: "activity turned off", activityOff: true, input: ctrl2, drawn: sentRoute(4, 7), repainted: sentRoute(4, 9)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				j := newRecentJump(t)
				j.ac.setRouteSnapshot(foreignSnapshot(4, first, done, ringing))
				j.paint(t)
				if tt.activityOff {
					// ApplyConfig repaints; this is the window before it does.
					cfg := *j.d.currentRuntimeConfig()
					cfg.agents.Activity = false
					j.d.config.Store(&cfg)
				} else {
					j.ac.setRouteSnapshot(foreignSnapshot(5, tt.next...))
				}

				require.Equal(t, tt.drawn, j.press(t, tt.input))

				j.paint(t)
				require.Equal(t, tt.repainted, j.press(t, tt.input))
			})
		})
	}
}

func TestDirectRecentJumpRecord(t *testing.T) {
	first, done, ringing := rankFixture()
	tests := []struct {
		name string
		act  func(t *testing.T, j *recentJump)
		want []protocol.RouteNavigationAction
	}{
		{name: "nothing published yet ranks the current history", act: func(*testing.T, *recentJump) {}, want: sentRoute(5, 9)},
		{name: "composed but unpublished frame changes no rank", want: sentRoute(4, 7), act: func(t *testing.T, j *recentJump) {
			j.ac.setRouteSnapshot(foreignSnapshot(4, first, done, ringing))
			j.paint(t)
			j.ac.setRouteSnapshot(foreignSnapshot(5, first, ringing))
			// Losing ownership after composition rejects the publication.
			composed := false
			j.ac.renderStages.compose = func() {
				composed = true
				j.sess.mu.Lock()
				defer j.sess.mu.Unlock()
				delete(j.sess.attachments, j.ac)
			}
			j.d.paint(j.sess, j.ac, true, nil)
			require.True(t, composed)
			j.ac.renderStages.compose = nil
			j.sess.mu.Lock()
			defer j.sess.mu.Unlock()
			j.sess.attachments[j.ac] = struct{}{}
		}},
		{name: "leaving the session forgets the bar", want: sentRoute(5, 9), act: func(t *testing.T, j *recentJump) {
			j.ac.setRouteSnapshot(foreignSnapshot(4, first, done, ringing))
			j.paint(t)
			j.ac.setSession(nil)
			j.ac.setSession(j.sess)
			j.ac.setRouteSnapshot(foreignSnapshot(5, first, ringing))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				j := newRecentJump(t)
				j.ac.setRouteSnapshot(foreignSnapshot(5, first, ringing))
				tt.act(t, j)
				require.Equal(t, tt.want, j.press(t, ctrl2))
			})
		})
	}
}

func TestRecordDrawnHistoryReusesItsList(t *testing.T) {
	first, done, ringing := rankFixture()
	history := foreignSnapshot(4, first, done, ringing)
	ac := &attachedClient{}
	sess := &session{}
	ac.recordDrawnHistory(sess, history)
	require.Zero(t, testing.AllocsPerRun(100, func() { ac.recordDrawnHistory(sess, history) }))
}

// TestPaletteRecentRanksSurviveReload proves the ranked bar, the hints, and
// the jump of one palette interaction rank one list.
func TestPaletteRecentRanksSurviveReload(t *testing.T) {
	first, done, ringing := rankFixture()
	tests := []struct {
		name        string
		openedOff   bool
		reloadedOff bool
		names       []string
		wantKey     uint64
	}{
		{name: "activity turned off while open", reloadedOff: true, names: []string{"first", "done", "ringing"}, wantKey: 7},
		{name: "activity turned on while open", openedOff: true, names: []string{"first", "ringing"}, wantKey: 9},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				j := newRecentJump(t)
				if tt.openedOff {
					applyAgentsConfig(j.d, false, true)
				}
				j.ac.setRouteSnapshot(foreignSnapshot(4, first, done, ringing))
				j.d.enterPalette(j.sess, j.ac)
				applyAgentsConfig(j.d, !tt.reloadedOff, true)
				require.Empty(t, j.press(t, "JRS 2"))

				overlays := j.ac.overlays.SnapshotForRender()
				bars := j.d.barStateForAttachmentPaletteHintsFor(j.sess, j.ac, "", overlays.paletteHints, overlays.paletteHistory)
				require.Len(t, overlays.paletteHints.Recent, len(tt.names))
				var hinted, ranked []string
				for _, hint := range overlays.paletteHints.Recent {
					hinted = append(hinted, hint.Name)
				}
				for _, entry := range bars.rankedRecent {
					ranked = append(ranked, entry.name)
				}
				overlays.Unlock()
				require.Equal(t, tt.names, hinted)
				require.Equal(t, tt.names, ranked)

				require.Equal(t, sentRoute(4, tt.wantKey), j.press(t, "\r"))
			})
		})
	}
}

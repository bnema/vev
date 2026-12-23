package daemon

import (
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/wire"
	"bnema.dev/vev/internal/usecase/palette"
)

// TestCreateSessionDestinationAfterNewerRouteSnapshot pins that a destination
// chosen before naming the session is judged by its route reference and kind in
// the latest snapshot, whose generation the request carries.
func TestCreateSessionDestinationAfterNewerRouteSnapshot(t *testing.T) {
	host := func(key, generation uint64, label string, kind protocol.RouteKind) protocol.RouteHost {
		return protocol.RouteHost{Key: key, Generation: generation, Label: label, Kind: kind}
	}
	edge := host(5, 1, "edge", protocol.RouteKindRemote)
	local := host(6, 1, "local", protocol.RouteKindLocal)
	tests := []struct {
		name string
		// remoteServing makes the serving daemon a remote one.
		remoteServing bool
		hosts         []protocol.RouteHost
		after         []protocol.RouteHost
		// downs picks the destination row, the first being 1.
		downs       int
		wantKey     uint64 // zero: no creation request
		wantCreated bool   // created on the serving daemon
	}{
		{name: "remote host still present", hosts: []protocol.RouteHost{edge}, after: []protocol.RouteHost{edge}, downs: 2, wantKey: 5},
		{name: "remote host gone", hosts: []protocol.RouteHost{edge}, downs: 2},
		{name: "same key with another route generation", hosts: []protocol.RouteHost{edge}, after: []protocol.RouteHost{host(5, 2, "edge", protocol.RouteKindRemote)}, downs: 2},
		{name: "route replaced under a new key", hosts: []protocol.RouteHost{edge}, after: []protocol.RouteHost{host(7, 1, "edge", protocol.RouteKindRemote)}, downs: 2},
		{name: "route kind changed", hosts: []protocol.RouteHost{edge}, after: []protocol.RouteHost{host(5, 1, "edge", protocol.RouteKindLocal)}, downs: 2},
		{name: "local route still present", remoteServing: true, hosts: []protocol.RouteHost{local}, after: []protocol.RouteHost{local}, downs: 2, wantKey: 6},
		{name: "local route gone", remoteServing: true, hosts: []protocol.RouteHost{local}, downs: 2},
		{name: "serving daemon", remoteServing: true, hosts: []protocol.RouteHost{local}, downs: 1, wantCreated: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p, release := newBlockingPTY(t)
				defer release()
				d, sess, ac, sends := newManualSessionWithPTYs(t, p)
				factory, closeFactory := newControlPTYFactory(t, nil)
				defer closeFactory()
				d.ptys = factory
				stopOverlayTimersAtCleanup(t, ac)
				effect := beginRecentRoutePaletteEffect(t, d, sess, ac)
				snapshot := func(generation uint64, hosts []protocol.RouteHost) protocol.RecentRouteSnapshot {
					active := protocol.RouteRef{Key: 1, Generation: 1}
					entry := testRouteEntry(1, 1, sess.name, 1, protocol.RouteKindLocal)
					entry.Target.LifecycleID = sess.incarnation
					out := protocol.RecentRouteSnapshot{Generation: generation, Active: active, Home: active, Hosts: hosts}
					if tt.remoteServing {
						entry.Kind, entry.HostLabel = protocol.RouteKindRemote, "origin"
						out.Home = protocol.RouteRef{}
					}
					out.ActiveEntry = entry
					return out
				}
				ac.setRouteSnapshot(snapshot(1, tt.hosts))
				d.enterPalette(sess, ac)
				d.handleInputForAttachment(effect, []byte("CNS"+strings.Repeat("\x1b[B", tt.downs)+"\r"))
				require.True(t, ac.overlays.promptActive())
				d.handleInputForAttachment(effect, []byte("scratch"))

				require.False(t, d.handleAttachmentClientFrame(effect.capability(), mustClientEnvelope(snapshot(2, tt.after))))
				d.handleInputForAttachment(effect, []byte("\r"))
				synctest.Wait()

				var actions []protocol.RouteCreateSessionAction
				for len(sends) > 0 {
					payload := (<-sends).Payload
					if envelopeMessageName(t, payload) == "RouteCreateSessionAction" {
						actions = append(actions, decodeServerMessage(t, wire.Envelope{Payload: payload}).(protocol.RouteCreateSessionAction))
					}
				}
				if tt.wantKey != 0 {
					require.Len(t, actions, 1)
					require.Equal(t, uint64(2), actions[0].SnapshotGeneration)
					require.Equal(t, tt.wantKey, actions[0].Key)
					require.Equal(t, uint64(1), actions[0].Generation)
					require.Equal(t, "scratch", actions[0].SessionName)
				} else {
					require.Empty(t, actions)
				}
				require.Equal(t, tt.wantCreated, ac.currentSession() != sess)
				// A refusal keeps the prompt open.
				require.Equal(t, tt.wantKey == 0 && !tt.wantCreated, ac.overlays.promptActive())
			})
		})
	}
}

func TestValidateCreateSessionDestinationRefusesZeroValues(t *testing.T) {
	ref := protocol.RouteRef{Key: 5, Generation: 1}
	snapshot := protocol.RecentRouteSnapshot{
		Generation: 2,
		Hosts:      []protocol.RouteHost{{Key: 5, Generation: 1, Label: "edge", Kind: protocol.RouteKindRemote}},
	}
	tests := []struct {
		name     string
		route    protocol.RouteRef
		rowGen   uint64
		snapshot protocol.RecentRouteSnapshot
	}{
		{name: "zero route", rowGen: 1, snapshot: snapshot},
		{name: "zero row snapshot generation", route: ref, snapshot: snapshot},
		{name: "no published snapshot", route: ref, rowGen: 1, snapshot: protocol.RecentRouteSnapshot{Hosts: snapshot.Hosts}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ac := &attachedClient{}
			ac.setRouteSnapshot(tt.snapshot)
			row := palette.NewCreateSessionDestination(palette.CreateSessionOnRemoteHost, "edge", "", tt.route, tt.rowGen)

			_, err := paletteExec{ac: ac}.validateCreateSessionDestination(&attachmentEffect{}, row)

			require.ErrorIs(t, err, errCreateDestinationUnavailable)
		})
	}
}

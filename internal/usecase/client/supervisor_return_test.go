package client

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
)

// TestSupervisorReturnsToPreviousSession visits sessions in order, ends the
// last one, and pins where the client goes: back through its own history when
// the session is gone, and to the picker otherwise.
func TestSupervisorReturnsToPreviousSession(t *testing.T) {
	alpha := routeTestLive("alpha", 1, 1)
	beta := routeTestLive("beta", 2, 2)
	gamma := routeTestLive("gamma", 3, 9)
	remote := routeTestLive("rem", 4, 0)
	broken := beta
	broken.State = catalogue.RemoteCatalogSessionBroken

	request := func(local bool, session catalogue.RemoteCatalogSession) ports.BrokerOpenStreamRequest {
		request := sessionTestRequest(local)
		if !local {
			observation := routeTestRemoteHost()
			request.Endpoint, request.Registration = observation.Endpoint, observation.Registration
		}
		request.Target = protocol.ExactSessionTarget{LifecycleID: session.LifecycleID, SessionName: session.Name}
		return request
	}
	all := routeTestSnapshot(routeTestLocal(alpha, beta, gamma), routeTestRemoteHost(remote))

	tests := []struct {
		name   string
		visits []ports.BrokerOpenStreamRequest
		// atEnd is the catalogue when the last visited session ends; it may
		// still list that session.
		atEnd  ports.BrokerSnapshot
		reason uint8
		// openPicker opens the picker over the last session before it ends.
		openPicker bool
		// refused is how many returns the daemon answers with ErrNoSuchSession.
		refused int
		// want lists the sessions opened after the end.
		want       []string
		wantPicker bool
	}{
		{
			name:   "the previous session, not the most recently used one",
			visits: []ports.BrokerOpenStreamRequest{request(true, alpha), request(true, beta)},
			atEnd:  all, reason: protocol.ReasonSessionKilled,
			want: []string{"alpha"},
		},
		{
			name:   "the previous session on another daemon",
			visits: []ports.BrokerOpenStreamRequest{request(false, remote), request(true, alpha)},
			atEnd:  all, reason: protocol.ReasonSessionKilled,
			want: []string{"rem"},
		},
		{
			name:   "a previous session that cannot be opened is skipped",
			visits: []ports.BrokerOpenStreamRequest{request(true, alpha), request(true, beta), request(true, gamma)},
			atEnd:  routeTestSnapshot(routeTestLocal(alpha, broken, gamma)), reason: protocol.ReasonSessionKilled,
			want: []string{"alpha"},
		},
		{
			name:   "a previous session that vanished meanwhile is skipped",
			visits: []ports.BrokerOpenStreamRequest{request(true, alpha), request(true, beta), request(true, gamma)},
			atEnd:  all, reason: protocol.ReasonSessionKilled,
			refused: 1,
			want:    []string{"beta", "alpha"},
		},
		{
			name:   "every previous session vanished",
			visits: []ports.BrokerOpenStreamRequest{request(true, alpha), request(true, beta), request(true, gamma)},
			atEnd:  all, reason: protocol.ReasonSessionKilled,
			refused:    2,
			want:       []string{"beta", "alpha"},
			wantPicker: true,
		},
		{
			name:   "sessions this client never visited are not a history",
			visits: []ports.BrokerOpenStreamRequest{request(true, alpha)},
			atEnd:  all, reason: protocol.ReasonSessionKilled,
			wantPicker: true,
		},
		{
			name:   "an open picker stays",
			visits: []ports.BrokerOpenStreamRequest{request(true, alpha), request(true, beta)},
			atEnd:  all, reason: protocol.ReasonSessionKilled,
			openPicker: true,
			wantPicker: true,
		},
		{
			name:   "a daemon shutdown is not a session end",
			visits: []ports.BrokerOpenStreamRequest{request(true, alpha), request(true, beta)},
			atEnd:  all, reason: protocol.ReasonServerShutdown,
			wantPicker: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				var stream *streamLog
				var failures []error
				pickerMock, picker := newAttachTestPicker(t)
				harness := startAttachHarnessConfig(t, pickerMock, func(cfg *SupervisorConfig) {
					cfg.Notify = func(_ State, err error) {
						mu.Lock()
						defer mu.Unlock()
						failures = append(failures, err)
					}
				})
				harness.service.setOpenStream(func(context.Context, ports.BrokerOpenStreamRequest) (ports.BrokerLogicalConnection, error) {
					mu.Lock()
					defer mu.Unlock()
					stream = newSessionStream(t)
					return stream.conn, nil
				})
				current := func() *streamLog {
					mu.Lock()
					defer mu.Unlock()
					return stream
				}
				// ready commits the newest stream on the session it opened.
				ready := func() {
					awaitStreamHello(t, &mu, &stream)
					opened := harness.service.openedRequests()
					target := opened[len(opened)-1].Target
					current().deliver(protocol.Welcome{SessionName: target.SessionName})
					output := sessionTestOutput(1, "\x1b[Hready")
					output.Context.Route.Target = target
					current().deliver(output)
					awaitAttachedState(t, harness.sup)
				}
				openOverlay := func() {
					current().deliver(navigationOffer(1))
					awaitPresentation(t, harness.sup, PresentAttachedPicker)
				}

				first := all
				first.Revision = 2
				harness.service.publishSnapshot(first)
				picker.commit(tt.visits[0])
				ready()
				for _, visit := range tt.visits[1:] {
					openOverlay()
					// Refusing the in-place switch makes every visit a fresh
					// attachment with its own stream.
					before := current()
					picker.recordOp(pickerOp{commit: true}, "row", visit)
					synctest.Wait()
					if countSent[protocol.SamePeerSwitchRequest](before) != 0 {
						sent := awaitSent(t, before, "SamePeerSwitchRequest", isSent[protocol.SamePeerSwitchRequest]).(protocol.SamePeerSwitchRequest)
						before.deliver(protocol.SamePeerSwitchFailure{RequestID: sent.RequestID, Code: protocol.SamePeerSwitchStaleTarget})
						synctest.Wait()
					}
					require.NotSame(t, before, current(), "the visit never opened a stream")
					ready()
				}
				if tt.openPicker {
					openOverlay()
				}
				last := tt.atEnd
				last.Revision = 3
				harness.service.publishSnapshot(last)
				synctest.Wait()

				visited := len(harness.service.openedRequests())
				current().deliver(protocol.Detached{Reason: tt.reason})
				synctest.Wait()
				for range tt.refused {
					current().deliver(protocol.ErrorMsg{Code: protocol.ErrNoSuchSession, Text: "no such session lifecycle"})
					synctest.Wait()
				}

				var opened []string
				for _, request := range harness.service.openedRequests()[visited:] {
					require.Equal(t, ports.BrokerAdmissionExact, request.Admission)
					opened = append(opened, request.Target.SessionName)
				}
				require.Equal(t, tt.want, opened)
				if tt.wantPicker {
					awaitPickerState(t, harness.sup)
					require.True(t, picker.owns())
				} else {
					ready()
					require.False(t, picker.owns())
				}
				mu.Lock()
				defer mu.Unlock()
				require.Empty(t, failures, "an ended session is not a failure")
			})
		})
	}
}

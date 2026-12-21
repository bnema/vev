package client

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
)

var (
	returnAlpha  = routeTestLive("alpha", 1, 1)
	returnBeta   = routeTestLive("beta", 2, 2)
	returnGamma  = routeTestLive("gamma", 3, 9)
	returnRemote = routeTestLive("rem", 4, 0)
	// returnTwin shares alpha's name on the other daemon.
	returnTwin = routeTestLive("alpha", 5, 0)
)

func returnTestCatalogue() ports.BrokerSnapshot {
	return routeTestSnapshot(routeTestLocal(returnAlpha, returnBeta, returnGamma), routeTestRemoteHost(returnRemote, returnTwin))
}

func returnTestTarget(session catalogue.RemoteCatalogSession) protocol.ExactSessionTarget {
	return protocol.ExactSessionTarget{LifecycleID: session.LifecycleID, SessionName: session.Name}
}

func returnTestRequest(local bool, session catalogue.RemoteCatalogSession) ports.BrokerOpenStreamRequest {
	request := sessionTestRequest(local)
	if !local {
		observation := routeTestRemoteHost()
		request.Endpoint, request.Registration, request.Policy = observation.Endpoint, observation.Registration, observation.Policy
	}
	request.Target = returnTestTarget(session)
	return request
}

// returnHarness drives one client through several sessions, each on its own
// logical stream unless a test switches in place.
type returnHarness struct {
	*attachTestHarness
	t      *testing.T
	picker *attachTestPickerState
	ui     *UI

	mu       sync.Mutex
	stream   *streamLog
	openErr  map[string]error
	openGate chan struct{}
	// lateOnce gives the next stream an accepted deadline in the past.
	lateOnce bool
	failures []error
	notices  []LifecycleNoticeKind
	revision ports.BrokerRevision
}

func newReturnHarness(t *testing.T, visits ...ports.BrokerOpenStreamRequest) *returnHarness {
	t.Helper()
	return newReturnHarnessWith(t, returnTestCatalogue(), visits...)
}

// newReturnHarnessWith starts from the given broker catalogue.
func newReturnHarnessWith(t *testing.T, snapshot ports.BrokerSnapshot, visits ...ports.BrokerOpenStreamRequest) *returnHarness {
	t.Helper()
	h := &returnHarness{t: t, openErr: make(map[string]error), revision: 1}
	pickerMock, picker := newAttachTestPicker(t)
	h.picker = picker
	h.attachTestHarness = startAttachHarnessConfig(t, pickerMock, func(cfg *SupervisorConfig) {
		h.ui = NewUI(cfg.Terminal.(ports.UIState), cfg.Clock)
		cfg.UI = h.ui
		cfg.Notify = func(_ State, err error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.failures = append(h.failures, err)
		}
		cfg.NotifyLifecycle = func(notice LifecycleNotice) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.notices = append(h.notices, notice.Kind)
		}
	})
	h.service.setOpenStream(func(ctx context.Context, request ports.BrokerOpenStreamRequest) (ports.BrokerLogicalConnection, error) {
		h.mu.Lock()
		gate, err := h.openGate, h.openErr[request.Target.SessionName]
		h.mu.Unlock()
		if err != nil {
			return nil, err
		}
		if gate != nil {
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		h.stream = newSessionStream(t)
		if h.lateOnce {
			h.lateOnce = false
			return sessionDeadline(t, h.stream, time.Unix(1, 0)), nil
		}
		return h.stream.conn, nil
	})
	h.publish(snapshot)
	picker.commit(visits[0])
	h.ready()
	for _, visit := range visits[1:] {
		h.visit(visit)
	}
	return h
}

func (h *returnHarness) publish(snapshot ports.BrokerSnapshot) {
	h.revision++
	snapshot.Revision = h.revision
	h.service.publishSnapshot(snapshot)
	synctest.Wait()
}

func (h *returnHarness) current() *streamLog {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.stream
}

// ready commits the newest stream on the session it opened.
func (h *returnHarness) ready() {
	h.t.Helper()
	awaitStreamHello(h.t, &h.mu, &h.stream)
	opened := h.service.openedRequests()
	h.current().deliver(protocol.Welcome{SessionName: opened[len(opened)-1].Target.SessionName})
	h.current().deliver(returnTestOutput(1, opened[len(opened)-1].Target))
	awaitAttachedState(h.t, h.sup)
}

func returnTestOutput(epoch uint64, target protocol.ExactSessionTarget) protocol.Output {
	output := laterOutput(epoch, epoch, "\x1b[Hready")
	output.Context.Route.Target = target
	return output
}

func (h *returnHarness) openPicker() {
	h.t.Helper()
	h.current().deliver(navigationOffer(1))
	awaitPresentation(h.t, h.sup, PresentAttachedPicker)
}

// visit commits request from the picker over the live attachment. Refusing the
// in-place switch gives every visit a stream of its own.
func (h *returnHarness) visit(request ports.BrokerOpenStreamRequest) {
	h.t.Helper()
	before := h.current()
	h.openPicker()
	h.picker.recordOp(pickerOp{commit: true}, "row", request)
	synctest.Wait()
	if countSent[protocol.SamePeerSwitchRequest](before) != 0 {
		sent := awaitSent(h.t, before, "SamePeerSwitchRequest", isSent[protocol.SamePeerSwitchRequest]).(protocol.SamePeerSwitchRequest)
		before.deliver(protocol.SamePeerSwitchFailure{RequestID: sent.RequestID, Code: protocol.SamePeerSwitchStaleTarget})
		synctest.Wait()
	}
	require.NotSame(h.t, before, h.current(), "the visit never opened a stream")
	h.ready()
}

// pickerKeys returns every key the picker consumed.
func (h *returnHarness) pickerKeys() string {
	h.picker.mu.Lock()
	defer h.picker.mu.Unlock()
	return string(h.picker.consumedBytes)
}

func (h *returnHarness) end(reason uint8) {
	h.current().deliver(protocol.Detached{Reason: reason})
	synctest.Wait()
}

// openedSince lists the sessions opened after the first n streams, remote ones
// as name@host. Each must be the exact catalogue session on its own daemon.
func (h *returnHarness) openedSince(n int) []string {
	h.t.Helper()
	local := map[string]protocol.ExactSessionTarget{"alpha": returnTestTarget(returnAlpha), "beta": returnTestTarget(returnBeta), "gamma": returnTestTarget(returnGamma)}
	remote := map[string]protocol.ExactSessionTarget{"rem": returnTestTarget(returnRemote), "alpha": returnTestTarget(returnTwin)}
	var names []string
	for _, request := range h.service.openedRequests()[n:] {
		require.Equal(h.t, ports.BrokerAdmissionExact, request.Admission)
		name := request.Target.SessionName
		if request.Local {
			require.Equal(h.t, local[name], request.Target)
			names = append(names, name)
			continue
		}
		require.Equal(h.t, routeTestRemote, request.Endpoint)
		require.Equal(h.t, routeTestRemoteHost().Registration, request.Registration)
		require.Equal(h.t, remote[name], request.Target)
		names = append(names, name+"@host")
	}
	return names
}

// TestSupervisorReturnsToPreviousSession ends the last visited session and
// pins where the client goes: back through its own history when the session is
// gone, and to the picker otherwise.
func TestSupervisorReturnsToPreviousSession(t *testing.T) {
	broken := returnBeta
	broken.State = catalogue.RemoteCatalogSessionBroken
	alpha, beta, gamma := returnTestRequest(true, returnAlpha), returnTestRequest(true, returnBeta), returnTestRequest(true, returnGamma)
	remote, twin := returnTestRequest(false, returnRemote), returnTestRequest(false, returnTwin)
	unavailable := ports.BrokerError{Code: ports.BrokerErrorUnavailable, Text: "route down"}
	refused := []protocol.ServerMessage{protocol.ErrorMsg{Code: protocol.ErrNoSuchSession, Text: "no such session lifecycle"}}
	killedEarly := []protocol.ServerMessage{protocol.Welcome{SessionName: "beta"}, protocol.Detached{Reason: protocol.ReasonSessionKilled}}

	tests := []struct {
		name   string
		visits []ports.BrokerOpenStreamRequest
		// atEnd replaces the catalogue before the last session ends.
		atEnd      *ports.BrokerSnapshot
		reason     uint8
		openPicker bool
		// openErr fails opening a session; answers settle the streams of the
		// first returns before they attach.
		openErr map[string]error
		answers [][]protocol.ServerMessage
		// drop ends the stream of the first return before it attaches.
		drop func(*streamLog)
		// want lists the sessions opened after the end.
		want       []string
		wantPicker bool
		// wantFailure expects one presented failure.
		wantFailure bool
	}{
		{
			name:   "the previous session, not the most recently used one",
			visits: []ports.BrokerOpenStreamRequest{alpha, beta},
			reason: protocol.ReasonSessionKilled,
			want:   []string{"alpha"},
		},
		{
			name:   "the previous session on another daemon",
			visits: []ports.BrokerOpenStreamRequest{remote, alpha},
			reason: protocol.ReasonSessionKilled,
			want:   []string{"rem@host"},
		},
		{
			name:   "the same name on another daemon",
			visits: []ports.BrokerOpenStreamRequest{alpha, twin, beta},
			reason: protocol.ReasonSessionKilled,
			want:   []string{"alpha@host"},
		},
		{
			name:    "a revisit counts once, at its latest",
			visits:  []ports.BrokerOpenStreamRequest{alpha, beta, alpha, gamma},
			reason:  protocol.ReasonSessionKilled,
			answers: [][]protocol.ServerMessage{refused},
			want:    []string{"alpha", "beta"},
		},
		{
			name:   "a stream lost before the first frame says nothing about the host",
			visits: []ports.BrokerOpenStreamRequest{alpha, beta, gamma},
			reason: protocol.ReasonSessionKilled,
			drop:   func(stream *streamLog) { stream.fail(testStreamLoss()) },
			want:   []string{"beta", "alpha"},
		},
		{
			name:   "a stream closed before the first frame is skipped",
			visits: []ports.BrokerOpenStreamRequest{alpha, beta, gamma},
			reason: protocol.ReasonSessionKilled,
			drop:   func(stream *streamLog) { _ = stream.conn.Close() },
			want:   []string{"beta", "alpha"},
		},
		{
			name:   "a broken previous session is skipped",
			visits: []ports.BrokerOpenStreamRequest{alpha, beta, gamma},
			atEnd:  new(routeTestSnapshot(routeTestLocal(returnAlpha, broken, returnGamma))),
			reason: protocol.ReasonSessionKilled,
			want:   []string{"alpha"},
		},
		{
			name:    "a vanished previous session is skipped",
			visits:  []ports.BrokerOpenStreamRequest{alpha, beta, gamma},
			reason:  protocol.ReasonSessionKilled,
			answers: [][]protocol.ServerMessage{refused},
			want:    []string{"beta", "alpha"},
		},
		{
			name:    "a previous session killed before its first frame is skipped",
			visits:  []ports.BrokerOpenStreamRequest{alpha, beta, gamma},
			reason:  protocol.ReasonSessionKilled,
			answers: [][]protocol.ServerMessage{killedEarly},
			want:    []string{"beta", "alpha"},
		},
		{
			name:       "every previous session vanished",
			visits:     []ports.BrokerOpenStreamRequest{alpha, beta, gamma},
			reason:     protocol.ReasonSessionKilled,
			answers:    [][]protocol.ServerMessage{refused, refused},
			want:       []string{"beta", "alpha"},
			wantPicker: true,
		},
		{
			name:    "an unreachable host is skipped with all its sessions",
			visits:  []ports.BrokerOpenStreamRequest{alpha, twin, remote, beta},
			reason:  protocol.ReasonSessionKilled,
			openErr: map[string]error{"rem": unavailable},
			want:    []string{"rem@host", "alpha"},
		},
		{
			name:        "an unreachable host with nothing before it is reported",
			visits:      []ports.BrokerOpenStreamRequest{remote, beta},
			reason:      protocol.ReasonSessionKilled,
			openErr:     map[string]error{"rem": unavailable},
			want:        []string{"rem@host"},
			wantPicker:  true,
			wantFailure: true,
		},
		{
			name:       "sessions this client never visited are not a history",
			visits:     []ports.BrokerOpenStreamRequest{alpha},
			reason:     protocol.ReasonSessionKilled,
			wantPicker: true,
		},
		{
			name:       "an open picker stays",
			visits:     []ports.BrokerOpenStreamRequest{alpha, beta},
			reason:     protocol.ReasonSessionKilled,
			openPicker: true,
			wantPicker: true,
		},
		{
			name:       "a daemon shutdown is not a session end",
			visits:     []ports.BrokerOpenStreamRequest{alpha, beta},
			reason:     protocol.ReasonServerShutdown,
			wantPicker: true,
		},
		{
			name:       "a replaced attachment is not a session end",
			visits:     []ports.BrokerOpenStreamRequest{alpha, beta},
			reason:     protocol.ReasonReplaced,
			wantPicker: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newReturnHarness(t, tt.visits...)
				if tt.openPicker {
					h.openPicker()
				}
				if tt.atEnd != nil {
					h.publish(*tt.atEnd)
				}
				h.mu.Lock()
				h.openErr = tt.openErr
				h.mu.Unlock()
				visited := len(h.service.openedRequests())
				h.end(tt.reason)
				if tt.drop != nil {
					tt.drop(h.current())
					synctest.Wait()
				}
				for _, answer := range tt.answers {
					for _, message := range answer {
						h.current().deliver(message)
					}
					synctest.Wait()
				}

				require.Equal(t, tt.want, h.openedSince(visited))
				if tt.wantPicker {
					awaitPickerState(t, h.sup)
					pushKeys(t, h.attachTestHarness, "j")
					require.Equal(t, "j", h.pickerKeys(), "the picker takes keys again")
				} else {
					h.ready()
				}
				require.Equal(t, tt.wantPicker, h.picker.owns())
				h.mu.Lock()
				defer h.mu.Unlock()
				if tt.wantFailure {
					require.Len(t, h.failures, 1)
					return
				}
				require.Empty(t, h.failures, "an ended session is not a failure")
				require.Equal(t, []LifecycleNoticeKind{LifecycleNoticeSessionEnded}, h.notices, "one session ended")
			})
		})
	}
}

// TestRecordVisitsKeepsCoalescedSessions commits several sessions before the
// supervisor looks once: the history still holds each, in order.
func TestRecordVisitsKeepsCoalescedSessions(t *testing.T) {
	fg := &attachmentForeground{}
	for _, session := range []catalogue.RemoteCatalogSession{returnAlpha, returnBeta, returnBeta, returnGamma} {
		fg.noteCommitted(returnTestTarget(session), "t_abc123")
	}
	sup := &Supervisor{}
	sup.recordVisits(&attachmentRun{fg: fg}, returnTestRequest(true, returnAlpha))

	var names []string
	for _, visited := range sup.nav.ledger().visited(returnTestCatalogue()) {
		names = append(names, visited.target.SessionName)
	}
	require.Equal(t, []string{"gamma", "beta", "alpha"}, names)
	require.Empty(t, fg.takeVisits(), "a visit is recorded once")
}

// TestSupervisorReturnsToSessionNotListedYet leaves a session created moments
// ago, before the lagging catalogue lists it, and still comes back to it.
func TestSupervisorReturnsToSessionNotListedYet(t *testing.T) {
	behind := routeTestSnapshot(routeTestLocal(returnBeta, returnGamma))
	for _, tt := range []struct {
		name  string
		atEnd ports.BrokerSnapshot
		want  []string
	}{
		{name: "listed by then", atEnd: returnTestCatalogue(), want: []string{"alpha"}},
		{name: "still not listed", atEnd: behind, want: []string{"alpha"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newReturnHarnessWith(t, behind, returnTestRequest(true, returnAlpha), returnTestRequest(true, returnBeta))
				h.publish(tt.atEnd)
				h.end(protocol.ReasonSessionKilled)
				require.Equal(t, tt.want, h.openedSince(2))
			})
		})
	}
}

// TestSupervisorReturnFollowsInPlaceVisits switches twice in place on one
// stream, then ends each session in turn.
func TestSupervisorReturnFollowsInPlaceVisits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newReturnHarness(t, returnTestRequest(true, returnAlpha))
		h.current().deliver(returnTestOutput(2, returnTestTarget(returnBeta)))
		h.current().deliver(returnTestOutput(3, returnTestTarget(returnGamma)))
		h.end(protocol.ReasonSessionKilled)
		require.Equal(t, []string{"beta"}, h.openedSince(1))
		h.ready()
		h.end(protocol.ReasonSessionKilled)
		require.Equal(t, []string{"beta", "alpha"}, h.openedSince(1))
	})
}

// TestSupervisorReturnDropsKeysTypedMeanwhile types while the previous session
// opens and before its first frame: those keys were meant for the session that
// ended and must never run in another one, nor the rest of a paste they began.
func TestSupervisorReturnDropsKeysTypedMeanwhile(t *testing.T) {
	for _, tt := range []struct {
		name                  string
		opening, ready, after string
		want                  string
	}{
		{name: "commands", opening: "rm -rf build\r", ready: "exit\r", after: "ls\r", want: "ls\r"},
		{name: "a paste spanning the return", ready: "\x1b[200~rm -rf", after: " build\r\x1b[201~ls\r", want: "ls\r"},
		{name: "a key sequence spanning the return", ready: "\x1b[1;", after: "5Als\r", want: "ls\r"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newReturnHarness(t, returnTestRequest(true, returnAlpha), returnTestRequest(true, returnBeta))
				gate := make(chan struct{})
				h.mu.Lock()
				h.openGate = gate
				h.mu.Unlock()
				h.end(protocol.ReasonSessionKilled)
				pushKeys(t, h.attachTestHarness, tt.opening)
				close(gate)
				synctest.Wait()
				pushKeys(t, h.attachTestHarness, tt.ready)
				h.ready()
				pushKeys(t, h.attachTestHarness, tt.after)
				require.Equal(t, tt.want, sentInput(h.current()))
			})
		})
	}
}

// TestSupervisorReturnStopsWhenTerminalEnds closes the terminal while the
// previous session opens: the client ends at once instead of trying others.
func TestSupervisorReturnStopsWhenTerminalEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newReturnHarness(t, returnTestRequest(true, returnAlpha), returnTestRequest(true, returnBeta), returnTestRequest(true, returnGamma))
		h.mu.Lock()
		h.openGate = make(chan struct{})
		h.mu.Unlock()
		h.end(protocol.ReasonSessionKilled)
		h.reader.close()
		require.NoError(t, h.waitRun(t))
		require.Equal(t, []string{"beta"}, h.openedSince(3))
	})
}

// TestSupervisorSessionEndsDuringNavigation ends the session while a
// navigation away from it is under way: the chosen destination wins, and a
// driver action never settles on a session it did not name.
func TestSupervisorSessionEndsDuringNavigation(t *testing.T) {
	alpha, beta, gamma := returnTestRequest(true, returnAlpha), returnTestRequest(true, returnBeta), returnTestRequest(true, returnGamma)

	t.Run("an in-place choice is carried out", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newReturnHarness(t, alpha, beta)
			h.openPicker()
			h.picker.recordOp(pickerOp{commit: true}, "row", gamma)
			synctest.Wait()
			awaitSent(t, h.current(), "SamePeerSwitchRequest", isSent[protocol.SamePeerSwitchRequest])
			h.end(protocol.ReasonSessionKilled)
			require.Equal(t, []string{"gamma"}, h.openedSince(2))
		})
	})

	t.Run("a recovered switch proves its source gone", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h := newReturnHarness(t, alpha, beta)
			h.openPicker()
			h.picker.recordOp(pickerOp{commit: true}, "row", gamma)
			synctest.Wait()
			h.end(protocol.ReasonSessionKilled)
			h.ready()
			routes := awaitRouteSnapshot(t, h.current(), "routes", func(s protocol.RecentRouteSnapshot) bool { return !s.Previous.IsZero() })
			previous, _ := routeEntryNamed(routes, "alpha")
			require.Equal(t, previous.Key, routes.Previous.Key, "beta is still listed but gone")
		})
	})

	t.Run("an offered switch", func(t *testing.T) {
		for _, tt := range []struct {
			name string
			// gone makes the daemon refuse the offered session: it was the one
			// removed.
			gone bool
			want []string
		}{
			{name: "is carried out", want: []string{"gamma"}},
			{name: "fails its driver action when its target is gone", gone: true, want: []string{"gamma", "beta"}},
		} {
			t.Run(tt.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newReturnHarness(t, alpha, beta)
					boundary, err := h.ui.Capture(h.ui.Handle())
					require.NoError(t, err)
					type outcome struct {
						result ports.UIActionResult
						err    error
					}
					done := make(chan outcome, 1)
					go func() {
						result, err := h.ui.Action(t.Context(), ports.UIActionRequest{Attachment: h.ui.Handle(), Generation: boundary.Context.Generation, Keys: []string{"Enter"}})
						done <- outcome{result: result, err: err}
					}()
					synctest.Wait()
					fence := awaitSent(t, h.current(), "UIFence", isSent[protocol.UIFence]).(protocol.UIFence)
					target := returnTestTarget(returnGamma)
					h.current().deliver(protocol.AttachTarget{Session: "gamma", Intent: protocol.IntentAttach, ExactTarget: &target, EnvironmentPolicy: protocol.EnvironmentPolicyDaemonOwned, SamePeer: true, CauseActionID: fence.ActionID})
					h.end(protocol.ReasonSessionKilled)
					if tt.gone {
						h.current().deliver(protocol.ErrorMsg{Code: protocol.ErrNoSuchSession, Text: "no such session lifecycle"})
						synctest.Wait()
					}
					require.Equal(t, tt.want, h.openedSince(2))
					h.ready()
					got := <-done
					if tt.gone {
						var uiErr *ports.UIError
						require.ErrorAs(t, got.err, &uiErr)
						require.Equal(t, ports.UIErrNavigationFailed, uiErr.Code)
						return
					}
					require.NoError(t, got.err)
					require.Equal(t, target, got.result.Context.Route.Target)
				})
			})
		}
	})
}

// TestSupersededChoiceIsNotFollowed drops a picker choice a newer navigation
// replaced, and keeps a choice an older outcome does not name.
func TestSupersededChoiceIsNotFollowed(t *testing.T) {
	for _, tt := range []struct {
		name    string
		result  inPlaceResult
		pending bool
	}{
		{name: "superseded", result: inPlaceResult{seq: 2, outcome: inPlaceSuperseded}},
		{name: "an older choice superseded", result: inPlaceResult{seq: 1, outcome: inPlaceSuperseded}, pending: true},
		{name: "refused", result: inPlaceResult{seq: 2, outcome: inPlaceRefused}, pending: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			nav := navigationState{pendingInPlace: &pendingInPlace{seq: 2}}
			nav.dropSuperseded(tt.result)
			require.Equal(t, tt.pending, !nav.inPlaceIdle())
		})
	}
}

// TestSupervisorReturnTriesHostAgainAfterLateStream opens a stream whose
// accepted deadline already passed: that is no reason to skip the daemon.
func TestSupervisorReturnTriesHostAgainAfterLateStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newReturnHarness(t, returnTestRequest(true, returnAlpha), returnTestRequest(true, returnBeta), returnTestRequest(true, returnGamma))
		h.mu.Lock()
		h.lateOnce = true
		h.mu.Unlock()
		h.end(protocol.ReasonSessionKilled)
		require.Equal(t, []string{"beta", "alpha"}, h.openedSince(3))
	})
}

// TestRecordEndForgetsOnlyAProvenEnd pins which session leaves the history
// when an attachment settles, whatever destination comes next.
func TestRecordEndForgetsOnlyAProvenEnd(t *testing.T) {
	gamma := returnTestTarget(returnGamma)
	for _, tt := range []struct {
		name     string
		err      error
		pending  *pendingInPlace
		wantGone bool
		want     []string
	}{
		{name: "the session was removed", err: sessionGoneError{}, wantGone: true, want: []string{"alpha"}},
		{name: "a local detach proves nothing", err: errDetachToPicker, want: []string{"beta", "alpha"}},
		{name: "an unfinished offered switch leaves either one possible", err: sessionGoneError{switchingTo: gamma}, wantGone: true, want: []string{"beta", "alpha"}},
		{
			name: "an unfinished chosen switch leaves either one possible", err: sessionGoneError{},
			pending:  &pendingInPlace{seq: 1, target: pickerAttachmentTarget{request: returnTestRequest(true, returnGamma)}},
			wantGone: true, want: []string{"beta", "alpha"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fg := &attachmentForeground{}
			fg.noteCommitted(returnTestTarget(returnAlpha), "t_abc123")
			fg.noteCommitted(returnTestTarget(returnBeta), "t_abc123")
			run, request := &attachmentRun{fg: fg}, returnTestRequest(true, returnAlpha)
			sup := &Supervisor{}
			sup.nav.pendingInPlace = tt.pending
			sup.recordVisits(run, request)
			_, gone := sup.recordEnd(run, request, attachmentSettlement{adopted: true, event: AttachmentEvent{Kind: AttachmentEventEnded, Err: tt.err}})
			require.Equal(t, tt.wantGone, gone)
			var names []string
			for _, visited := range sup.nav.ledger().visited(returnTestCatalogue()) {
				names = append(names, visited.target.SessionName)
			}
			require.Equal(t, tt.want, names)
		})
	}
}

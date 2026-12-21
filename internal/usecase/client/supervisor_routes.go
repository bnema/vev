package client

import (
	"context"
	"errors"
	"io"
	"slices"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
)

// Routes and daemon navigation while attached.
//
// The supervisor publishes the client route ledger to the serving daemon after
// the committed initial publication, whenever the attached session changes,
// and on every broker publication. The daemon renders the status-bar MRU,
// other-session bells, and the palette's remote, recent-route, and
// create-on-host rows from it; it never monitors another daemon.
//
// The daemon never dials either. Its navigation requests reach the
// supervisor, which settles them exactly like a picker commit: another tab of
// the attached session switches in place with SelectTab, anything else detaches
// cleanly and swaps through Connecting.
//
//   - RouteNavigationAction and RouteCreateSessionAction name a reference of
//     the published ledger; the supervisor resolves it against the latest
//     broker catalogue and answers a refusal with the typed failure the daemon
//     turns into a toast.
//   - An endpoint-empty AttachTarget names a lifecycle on the serving daemon
//     itself (a stopped session or a close-and-dial handoff); the same-peer
//     offer is confirmed by the worker in place.
//
// Every method runs on the supervisor's run goroutine.

// publishRoutes rebuilds the ledger over the live attachment and hands a
// changed snapshot, or the first one of this attachment, to its worker.
func (s *Supervisor) publishRoutes(service ports.BrokerNavigator, run *attachmentRun, request ports.BrokerOpenStreamRequest) {
	s.recordVisits(run, request)
	target, _, known := s.attachments.committedView()
	if !known {
		return
	}
	snapshot, changed := s.nav.buildRoutes(service.Snapshot(), routeActive{known: true, authority: requestAuthority(request), target: target})
	if snapshot.Generation == 0 || (!changed && s.nav.routesSent == run.token) {
		return
	}
	if s.attachments.publishRoutes(run.token, snapshot) {
		s.nav.routesSent = run.token
	}
}

func requestAuthority(request ports.BrokerOpenStreamRequest) routeAuthority {
	if request.Local {
		return routeAuthority{local: true}
	}
	return routeAuthority{endpoint: request.Endpoint}
}

// settleDaemonNavigation carries out one daemon navigation request over the
// live attachment.
func (s *Supervisor) settleDaemonNavigation(service ports.BrokerNavigator, overlay *attachmentPickerOverlay, message protocol.ServerMessage) {
	target, ok := s.resolveDaemonNavigation(service, overlay.run.token, overlay.request, message)
	if !ok {
		return
	}
	if actionID := navigationCauseActionID(message); actionID != 0 && s.cfg.UI != nil {
		s.cfg.UI.follow(overlay.run.fg.uiGeneration, actionID)
	}
	if s.nav.switchingInPlaceTo(target.request.Target) && target.tab.stopped == nil {
		// The attachment is already switching there.
		overlay.release(false)
		return
	}
	if s.nav.inPlaceIdle() && sameAttachmentTarget(overlay.request, s.attachments.committedTargetOrZero(), target.request) && target.tab.stopped == nil {
		_, current, _ := s.attachments.committedView()
		if target.tab.preferred != "" && target.tab.preferred != current {
			s.attachments.requestTabSelection(overlay.run.token, target.tab.preferred)
		}
		return
	}
	// A recent route on the serving daemon moves in place. A daemon handoff
	// (AttachTarget) keeps close-and-dial: the daemon chose it on purpose.
	if _, route := message.(protocol.RouteNavigationAction); route && overlay.tryInPlace(target) {
		overlay.release(false)
		return
	}
	if overlay.active {
		overlay.exit()
	}
	s.nav.pendingSwap = &target
	overlay.swapping = true
	s.attachments.requestDetach(overlay.run.token)
}

func navigationCauseActionID(message protocol.ServerMessage) uint64 {
	switch action := message.(type) {
	case protocol.RouteNavigationAction:
		return action.CauseActionID
	case protocol.RouteCreateSessionAction:
		return action.CauseActionID
	case protocol.AttachTarget:
		return action.CauseActionID
	default:
		return 0
	}
}

// takeSettledNavigation adopts a navigation request the worker handed over
// just before its attachment ended, such as a close-and-dial handoff whose
// daemon detached the source right after sending it.
func (s *Supervisor) takeSettledNavigation(service ports.BrokerNavigator, token AttachmentToken, request ports.BrokerOpenStreamRequest) {
	message, ok := s.attachments.takeNavigation()
	if !ok || s.nav.pendingSwap != nil {
		return
	}
	if target, ok := s.resolveDaemonNavigation(service, token, request, message); ok {
		if actionID := navigationCauseActionID(message); actionID != 0 && s.cfg.UI != nil {
			s.cfg.UI.follow(s.cfg.UI.generation, actionID)
		}
		s.nav.pendingSwap = &target
	}
}

// resolveDaemonNavigation turns one daemon request into an exact attachment
// target. A refusal is answered on the attachment with the typed failure.
func (s *Supervisor) resolveDaemonNavigation(service ports.BrokerNavigator, token AttachmentToken, request ports.BrokerOpenStreamRequest, message protocol.ServerMessage) (pickerAttachmentTarget, bool) {
	switch typed := message.(type) {
	case protocol.RouteNavigationAction:
		fail := func(code protocol.RouteFailureCode) (pickerAttachmentTarget, bool) {
			s.attachments.replyNavigation(token, protocol.RouteNavigationFailure{Key: typed.Key, Generation: typed.Generation, Code: code})
			return pickerAttachmentTarget{}, false
		}
		routed, ok := s.nav.resolveRoute(protocol.RouteRef{Key: typed.Key, Generation: typed.Generation})
		if !ok || routed.host {
			return fail(protocol.RouteFailureStaleSelection)
		}
		target, err := s.resolveRouteSelection(service, exactRouteSelection(routed))
		if err != nil {
			return fail(routeNavigationFailureCode(err))
		}
		return target, true
	case protocol.RouteCreateSessionAction:
		fail := func(code protocol.RouteFailureCode) (pickerAttachmentTarget, bool) {
			s.attachments.replyNavigation(token, protocol.SessionCreationFailure{RequestID: typed.RequestID, Code: code})
			return pickerAttachmentTarget{}, false
		}
		routed, ok := s.nav.resolveRoute(protocol.RouteRef{Key: typed.Key, Generation: typed.Generation})
		if !ok {
			return fail(protocol.RouteFailureStaleSelection)
		}
		target, err := s.resolveRouteSelection(service, pickerSelectionRef{
			kind: pickerSelectionCreateNamed, local: routed.authority.local, endpoint: routed.authority.endpoint,
			createName: typed.SessionName,
		})
		if err != nil {
			return fail(routeNavigationFailureCode(err))
		}
		return target, true
	case protocol.AttachTarget:
		return s.resolveServingHandoff(service, request, typed)
	default:
		return pickerAttachmentTarget{}, false
	}
}

// resolveServingHandoff resolves an endpoint-empty handoff: the serving
// daemon itself named one of its own lifecycles, so the attachment's own
// authority is kept and only the exact target and tab change. The daemon
// revalidates the exact identity on Hello.
func (s *Supervisor) resolveServingHandoff(service ports.BrokerNavigator, request ports.BrokerOpenStreamRequest, handoff protocol.AttachTarget) (pickerAttachmentTarget, bool) {
	if handoff.Endpoint != "" || handoff.SessionTarget != nil || handoff.ExactTarget == nil || handoff.Intent != protocol.IntentAttach {
		s.notifyPicker(domain.Notification{Code: domain.NoticeSessionUnavailable, Scope: "handoff", Severity: domain.NoticeWarn, Message: "the daemon asked for a destination this client cannot open"})
		return pickerAttachmentTarget{}, false
	}
	stream, err := service.NextStreamID()
	if err != nil {
		return pickerAttachmentTarget{}, false
	}
	next := request
	next.Stream = stream
	next.Connection = service.ConnectionID()
	next.Admission = ports.BrokerAdmissionExact
	next.Target = *handoff.ExactTarget
	next.Name = ""
	next.Purpose = ports.BrokerStreamAttachment
	next.StartMode = ports.BrokerDaemonStartIfNeeded
	if next.Validate() != nil {
		return pickerAttachmentTarget{}, false
	}
	return pickerAttachmentTarget{request: next, tab: attachmentTab{preferred: handoff.PreferredTabID}}, true
}

// recordVisits folds the sessions run committed into the route ledger. It runs
// before every read of the ledger's recency.
func (s *Supervisor) recordVisits(run *attachmentRun, request ports.BrokerOpenStreamRequest) {
	for _, target := range run.fg.takeVisits() {
		s.nav.recordVisit(requestAuthority(request), target)
	}
}

// returnTo resolves the first of candidates, most recently visited first, that
// the catalogue can still open. The rest travel with the target, for when
// opening it fails. It reports false when there is none, which leaves the
// picker.
func (s *Supervisor) returnTo(service ports.BrokerNavigator, snapshot ports.BrokerSnapshot, candidates []routeLedgerTarget) (pickerAttachmentTarget, bool) {
	if len(candidates) == 0 {
		return pickerAttachmentTarget{}, false
	}
	stream, err := service.NextStreamID()
	if err != nil {
		return pickerAttachmentTarget{}, false
	}
	base := pickerResolveBase{Connection: service.ConnectionID(), Stream: stream}
	for i, routed := range candidates {
		target, err := resolveReturnIn(snapshot, base, routed)
		if err != nil {
			s.logger.Debug("client_return_skipped", "endpoint", routed.authority.endpoint, "session", routed.target.SessionName, "error", err)
			continue
		}
		s.logger.Info("client_return_to_previous", "endpoint", routed.authority.endpoint, "session", routed.target.SessionName)
		target.returning, target.earlier = true, candidates[i+1:]
		return target, true
	}
	return pickerAttachmentTarget{}, false
}

// resolveReturnIn resolves one candidate against snapshot. A session too recent
// for the catalogue is opened as the client last saw it; its daemon refuses it
// if it is gone.
func resolveReturnIn(snapshot ports.BrokerSnapshot, base pickerResolveBase, routed routeLedgerTarget) (pickerAttachmentTarget, error) {
	selection := exactRouteSelection(routed)
	authority := pickerAuthorityInSnapshot(snapshot, selection)
	if _, listed := pickerFindSession(authority.observation.Sessions, routed.target.LifecycleID); authority.found && !listed {
		selection.kind = pickerSelectionAttachNamed
		target, err := resolveRouteIn(snapshot, base, selection)
		if err != nil {
			return pickerAttachmentTarget{}, err
		}
		target.request.Admission, target.request.Target, target.request.Name = ports.BrokerAdmissionExact, routed.target, ""
		return target, target.request.Validate()
	}
	return resolveRouteIn(snapshot, base, selection)
}

// returnFurther carries an automatic return past a session that could not be
// opened, to the picker when no other is left. opened tells whether its stream
// was: a failure before that is the host's, so its other sessions are skipped
// instead of failing one by one. It reports false when err is not a failed
// return: the user chose the target, or the run or the broker connection is
// ending.
func (s *Supervisor) returnFurther(ctx context.Context, input *terminalInputLifetime, service ports.BrokerNavigator, failed pickerAttachmentTarget, err error, opened bool) (attachmentOutcome, bool) {
	if !failed.returning || err == nil || ctx.Err() != nil {
		return attachmentOutcome{}, false
	}
	select {
	case <-service.Done():
		return attachmentOutcome{}, false
	case cause := <-input.EOF():
		return attachmentTerminatedOutcome(terminalReadCause(cause)), true
	default:
	}
	s.logger.Info("client_return_failed", "endpoint", failed.request.Endpoint, "session", failed.request.Target.SessionName, "error", err)
	s.cfg.UI.failNavigation()
	authority, earlier := requestAuthority(failed.request), failed.earlier
	gone := returnTargetGone(err)
	if gone {
		s.nav.ledger().forget(routeID{authority: authority, lifecycle: failed.request.Target.LifecycleID})
	}
	if !opened {
		earlier = slices.DeleteFunc(slices.Clone(earlier), func(routed routeLedgerTarget) bool { return routed.authority == authority })
	}
	if next, ok := s.returnTo(service, service.Snapshot(), earlier); ok {
		return attachmentOutcome{kind: attachmentSwap, target: next}, true
	}
	if gone {
		// Nothing failed: the history is simply empty.
		s.transition(supervisorEvent{kind: supervisorAttachEnded})
	} else {
		if errors.Is(err, io.EOF) {
			err = ports.BrokerError{Code: ports.BrokerErrorUnavailable, Text: "session closed before it was ready", Cause: err}
		}
		s.reportAttachmentFailure(err)
	}
	return attachmentEndedOutcome(), true
}

// returnTargetGone reports whether err proves the session no longer exists.
func returnTargetGone(err error) bool {
	var refused *ProtocolError
	return errors.Is(err, errSessionGone) || (errors.As(err, &refused) && refused.Code == protocol.ErrNoSuchSession)
}

func exactRouteSelection(routed routeLedgerTarget) pickerSelectionRef {
	return pickerSelectionRef{
		kind: pickerSelectionExact, local: routed.authority.local, endpoint: routed.authority.endpoint,
		lifecycle: routed.target.LifecycleID, name: routed.target.SessionName,
	}
}

// resolveRouteSelection resolves one route through the same catalogue rules
// as a picker commit, against the latest broker publication.
func (s *Supervisor) resolveRouteSelection(service ports.BrokerNavigator, selection pickerSelectionRef) (pickerAttachmentTarget, error) {
	stream, err := service.NextStreamID()
	if err != nil {
		return pickerAttachmentTarget{}, err
	}
	return resolveRouteIn(service.Snapshot(), pickerResolveBase{Connection: service.ConnectionID(), Stream: stream}, selection)
}

// resolveRouteIn resolves one route against snapshot.
func resolveRouteIn(snapshot ports.BrokerSnapshot, base pickerResolveBase, selection pickerSelectionRef) (pickerAttachmentTarget, error) {
	authority := pickerAuthorityInSnapshot(snapshot, selection)
	if authority.found {
		// The ledger keys a host by endpoint; the registration is the
		// catalogue's current one.
		selection.registration = authority.observation.Registration
	}
	request, tab, err := resolvePickerTarget(snapshot.Epoch, authority, selection, base, true)
	if err != nil {
		return pickerAttachmentTarget{}, err
	}
	return pickerAttachmentTarget{request: request, tab: tab}, nil
}

func routeNavigationFailureCode(err error) protocol.RouteFailureCode {
	var catalogueErr pickerCatalogueError
	if errors.As(err, &catalogueErr) {
		switch catalogueErr.Code {
		case pickerCatalogueGone:
			return protocol.RouteFailureNoSuchRoute
		case pickerCatalogueReplaced:
			return protocol.RouteFailureTargetChanged
		case pickerCatalogueEpochStale:
			return protocol.RouteFailureStaleSelection
		}
	}
	return protocol.RouteFailureUnavailable
}

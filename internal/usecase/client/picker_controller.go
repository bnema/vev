package client

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
	"bnema.dev/vev/internal/usecase/colorprofile"
	pickerusecase "bnema.dev/vev/internal/usecase/picker"
	"bnema.dev/vev/internal/usecase/ui"
)

// Client-owned picker controller.
//
// This file is the narrow seam between the autonomous supervisor and the
// client-owned catalogue. The supervisor owns raw mode, the single terminal
// input lifetime, and the broker service; the controller owns the catalogue
// projection, the presentation model (reusing the picker package's cursor,
// search, sort, and rendering machinery), and the input decisions.
//
// Two invariants make the picker autonomous:
//
//   - Zero session bytes. The controller has no session, stream, or PTY
//     reference. A consumed terminal read is decoded into picker events and
//     applied to the model; nothing is ever written toward a daemon. A
//     selection resolves to a ports.BrokerOpenStreamRequest value and stops
//     there.
//   - No serving-daemon catalogue. Rows come from broker snapshots through
//     pickerCatalogue, so navigation needs no serving attachment.
//
// input ownership reuses the existing pickerConsumer, so the supervisor's one
// terminal input lifetime feeds exactly one owner and the picker takes
// precedence: while the controller owns input every decoded batch is consumed
// and there is no fallback to a session pipeline.

// pickerHost is the supervisor's view of the client-owned picker. The
// supervisor applies each broker publication and hands it every terminal read
// from its single input lifetime; the picker decides ownership.
//
// The commit seam is what lets the supervisor turn a user
// commit into one exact broker stream without ever reading the presentation
// model itself: the picker records the decision and the key it committed
// atomically, the supervisor wakes on OpsReady, and ResolveCommit revalidates
// exactly that key. The picker never opens a stream, and the supervisor never
// reconstructs a selection from a display label.
type pickerHost interface {
	pickerInputConsumer
	// ApplySnapshot folds one broker publication into the catalogue and
	// refreshes the presentation immediately.
	ApplySnapshot(ports.BrokerSnapshot)
	// TakeOp returns and clears the accumulated presentation decision together
	// with the catalogue key captured with a commit decision.
	TakeOp() (pickerOp, string)
	// ResolveCommit revalidates exactly one committed catalogue key into the
	// exact broker stream request and tab the user committed.
	ResolveCommit(string, pickerResolveBase) (ports.BrokerOpenStreamRequest, attachmentTab, error)
	// SetOwnsInput releases or re-acquires picker input ownership at an attach
	// boundary, so exactly one owner consumes the shared terminal reader.
	SetOwnsInput(bool)
	// OpsReady wakes the supervisor when a presentation decision was recorded.
	// It is a capacity-one coalescing signal, never closed while the picker
	// lives, so a driver that ignores it only misses a wakeup, never blocks.
	OpsReady() <-chan struct{}
}

// pickerInputConsumer is the supervisor's narrow input seam. ConsumeTerminalRead
// returns true when the picker owned and consumed the read. It returns false for
// bytes the picker declined, which are then dropped: the supervisor keeps no
// ordinary terminal handling alongside the picker, so a declined read has no
// second owner to hand it to.
type pickerInputConsumer interface {
	ConsumeTerminalRead(data []byte) bool
}

const (
	// pickerGeneration identifies the single client-owned picker generation.
	// It never changes while the controller lives; the presentation epoch is
	// the broker epoch, not this value.
	pickerGeneration = uint64(1)
	// pickerNoticeLifetime bounds how long one catalogue notice is displayed.
	pickerNoticeLifetime = 4 * time.Second
	// pickerNoticeVisible is how many notices stack at once; later ones wait.
	pickerNoticeVisible = 3
)

// pickerController owns one client-owned picker: catalogue, model, renderer,
// bounded notices, and input ownership. It is safe for concurrent use, so the
// supervisor's input lifetime and its run path may both reach it.
type pickerController struct {
	clock     ports.Clock
	catalogue *pickerCatalogue

	mu       sync.Mutex
	loop     *pickerLoop
	consumer pickerConsumer
	renderer *pickerRenderer
	notices  *ui.ToastQueue[ui.Toast]
	// noticeBounds are the toast boxes drawn last. The client cannot restore
	// the session under them, so boxes that go away are blanked.
	noticeBounds []domain.Rect
	// drawnNotices are the toasts RenderNotice wrote last.
	drawnNotices []drawnNotice
	interaction  uint64
	// sort is this client's picker ordering. It survives every picker
	// reopen for the lifetime of the client process.
	sort      pickerusecase.SortMode
	ownsInput bool
	opsReady  chan struct{}
	// pending is the decision accumulated since the last TakeOp.
	pending pickerDecision
	// rename is the newest confirmed rename not yet taken.
	rename *pickerRename
	// hostHealth is the last remote host state seen, so each host transition
	// is judged once by domain.RemoteHealthNotice.
	hostHealth map[string]domain.RemoteHealth
	preview    pickerusecase.Preview
	// flushStop cancels the armed lone-escape flush. It is non-nil exactly
	// while one flush is armed for the currently withheld prefix.
	flushStop chan struct{}
}

// newPickerController builds a picker over an empty catalogue. The picker owns
// input from the start: the controller presents it for the whole picker presentation and
// has no session pipeline to defer to.
func newPickerController(clock ports.Clock, freshness time.Duration, color terminalcap.ColorCapabilities) *pickerController {
	if supervisorNil(clock) {
		clock = systemClock{}
	}
	controller := &pickerController{
		clock:     clock,
		catalogue: newPickerCatalogue(pickerCatalogueConfig{Clock: clock, Freshness: freshness}),
		renderer:  newPickerRenderer(colorprofile.Profile(color)),
		sort:      defaultPickerSort(),
		notices:   ui.NewToastQueue[ui.Toast](ui.ToastQueueOptions{MaxVisible: pickerNoticeVisible}),
		ownsInput: true,
		opsReady:  make(chan struct{}, 1),
	}
	controller.consumer.setOwned(pickerGeneration, pickerGeneration)
	return controller
}

// Catalogue exposes the projection for a driver that needs to resolve a
// selection or inspect the applied revision.
func (p *pickerController) Catalogue() *pickerCatalogue {
	if p == nil {
		return nil
	}
	return p.catalogue
}

// SetOwnsInput toggles input ownership. It is the future attach slice's release
// boundary; the controller keeps it owned for the whole run.
func (p *pickerController) SetOwnsInput(owns bool) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if owns == p.ownsInput {
		return
	}
	p.ownsInput = owns
	if owns {
		p.consumer.setOwned(pickerGeneration, pickerGeneration)
		return
	}
	p.consumer.clear()
}

// ApplySnapshot folds one broker publication into the catalogue and rebuilds
// the presentation synchronously, so the next Render reflects it immediately.
func (p *pickerController) ApplySnapshot(snapshot ports.BrokerSnapshot) {
	if p == nil || p.catalogue == nil {
		return
	}
	if !p.catalogue.Apply(snapshot) {
		// A publication that fails the broker snapshot contract is rejected as
		// a whole (the previous projection is kept) and surfaced as a bounded
		// notice instead of silently vanishing. A merely stale publication
		// validates and is ignored without a notice.
		if snapshot.Validate() != nil {
			p.Notify(domain.Notification{Code: domain.NoticeInternal, Severity: domain.NoticeError, Message: "broker catalogue update rejected"})
		}
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rebuildLocked()
	p.offerDiagnosticsLocked()
}

// ConsumeTerminalRead decodes one terminal read while the picker owns input,
// applies it to the model, and records the presentation decision (with any
// committed key) atomically under the controller lock. It reports whether the
// read was consumed: a false result means the supervisor keeps its ordinary
// handling. It never writes a session.
func (p *pickerController) ConsumeTerminalRead(data []byte) bool {
	if p == nil {
		return false
	}
	return p.handleRead(data)
}

// pickerDecision accumulates the presentation decisions of one or more reads
// together with the row keys each decision selected when it was recorded, so
// a key and its decision can never disagree.
type pickerDecision struct {
	op        pickerOp
	commitKey string
	killKey   string
}

// record merges op, capturing the cursor row for a commit and the confirmed
// row of a kill, translated to its source key.
func (d *pickerDecision) record(op pickerOp, loop *pickerLoop) {
	if op.commit {
		d.commitKey = loop.selectionKey(protocol.PickerActionNavigate)
	}
	if op.kill {
		d.killKey = loop.sourceKey(op.killKey)
	}
	d.op = mergePickerOps(d.op, op)
}

// actionable reports whether the decision asks the driver to act.
func (d pickerDecision) actionable() bool { return d.op.commit || d.op.close || d.op.kill }

// key is the row the decision acts on. A commit wins over a kill in the same
// read because it leaves the picker anyway.
func (d pickerDecision) key() string {
	if d.op.commit {
		return d.commitKey
	}
	return d.killKey
}

// recordOpLocked accumulates one read's presentation decision and wakes the
// driver once when it became actionable. Callers hold p.mu.
func (p *pickerController) recordOpLocked(op pickerOp) {
	if op.rename != nil {
		if key := p.loop.sourceKey(op.rename.key); key != "" {
			p.rename = &pickerRename{key: key, name: op.rename.name}
			p.wakeLocked()
		}
	}
	p.pending.record(op, p.loop)
	if p.pending.actionable() {
		p.wakeLocked()
	}
}

// wakeLocked coalesces exactly one wakeup: a driver that has not yet run
// TakeOp re-reads the accumulated decision, so a dropped signal is harmless.
func (p *pickerController) wakeLocked() {
	select {
	case p.opsReady <- struct{}{}:
	default:
	}
}

// applyEventsLocked applies one decoded batch to the open loop and records
// its decision. Callers hold p.mu.
func (p *pickerController) applyEventsLocked(events []pickerEvent) {
	op, changed := p.loop.apply(events)
	p.recordOpLocked(op)
	// Any keystroke after a failed content search wakes the supervisor,
	// whose content poll retries it.
	if changed || p.loop.model.ContentFailed() {
		p.wakeLocked()
	}
}

// OpsReady wakes the supervisor when a commit or close was recorded. It is a
// capacity-one coalescing signal; TakeOp remains the authority on what was
// decided, so a driver never infers the decision from the wakeup alone.
func (p *pickerController) OpsReady() <-chan struct{} {
	if p == nil {
		return nil
	}
	return p.opsReady
}

// TakeOp returns and clears the accumulated presentation decision since the
// last call, together with the catalogue key of the row the commit decision
// selected at the moment it was recorded. Resolving that key with ResolveKey
// attaches exactly the committed row: TakeOp cannot observe a cursor that a
// concurrent ApplySnapshot moved afterwards. The key is empty when the
// decision carries no commit or no committable row.
func (p *pickerController) TakeOp() (pickerOp, string) {
	if p == nil {
		return pickerOp{}, ""
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	decision := p.pending
	p.pending = pickerDecision{}
	return decision.op, decision.key()
}

// TakeRename returns and clears the newest confirmed rename, its row key
// translated to the source's. It is separate from TakeOp: a rename never
// leaves the picker.
func (p *pickerController) TakeRename() (pickerRename, bool) {
	if p == nil {
		return pickerRename{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rename == nil {
		return pickerRename{}, false
	}
	rename := *p.rename
	p.rename = nil
	return rename, true
}

// FlushPending resolves a withheld escape or UTF-8 prefix once its
// disambiguation window expired. The bound belongs to the driver; the picker
// only decides what the prefix means.
func (p *pickerController) FlushPending() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.ownsInput {
		return
	}
	outcome, consumed := p.consumer.flushPending()
	if !consumed || p.loop == nil {
		return
	}
	if outcome.interaction != pickerGeneration || outcome.generation != pickerGeneration {
		return
	}
	p.applyEventsLocked(outcome.events)
}

// armFlushLocked bounds a withheld escape or UTF-8 prefix with the picker's
// disambiguation window on the controller clock, so a lone Escape keypress
// resolves without waiting for another key. A later read disarms it first.
// Callers hold p.mu.
func (p *pickerController) armFlushLocked() {
	if p.flushStop != nil || !p.consumer.hasPending() {
		return
	}
	timer := p.clock.NewTimer(pickerEscapeDeadline)
	if supervisorNil(timer) {
		return
	}
	stop := make(chan struct{})
	p.flushStop = stop
	go func() {
		select {
		case <-timer.C():
		case <-stop:
			stopSupervisorTimer(timer)
			return
		}
		p.mu.Lock()
		if p.flushStop != stop {
			p.mu.Unlock()
			return
		}
		p.flushStop = nil
		p.mu.Unlock()
		p.FlushPending()
	}()
}

// disarmFlushLocked cancels an armed flush: the next read resolves the
// withheld prefix itself. Callers hold p.mu.
func (p *pickerController) disarmFlushLocked() {
	if p.flushStop == nil {
		return
	}
	close(p.flushStop)
	p.flushStop = nil
}

// invalidatePresentation makes the next Render redraw the whole box, because
// another owner wrote the terminal since the last picker frame.
func (p *pickerController) invalidatePresentation() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.renderer.invalidate()
	// Another owner repainted the screen: the old toast cells are gone.
	p.noticeBounds = nil
	p.mu.Unlock()
}

// OwnsInput reports whether the picker currently owns terminal input.
func (p *pickerController) OwnsInput() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ownsInput
}

// Render composes the current picker modal into terminal bytes for one display
// size. It is a pure read of the current model: it changes no state and writes
// nothing.
func (p *pickerController) Render(size domain.Size) []byte {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.loop == nil {
		return nil
	}
	// Blank gone notices before the box is drawn, so a blank that overlaps
	// the box never erases cells the picker renderer believes are on screen.
	// A blank may also cover part of the box, so the box is then redrawn whole.
	_, blanks := p.noticeStackLocked(size)
	if len(blanks) != 0 {
		p.renderer.invalidate()
	}
	return append(blanks, p.renderer.render(p.loop, size, p.preview)...)
}

// SetPreview displays one preview frame in the given state. A frame is shown
// only in the fresh and stale states; stale dims it. The other states show a
// short dim label instead, so the preview pane is never silently blank.
func (p *pickerController) SetPreview(preview protocol.RemotePreview, state previewState) {
	if p == nil {
		return
	}
	view := previewView(preview, state)
	p.mu.Lock()
	p.preview = view
	p.mu.Unlock()
}

// PreviewRequest derives preview authority from the exact catalogue ref behind
// the selected row. Only live exact sessions are previewable; a tab row
// previews its own tab and a session row the active one. Create rows and
// stopped sessions are deliberately refused.
func (p *pickerController) PreviewRequest(size domain.Size) (ports.BrokerPreviewRoute, protocol.RemotePreviewRequest, bool) {
	refuse := func() (ports.BrokerPreviewRoute, protocol.RemotePreviewRequest, bool) {
		return ports.BrokerPreviewRoute{}, protocol.RemotePreviewRequest{}, false
	}
	key, ok := p.CursorKey()
	if !ok || p.catalogue == nil || p.contentTabShown() {
		// The Content tab draws no preview pane.
		return refuse()
	}
	ref, ok := p.catalogue.Ref(key)
	if !ok || ref.kind != pickerSelectionExact {
		return refuse()
	}
	// Resolving with a provisional stream reuses every refusal the commit path
	// applies (epoch, replaced registration, incompatibility, gone session);
	// the broker allocates the real observation stream itself.
	resolved, err := p.catalogue.ResolveRef(ref, pickerResolveBase{Connection: ports.BrokerConnectionID{1}, Stream: 1})
	if err != nil {
		return refuse()
	}
	p.catalogue.mu.Lock()
	authority := p.catalogue.authorityForRefLocked(ref)
	p.catalogue.mu.Unlock()
	if !authority.found {
		return refuse()
	}
	session, ok := pickerFindSession(authority.observation.Sessions, ref.lifecycle)
	if !ok || session.State != catalogue.RemoteCatalogSessionUp {
		return refuse()
	}
	previewTab := domain.TabStableID(session.ActiveTabID)
	if ref.tab.present {
		previewTab = ref.tab.id
	}
	if previewTab == "" {
		return refuse()
	}
	route := ports.BrokerPreviewRoute{Local: resolved.Local, Policy: resolved.Policy}
	endpoint := ports.BrokerPreviewLocalEndpoint
	if !resolved.Local {
		route.Endpoint, route.Registration = resolved.Endpoint, resolved.Registration
		endpoint = resolved.Endpoint
	}
	viewport := pickerPreviewSize(size)
	target := domain.RemoteSessionTarget{Endpoint: endpoint, DisplayOrigin: authority.observation.DisplayOrigin, LifecycleID: session.LifecycleID, SessionName: session.Name, LiveTabID: previewTab}
	if target.DisplayOrigin == "" {
		target.DisplayOrigin = pickerOriginLabel(authority.observation)
	}
	preview := protocol.RemotePreviewRequest{Version: protocol.RemotePreviewSchemaVersion, Target: target, Width: clampPreviewDimension(viewport.Cols, protocol.RemotePreviewMaxWidth), Height: clampPreviewDimension(viewport.Rows, protocol.RemotePreviewMaxHeight)}
	if route.Validate() != nil || protocol.ValidateRemotePreviewRequest(preview) != nil {
		return refuse()
	}
	return route, preview, true
}

func (p *pickerController) ClearPreview() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.preview = pickerusecase.Preview{}
	p.mu.Unlock()
}

// RenderNotice composes the live notice stack as client-local toasts: the
// newest at the top-right corner, older ones below it, and any extra notices
// waiting for a free slot. Boxes drawn by the previous call that are gone now
// are blanked in the same payload. It returns nil when nothing changes on
// screen.
func (p *pickerController) RenderNotice(size domain.Size) []byte {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	toasts, blanks := p.noticeStackLocked(size)
	if len(blanks) != 0 {
		// A blank may cover picker box cells drawn by the previous Render.
		p.renderer.invalidate()
	}
	buffer := bytes.NewBuffer(blanks)
	// After a spinner tick an unchanged toast is still on screen, unless the
	// tick wrote into it. Every other render rewrote the box under the toasts.
	tick := p.renderer.diffed
	p.renderer.diffed = false
	drawn := make([]drawnNotice, 0, len(p.noticeBounds))
	for i, rect := range p.noticeBounds {
		lines := clientToastLines(rect, toasts[i].Message, toastBorderSGRFor(toasts[i].Severity, p.renderer.profile))
		notice := drawnNotice{bounds: rect, content: strings.Join(lines, "\n")}
		drawn = append(drawn, notice)
		if tick && slices.Contains(p.drawnNotices, notice) && !p.renderer.wroteOver(rect) {
			continue
		}
		_ = writeClientToast(buffer, rect, lines)
	}
	p.drawnNotices = drawn
	if buffer.Len() == 0 {
		return nil
	}
	if p.loop != nil && p.loop.model != nil {
		// Toasts move the cursor: return it to the focused input line.
		return appendPickerCursor(buffer.Bytes(), p.loop.model, pickerusecase.Modal.Resolve(size).Inner)
	}
	return buffer.Bytes()
}

// drawnNotice is one toast as written to the terminal.
type drawnNotice struct {
	bounds  domain.Rect
	content string
}

// noticeStackLocked lays out the live notices for size and returns them with
// the bytes that blank boxes drawn before but no longer part of the stack.
// It records the new layout in noticeBounds.
func (p *pickerController) noticeStackLocked(size domain.Size) ([]ui.Toast, []byte) {
	active := p.notices.Visible(p.clock.Now())
	toasts := make([]ui.Toast, len(active))
	for i, t := range active {
		toasts[i] = t.Value
	}
	bounds := ui.ToastStackBounds(size, toasts)
	var buffer bytes.Buffer
	for _, old := range p.noticeBounds {
		if slices.Contains(bounds, old) {
			continue
		}
		// After a shrink the old box may overhang the screen; writing past the
		// edge would wrap onto unrelated cells.
		if gone := clipRect(old, size); gone.Width > 0 && gone.Height > 0 {
			_ = writeClientToast(&buffer, gone, blankToastLines(gone))
		}
	}
	p.noticeBounds = bounds
	return toasts[:len(bounds)], buffer.Bytes()
}

// clipRect is the part of r inside a size-sized screen.
func clipRect(r domain.Rect, size domain.Size) domain.Rect {
	x0, y0 := max(r.X, 0), max(r.Y, 0)
	x1, y1 := min(r.X+r.Width, size.Cols), min(r.Y+r.Height, size.Rows)
	if x1 <= x0 || y1 <= y0 {
		return domain.Rect{}
	}
	return domain.Rect{X: x0, Y: y0, Width: x1 - x0, Height: y1 - y0}
}

// noticeDeadline is when the notice stack next changes on its own.
func (p *pickerController) noticeDeadline() (time.Time, bool) {
	if p == nil {
		return time.Time{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.notices.NextDeadline()
}

// pickerState is a consistent read of the controller's interactive state.
type pickerState struct {
	hasModel     bool
	query        string
	searchActive bool
	notices      []string
}

// state reads the interactive state under one lock.
func (p *pickerController) state() pickerState {
	p.mu.Lock()
	defer p.mu.Unlock()
	var state pickerState
	if p.loop != nil && p.loop.model != nil {
		state.hasModel = true
		state.query = p.loop.model.Query()
		state.searchActive = p.loop.model.SearchActive()
	}
	for _, toast := range p.notices.Visible(p.clock.Now()) {
		state.notices = append(state.notices, toast.Value.Message)
	}
	return state
}

// CursorKey reports the opaque key of the row under the cursor, or false when
// nothing qualifies. It is the selection displayed now; a commit decision is
// captured with TakeOp instead so a concurrent publication cannot move it.
func (p *pickerController) CursorKey() (string, bool) {
	if p == nil {
		return "", false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	key := p.loop.selectionKey(protocol.PickerActionNavigate)
	return key, key != ""
}

// Resolve revalidates the row displayed now and returns the exact broker
// stream request. A row the picker shows but does not admit an action still
// resolves, so committing an inspectable row yields a typed catalogue refusal
// (stale, incompatible, unavailable) instead of a generic no-selection. A
// refusal is bounded and is also surfaced as a notice.
//
// Resolve reads the mutable presentation model, so a concurrent ApplySnapshot
// can move the cursor between the caller's commit decision and this call. A
// driver that is committing a specific row must capture that row's key with
// the decision (TakeOp) and resolve it with ResolveCommit instead.
func (p *pickerController) Resolve(base pickerResolveBase) (ports.BrokerOpenStreamRequest, error) {
	if p == nil {
		return ports.BrokerOpenStreamRequest{}, pickerCatalogueError{Code: pickerCatalogueNoSelection, Text: "picker is not available"}
	}
	key, ok := p.displayedKey()
	if !ok {
		err := pickerCatalogueError{Code: pickerCatalogueNoSelection, Text: "no row is selected"}
		p.Notify(pickerRefusalNotice(err))
		return ports.BrokerOpenStreamRequest{}, err
	}
	request, _, err := p.ResolveCommit(key, base)
	return request, err
}

// ResolveCommit is the single commit path from a published row to an
// attachment target. It revalidates exactly the supplied catalogue key
// against the latest applied snapshot, in one catalogue transaction, and
// returns the exact broker stream request plus the tab the row names. The key
// captured atomically with the commit decision (see TakeOp) resolves the row
// the user committed even if the cursor has since moved. A refusal is bounded
// and is also surfaced as a notice.
func (p *pickerController) ResolveCommit(key string, base pickerResolveBase) (ports.BrokerOpenStreamRequest, attachmentTab, error) {
	if p == nil || p.catalogue == nil {
		err := pickerCatalogueError{Code: pickerCatalogueNoSelection, Text: "picker is not available"}
		if p != nil {
			p.Notify(pickerRefusalNotice(err))
		}
		return ports.BrokerOpenStreamRequest{}, attachmentTab{}, err
	}
	request, tab, err := p.catalogue.ResolveTarget(key, base)
	if err != nil {
		p.Notify(pickerRefusalNotice(err))
		return ports.BrokerOpenStreamRequest{}, attachmentTab{}, err
	}
	return request, tab, nil
}

// ResolveKill revalidates one kill key; a refusal is surfaced as a notice.
func (p *pickerController) ResolveKill(key string) (pickerKillTarget, error) {
	if p == nil || p.catalogue == nil {
		return pickerKillTarget{}, pickerCatalogueError{Code: pickerCatalogueNoSelection, Text: "picker is not available"}
	}
	target, err := p.catalogue.ResolveKill(key)
	if err != nil {
		p.Notify(pickerRefusalNotice(err))
		return pickerKillTarget{}, err
	}
	return target, nil
}

// ResolveRename revalidates one confirmed rename against the latest
// catalogue. A refusal is also surfaced as a notice.
func (p *pickerController) ResolveRename(key, to string) (pickerRenameTarget, error) {
	if p == nil || p.catalogue == nil {
		return pickerRenameTarget{}, pickerCatalogueError{Code: pickerCatalogueNoSelection, Text: "picker is not available"}
	}
	target, err := p.catalogue.ResolveRename(key, to)
	if err != nil {
		p.Notify(pickerRefusalNotice(err))
		return pickerRenameTarget{}, err
	}
	return target, nil
}

// ContentRequest reports a new scrollback search the Content tab needs.
func (p *pickerController) ContentRequest() (pickerusecase.ContentRequest, bool) {
	if p == nil {
		return pickerusecase.ContentRequest{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.loop == nil || p.loop.model == nil {
		return pickerusecase.ContentRequest{}, false
	}
	return p.loop.model.ContentRequest()
}

// ApplyContent shows one search answer. Each hit is resolved to the presented
// row of its tab, so opening it uses the ordinary commit path; a hit whose
// tab left the catalogue stays visible but cannot be opened.
func (p *pickerController) ApplyContent(generation uint64, result catalogue.ContentSearchResult, err error) bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.loop == nil || p.loop.model == nil {
		return false
	}
	if err != nil {
		return p.loop.model.ApplyContent(generation, nil, false, pickerContentErrorText(err))
	}
	hits := make([]pickerusecase.ContentHit, 0, len(result.Hits))
	for _, hit := range result.Hits {
		presented := ""
		if key, ok := p.catalogue.LocalTabKey(hit.LifecycleID, domain.TabStableID(hit.TabID)); ok {
			presented = p.loop.presentedKey(pickerCatalogueSourceID, key)
		}
		hits = append(hits, pickerusecase.ContentHit{Key: presented, Session: hit.Session, Tab: hit.Tab, Text: hit.Text})
	}
	return p.loop.model.ApplyContent(generation, hits, result.Partial, "")
}

// LocalRoute is the control route to the local daemon in the latest
// catalogue.
func (p *pickerController) LocalRoute() (BrokerOperationRoute, bool) {
	if p == nil || p.catalogue == nil {
		return BrokerOperationRoute{}, false
	}
	epoch := p.catalogue.Epoch()
	if epoch == 0 {
		return BrokerOperationRoute{}, false
	}
	return BrokerOperationRoute{Epoch: epoch, Destination: ports.BrokerEndpointFence{Local: true}}, true
}

// contentTabShown reports whether the Content tab is shown.
func (p *pickerController) contentTabShown() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.loop != nil && p.loop.model != nil && p.loop.model.Tab() == pickerusecase.TabContent
}

// pickerContentErrorText is the Content tab's one-line failure.
func pickerContentErrorText(err error) string {
	switch {
	case errors.Is(err, errPickerContentUnavailable),
		errors.Is(err, errPickerContentTooManyWords),
		errors.Is(err, errPickerContentUnsupported):
		return err.Error()
	case errors.Is(err, ErrBrokerOperationNotSent):
		return "search unavailable: daemon not reachable"
	default:
		return "search failed"
	}
}

// SetCurrent names the attachment the picker is about to be presented over
// (or none) and restarts the presentation, so a fresh picker opens with the
// cursor on that session's tab and no leftover search, exactly as each daemon
// interaction did on main.
func (p *pickerController) SetCurrent(current pickerCurrent) {
	if p == nil || p.catalogue == nil {
		return
	}
	p.catalogue.SetCurrent(current)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.catalogue.Epoch() == 0 {
		return
	}
	p.rememberSortLocked()
	p.loop = nil
	p.rebuildLocked()
	p.renderer.invalidate()
	p.noticeBounds = nil
}

// rememberSortLocked keeps the sort the user chose in the closing
// presentation for the next one.
func (p *pickerController) rememberSortLocked() {
	if sort, ok := p.loop.sortMode(); ok {
		p.sort = sort
	}
}

// pickerRefusalNotice is the notice for one resolution refusal.
func pickerRefusalNotice(err error) domain.Notification {
	text := err.Error()
	var typed pickerCatalogueError
	if errors.As(err, &typed) {
		text = typed.noticeText()
	}
	return domain.Notification{Code: domain.NoticeSessionUnavailable, Severity: domain.NoticeWarn, Message: text}
}

// displayedKey names the row under the cursor, whether or not it admits an
// action, and maps its presentation key back to the source identity.
func (p *pickerController) displayedKey() (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.loop.displayedKey()
}

func (p *pickerController) handleRead(data []byte) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.ownsInput {
		return false
	}
	if len(data) != 0 {
		data = append([]byte(nil), data...)
	}
	p.disarmFlushLocked()
	outcome, consumed := p.consumer.consume(terminalReadResult{data: data})
	if !consumed {
		return false
	}
	defer p.armFlushLocked()
	if outcome.interaction != pickerGeneration || outcome.generation != pickerGeneration {
		return true
	}
	if p.loop == nil {
		// Before a catalogue exists only an explicit interrupt is actionable.
		// Use decoded events so a pasted Ctrl-C is not mistaken for an exit.
		for _, event := range outcome.events {
			if event.kind == pickerEventKey && event.key == "Ctrl+C" {
				p.recordOpLocked(pickerOp{close: true, exit: true})
			}
		}
		return true
	}
	p.applyEventsLocked(outcome.events)
	return true
}

func (p *pickerController) rebuildLocked() {
	recent, grouped := p.catalogue.projections()
	revision := uint64(p.catalogue.Revision())
	snapshot := func() protocol.PickerSnapshot {
		return protocol.PickerSnapshot{
			InteractionID:  p.interaction,
			SourceID:       pickerCatalogueSourceID,
			SourceRevision: revision,
			Lines:          grouped.Lines,
			Cursor:         grouped.Cursor,
			Recent:         recent,
			Grouped:        grouped,
		}
	}
	if p.loop == nil {
		p.interaction++
		p.loop = pickerLoopFromSnapshot(snapshot(), protocol.PickerIntentNavigation, p.sort)
		return
	}
	p.loop.replaceLines(snapshot())
}

// offerDiagnosticsLocked notices each remote host transition that
// domain.RemoteHealthTransition deems worth one toast: a new failure or a
// recovery. Ordinary observation progress stays on the rows.
func (p *pickerController) offerDiagnosticsLocked() {
	current := make(map[string]domain.RemoteHealth)
	for _, host := range p.catalogue.remoteHealth() {
		prev, seen := p.hostHealth[host.key]
		next, event := domain.RemoteHealthTransition(prev, seen, host.health)
		current[host.key] = next
		if event != domain.RemoteHealthSilent {
			p.notifyLocked(pickerHostHealthNotice(host, event))
		}
	}
	p.hostHealth = current
}

// Notify shows one client-local notice. Notices about the same subject
// (domain.Notification.Subject) replace each other.
func (p *pickerController) Notify(n domain.Notification) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.notifyLocked(n)
	p.mu.Unlock()
}

func (p *pickerController) notifyLocked(n domain.Notification) {
	if n.Message == "" {
		return
	}
	p.notices.Push(p.clock.Now(), ui.QueuedToast[ui.Toast]{ID: n.Subject(), Duration: pickerNoticeLifetime, Value: ui.Toast{Message: n.Message, Severity: n.Severity, Anchor: domain.AnchorTopRight}})
}

// mergePickerOps accumulates two presentation decisions from one read. Close
// wins because it retires the interaction; commit and kill both remain.
func mergePickerOps(a, b pickerOp) pickerOp {
	return pickerOp{
		commit: a.commit || b.commit,
		kill:   a.kill || b.kill,
		close:  a.close || b.close,
		exit:   a.exit || b.exit,
	}
}

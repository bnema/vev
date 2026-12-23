package client

import (
	"fmt"
	"slices"

	renderer "bnema.dev/vev-vt"
	ansirenderer "bnema.dev/vev-vt/ansi"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/usecase/picker"
	"bnema.dev/vev/internal/usecase/ui"
)

// This file owns the client side of the picker interaction: source admission,
// local model ownership, and typed commit/cancel. It mirrors the
// inventoryRelay admission discipline (navigation_inventory.go) but never
// canonicalizes line order: picker order is semantically significant. The
// loop consumes terminal-pump records, never raw reads; commit sends a typed
// PickerSelection on the ordered control channel, never picker bytes toward
// the PTY.

// pickerInteraction tracks one picker namespace: the admitted interaction ID
// and the newest interaction this attachment retired. A retired interaction is
// never resurrected by a late snapshot.
type pickerInteraction struct {
	open        bool
	interaction uint64
	retired     uint64
	// intent is the intent the serving daemon published for this interaction.
	// Move intents present destination rows instead of navigation rows.
	intent protocol.PickerIntent
	// sourceRevisions tracks the newest admitted revision per source. Every
	// source publishes its own revision, so one source's refresh never
	// invalidates a selection displayed from another.
	sourceRevisions map[string]uint64
}

// setOpen starts or stops the interaction namespace. Superseding an open
// interaction retires it too: a late snapshot for the replaced ID must not
// take presentation back. Closing retires the namespace for good.
func (p *pickerInteraction) setOpen(open bool, interaction uint64) {
	if p == nil {
		return
	}
	if open && interaction != p.interaction && p.open && p.interaction > p.retired {
		p.retired = p.interaction
	}
	p.open = open
	if open && interaction != p.interaction {
		p.interaction = interaction
		p.sourceRevisions = make(map[string]uint64)
	}
	if !open && interaction > p.retired {
		p.retired = interaction
	}
	if !open {
		p.intent = 0
		p.sourceRevisions = nil
	}
}

// setIntent records the intent published with the offer that opened the
// interaction.
func (p *pickerInteraction) setIntent(interaction uint64, intent protocol.PickerIntent) {
	if p == nil || !p.open || p.interaction != interaction {
		return
	}
	p.intent = intent
}

// admitSnapshot validates one source publication against the open interaction
// and reports whether it carries a newer revision worth displaying. Retired
// interactions, foreign interactions, and older or duplicate source revisions
// discard.
func (p *pickerInteraction) admitSnapshot(snapshot protocol.PickerSnapshot, wantsEvent bool) bool {
	if p == nil {
		return false
	}
	if protocol.ValidatePickerSnapshot(snapshot) != nil {
		return false
	}
	if snapshot.InteractionID <= p.retired {
		return false
	}
	if !p.open || snapshot.InteractionID != p.interaction {
		return false
	}
	if snapshot.SourceRevision <= p.sourceRevisions[snapshot.SourceID] {
		return false
	}
	if wantsEvent && p.intent == 0 {
		// The offer carries the intent; a snapshot that arrives first is
		// still admitted so a lost offer cannot wedge the interaction.
	}
	p.sourceRevisions[snapshot.SourceID] = snapshot.SourceRevision
	return true
}

// pickerLoop owns one admitted *picker.Model plus the source publication it
// was built from. Cursor, search, and sort are local-only presentation;
// commit and cancel cross the wire as typed messages. The daemon revalidates
// the committed source revision and key, so the client never keeps a second
// copy of the row set.
type pickerLoop struct {
	model       *picker.Model
	interaction uint64
	intent      protocol.PickerIntent
	sources     map[string]protocol.PickerSnapshot
	order       []string
	rows        map[string]pickerRowIdentity
}

type pickerRowIdentity struct {
	sourceID       string
	sourceRevision uint64
	key            string
}

// pickerLoopFromSnapshot builds the local model from the first admitted source.
// Source-owned opaque keys are namespaced only inside the presentation model;
// commits translate them back to the exact source identity published on wire.
func pickerLoopFromSnapshot(snapshot protocol.PickerSnapshot, intent protocol.PickerIntent, sort picker.SortMode) *pickerLoop {
	snapshot = protocol.NormalizePickerSnapshot(snapshot)
	loop := &pickerLoop{interaction: snapshot.InteractionID, intent: intent, sources: make(map[string]protocol.PickerSnapshot)}
	loop.sources[snapshot.SourceID] = snapshot
	loop.order = append(loop.order, snapshot.SourceID)
	projection := pickerSnapshotProjection(snapshot, sort)
	cursor := projection.Cursor
	if cursor.Key != "" {
		cursor.Key = presentedPickerKey(snapshot.SourceID, cursor.Key)
	}
	loop.rebuild(cursor, sort)
	return loop
}

// replaceLines applies one source publication while retaining every other
// source. Independent source revisions therefore cannot invalidate each other.
func (l *pickerLoop) replaceLines(snapshot protocol.PickerSnapshot) {
	snapshot = protocol.NormalizePickerSnapshot(snapshot)
	if l == nil || l.model == nil || snapshot.InteractionID != l.interaction {
		return
	}
	if _, exists := l.sources[snapshot.SourceID]; !exists {
		l.order = append(l.order, snapshot.SourceID)
	}
	selectedKey := ""
	if selected, ok := l.model.Selected(); ok {
		selectedKey = selected.Key
	}
	l.sources[snapshot.SourceID] = snapshot
	l.rebuild(protocol.PickerCursor{Key: selectedKey, Index: -1}, l.model.SortMode(), true)
}

func (l *pickerLoop) rebuild(cursor protocol.PickerCursor, sort picker.SortMode, preserveEditor ...bool) {
	lines := make([]protocol.PickerLine, 0)
	rows := make(map[string]pickerRowIdentity)
	cursorKey := ""
	for _, sourceID := range l.order {
		snapshot, ok := l.sources[sourceID]
		if !ok {
			continue
		}
		projection := pickerSnapshotProjection(snapshot, sort)
		for index, published := range projection.Lines {
			line := published
			if line.Key != "" {
				presented := presentedPickerKey(sourceID, line.Key)
				rows[presented] = pickerRowIdentity{sourceID: sourceID, sourceRevision: snapshot.SourceRevision, key: line.Key}
				if presented == cursor.Key || cursor.Key == "" && sourceID == snapshot.SourceID && index == projection.Cursor.Index {
					cursorKey = presented
				}
				line.Key = presented
			}
			lines = append(lines, line)
		}
	}
	l.rows = rows
	modelCursor := protocol.PickerCursor{Key: cursorKey, Index: -1}
	if len(preserveEditor) != 0 && preserveEditor[0] && l.model != nil {
		l.model.ReplaceProjection(lines, modelCursor, sort)
		return
	}
	l.model = picker.New(lines, picker.Config{Intent: l.intent, Cursor: modelCursor, Sort: sort})
}

// toggleSort flips the local ordering between recency and grouped and reports
// whether the display changed.
func (l *pickerLoop) toggleSort() bool {
	if l == nil || l.model == nil {
		return false
	}
	next := picker.SortGrouped
	if l.model.SortMode() == picker.SortGrouped {
		next = picker.SortRecent
	}
	selected := protocol.PickerCursor{Index: -1}
	if line, ok := l.model.Selected(); ok {
		selected.Key = line.Key
	}
	l.rebuild(selected, next, true)
	return true
}

func pickerSnapshotProjection(snapshot protocol.PickerSnapshot, sort picker.SortMode) protocol.PickerProjection {
	if sort == picker.SortGrouped {
		return snapshot.Grouped
	}
	return snapshot.Recent
}

// selectedAction reports the action the displayed row authorises: navigation
// rows navigate, move rows move. The daemon publishes the bits, so the client
// never invents authority.
func (l *pickerLoop) selectedAction() (protocol.PickerAction, bool) {
	if l == nil || l.model == nil {
		return 0, false
	}
	line, ok := l.model.Selected()
	if !ok {
		return 0, false
	}
	switch {
	case line.Actions&protocol.PickerCanNavigate != 0:
		return protocol.PickerActionNavigate, true
	case line.Actions&protocol.PickerCanMove != 0:
		return protocol.PickerActionMove, true
	default:
		return 0, false
	}
}

// defaultPickerSort is the client-local initial ordering mode: sessions
// grouped under their host, local first.
func defaultPickerSort() picker.SortMode { return picker.SortGrouped }

// pickerPreviewSize is the viewport the modal can display for one terminal: the
// preview pane inside the shared picker geometry.
func pickerPreviewSize(terminal domain.Size) domain.Size {
	return picker.Size(picker.PreviewRect(terminal))
}

// emptyPickerPreview is the zero preview used until the daemon publishes one.
func emptyPickerPreview() picker.Preview { return picker.Preview{} }

// clampPreviewDimension bounds one requested viewport dimension.
func clampPreviewDimension(value int, maxValue uint16) uint16 {
	if value <= 0 {
		return 1
	}
	if value > int(maxValue) {
		return maxValue
	}
	return uint16(value)
}

// pickerRenderer encodes one picker frame to terminal bytes. It owns a
// dedicated ANSI renderer shadow (never the daemon output shadow): the
// client-picker frame is a local presentation overlay, not daemon output,
// so its bytes never enter the output ACK window.
type pickerRenderer struct {
	// glyphs is the client's resolved ui.glyphs set; zero draws Nerd Font.
	glyphs ui.GlyphSet
	// agents is the client's agents config; nil keeps the defaults.
	agents *domain.AgentsConfig
	// spinnerFrame is the Working spinner frame of the next render.
	spinnerFrame uint64
	// animating reports that the last frame drew an animating cell.
	animating bool
	// tick marks the next render as a spinner frame advance, which writes only
	// the cells that differ from prevFrame, the box drawn last.
	tick      bool
	prevFrame renderer.Frame
	// diffed reports that the last render was such a tick, and written holds
	// the cells it damaged.
	diffed       bool
	written      []ansirenderer.Damage
	renderer     *ansirenderer.Renderer
	profile      ansirenderer.ColorProfile
	renderStyles []picker.RenderStyles
	size         domain.Size
	// prevBounds is the box drawn last: when it moves or resizes, its previous
	// cells are blanked together with the new ones, and the rest of the screen
	// stays untouched.
	prevBounds *domain.Rect
	// primed records that the renderer shadow was seeded with the screen as it
	// is, so the first box is diffed against it instead of replacing the screen.
	primed bool
}

func newPickerRenderer(profile ansirenderer.ColorProfile) *pickerRenderer {
	return &pickerRenderer{profile: profile}
}

// render composes the loop model into terminal bytes for one display
// refresh. Previews arrive as source data (picker_preview.go) and are attached
// to the model by the caller; a full redraw every refresh keeps the shadow
// trivially consistent: the frame is small and modal, never a PTY stream.
// render composes one floating modal over the session: the picker never takes
// the whole screen. The box is resolved from the shared picker geometry, its
// inner content is rendered into that rectangle, and only the box's own cells
// are written, so the session stays visible around it until the daemon's
// authoritative repaint after the close.
func (r *pickerRenderer) render(loop *pickerLoop, size domain.Size, preview picker.Preview) []byte {
	if r == nil {
		return nil
	}
	tick := r.tick
	r.tick, r.animating, r.diffed = false, false, false
	if loop == nil || loop.model == nil {
		return nil
	}
	if size.Cols <= 0 || size.Rows <= 0 {
		return nil
	}
	if r.renderer == nil || r.size != size {
		r.renderer = ansirenderer.NewWithColorProfile(ansirenderer.Capabilities{}, r.profile)
		r.size = size
		// Keep prevBounds across a resize. The new renderer is primed with an
		// empty shadow below, so damaging the old rectangle explicitly clears
		// the part of the previous modal that remains visible at the new size.
		r.primed = false
	}
	// The picker is a floating box over a screen the client does not own: a
	// fresh renderer would repaint the whole terminal from its empty shadow and
	// wipe the session. Seed the shadow with the empty screen instead, without
	// emitting anything, so only the box's own cells are ever written.
	if !r.primed {
		if prepared, err := r.renderer.Prepare(renderer.NewFrame(size.Cols, size.Rows), nil, false); err == nil {
			prepared.Commit()
			r.primed = true
		}
	}
	presentation := picker.Modal.Resolve(size)
	base := renderer.NewFrame(size.Cols, size.Rows)
	border := renderer.DefaultStyle()
	border.Attrs |= renderer.AttrDim
	picker.Modal.CompositePresentation(base, presentation, border, renderer.DefaultStyle())
	styles := r.renderStyles
	if len(styles) == 0 && r.profile == ansirenderer.ColorProfileMonochrome {
		styles = []picker.RenderStyles{picker.DefaultRenderStyles(true)}
	}
	loop.model.SetStatusGlyphs(r.glyphs, r.agents)
	loop.model.SetSpinnerFrame(r.spinnerFrame)
	inner := loop.model.Render(picker.Size(presentation.Inner), preview, styles...)
	copyFrameRect(base, presentation.Inner, inner)
	r.animating = loop.model.SpinnerDrawn()

	// Only the box is written: the session stays on screen around it. A box
	// that moved (a resize, or a wider title) blanks the cells it used to own.
	var damage []ansirenderer.Damage
	if r.prevBounds != nil && *r.prevBounds != presentation.Bounds {
		damage = append(damage, damageRect(*r.prevBounds))
	}
	damage = append(damage, damageRect(presentation.Bounds))
	// A spinner tick over an unchanged box writes its changed cells alone.
	// Every other render rewrites the box, which also repairs the screen.
	diff := tick && r.prevBounds != nil && *r.prevBounds == presentation.Bounds &&
		r.prevFrame.Width == base.Width && r.prevFrame.Height == base.Height
	if diff {
		damage = changedCells(r.prevFrame, base, presentation.Bounds)
	}
	var data []byte
	// Empty damage would make the renderer diff whole screen rows, over the
	// session around the box, so an unchanged box draws nothing.
	if !diff || len(damage) != 0 {
		var err error
		if data, err = r.renderer.Draw(base, damage); err != nil {
			return nil
		}
	}
	r.prevFrame = base
	r.diffed, r.written = diff, damage
	bounds := presentation.Bounds
	r.prevBounds = &bounds
	return appendPickerCursor(data, loop.model, presentation.Inner)
}

// wroteOver reports that the last tick wrote a cell inside rect.
func (r *pickerRenderer) wroteOver(rect domain.Rect) bool {
	return slices.ContainsFunc(r.written, func(d ansirenderer.Damage) bool {
		return d.X < rect.X+rect.Width && rect.X < d.X+d.Width && d.Y < rect.Y+rect.Height && rect.Y < d.Y+d.Height
	})
}

// changedCells damages each horizontal run of cells inside bounds that differs
// between two frames of the same size.
func changedCells(old, next renderer.Frame, bounds domain.Rect) []ansirenderer.Damage {
	var damage []ansirenderer.Damage
	right, bottom := min(bounds.X+bounds.Width, next.Width), min(bounds.Y+bounds.Height, next.Height)
	for y := max(bounds.Y, 0); y < bottom; y++ {
		before, after := old.Row(y), next.Row(y)
		start := -1
		for x := max(bounds.X, 0); x <= right; x++ {
			changed := x < right && !before[x].Equal(after[x])
			switch {
			case changed && start < 0:
				start = x
			case !changed && start >= 0:
				damage = append(damage, damageRect(domain.Rect{X: start, Y: y, Width: x - start, Height: 1}))
				start = -1
			}
		}
	}
	return damage
}

// CursorHide hides the terminal cursor. The picker shows it only at a focused
// input line's caret, so any presentation replacing the picker hides it.
const CursorHide = "\x1b[?25l"

// appendPickerCursor shows the terminal cursor at the focused input line's
// caret, or hides it. The daemon's next full repaint after the picker closes
// restores the session's own cursor.
func appendPickerCursor(data []byte, model *picker.Model, inner domain.Rect) []byte {
	x, y, ok := model.Caret(picker.Size(inner))
	if !ok {
		return append(data, CursorHide...)
	}
	return append(data, fmt.Sprintf("\x1b[%d;%dH\x1b[?25h", inner.Y+y+1, inner.X+x+1)...)
}

// invalidate forgets everything the renderer believes is on screen. The next
// render re-primes an empty shadow and writes the whole box again: someone
// else (an attachment's output or its authoritative repaint) owned the
// terminal since the last picker frame, so a diff against the old shadow would
// leave parts of the box missing.
func (r *pickerRenderer) invalidate() {
	if r == nil {
		return
	}
	r.renderer = nil
	r.tick, r.diffed = false, false
	r.primed = false
	r.prevBounds = nil
}

// damageRect is the damage one rectangle of a composed frame produces.
func damageRect(rect domain.Rect) ansirenderer.Damage {
	return ansirenderer.Damage{
		Kind: renderer.DamageText,
		X:    rect.X, Y: rect.Y,
		Width: rect.Width, Height: rect.Height, Count: 1,
	}
}

// copyFrameRect blits src into dst at the target rectangle, clipped to both.
func copyFrameRect(dst renderer.Frame, target domain.Rect, src renderer.Frame) {
	left := max(target.X, 0)
	top := max(target.Y, 0)
	right := min(target.X+target.Width, dst.Width)
	bottom := min(target.Y+target.Height, dst.Height)
	if left >= right || top >= bottom {
		return
	}
	sourceX := left - target.X
	sourceY := top - target.Y
	width := min(right-left, src.Width-sourceX)
	height := min(bottom-top, src.Height-sourceY)
	if width <= 0 || height <= 0 {
		return
	}
	for y := range height {
		for x := range width {
			dst.Set(left+x, top+y, src.Cell(sourceX+x, sourceY+y))
		}
	}
}

// selection builds the typed selection for the row under the cursor at the
// displayed source revision. Zero picker bytes travel toward the PTY: the
// opaque key plus revision ride a PickerSelection on the ordered control
// channel and the owning source resolves them. A kill additionally requires
// the row to authorise destruction, so the source can verify it again.
func (l *pickerLoop) selection(action protocol.PickerAction, causeActionID uint64) (protocol.PickerSelection, bool) {
	if l == nil || l.model == nil {
		return protocol.PickerSelection{}, false
	}
	line, ok := l.model.Selected()
	if !ok || (action == protocol.PickerActionKill && line.Actions&protocol.PickerCanKill == 0) {
		return protocol.PickerSelection{}, false
	}
	identity, ok := l.rows[line.Key]
	if !ok {
		return protocol.PickerSelection{}, false
	}
	selection := protocol.PickerSelection{
		CauseActionID: causeActionID, InteractionID: l.interaction,
		SourceID: identity.sourceID, SourceRevision: identity.sourceRevision,
		Key: identity.key, Action: action,
	}
	if protocol.ValidatePickerSelection(selection) != nil {
		return protocol.PickerSelection{}, false
	}
	return selection, true
}

// presentedKey is the presented row key of one source's row key.
func (l *pickerLoop) presentedKey(sourceID, key string) string {
	return presentedPickerKey(sourceID, key)
}

// presentedPickerKey namespaces a source row key: the source ID is length
// prefixed so no two sources can produce the same presented key.
func presentedPickerKey(sourceID, key string) string {
	return fmt.Sprintf("%d:%s:%s", len(sourceID), sourceID, key)
}

// sourceKey translates one presented row key back to its source key, or the
// empty string when the row is gone.
func (l *pickerLoop) sourceKey(presented string) string {
	if l == nil || presented == "" {
		return ""
	}
	return l.rows[presented].key
}

// selectionKey returns the source key a selection of action would carry, or
// the empty string when the cursor row does not admit it.
func (l *pickerLoop) selectionKey(action protocol.PickerAction) string {
	selection, ok := l.selection(action, 0)
	if !ok {
		return ""
	}
	return selection.Key
}

// displayedKey names the source key of the row under the cursor, whether or
// not it admits an action.
func (l *pickerLoop) displayedKey() (string, bool) {
	if l == nil || l.model == nil {
		return "", false
	}
	line, ok := l.model.Cursor()
	if !ok {
		return "", false
	}
	identity, ok := l.rows[line.Key]
	return identity.key, ok
}

// sortMode reports the loop's current ordering, or ok=false without a model.
func (l *pickerLoop) sortMode() (picker.SortMode, bool) {
	if l == nil || l.model == nil {
		return 0, false
	}
	return l.model.SortMode(), true
}

// pickerInputBatch is one decoded batch: ordered input events.
type pickerInputBatch struct {
	events []pickerEvent
}

// pickerConsumeOutcome is one decoded operation reported by the stdin
// pump to the attach loop. The pump decodes and identifies; the attach
// loop is the only writer of the picker model, so the outcome carries the
// ordered events and their interaction identity, never a mutation or a
// message. actionID echoes the admitted record so the loop completes the
// right ui-driver action.
type pickerConsumeOutcome struct {
	consumed    bool
	actionID    uint64
	generation  uint64
	interaction uint64
	events      []pickerEvent
}

// acceptOutcome reports whether this operation still belongs to the
// interaction the attachment currently presents. Retired generations and
// interactions drop.
func (o pickerConsumeOutcome) acceptOutcome(interaction, generation uint64) bool {
	return o.consumed && o.interaction != 0 && o.interaction == interaction && o.generation == generation
}

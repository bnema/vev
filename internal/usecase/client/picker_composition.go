package client

import (
	"time"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
	"bnema.dev/vev/internal/usecase/keys/kittykey"
	pickerusecase "bnema.dev/vev/internal/usecase/picker"
	"bnema.dev/vev/internal/usecase/ui"
)

// Picker is the composition seam over the client-owned picker.
//
// A composition must construct one picker with NewPicker, assign it once to
// SupervisorConfig.Picker, and paint the bytes returned by Render and
// RenderNotice. Its zero value is inert so optional composition remains safe,
// but it does not provide a working picker.
//
// The remaining exported methods are the supervisor contract: ApplySnapshot,
// TakeOp, ResolveKey, SetOwnsInput, OpsReady, and ConsumeTerminalRead. A
// composition must never drive those methods itself.
// Doing so can violate the supervisor's single-reader and single-input-owner
// invariants or consume a pending user decision before the supervisor handles
// it.
//
// Painting is allowed only while PickerPresentation reports true: the plain
// picker, or the picker overlay over a live attachment whose output the
// attachment foreground suppresses while the overlay is open. In
// particular, PresentConnecting is not safe: once the attachment foreground is
// admitted it owns the same terminal writer before MarkAttached or the initial
// publication. Nothing serializes picker painting with that foreground.
// The picker deliberately neither owns a terminal writer nor consumes the
// terminal resize channel; the composition supplies its current geometry when
// rendering.
type Picker struct {
	controller *pickerController
}

// Picker is the supervisor's picker seam: the value assigned to
// SupervisorConfig.Picker.
var (
	_ pickerHost         = (*Picker)(nil)
	_ pickerRenameHost   = (*Picker)(nil)
	_ pickerContentHost  = (*Picker)(nil)
	_ pickerKillResolver = (*Picker)(nil)
	_ pickerAnimator     = (*Picker)(nil)
	_ pickerBrokerLoss   = (*Picker)(nil)
)

// PickerPresentation reports whether composition-owned picker bytes may be
// written for state. This is intentionally narrower than "not attached": an
// admitted foreground can write while the public presentation is still
// PresentConnecting.
func PickerPresentation(state State) bool {
	return state.Presentation == PresentPicker || state.Presentation == PresentAttachedPicker
}

// NewPicker composes one client-owned picker. A nil clock uses the system
// clock, and a zero freshness uses the catalogue default. color is the
// terminal's detected color capability (AttachmentEnvironment.Color); the
// picker renders indexed colors without it.
func NewPicker(clock ports.Clock, freshness time.Duration, color terminalcap.ColorCapabilities) *Picker {
	return &Picker{controller: newPickerController(clock, freshness, color)}
}

// SetGlyphs selects the client's resolved ui.glyphs set. Call it before the
// picker first renders.
func (p *Picker) SetGlyphs(glyphs ui.GlyphSet) {
	p.controller.mu.Lock()
	p.controller.renderer.glyphs = glyphs
	p.controller.mu.Unlock()
}

// SetAgents selects the client's agents config; nil keeps the defaults. Call
// it before the picker first renders.
func (p *Picker) SetAgents(agents *domain.AgentsConfig) {
	p.controller.mu.Lock()
	p.controller.renderer.agents = agents
	p.controller.mu.Unlock()
}

// ApplySnapshot forwards a broker publication to the supervisor-owned picker.
func (p *Picker) ApplySnapshot(snapshot ports.BrokerSnapshot) {
	if p == nil || p.controller == nil {
		return
	}
	p.controller.ApplySnapshot(snapshot)
}

// TakeOp returns and clears the pending picker operation for the supervisor.
func (p *Picker) TakeOp() (pickerOp, string) {
	if p == nil || p.controller == nil {
		return pickerOp{}, ""
	}
	return p.controller.TakeOp()
}

// ResolveCommit resolves a committed key plus the exact tab it names.
func (p *Picker) ResolveCommit(key string, base pickerResolveBase) (ports.BrokerOpenStreamRequest, attachmentTab, error) {
	if p == nil || p.controller == nil {
		return (*pickerController)(nil).ResolveCommit(key, base)
	}
	return p.controller.ResolveCommit(key, base)
}

// ResolveKill revalidates one kill key for the supervisor.
func (p *Picker) ResolveKill(key string) (pickerKillTarget, error) {
	if p == nil || p.controller == nil {
		return (*pickerController)(nil).ResolveKill(key)
	}
	return p.controller.ResolveKill(key)
}

// TakeRename returns and clears the newest confirmed rename.
func (p *Picker) TakeRename() (pickerRename, bool) {
	if p == nil || p.controller == nil {
		return pickerRename{}, false
	}
	return p.controller.TakeRename()
}

// ResolveRename revalidates one confirmed rename for the supervisor.
func (p *Picker) ResolveRename(key, to string) (pickerRenameTarget, error) {
	if p == nil || p.controller == nil {
		return (*pickerController)(nil).ResolveRename(key, to)
	}
	return p.controller.ResolveRename(key, to)
}

// ContentRequest reports a new scrollback search the Content tab needs.
func (p *Picker) ContentRequest() (pickerusecase.ContentRequest, bool) {
	if p == nil || p.controller == nil {
		return pickerusecase.ContentRequest{}, false
	}
	return p.controller.ContentRequest()
}

// ApplyContent shows one scrollback search answer.
func (p *Picker) ApplyContent(generation uint64, result catalogue.ContentSearchResult, err error) bool {
	if p == nil || p.controller == nil {
		return false
	}
	return p.controller.ApplyContent(generation, result, err)
}

// LocalRoute is the control route to the local daemon.
func (p *Picker) LocalRoute() (BrokerOperationRoute, bool) {
	if p == nil || p.controller == nil {
		return BrokerOperationRoute{}, false
	}
	return p.controller.LocalRoute()
}

// SetCurrent names the attachment the picker is presented over.
func (p *Picker) SetCurrent(current pickerCurrent) {
	if p != nil && p.controller != nil {
		p.controller.SetCurrent(current)
	}
}

// PreviewRequest names the selected row's preview route and viewport.
func (p *Picker) PreviewRequest(size domain.Size) (ports.BrokerPreviewRoute, protocol.RemotePreviewRequest, bool) {
	if p == nil || p.controller == nil {
		return ports.BrokerPreviewRoute{}, protocol.RemotePreviewRequest{}, false
	}
	return p.controller.PreviewRequest(size)
}

func (p *Picker) SetPreview(preview protocol.RemotePreview, state previewState) {
	if p != nil && p.controller != nil {
		p.controller.SetPreview(preview, state)
	}
}

func (p *Picker) ClearPreview() {
	if p != nil && p.controller != nil {
		p.controller.ClearPreview()
	}
}

// SetOwnsInput updates picker input ownership at an attachment boundary.
func (p *Picker) SetOwnsInput(owns bool) {
	if p == nil || p.controller == nil {
		return
	}
	p.controller.SetOwnsInput(owns)
}

// Notify shows one bounded client-local notice on the picker.
func (p *Picker) Notify(n domain.Notification) {
	if p != nil && p.controller != nil {
		p.controller.Notify(n)
	}
}

func (p *Picker) noticeDeadline() (time.Time, bool) {
	if p == nil || p.controller == nil {
		return time.Time{}, false
	}
	return p.controller.noticeDeadline()
}

// spinnerVisible reports that the frame drawn last holds an animating cell.
func (p *Picker) spinnerVisible() bool {
	if p == nil || p.controller == nil {
		return false
	}
	p.controller.mu.Lock()
	defer p.controller.mu.Unlock()
	return p.controller.renderer.animating
}

// advanceSpinner moves to the next spinner frame; the next Render writes only
// what that changed.
func (p *Picker) advanceSpinner() {
	if p == nil || p.controller == nil {
		return
	}
	p.controller.mu.Lock()
	defer p.controller.mu.Unlock()
	p.controller.renderer.spinnerFrame++
	p.controller.renderer.tick = true
}

// brokerLost removes agent activity from the rows until the next publication.
func (p *Picker) brokerLost() {
	if p == nil || p.controller == nil {
		return
	}
	p.controller.catalogue.dropAgentActivity()
	p.controller.mu.Lock()
	defer p.controller.mu.Unlock()
	// The frame on screen may not be redrawn: nothing in it animates anymore.
	p.controller.renderer.animating = false
	if p.controller.catalogue.Epoch() != 0 {
		p.controller.rebuildLocked()
	}
}

// invalidatePresentation forces the next frame to redraw the whole box.
func (p *Picker) invalidatePresentation() {
	if p != nil && p.controller != nil {
		p.controller.invalidatePresentation()
	}
}

// OpsReady returns the supervisor's coalescing operation wake channel.
func (p *Picker) OpsReady() <-chan struct{} {
	if p == nil || p.controller == nil {
		return nil
	}
	return p.controller.OpsReady()
}

// ConsumeTerminalRead lets the supervisor offer one read to the picker.
func (p *Picker) ConsumeTerminalRead(data []byte) bool {
	if p == nil || p.controller == nil {
		return false
	}
	// The picker decodes legacy keys; kitty keyboard sequences are
	// translated back before it sees them.
	return p.controller.ConsumeTerminalRead(kittykey.Translate(data, 0))
}

// Render returns the current picker frame for size, or nil when no catalogue
// has been applied yet. A composition paints this payload when Render is
// invoked and the reported presentation is PresentPicker.
func (p *Picker) Render(size domain.Size) []byte {
	if p == nil || p.controller == nil {
		return nil
	}
	return p.controller.Render(size)
}

// RenderNotice returns the notice stack for size, including blanks for boxes
// that went away, or nil when nothing changes on screen. A composition paints
// it after the picker frame only while the supervisor reports PresentPicker.
func (p *Picker) RenderNotice(size domain.Size) []byte {
	if p == nil || p.controller == nil {
		return nil
	}
	return p.controller.RenderNotice(size)
}

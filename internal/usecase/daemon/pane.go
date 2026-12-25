package daemon

import (
	"context"
	"sync"
	"sync/atomic"

	"bnema.dev/libnefer/mux/layout"
	vt "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
)

// paneProcessLifetime owns the context passed to PTYFactory.Open. Its daemon
// parent lets an installed pane move between sessions without changing process
// lifetime. Temporary opening parents bound an unpublished Open; publish
// atomically detaches those parents before transferring cancellation to pane.
type paneProcessLifetime struct {
	ctx    context.Context
	cancel context.CancelFunc

	mu             sync.Mutex
	opening        bool
	openingParents []context.Context
	stopOpening    []func() bool
}

func (d *Daemon) newPaneProcessLifetime(openingParents ...context.Context) *paneProcessLifetime {
	parent := d.paneProcessCtx
	if parent == nil {
		parent = context.Background()
	}
	ctx, rawCancel := context.WithCancel(parent)
	var cancelOnce sync.Once
	lifetime := &paneProcessLifetime{
		ctx:            ctx,
		cancel:         func() { cancelOnce.Do(rawCancel) },
		opening:        true,
		openingParents: append([]context.Context(nil), openingParents...),
	}
	for _, openingParent := range lifetime.openingParents {
		if openingParent == nil {
			continue
		}
		lifetime.stopOpening = append(lifetime.stopOpening, context.AfterFunc(openingParent, func() {
			lifetime.mu.Lock()
			if lifetime.opening {
				lifetime.cancel()
			}
			lifetime.mu.Unlock()
		}))
	}
	return lifetime
}

// publish transfers a successfully opened process to p. A cancellation that
// wins before this call prevents publication; one that starts afterward no
// longer belongs to the source session or tab.
func (l *paneProcessLifetime) publish(p *pane) bool {
	if l == nil || p == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, parent := range l.openingParents {
		if parent != nil && parent.Err() != nil {
			l.opening = false
			l.stopOpeningParentsLocked()
			l.cancel()
			return false
		}
	}
	if l.ctx.Err() != nil {
		l.opening = false
		l.stopOpeningParentsLocked()
		l.cancel()
		return false
	}
	l.opening = false
	l.stopOpeningParentsLocked()
	p.ctx = l.ctx
	p.cancel = l.cancel
	return true
}

func (l *paneProcessLifetime) abort() {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.opening = false
	l.stopOpeningParentsLocked()
	l.cancel()
	l.mu.Unlock()
}

func (l *paneProcessLifetime) stopOpeningParentsLocked() {
	for _, stop := range l.stopOpening {
		stop()
	}
	l.stopOpening = nil
	l.openingParents = nil
}

// pane owns one PTY and its terminal screen state.
// Lock order when multiple locks are held is:
// attachedClient.sendMu > Daemon.mu > session.mu > tab.mu > pane.mu.
// The PTY reader takes only pane.mu, so child output never waits on client IO.
type pane struct {
	id       layout.PaneID
	stableID string
	pty      ports.PTY
	mu       sync.Mutex // guards screen, history, syncGen, rect, geometry, graphics scene geometry, resize state, PTY side effects, title, clipboard sends, and owner publication
	owner    atomic.Pointer[paneOwner]
	// ownerGeneration is advanced only while mu is held. Readers consume the
	// generation through the immutable owner pointer above.
	ownerGeneration uint64
	resizeMu        sync.Mutex // serializes PTY resizes without holding mu
	screen          *vt.Screen
	history         *vt.History
	syncGen         uint64
	rect            domain.Rect
	geometry        domain.Geometry
	// graphicsCoordinateGeometry is the pixel-to-cell unit basis of the current
	// non-empty placement scene. Resizing the attachment changes screen geometry
	// but must not reinterpret coordinates retained by that scene.
	graphicsCoordinateGeometry domain.Geometry
	// graphicsPlacementScene is meaningful only with the coordinate geometry
	// above and records whether that frozen basis currently owns placements.
	graphicsPlacementScene bool
	// resizeApplying gates VT parsing across PTY.Resize. The reader continues
	// draining into resizePending so output is replayed against the target (or
	// retained old) screen only after apply resolves.
	resizeApplying   bool
	resizeRetry      bool // PTY resize failed for the committed rectangle; retry on the next accepted plan.
	resizePending    []byte
	ptyResponses     []byte
	ptyClipboards    []string
	clipboardSends   clipboardSends
	ptyAttention     bool
	ptyBell          bool             // a BEL since the last effects drain; see pendingBell
	popupGeometry    floatingGeometry // last geometry committed after a successful floating resize
	title            paneTitleState
	ctx              context.Context
	cancel           context.CancelFunc
	processCloseOnce sync.Once
	// stopFacts is what a daemon stop read from this pane's processes before
	// ending them; nil until then. Guarded by mu.
	stopFacts *paneProcessFacts
	// onExit is set before the reader starts and never changed. Floating panes
	// use it to reap their independent slot without touching the layout tree.
	onExit func()
	// prestarted marks a floating spare whose reader runs before any owner is
	// published, so terminal queries from a starting shell are answered.
	// Set before the reader starts and never changed.
	prestarted bool
	// spareExited records that a prestarted spare's reader ended, so a claim
	// racing that exit still reaps the slot it installed.
	spareExited atomic.Bool
	// activitySeq counts PTY reads for agent activity coalescing;
	// activityDirty is set while a scan of this pane is queued. Both are
	// lock-free so the reader never waits on the activity scheduler.
	activitySeq   atomic.Uint64
	activityDirty atomic.Bool
	// agentOwned is set by the activity scheduler while it tracks an
	// identified agent in this pane. The agent indicator then owns the
	// tab's attention cell, so a terminal BEL (agents ring one per turn)
	// is deferred to the scheduler through pendingBell. A BEL before
	// identification still rings.
	agentOwned atomic.Bool
	// pendingBell is set by the PTY path for a BEL from an agent-owned
	// pane. The scheduler alone clears it once the turn settles: a Done or
	// Blocked publish replaces the bell, any other settled state rings it.
	pendingBell atomic.Bool
}

func closePaneProcess(p *pane) {
	if p == nil {
		return
	}
	p.processCloseOnce.Do(func() {
		// Revocation shares pane.mu with VT parsing and owner publication, so no
		// effect lease remains current once terminal teardown begins.
		p.mu.Lock()
		p.clearOwnerLocked()
		p.mu.Unlock()
		if p.cancel != nil {
			p.cancel()
		}
		if p.pty != nil {
			_ = p.pty.Close()
		}
	})
}

func newPane(id layout.PaneID, pty ports.PTY, sz domain.Size) *pane {
	return newPaneWithStableID(id, fallbackStableID("p"), pty, sz)
}

func newPaneWithStableID(id layout.PaneID, stableID string, pty ports.PTY, sz domain.Size) *pane {
	return newPaneWithStableIDAndTitle(id, stableID, pty, sz, defaultShellTitle, historyConfigFor(domain.DefaultScrollbackConfig()))
}

func newPaneWithStableIDAndTitle(id layout.PaneID, stableID string, pty ports.PTY, sz domain.Size, title string, historyConfig vt.HistoryConfig) *pane {
	screen := vt.NewScreenWithHistory(sz.Cols, sz.Rows, historyConfig)
	return &pane{
		id:       id,
		stableID: stableID,
		pty:      pty,
		screen:   screen,
		history:  screen.History(),
		rect:     domain.Rect{Width: sz.Cols, Height: sz.Rows},
		title:    paneTitleState{displayFallback: title},
	}
}

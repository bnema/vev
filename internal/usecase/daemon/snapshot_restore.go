package daemon

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math"

	"bnema.dev/libnefer/mux/layout"
	snapcodec "bnema.dev/libnefer/mux/snapshot"
	vt "bnema.dev/libnefer/vt"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/protocol"
)

func (d *Daemon) closeRestoreDone() {
	d.mu.Lock()
	for name, entry := range d.inactive {
		if entry.restoreDone == nil {
			continue
		}
		select {
		case <-entry.restoreDone:
			continue
		default:
		}
		entry.state = protocol.SessionBroken
		if entry.record.DegradedReason == "" {
			entry.record.DegradedReason = "restore unavailable"
		}
		d.inactive[name] = entry
		closeRuntimeRestoreDoneLocked(entry.restoreDone)
	}
	d.mu.Unlock()
	d.restoreOnce.Do(func() { close(d.restoreDone) })
}

// startSnapshotRestoration launches catalogue-driven restoration as a durable
// writer. Restoration reconciles committed checkpoints, so lifecycle ownership
// must outlive it exactly as it outlives the snapshot and maintenance workers. The completion
// channel is registered before the goroutine starts, so shutdown can never
// begin waiting while this writer is still unregistered.
func (d *Daemon) startSnapshotRestoration() {
	if d == nil {
		return
	}
	d.snapshots.mu.Lock()
	if d.snapshots.restoreWorkerDone != nil {
		d.snapshots.mu.Unlock()
		return
	}
	done := make(chan struct{})
	d.snapshots.restoreWorkerDone = done
	d.snapshots.mu.Unlock()
	d.sessWg.Go(func() {
		defer close(done)
		d.restoreSnapshots(d.serveCtx)
	})
}

func (d *Daemon) restoreSnapshots(ctx context.Context) {
	if d == nil {
		return
	}
	defer d.logStartupRecoveryCounts(0)
	defer d.closeRestoreDone()
	if ns := d.noticeStore; ns != nil {
		claimed, err := ns.Claim()
		if err != nil {
			d.log.Warn("claiming pending notices failed", "err", err)
		} else {
			for _, n := range claimed {
				d.notices.record(n)
				d.notices.queueGlobal(n)
			}
			// Do not discard the claim until every notice has been recorded and
			// queued. An Ack failure is safe: the claim is replayed at startup.
			if err := ns.Ack(); err != nil {
				d.log.Warn("acknowledging pending notices failed", "err", err)
			}
		}
	}
	if !d.snapsEnabled {
		return
	}
	if d.snapshotRepository != nil {
		d.restoreIncrementalSnapshots(ctx)
	}

}

func validateRestoreSessionSnapshot(snap checkpointSession) error {
	if len(snap.Tabs) == 0 {
		if snap.Active != 0 {
			return fmt.Errorf("snapshot: active tab out of range")
		}
	} else if int(snap.Active) >= len(snap.Tabs) {
		return fmt.Errorf("snapshot: active tab out of range")
	}
	if snap.Name == "" {
		return fmt.Errorf("snapshot: empty session name")
	}
	if snap.CreatedAt > math.MaxInt64 {
		return fmt.Errorf("snapshot: created_at overflows int64")
	}
	return nil
}

// restoreSession owns the restored tabs until registration succeeds. Every
// unsuccessful path closes their PTYs and cancels their shared session context.
func (d *Daemon) restoreSession(ctx context.Context, snap checkpointSession, repositoryGeneration uint64, checkpoint domain.CheckpointRef, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateRestoreSessionSnapshot(snap); err != nil {
		return err
	}
	if d.restoredSessionAlreadyExists(snap.Name) {
		return nil
	}

	parent := d.serveCtx
	if parent == nil {
		parent = context.Background()
	}
	sctx, cancel := context.WithCancel(parent)
	opened, live, err := d.restoreSnapshotTabs(ctx, sctx, snap)
	if err != nil {
		cancel()
		return err
	}
	if len(opened) == 0 {
		cancel()
		return nil
	}
	ownsOpened := true
	defer func() {
		if ownsOpened {
			closeRestoredTabs(opened)
			cancel()
		}
	}()

	sess := d.newRestoredSession(snap, sctx, cancel, opened, live)
	// The loaded manifest is the repository head for this name. Future dirty
	// checkpoints must continue from it rather than reuse generation one.
	sess.snapshotPublishedGeneration = repositoryGeneration
	sess.snapshotPublishedCheckpoint = &checkpoint
	registered, err := d.persistAndRegisterRestoredSession(ctx, sess, epoch)
	if err != nil || !registered {
		return err
	}
	ownsOpened = false
	for _, tb := range opened {
		d.startTabGoroutines(sess, tb)
	}
	return nil
}

func (d *Daemon) restoredSessionAlreadyExists(name string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closing || d.findByNameLocked(name) != nil
}

// restoreSnapshotTabs opens the panes of snap and returns the live state
// published for them, which the restored session keeps.
func (d *Daemon) restoreSnapshotTabs(ctx, sctx context.Context, snap checkpointSession) ([]*tab, liveState, error) {
	// Restore runs before client Hello. Pane terminal identity is stable and does
	// not depend on the daemon's startup environment.
	restoreEnv := copyEnvironment(d.baseEnv)
	live := d.publishLive(d.restoredSessionIncarnation(snap.Name), restoreEnv)
	restoreEnv = live.apply(restoreEnv)
	restore := restoreLaunch{sessionName: snap.Name, env: restoreEnv, live: live, allowlist: d.restoreProcessAllowlistSnapshot()}
	stoppedTabNames := d.restoredSessionTabNames(snap.Name)
	opened := make([]*tab, 0, len(snap.Tabs))
	for index, tabSnap := range snap.Tabs {
		if err := ctx.Err(); err != nil {
			closeRestoredTabs(opened)
			return nil, liveState{}, err
		}
		tabName := ""
		if index < len(stoppedTabNames) {
			tabName = stoppedTabNames[index]
		}
		tb, err := d.restoreSnapshotTab(ctx, sctx, restore, tabName, tabSnap)
		if err != nil {
			closeRestoredTabs(opened)
			return nil, liveState{}, err
		}
		opened = append(opened, tb)
	}
	return opened, live, nil
}

// closeRestoredTabs releases every PTY and pane context still owned by a
// failed restore. Registered sessions transfer this ownership to the daemon.
func closeRestoredTabs(tabs []*tab) {
	for _, tb := range tabs {
		tb.closeAllPanes()
	}
}

func (d *Daemon) restoredSessionIncarnation(name string) domain.IncarnationID {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.inactive[name].incarnation
}

func (d *Daemon) restoredSessionTabNames(name string) []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.inactive[name].tabNames...)
}

// restoreLaunch is what every pane restored for one session shares.
type restoreLaunch struct {
	sessionName string
	env         []string
	live        liveState
	allowlist   map[string]struct{}
}

func (d *Daemon) restoreSnapshotTab(ctx, sctx context.Context, restore restoreLaunch, tabName string, tabSnap checkpointTab) (*tab, error) {
	tbSize := domain.Size{Cols: int(tabSnap.Cols), Rows: int(tabSnap.Rows)}
	if !tbSize.Valid() {
		return nil, fmt.Errorf("snapshot: invalid tab size")
	}
	placements, ok := layout.Solve(tabSnap.Tree.Root, domain.Rect{Width: tbSize.Cols, Height: tbSize.Rows}, paneMetrics)
	if !ok {
		return nil, fmt.Errorf("snapshot: unsolvable layout")
	}
	placementByPane := make(map[layout.PaneID]domain.Rect, len(placements))
	for _, placement := range placements {
		placementByPane[placement.ID] = placement.Content
	}
	tabStableID := tabSnap.StableID
	if tabStableID == "" {
		var err error
		tabStableID, err = newStableID("t")
		if err != nil {
			return nil, fmt.Errorf("snapshot: generating tab identity: %w", err)
		}
	}
	tb := &tab{stableID: tabStableID, name: tabName, tree: tabSnap.Tree.Clone(), panes: make(map[layout.PaneID]*pane, len(tabSnap.Panes)), nextPaneID: int(tabSnap.NextPaneID), size: tbSize}
	if tb.nextPaneID <= 0 {
		tb.nextPaneID = 1
	}
	tb.ctx, tb.cancel = context.WithCancel(sctx)
	for _, paneSnap := range tabSnap.Panes {
		if err := ctx.Err(); err != nil {
			tb.closeAllPanes()
			return nil, err
		}
		contentRect, ok := placementByPane[paneSnap.ID]
		if !ok {
			tb.closeAllPanes()
			return nil, fmt.Errorf("snapshot: missing pane placement")
		}
		p, err := d.restoreSnapshotPane(ctx, tb.ctx, restore, tabStableID, paneSnap, contentRect, tbSize)
		if err != nil {
			tb.closeAllPanes()
			return nil, err
		}
		tb.panes[paneSnap.ID] = p
	}
	return tb, nil
}

func (d *Daemon) restoreSnapshotPane(ctx, tabCtx context.Context, restore restoreLaunch, tabStableID string, paneSnap checkpointPane, contentRect domain.Rect, tabSize domain.Size) (*pane, error) {
	paneStableID := paneSnap.StableID
	if paneStableID == "" {
		var err error
		paneStableID, err = newStableID("p")
		if err != nil {
			return nil, fmt.Errorf("snapshot: generating pane identity: %w", err)
		}
	}
	launch, childEnv := d.paneLaunch(restore.env, restore.live, restore.sessionName, tabStableID, paneStableID)
	lifetime := d.newPaneProcessLifetime(ctx, tabCtx)
	ptyGeometry := domain.Geometry{Size: restorePTYSize(contentRect, tabSize)}
	pty, err := d.ptys.Open(lifetime.ctx, launch.command, launch.args, childEnv, paneSnap.Cwd, ptyGeometry)
	if err != nil {
		lifetime.abort()
		if pty != nil {
			_ = pty.Close()
		}
		return nil, err
	}
	p := newPaneWithStableIDAndTitle(paneSnap.ID, paneStableID, pty, ptyGeometry.Size, launch.title, d.currentHistoryConfig())
	if !lifetime.publish(p) {
		_ = pty.Close()
		return nil, lifetime.ctx.Err()
	}
	p.rect = contentRect
	if err := restorePaneTerminal(p, paneSnap); err != nil {
		closePaneProcess(p)
		return nil, err
	}
	if decision := planProcessRestore(paneSnap.Process, restore.allowlist); decision.Restore {
		if _, err := pty.Write([]byte(decision.Command + "\n")); err != nil {
			d.log.Warn("writing snapshot restore command failed", "err", err, "session", restore.sessionName, "pane", paneSnap.ID)
			d.NotifyGlobal(domain.NoticeWarn, domain.NoticeAutoResume, "couldn't restore the running program in session "+restore.sessionName, err)
		}
	}
	return p, nil
}

func (d *Daemon) newRestoredSession(snap checkpointSession, sctx context.Context, cancel context.CancelFunc, tabs []*tab, live liveState) *session {
	// Restored sessions keep ordered tabs; attachment repair deterministically
	// selects the first tab instead of restoring an interactive client view.
	sess := &session{sessionCore: sessionCore{name: snap.Name, createdAt: int64(snap.CreatedAt)}, ctx: sctx, cancel: cancel, tabs: tabs, env: copyEnvironment(d.baseEnv), envProvisional: true, snapshotWake: d.snapshots.wake, snapshotChunkCache: newSnapshotChunkCache(snapshotChunkCacheLimit)}
	// Restored tabs remain private until persistAndRegisterRestoredSession.
	// Initialize owners now so registration and reader startup cannot expose an
	// ownerless pane.
	for _, tb := range tabs {
		publishTiledPaneOwners(sess, tb)
	}
	sess.snapEligible.Store(true)
	sess.live = live
	if len(snap.Tabs) > 0 && len(snap.Tabs[0].Panes) > 0 {
		sess.cwd = snap.Tabs[0].Panes[0].Cwd
	}
	d.mu.Lock()
	if stopped, ok := d.inactive[snap.Name]; ok {
		sess.mruAt.Store(stopped.lastUsedSeq)
	}
	d.mu.Unlock()
	return sess
}

// persistAndRegisterRestoredSession atomically transfers a successfully
// persisted session to the daemon. The caller retains cleanup on false/error.
// The epoch revalidation makes publication a true admitted transition: if a
// KillAll purge began and is waiting on this admitted restore, the session is
// not published, so it cannot resurrect a record the purge is about to remove.
func (d *Daemon) persistAndRegisterRestoredSession(ctx context.Context, sess *session, epoch uint64) (bool, error) {
	if sess.incarnation == (domain.IncarnationID{}) {
		d.mu.Lock()
		stopped := d.inactive[sess.name]
		d.mu.Unlock()
		sess.incarnation = stopped.incarnation
		if sess.incarnation == (domain.IncarnationID{}) {
			var err error
			sess.incarnation, err = snapcodec.NewIncarnationID(rand.Reader)
			if err != nil {
				return false, fmt.Errorf("snapshot: generate durable identity: %w", err)
			}
		}
	}
	// Restoration is catalogue-authorized. Missing or unreadable authority is a
	// hard failure.
	if d.persistEnabled {
		record, ok, err := d.catalogueRecord(sess.name)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, errors.New("snapshot: restored session is absent from catalogue")
		}
		if record.IncarnationID != sess.incarnation {
			return false, errors.New("snapshot: restored session incarnation differs from catalogue")
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.purgeSupersededLocked(epoch) || d.findByNameLocked(sess.name) != nil || ctx.Err() != nil {
		return false, nil
	}
	sess.id = domain.SessionID(fmt.Sprintf("sess-%d", d.nextID))
	d.nextID++
	stopped := d.inactive[sess.name]
	sess.mu.Lock()
	sess.restoreDone = stopped.restoreDone
	sess.mu.Unlock()
	if !d.registerSessionLocked(sess) {
		return false, errors.New("daemon: session registry rejected restored session")
	}
	// The stopped entry is the durable authority and restore barrier until the
	// runtime identity has actually been published. A registry rejection must
	// leave that exact entry available for attach/recovery retries.
	delete(d.inactive, sess.name)
	sess.snapDirty.Store(false)
	return true, nil
}

func restorePaneTerminal(p *pane, snap checkpointPane) error {
	if len(snap.History.Tail) == 0 {
		return fmt.Errorf("snapshot history: missing tail blob")
	}
	if len(snap.History.Transcript) == 0 {
		return fmt.Errorf("snapshot recovery transcript: missing transcript blob")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	screen, err := vt.NewScreenWithRecoveryTranscript(p.screen.Columns(), p.screen.Rows(), p.history.Limits(), snap.History.Sealed, snap.History.Tail, snap.History.Transcript)
	if err != nil {
		return fmt.Errorf("snapshot recovery: %w", err)
	}
	p.screen = screen
	p.history = screen.History()
	return nil
}

func restorePTYSize(contentRect domain.Rect, tabSize domain.Size) domain.Size {
	cols := contentRect.Width
	if cols <= 0 {
		cols = tabSize.Cols
	}
	if cols < paneMetrics.MinWidth {
		cols = paneMetrics.MinWidth
	}
	rows := contentRect.Height
	if rows <= 0 {
		rows = min(max(tabSize.Rows, paneMetrics.MinHeight), 24)
	}
	if rows < paneMetrics.MinHeight {
		rows = paneMetrics.MinHeight
	}
	return domain.Size{Cols: cols, Rows: rows}
}

// scheduleSnapshot captures a session only once while an immutable capture is
// queued or being written. It never waits for the bounded worker queue.

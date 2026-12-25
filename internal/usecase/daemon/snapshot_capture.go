package daemon

import (
	"time"

	snapcodec "bnema.dev/libnefer/mux/snapshot"
	"bnema.dev/vev/internal/ports"
)

// stopFactsTimeout bounds how long a daemon stop waits for process facts. A
// read can hang on a process in uninterruptible sleep, and the stop must still
// reach its final checkpoints.
const stopFactsTimeout = 200 * time.Millisecond

// paneProcessFacts is what a checkpoint reads from a pane's running processes.
type paneProcessFacts struct {
	cwd     string
	process *snapcodec.Process
}

func (d *Daemon) readPaneProcessFacts(pty ports.PTY) paneProcessFacts {
	return paneProcessFacts{cwd: d.readPaneCwd(pty), process: d.readPaneProgram(pty)}
}

func (d *Daemon) readPaneCwd(pty ports.PTY) string {
	if pty == nil || d.proc == nil {
		return ""
	}
	pid := pty.Pid()
	if pid <= 0 {
		return ""
	}
	cwd, err := d.proc.Cwd(pid)
	if err != nil {
		return ""
	}
	return cwd
}

func (d *Daemon) readPaneProgram(pty ports.PTY) *snapcodec.Process {
	if pty == nil {
		return nil
	}
	return d.capturePaneProcess(pty, pty.Pid())
}

// retainPaneProcessFacts reads each named session's working directories and
// foreground programs while they still run, for the checkpoints a daemon stop
// takes after it has ended them. It must precede cancelPaneProcesses.
//
// Panes are read concurrently, directory first, so a stuck read costs only its
// own pane, and a stuck program read not even its directory. A reader only
// sends what it read, which nobody takes once the limit expired. Every pane
// leaves with facts, empty if unread: no later checkpoint reads its processes
// again, and an overlapping or repeated stop keeps the facts retained first.
func (d *Daemon) retainPaneProcessFacts(sessions []*session) {
	if !d.snapsEnabled || d.proc == nil {
		return
	}
	type target struct {
		sess *session
		p    *pane
		// namesCwd marks the pane whose directory is the session's.
		namesCwd bool
	}
	var targets []target
	for _, sess := range sessions {
		sess.mu.Lock()
		ephemeral := sess.ephemeral
		tabs := append([]*tab(nil), sess.tabs...)
		sess.mu.Unlock()
		if ephemeral {
			continue
		}
		for i, tb := range tabs {
			tb.mu.Lock()
			panes := tb.panesSnapshot()
			focused := tb.focusedPane()
			tb.mu.Unlock()
			for _, p := range panes {
				if _, ok := p.retainedFacts(); !ok {
					targets = append(targets, target{sess: sess, p: p, namesCwd: i == 0 && p == focused})
				}
			}
		}
	}
	if len(targets) == 0 {
		return
	}

	type reading struct {
		target int
		cwd    string
		// program is nil in the directory reading, which comes first.
		program *snapcodec.Process
	}
	readings := make(chan reading, 2*len(targets))
	for i, t := range targets {
		go func() {
			readings <- reading{target: i, cwd: d.readPaneCwd(t.p.pty)}
			readings <- reading{target: i, program: d.readPaneProgram(t.p.pty)}
		}()
	}
	facts := make([]paneProcessFacts, len(targets))
	take := func(r reading) {
		if r.cwd != "" {
			facts[r.target].cwd = r.cwd
		}
		if r.program != nil {
			facts[r.target].process = r.program
		}
	}
	timer := d.clock.NewTimer(stopFactsTimeout)
	defer timer.Stop()
wait:
	for range cap(readings) {
		select {
		case r := <-readings:
			take(r)
		case <-timer.C():
			// The limit may have expired on readings already sent.
			for len(readings) > 0 {
				take(<-readings)
			}
			d.log.Warn("reading pane processes timed out; saving without the unread ones", "limit", stopFactsTimeout)
			break wait
		}
	}
	for i, t := range targets {
		t.p.retainFacts(facts[i])
	}
	// Only now: this waits for d.mu, which must not eat into the limit.
	for i, t := range targets {
		if t.namesCwd && facts[i].cwd != "" {
			d.setSessionCwd(t.sess, facts[i].cwd)
		}
	}
}

func (p *pane) retainedFacts() (paneProcessFacts, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopFacts == nil {
		return paneProcessFacts{}, false
	}
	return *p.stopFacts, true
}

// retainFacts keeps the first facts of p: later ones may come from reads that
// outlived the program.
func (p *pane) retainFacts(facts paneProcessFacts) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopFacts == nil {
		p.stopFacts = &facts
	}
}

// captureSnapshotState copies history tails and recovery transcripts while holding
// each pane lock. The returned capture contains only immutable state; encoding
// and persistence are deliberately deferred to snapshotEncodeWorker.
func (d *Daemon) captureSnapshotState(sess *session, generation uint64) (*snapshotCapture, bool) {
	sess.mu.Lock()
	capture := &snapshotCapture{
		session:     sess,
		generation:  generation,
		name:        sess.name,
		incarnation: sess.incarnation,
		createdAt:   uint64(sess.createdAt),
		// Snapshot format retains a deterministic first-tab default; it is not
		// an interactive attachment selection.
		defaultTab: 0,
	}
	ephemeral := sess.ephemeral
	fallbackCwd := sess.cwd
	tabs := append([]*tab(nil), sess.tabs...)
	sess.mu.Unlock()
	if ephemeral || capture.name == "" {
		return capture, false
	}

	capture.tabs = make([]snapshotCaptureTab, 0, len(tabs))
	for _, tb := range tabs {
		tb.mu.Lock()
		tabCapture := snapshotCaptureTab{
			stableID:   tb.stableID,
			cols:       uint16(max(tb.size.Cols, 0)),
			rows:       uint16(max(tb.size.Rows, 0)),
			nextPaneID: uint64(max(tb.nextPaneID, 0)),
			tree:       tb.tree.Clone(),
		}
		if tb.tree != nil {
			tabCapture.focus = tb.tree.Focus
		}
		panes := make([]*pane, 0, len(tb.panes))
		for _, p := range tb.panes {
			panes = append(panes, p)
		}
		tb.mu.Unlock()

		tabCapture.panes = make([]snapshotCapturePane, 0, len(panes))
		for _, p := range panes {
			p.mu.Lock()
			pty := p.pty
			paneCapture := snapshotCapturePane{
				id:         p.id,
				stableID:   p.stableID,
				transcript: p.screen.RecoveryTranscriptSnapshot(),
			}
			paneCapture.sealed = p.history.SnapshotView()
			paneCapture.tail = paneCapture.sealed.Tail()
			p.mu.Unlock()
			facts, retained := p.retainedFacts()
			if !retained {
				facts = d.readPaneProcessFacts(pty)
				// A stop may have ended the program during that read. It
				// retains its facts first, so they replace a dead read.
				if kept, ok := p.retainedFacts(); ok {
					facts = kept
				}
			}
			paneCapture.cwd = fallbackCwd
			if facts.cwd != "" {
				paneCapture.cwd = facts.cwd
			}
			paneCapture.process = facts.process
			tabCapture.panes = append(tabCapture.panes, paneCapture)
		}
		capture.tabs = append(capture.tabs, tabCapture)
	}
	return capture, true
}

// captureSession remains the synchronous producer-facing trigger for callers
// such as teardown and benchmarks; the actual encoding and Write stay async.
func (d *Daemon) captureSession(sess *session) bool {
	markSnapshotDirty(sess)
	return d.scheduleSnapshot(sess)
}

func (d *Daemon) capturePaneProcess(pty interface{ ForegroundPgid() (int, error) }, shellPid int) *snapcodec.Process {
	if d == nil || pty == nil || shellPid <= 0 || d.proc == nil {
		return nil
	}
	pgid, err := pty.ForegroundPgid()
	if err != nil || pgid <= 0 || pgid == shellPid {
		return nil
	}
	argv, err := d.proc.GroupArgv(pgid, shellPid)
	if err != nil || len(argv) == 0 || argv[0] == "" {
		return nil
	}
	strategy := detectProcessStrategy(argv)
	return &snapcodec.Process{
		Argv:     append([]string(nil), argv...),
		Strategy: strategy,
		Opts: snapcodec.ProcessOpts{
			AgentSessionID: extractAgentSessionID(strategy, argv),
		},
	}
}

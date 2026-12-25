package daemon

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/layout"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	recoveryusecase "bnema.dev/vev/internal/usecase/recovery"
)

// programPanes is a daemon whose panes each run a shell, in its own directory,
// with a program in the foreground. Both can be inspected only while the pane's
// process lives. Shells are numbered from 1 in the order they start.
type programPanes struct {
	d        *Daemon
	recorded *publications
	// delay slows every inspection; stuck and stuckCwd make the program or the
	// directory of those shells unreadable until release is closed.
	delay    time.Duration
	stuck    map[int]bool
	stuckCwd map[int]bool
	// expired makes the limit on reading processes run out only once every
	// read has answered, as for a stop delayed past it.
	expired bool
	// onNow runs whenever the daemon reads the time, as it does when it
	// applies a session directory.
	onNow     func()
	release   chan struct{}
	stopping  atomic.Bool
	lateReads atomic.Int32
}

//testpolicy:realtime only called inside a synctest bubble, so its timers are fake
func newProgramPanes(t *testing.T) *programPanes {
	t.Helper()
	h := &programPanes{release: make(chan struct{})}
	var (
		mu    sync.Mutex
		lives = map[int]context.Context{}
		last  atomic.Int32
	)
	alive := func(pid int) error {
		mu.Lock()
		defer mu.Unlock()
		return lives[pid].Err()
	}
	inspect := func(pid int) error {
		if h.stopping.Load() && alive(pid) != nil {
			h.lateReads.Add(1)
		}
		time.Sleep(h.delay) //testpolicy:sleep fake time: the cost of one read, always inside a bubble
		return alive(pid)
	}
	factory := portsmocks.NewMockPTYFactory(t)
	factory.EXPECT().Open(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, _ string, _ []string, _ []string, _ string, _ domain.Geometry) (ports.PTY, error) {
			pid := int(last.Add(1))
			mu.Lock()
			lives[pid] = ctx
			mu.Unlock()
			closed := make(chan struct{})
			var once sync.Once
			p := portsmocks.NewMockPTY(t)
			p.EXPECT().Read(mock.Anything).RunAndReturn(func([]byte) (int, error) {
				select {
				case <-ctx.Done():
				case <-closed:
				}
				return 0, io.EOF
			}).Maybe()
			p.EXPECT().Write(mock.Anything).Return(0, nil).Maybe()
			p.EXPECT().Resize(mock.Anything).Return(nil).Maybe()
			p.EXPECT().Pid().Return(pid).Maybe()
			p.EXPECT().ForegroundPgid().RunAndReturn(func() (int, error) { return pid + 1000, alive(pid) }).Maybe()
			p.EXPECT().Close().RunAndReturn(func() error { once.Do(func() { close(closed) }); return nil }).Maybe()
			return p, nil
		})
	proc := portsmocks.NewMockProcessInspector(t)
	proc.EXPECT().Cwd(mock.Anything).RunAndReturn(func(pid int) (string, error) {
		if h.stuckCwd[pid] {
			<-h.release
		}
		err := inspect(pid)
		return fmt.Sprintf("/tmp/pane-%d", pid), err
	}).Maybe()
	proc.EXPECT().GroupArgv(mock.Anything, mock.Anything).RunAndReturn(func(_, shell int) ([]string, error) {
		if h.stuck[shell] {
			<-h.release
		}
		err := inspect(shell)
		return []string{"vim", fmt.Sprintf("notes-%d", shell)}, err
	}).Maybe()
	proc.EXPECT().Comm(mock.Anything).Return("vim", nil).Maybe()

	// Timers run on the bubble's fake time, so the stop's limits expire.
	clock := portsmocks.NewMockClock(t)
	clock.EXPECT().Now().RunAndReturn(func() time.Time {
		if h.onNow != nil {
			h.onNow()
		}
		return time.Now()
	}).Maybe()
	clock.EXPECT().NewTimer(mock.Anything).RunAndReturn(func(delay time.Duration) ports.Timer {
		real := time.NewTimer(delay)
		fire := real.C
		if h.expired && delay == stopFactsTimeout {
			synctest.Wait()
			fired := make(chan time.Time, 1)
			fired <- time.Now()
			fire = fired
		}
		timer := portsmocks.NewMockTimer(t)
		timer.EXPECT().C().Return(fire).Maybe()
		timer.EXPECT().Stop().RunAndReturn(real.Stop).Maybe()
		timer.EXPECT().Reset(mock.Anything).RunAndReturn(real.Reset).Maybe()
		return timer
	}).Maybe()

	h.d = newTestDaemon(t, factory, clock)
	WithProcessInspector(proc)(h.d)
	h.recorded = recordPublications(t, h.d)
	return h
}

// newSession adds a named session with a split first tab and a second tab.
func (h *programPanes) newSession(t *testing.T, name string) *session {
	t.Helper()
	sess, err := createSessionForTest(h.d, name, false, "/tmp", shutdownTestSize, terminalEnv{}, nil)
	require.NoError(t, err)
	require.NoError(t, h.d.splitPane(sess, nil, layout.Right))
	require.NoError(t, h.d.createTab(sess, shutdownTestSize))
	synctest.Wait()
	return sess
}

// stop stops the daemon as Serve does, with one budget for the checkpoints.
func (h *programPanes) stop(t *testing.T) {
	t.Helper()
	endProgramsBeforeFinalCheckpoint(h.d)
	h.recorded.forget()
	h.stopping.Store(true)
	deadline := h.d.newSnapshotShutdownDeadline()
	defer deadline.stop()
	require.False(t, h.d.terminateAllForShutdown(protocol.ReasonServerShutdown, deadline))
	synctest.Wait()
}

// shells returns the shell number of every pane, per tab and in order.
func shells(sess *session) [][]int {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	var tabs [][]int
	for _, tb := range sess.tabs {
		var numbers []int
		for _, p := range tb.panesSnapshot() {
			numbers = append(numbers, p.pty.Pid())
		}
		slices.Sort(numbers)
		tabs = append(tabs, numbers)
	}
	return tabs
}

// wantSaved is the checkpoint of sess. A stuck program is saved without one,
// in its directory. A pane whose directory is stuck takes the session's, which
// is that of the focused pane of the first tab, or the one it started in.
func wantSaved(sess *session, stuck, stuckCwd map[int]bool) [][]string {
	focused := sess.firstTab().focusedPane().pty.Pid()
	fallback := fmt.Sprintf("/tmp/pane-%d", focused)
	if stuckCwd[focused] {
		fallback = "/tmp"
	}
	var tabs [][]string
	for _, numbers := range shells(sess) {
		var panes []string
		for _, n := range numbers {
			switch {
			case stuckCwd[n]:
				panes = append(panes, fallback+" []")
			case stuck[n]:
				panes = append(panes, fmt.Sprintf("/tmp/pane-%d []", n))
			default:
				panes = append(panes, fmt.Sprintf("/tmp/pane-%d [vim notes-%d]", n, n))
			}
		}
		slices.Sort(panes)
		tabs = append(tabs, panes)
	}
	return tabs
}

// checkpointOf is what capture would save, in the shape of publications.saved.
func checkpointOf(capture *snapshotCapture) [][]string {
	var tabs [][]string
	for _, tb := range capture.tabs {
		var panes []string
		for _, p := range tb.panes {
			var argv []string
			if p.process != nil {
				argv = p.process.Argv
			}
			panes = append(panes, fmt.Sprintf("%s %v", p.cwd, argv))
		}
		slices.Sort(panes)
		tabs = append(tabs, panes)
	}
	return tabs
}

func (h *programPanes) checkpoint(t *testing.T, sess *session) [][]string {
	t.Helper()
	capture, ok := h.d.captureSnapshotState(sess, 1)
	require.True(t, ok)
	return checkpointOf(capture)
}

// retainedFacts is what the stop kept for each pane of sess.
func retainedFacts(sess *session) []*paneProcessFacts {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	var facts []*paneProcessFacts
	for _, tb := range sess.tabs {
		panes := tb.panesSnapshot()
		slices.SortFunc(panes, func(a, b *pane) int { return a.pty.Pid() - b.pty.Pid() })
		for _, p := range panes {
			p.mu.Lock()
			facts = append(facts, p.stopFacts)
			p.mu.Unlock()
		}
	}
	return facts
}

// The last checkpoint is taken after the stop has ended every program, so what
// only a live process can tell is read before, within a limit of its own.
func TestShutdownCheckpointsPaneDirectoriesAndPrograms(t *testing.T) {
	tests := []struct {
		name  string
		delay time.Duration
		// stuck and stuckCwd select, among the shells of "work", those whose
		// program or directory cannot be read.
		stuck, stuckCwd func(work [][]int) []int
	}{
		{name: "prompt inspector"},
		{name: "slow inspector", delay: 60 * time.Millisecond},
		{name: "one stuck process", stuck: func(work [][]int) []int { return work[0][:1] }},
		{name: "every process stuck", stuck: func(work [][]int) []int { return slices.Concat(work...) }},
		{name: "stuck directory", stuckCwd: func(work [][]int) []int { return work[0][:1] }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newProgramPanes(t)
				sess := h.newSession(t, "work")
				other := h.newSession(t, "other")
				h.delay = tt.delay
				selected := func(pick func([][]int) []int) map[int]bool {
					set := map[int]bool{}
					if pick != nil {
						for _, shell := range pick(shells(sess)) {
							set[shell] = true
						}
					}
					return set
				}
				h.stuck, h.stuckCwd = selected(tt.stuck), selected(tt.stuckCwd)
				want, wantOther := wantSaved(sess, h.stuck, h.stuckCwd), wantSaved(other, h.stuck, h.stuckCwd)
				// Also on a failed assertion, or the bubble could not end.
				release := sync.OnceFunc(func() { close(h.release) })
				defer release()
				started := time.Now()

				h.stop(t)

				require.Less(t, time.Since(started), snapshotFinalFlushTimeout)
				require.Equal(t, want, h.recorded.saved(t, "work"))
				require.Equal(t, wantOther, h.recorded.saved(t, "other"))
				require.Zero(t, h.lateReads.Load(), "read a process the stop had ended")

				// Reads that answer after the limit change nothing.
				before := retainedFacts(sess)
				release()
				synctest.Wait()
				require.Equal(t, before, retainedFacts(sess))
			})
		})
	}
}

// The stopped session resumes in the directory its first tab was in.
func TestShutdownKeepsSessionDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newProgramPanes(t)
		sess := h.newSession(t, "work")
		want := fmt.Sprintf("/tmp/pane-%d", sess.firstTab().focusedPane().pty.Pid())

		h.stop(t)

		h.d.mu.Lock()
		defer h.d.mu.Unlock()
		require.Equal(t, want, h.d.inactive["work"].cwd)
	})
}

// A second stop that begins while the first is reading ends some of its reads
// after the first has ended the programs. They must replace nothing.
func TestShutdownOverlappingStopsKeepFirstReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newProgramPanes(t)
		sess := h.newSession(t, "work")
		want := wantSaved(sess, nil, nil)
		h.delay = 60 * time.Millisecond

		first := make(chan struct{})
		go func() {
			defer close(first)
			h.d.shutdownAll(protocol.ReasonServerShutdown)
		}()
		time.Sleep(50 * time.Millisecond)
		h.d.shutdownAll(protocol.ReasonServerShutdown)
		<-first
		synctest.Wait()

		require.Equal(t, want, h.checkpoint(t, sess))
	})
}

// A stop delayed past the limit still has every reading that answered. Two
// sessions give the limit enough chances to win over a waiting reading.
func TestShutdownKeepsReadingsThatAnsweredBeforeItLooked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newProgramPanes(t)
		defer h.d.shutdownAll(protocol.ReasonServerShutdown)
		sessions := []*session{h.newSession(t, "work"), h.newSession(t, "other")}
		h.expired = true

		h.d.retainPaneProcessFacts(sessions)

		for _, sess := range sessions {
			require.Equal(t, wantSaved(sess, nil, nil), h.checkpoint(t, sess))
		}
	})
}

// Applying a session directory waits for the daemon's lock, so it must not
// happen while the limit on reading processes runs.
func TestShutdownAppliesDirectoriesAfterReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newProgramPanes(t)
		defer h.d.shutdownAll(protocol.ReasonServerShutdown)
		sessions := []*session{h.newSession(t, "work"), h.newSession(t, "other")}
		applied, early := 0, 0
		h.onNow = func() {
			applied++
			for _, sess := range sessions {
				// The daemon holds the lock of one of them here.
				for _, tb := range sess.tabs {
					for _, p := range tb.panesSnapshot() {
						if _, ok := p.retainedFacts(); !ok {
							early++
						}
					}
				}
			}
		}

		h.d.retainPaneProcessFacts(sessions)
		h.onNow = nil

		require.Equal(t, len(sessions), applied)
		require.Zero(t, early, "a directory was applied before every pane was read")
		for _, sess := range sessions {
			sess.mu.Lock()
			got := sess.cwd
			sess.mu.Unlock()
			require.Equal(t, fmt.Sprintf("/tmp/pane-%d", sess.firstTab().focusedPane().pty.Pid()), got)
		}
	})
}

// A periodic checkpoint is reading a process when the stop begins, and its read
// ends after the program. Neither it nor the stop may then look at a process
// the stop has ended.
func TestShutdownDuringPeriodicCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newProgramPanes(t)
		// With a catalogue, closing a session also refreshes its directory.
		catalogue := newRecoveryCatalogueOnly(t, nil)
		WithCatalogue(catalogue, nil)(h.d)
		WithRecoveryCoordinator(recoveryusecase.NewCoordinator(catalogue, h.d.snapshotRepository, bytes.NewReader(bytes.Repeat([]byte{0xa5}, 64))))(h.d)
		sess := h.newSession(t, "work")
		want := wantSaved(sess, nil, nil)
		h.delay = 100 * time.Millisecond
		periodic := make(chan *snapshotCapture, 1)
		go func() {
			capture, _ := h.d.captureSnapshotState(sess, 1)
			periodic <- capture
		}()
		synctest.Wait()
		h.delay = 0

		h.stop(t)

		require.Equal(t, want, checkpointOf(<-periodic))
		require.Equal(t, want, h.recorded.saved(t, "work"))
		require.Zero(t, h.lateReads.Load(), "read a process the stop had ended")
	})
}

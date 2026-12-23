package client

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol/catalogue"
	"bnema.dev/vev/internal/usecase/ui"
)

var spinnerTestCSI = regexp.MustCompile(`\x1b\[[0-9;?]*[a-zA-Z]`)

// spinnerRig runs one supervisor over a real picker that records every frame.
type spinnerRig struct {
	*attachTestHarness
	picker *Picker

	mu     sync.Mutex
	frames []string
}

func startSpinnerRig(t *testing.T, agents *domain.AgentsConfig, configure func(*SupervisorConfig)) *spinnerRig {
	t.Helper()
	rig := &spinnerRig{}
	// The picker shares the harness clock, which exists only once it starts.
	rig.picker = NewPicker(nil, time.Hour*24*365*100, terminalcap.ColorCapabilities{Mode: terminalcap.TrueColor})
	rig.picker.SetGlyphs(ui.ASCIIGlyphs())
	rig.picker.SetAgents(agents)
	rig.attachTestHarness = startAttachHarnessConfig(t, rig.picker, func(cfg *SupervisorConfig) {
		cfg.Render = func(state State) {
			if !PickerPresentation(state) {
				return
			}
			frame := rig.picker.Render(domain.Size{Cols: 100, Rows: 30})
			rig.mu.Lock()
			rig.frames = append(rig.frames, string(frame))
			rig.mu.Unlock()
		}
		if configure != nil {
			configure(cfg)
		}
	})
	return rig
}

func (r *spinnerRig) publish(revision ports.BrokerRevision, sessions ...catalogue.RemoteCatalogSession) {
	snapshot := routeTestSnapshot(routeTestLocal(sessions...))
	snapshot.Revision = revision
	r.service.publishSnapshot(snapshot)
	synctest.Wait()
}

func (r *spinnerRig) press(keys string) {
	r.reader.push([]byte(keys))
	synctest.Wait()
}

func (r *spinnerRig) frameCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.frames)
}

// lastText is the visible text of the newest frame, escape sequences removed.
func (r *spinnerRig) lastText() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return spinnerTestCSI.ReplaceAllString(r.frames[len(r.frames)-1], "")
}

// armedSpinners are the live animation timers.
func (r *spinnerRig) armedSpinners() []*supervisorTestTimer {
	var armed []*supervisorTestTimer
	for _, timer := range r.clock.snapshotTimers() {
		if timer.delay == SpinnerInterval && !timer.stopped() {
			armed = append(armed, timer)
		}
	}
	return armed
}

func (r *spinnerRig) tick(t *testing.T) {
	t.Helper()
	armed := r.armedSpinners()
	require.Len(t, armed, 1)
	armed[0].fire()
	synctest.Wait()
}

func (r *spinnerRig) cursorKey(t *testing.T) string {
	t.Helper()
	key, ok := r.picker.controller.CursorKey()
	require.True(t, ok)
	return key
}

func spinnerTestSession(agent domain.AgentActivity) catalogue.RemoteCatalogSession {
	return pickerTestTabbed("alpha", 1, catalogue_Up, 100, "t_abc123",
		catalogue.RemoteCatalogTab{ID: "t_abc123", Name: "shell", Agent: agent})
}

// spinnerTestCrowd puts one working session below more quiet ones than fit.
func spinnerTestCrowd() []catalogue.RemoteCatalogSession {
	var sessions []catalogue.RemoteCatalogSession
	for i := range 40 {
		sessions = append(sessions, pickerTestTabbed(fmt.Sprintf("quiet%02d", i), byte(10+i), catalogue_Up, uint64(100-i), ""))
	}
	working := spinnerTestSession(domain.AgentActivityWorking)
	working.LastUsedSeq = 1
	return append(sessions, working)
}

// openSpinnerOverlay attaches to alpha and opens the picker over it.
func openSpinnerOverlay(t *testing.T, rig *spinnerRig) *streamLog {
	t.Helper()
	stream := newSessionStream(t)
	rig.service.setOpenStream(func(context.Context, ports.BrokerOpenStreamRequest) (ports.BrokerLogicalConnection, error) {
		return stream.conn, nil
	})
	rig.press("\r")
	awaitStreamHello(t, &sync.Mutex{}, &stream)
	deliverReadyStream(t, stream)
	awaitAttachedState(t, rig.sup)
	require.Empty(t, rig.armedSpinners(), "no picker, no timer")
	stream.deliver(navigationOffer(1))
	awaitPresentation(t, rig.sup, PresentAttachedPicker)
	return stream
}

func TestPickerSpinnerAnimates(t *testing.T) {
	for _, overlay := range []bool{false, true} {
		t.Run(fmt.Sprintf("overlay=%v", overlay), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rig := startSpinnerRig(t, nil, nil)
				rig.publish(2, spinnerTestSession(domain.AgentActivityWorking))
				if overlay {
					openSpinnerOverlay(t, rig)
				}
				cursor := rig.cursorKey(t)
				previews := func() (timers []*supervisorTestTimer) {
					for _, timer := range rig.clock.snapshotTimers() {
						if timer.delay == pickerPreviewDebounce {
							timers = append(timers, timer)
						}
					}
					return timers
				}
				before := previews()
				stopped := make([]bool, len(before))
				for i, timer := range before {
					stopped[i] = timer.stopped()
				}

				// The session header and its tab row are the two Working cells.
				for _, want := range []string{"//", "--", `\\`, "||"} {
					frames := rig.frameCount()
					rig.tick(t)
					require.Equal(t, frames+1, rig.frameCount())
					require.Equal(t, want, rig.lastText(), "a tick writes only the changed cells")
					require.Equal(t, cursor, rig.cursorKey(t))
				}
				require.Equal(t, before, previews(), "a tick leaves the preview alone")
				for i, timer := range before {
					require.Equal(t, stopped[i], timer.stopped())
				}
			})
		})
	}
}

func TestPickerSpinnerArming(t *testing.T) {
	working := spinnerTestSession(domain.AgentActivityWorking)
	tests := []struct {
		name     string
		agents   *domain.AgentsConfig
		sessions []catalogue.RemoteCatalogSession
		keys     []string
		want     bool
	}{
		{name: "working", sessions: []catalogue.RemoteCatalogSession{working}, want: true},
		{name: "quiet", sessions: []catalogue.RemoteCatalogSession{spinnerTestSession(domain.AgentActivityNone)}},
		{name: "done", sessions: []catalogue.RemoteCatalogSession{spinnerTestSession(domain.AgentActivityDone)}},
		{name: "spinner off", agents: &domain.AgentsConfig{Activity: true, SpinnerSet: true}, sessions: []catalogue.RemoteCatalogSession{working}},
		{name: "single frame", agents: &domain.AgentsConfig{Activity: true, SpinnerSet: true, Spinner: []rune("x")}, sessions: []catalogue.RemoteCatalogSession{working}},
		{name: "activity off", agents: &domain.AgentsConfig{}, sessions: []catalogue.RemoteCatalogSession{working}},
		{name: "off screen", sessions: spinnerTestCrowd()},
		{name: "scrolled into view", sessions: spinnerTestCrowd(), keys: []string{"G"}, want: true},
		{name: "scrolled out of view", sessions: spinnerTestCrowd(), keys: []string{"G", "g"}},
		{name: "filtered into view", sessions: spinnerTestCrowd(), keys: []string{"/", "alpha"}, want: true},
		{name: "filtered out", sessions: []catalogue.RemoteCatalogSession{working}, keys: []string{"/", "zzz"}},
		{name: "folded", sessions: []catalogue.RemoteCatalogSession{working}, keys: []string{"h", "h"}},
		{name: "unfolded", sessions: []catalogue.RemoteCatalogSession{working}, keys: []string{"h", "h", "l"}, want: true},
		{name: "content tab", sessions: []catalogue.RemoteCatalogSession{working}, keys: []string{"\t"}},
		{name: "back from content tab", sessions: []catalogue.RemoteCatalogSession{working}, keys: []string{"\t", "\t"}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rig := startSpinnerRig(t, tt.agents, nil)
				rig.publish(2, tt.sessions...)
				for _, keys := range tt.keys {
					rig.press(keys)
				}
				if tt.want {
					require.Len(t, rig.armedSpinners(), 1)
					return
				}
				require.Empty(t, rig.armedSpinners())
			})
		})
	}
}

func TestPickerSpinnerFollowsPublications(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := startSpinnerRig(t, nil, nil)
		for i, step := range []struct {
			agent domain.AgentActivity
			want  int
		}{{domain.AgentActivityNone, 0}, {domain.AgentActivityWorking, 1}, {domain.AgentActivityDone, 0}, {domain.AgentActivityWorking, 1}} {
			rig.publish(ports.BrokerRevision(i+2), spinnerTestSession(step.agent))
			require.Len(t, rig.armedSpinners(), step.want, "publication %d", i)
		}
	})
}

func TestPickerSpinnerRearmsOnReopen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := startSpinnerRig(t, nil, nil)
		rig.publish(2, spinnerTestSession(domain.AgentActivityWorking))
		stream := openSpinnerOverlay(t, rig)
		for interaction := uint64(2); interaction < 4; interaction++ {
			rig.press("q")
			awaitAttachedState(t, rig.sup)
			require.Empty(t, rig.armedSpinners())
			stream.deliver(navigationOffer(interaction))
			awaitPresentation(t, rig.sup, PresentAttachedPicker)
			require.Len(t, rig.armedSpinners(), 1)
		}
	})
}

func TestPickerSpinnerStops(t *testing.T) {
	tests := []struct {
		name    string
		overlay bool
		keys    string
	}{
		{name: "standalone exit", keys: "\x03"},
		{name: "standalone commit", keys: "\r"},
		{name: "overlay cancel", overlay: true, keys: "q"},
		{name: "overlay commit", overlay: true, keys: "\r"},
		{name: "overlay process end", overlay: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rig := startSpinnerRig(t, nil, nil)
				rig.publish(2, spinnerTestSession(domain.AgentActivityWorking))
				if tt.overlay {
					openSpinnerOverlay(t, rig)
				} else if tt.keys == "\r" {
					rig.service.setOpenStream(func(ctx context.Context, _ ports.BrokerOpenStreamRequest) (ports.BrokerLogicalConnection, error) {
						<-ctx.Done()
						return nil, ctx.Err()
					})
				}
				require.Len(t, rig.armedSpinners(), 1)
				if tt.keys == "" {
					rig.cancel()
					synctest.Wait()
				} else {
					rig.press(tt.keys)
				}
				require.Empty(t, rig.armedSpinners())
				// A late tick of a stopped timer writes nothing.
				frames := rig.frameCount()
				for _, timer := range rig.clock.snapshotTimers() {
					if timer.delay == SpinnerInterval {
						timer.fire()
					}
				}
				synctest.Wait()
				require.Equal(t, frames, rig.frameCount())
			})
		})
	}
}

func TestPickerSpinnerTickAndToasts(t *testing.T) {
	const message = "killed session: a notice long enough to reach across the whole picker box"
	tests := []struct {
		name string
		size domain.Size
		// covered puts the working row under the toast.
		covered bool
	}{
		{name: "toast clear of the written cells", size: domain.Size{Cols: 100, Rows: 30}},
		{name: "toast over a written cell", size: domain.Size{Cols: 40, Rows: 6}, covered: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				controller, _ := pickerTestController(t)
				controller.renderer.glyphs = ui.ASCIIGlyphs()
				controller.ApplySnapshot(routeTestSnapshot(routeTestLocal(spinnerTestSession(domain.AgentActivityWorking))))
				controller.Notify(domain.Notification{Code: domain.NoticeUser, Severity: domain.NoticeInfo, Message: message})
				notice := func() string {
					return spinnerTestCSI.ReplaceAllString(string(controller.RenderNotice(tt.size)), "")
				}
				frame := func() {
					require.NotEmpty(t, controller.Render(tt.size))
				}
				tick := func() {
					controller.renderer.spinnerFrame++
					controller.renderer.tick = true
					frame()
				}

				frame()
				require.Contains(t, notice(), "killed", "a first render draws the toast")
				for range 2 {
					tick()
					require.Equal(t, tt.covered, strings.Contains(notice(), "killed"), "a tick")
				}
				frame()
				require.Contains(t, notice(), "killed", "every other render redraws it")

				tick()
				controller.Notify(domain.Notification{Code: domain.NoticeUser, Severity: domain.NoticeWarn, Message: "changed " + message})
				require.Contains(t, notice(), "changed", "a changed toast is redrawn")
			})
		})
	}
}

// spinnerRetryTimer is the armed retry timer of a zero-jitter first backoff.
func (r *spinnerRig) spinnerRetryTimer(t *testing.T) *supervisorTestTimer {
	t.Helper()
	for _, timer := range r.clock.snapshotTimers() {
		if timer.delay == supervisorRetryInitial/2 && !timer.stopped() {
			return timer
		}
	}
	require.Fail(t, "no retry timer")
	return nil
}

func TestPickerAgentActivityAcrossBrokerLoss(t *testing.T) {
	belled := spinnerTestSession(domain.AgentActivityWorking)
	belled.Tabs[0].Attention = true
	tests := []struct {
		name    string
		session catalogue.RemoteCatalogSession
		overlay bool
		// epoch and revision are the reconnected broker's publication; a zero
		// epoch makes the reconnection fail for good.
		epoch    ports.BrokerEpoch
		revision ports.BrokerRevision
		shown    string
		lost     string
	}{
		{name: "working, repeated publication", session: spinnerTestSession(domain.AgentActivityWorking), epoch: 3, revision: 2, shown: "shell |", lost: "shell"},
		{name: "done, newer publication", session: spinnerTestSession(domain.AgentActivityDone), epoch: 3, revision: 3, shown: "shell *", lost: "shell"},
		{name: "blocked, restarted broker", session: spinnerTestSession(domain.AgentActivityBlocked), epoch: 4, revision: 1, shown: "shell !", lost: "shell"},
		{name: "bell stays", session: belled, epoch: 3, revision: 3, shown: "shell !", lost: "shell !"},
		{name: "under the overlay", session: spinnerTestSession(domain.AgentActivityWorking), overlay: true, epoch: 3, revision: 3, shown: "shell |", lost: "shell"},
		{name: "terminal failure", session: spinnerTestSession(domain.AgentActivityWorking), shown: "shell |", lost: "shell"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				second := newSupervisorTestService(t, ports.BrokerConnectionID{2})
				if tt.epoch != 0 {
					snapshot := routeTestSnapshot(routeTestLocal(tt.session))
					snapshot.Epoch, snapshot.Revision = tt.epoch, tt.revision
					second.publishSnapshot(snapshot)
				}
				rig := startSpinnerRig(t, nil, func(cfg *SupervisorConfig) {
					first := cfg.Connector
					var calls int
					cfg.Connector = newSupervisorTestConnector(t, func(ctx context.Context, _ int) (ports.BrokerNavigator, error) {
						calls++
						switch {
						case calls == 1:
							return first.Connect(ctx)
						case tt.epoch == 0:
							return nil, ports.BrokerError{Code: ports.BrokerErrorIncompatible, Text: "incompatible"}
						}
						return second.port, nil
					}).port
				})
				row := func() string {
					require.NoError(t, rig.picker.controller.catalogue.Snapshot().Validate())
					rig.picker.invalidatePresentation()
					rig.sup.renderCurrent()
					text := rig.lastText()
					_, after, found := strings.Cut(text, "shell")
					require.True(t, found, text)
					cell := strings.TrimRight(after, " ")
					if len(cell) >= 2 && strings.ContainsRune("|*!", rune(cell[1])) {
						return "shell " + cell[1:2]
					}
					return "shell"
				}
				rig.publish(2, tt.session)
				require.Equal(t, tt.shown, row())
				if tt.overlay {
					openSpinnerOverlay(t, rig)
				}

				rig.service.lose(errors.New("lost"))
				synctest.Wait()
				require.Equal(t, ConnectivityRetryWait, rig.sup.State().Connectivity)
				require.Equal(t, tt.lost, row())
				require.Empty(t, rig.armedSpinners(), "nothing animates while retrying")

				rig.spinnerRetryTimer(t).fire()
				synctest.Wait()
				if tt.epoch == 0 {
					require.Equal(t, tt.lost, row())
					require.Empty(t, rig.armedSpinners(), "nothing animates after termination")
					rig.press("\x03")
					return
				}
				require.Equal(t, ConnectivityReady, rig.sup.State().Connectivity)
				require.Equal(t, tt.shown, row())
			})
		})
	}
}

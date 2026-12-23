package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/layout"
	appports "bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
	"bnema.dev/vev/internal/protocol/wire"
	"bnema.dev/vev/internal/usecase/agentactivity"
	"bnema.dev/vev/internal/usecase/command"
)

func TestPaletteAndControlShareExplicitDaemonActionTarget(t *testing.T) {
	tests := []struct {
		name      string
		palette   func(paletteExec) error
		control   func(controlExec) error
		kind      daemonActionKind
		direction layout.Direction
	}{
		{name: "split right", palette: func(e paletteExec) error { return e.SplitRight() }, control: func(e controlExec) error { return e.SplitRight() }, kind: daemonActionSplitPane, direction: layout.Right},
		{name: "consume or expel left", palette: func(e paletteExec) error { return e.ConsumeOrExpelPaneLeft() }, control: func(e controlExec) error { return e.ConsumeOrExpelPaneLeft() }, kind: daemonActionConsumeOrExpelPane, direction: layout.Left},
		{name: "consume or expel right", palette: func(e paletteExec) error { return e.ConsumeOrExpelPaneRight() }, control: func(e controlExec) error { return e.ConsumeOrExpelPaneRight() }, kind: daemonActionConsumeOrExpelPane, direction: layout.Right},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, nil, newStubClock(t))
				sess := addControlSession(t, d, "work", "t_work", "p_work")
				tb := testAttachmentTab(sess)
				tb.mu.Lock()
				pane := tb.focusedPane()
				tb.mu.Unlock()
				spy := newMockdaemonActionRunner(t)
				requests := recordActionRuns(spy, nil)
				target := daemonActionTarget{session: sess, tab: tb, pane: pane}

				require.NoError(t, tt.palette(paletteExec{d: d, sess: sess, actions: spy}))
				require.NoError(t, tt.control(controlExec{d: d, sess: sess, tab: tb, actions: spy, target: target}))

				require.Len(t, *requests, 2)
				for _, request := range *requests {
					require.Equal(t, tt.kind, request.kind)
					require.Same(t, sess, request.target.session)
					require.Same(t, tb, request.target.tab)
					require.Same(t, pane, request.target.pane)
					require.Equal(t, tt.direction, request.direction)
				}
			})
		})
	}
}

func TestConsumeOrExpelControlSelfTargetsNonFocusedPane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPaneRearrangeHarness(t, domain.Size{Cols: 80, Rows: 22}, threeColumnTree())
		h.tab.mu.Lock()
		h.tab.tree.Focus = "pane-1"
		beforeGeneration := h.tab.layoutGeneration
		tabStableID := h.tab.stableID
		targetStableID := h.panes["pane-3"].stableID
		h.tab.mu.Unlock()

		result := sendCommand(t, h.daemon, protocol.CommandRequest{
			Slug:          "consume-or-expel-pane-left",
			Self:          true,
			TargetSession: "work",
			TargetTab:     tabStableID,
			TargetPane:    targetStableID,
		})

		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		require.Empty(t, result.Output)
		require.Zero(t, testAttachmentTabIndex(h.session), "--self must not change the attachment tab")
		h.tab.mu.Lock()
		require.Equal(t, layout.PaneID("pane-3"), h.tab.tree.Focus, "a moved explicit target becomes focused")
		require.Equal(t, beforeGeneration+1, h.tab.layoutGeneration)
		require.Len(t, h.tab.tree.Root.Children, 2)
		h.tab.mu.Unlock()
	})
}

func TestConsumeOrExpelControlEdgeNoopReturnsOKAndPreservesFocus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newPaneRearrangeHarness(t, domain.Size{Cols: 80, Rows: 22}, threeColumnTree())
		ac := &attachedClient{}
		ac.setSession(h.session)
		h.session.mu.Lock()
		h.session.registerAttachmentLocked(ac)
		h.session.mu.Unlock()
		invalidations := make(chan renderInvalidation, 1)
		rc := newRenderCoordinator(renderCoordinatorOptions{onInvalidate: func(inv renderInvalidation) { invalidations <- inv }})
		rc.attach(ac)
		h.session.installRenderCoordinator(rc)
		before := h.snapshot()

		result := sendCommand(t, h.daemon, protocol.CommandRequest{
			Slug:          "consume-or-expel-pane-left",
			Self:          true,
			TargetSession: "work",
			TargetTab:     h.tab.stableID,
			TargetPane:    h.panes["pane-1"].stableID,
		})

		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		require.Empty(t, result.Output)
		require.Equal(t, before, h.snapshot())
		require.Empty(t, h.daemon.notices.history())
		requireNoInvalidation(t, invalidations)
	})
}

// recordActionRuns makes runner return err and records every request it runs.
func recordActionRuns(runner *mockdaemonActionRunner, err error) *[]daemonActionRequest {
	var requests []daemonActionRequest
	runner.EXPECT().Run(mock.Anything).RunAndReturn(func(request daemonActionRequest) error {
		requests = append(requests, request)
		return err
	})
	return &requests
}

func TestHandleCommandTimesOutWithRequestGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := &ptyOpenGate{entered: make(chan struct{}), release: make(chan struct{})}
		factory, closeFactory := newControlPTYFactory(t, gate)
		t.Cleanup(closeFactory)
		clock, clockTimers := newSignalClock(t, 1)
		d := newTestDaemon(t, factory, clock)
		addControlSession(t, d, "work", "t_work", "p_work")
		frame := commandFrame(t, protocol.CommandRequest{
			RequestID: 17, Slug: "new-tab", TargetSession: "work",
		})
		tr, sends, releaseConn := newConn(t, frame)
		defer releaseConn()
		done := make(chan error, 1)
		go func() {
			done <- d.handleCommandFrame(tr, frame)
		}()
		<-gate.entered
		timer := <-clockTimers
		require.Equal(t, CommandRequestTimeout, timer.duration)
		timer.ch <- time.Time{}
		result := awaitCommandResult(t, sends)
		require.Equal(t, uint64(17), result.RequestID)
		require.Equal(t, uint16(0), result.Code)
		require.Equal(t, ErrCommandRequestTimeout.Error(), result.Text)
		require.NoError(t, <-done)
		close(gate.release)
	})
}

func TestHandleCommandResponseSendTimeoutClosesTransport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock, clockTimers := newSignalClock(t, 1)
		d := newTestDaemon(t, nil, clock)
		gate := newSendGate()
		tr, trLog := newTrackedConnection(t, withSendFunc(func(_ wire.Envelope, log *connLog) error {
			gate.enter()
			<-log.Done()
			return io.ErrClosedPipe
		}))
		frame := commandFrame(t, protocol.CommandRequest{RequestID: 41, Attached: true})
		done := make(chan error, 1)
		go func() { done <- d.handleCommandFrame(tr, frame) }()

		requireReceived(t, gate.entered, "control response send never started")
		timer := requireReceived(t, clockTimers, "control response watchdog was not armed")
		timer.fire()
		require.ErrorIs(t, requireReceived(t, done, "bounded control response did not return"), errSendTimedOut)
		require.True(t, trLog.Closed(), "timed-out control response did not close its transport")
	})
}

func TestHandleCommandAttachedRejectionReturnsSendFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		var logs bytes.Buffer
		d.log = slog.New(slog.NewTextHandler(&logs, nil))
		sendErr := errors.New("command result send failed")
		tr, trLog := newTrackedConnection(t, withSendError(sendErr))

		err := d.handleCommandFrame(tr, commandFrame(t, protocol.CommandRequest{
			RequestID: 41,
			Attached:  true,
		}))

		require.ErrorIs(t, err, sendErr)
		require.Contains(t, logs.String(), "command response send failed")
		require.True(t, trLog.Closed(), "the failed one-shot transport must still close")
	})
}

func TestHandleConnRoutesCommand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		request := protocol.CommandRequest{Version: protocol.Version, Slug: "list-sessions"}
		tr, sends, _ := newConn(t, mustClientEnvelope(request))

		d.handleConn(tr)

		result := awaitCommandResult(t, sends)
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
	})
}

func TestHandleCommandDispatchAndTargetErrors(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(*Daemon)
		request protocol.CommandRequest
		code    uint16
	}{
		{name: "unknown slug", request: protocol.CommandRequest{Slug: "no-such"}, code: protocol.ErrUnknownCommand},
		{name: "non-scriptable command", request: protocol.CommandRequest{Slug: "session-picker"}, code: protocol.ErrNotScriptable},
		{name: "no sessions", request: protocol.CommandRequest{Slug: "split-right"}, code: protocol.ErrNoSuchTarget},
		{name: "ambiguous sessions", arrange: func(d *Daemon) {
			addControlSession(t, d, "one", "t_one", "p_one")
			addControlSession(t, d, "two", "t_two", "p_two")
		}, request: protocol.CommandRequest{Slug: "split-right"}, code: protocol.ErrAmbiguousTarget},
		{name: "missing explicit session", arrange: func(d *Daemon) {
			addControlSession(t, d, "work", "t_work", "p_work")
		}, request: protocol.CommandRequest{Slug: "new-tab", TargetSession: "missing"}, code: protocol.ErrNoSuchTarget},
		{name: "missing stable IDs", arrange: func(d *Daemon) {
			addControlSession(t, d, "work", "t_work", "p_work")
		}, request: protocol.CommandRequest{Slug: "split-right", TargetTab: "t_nope", TargetPane: "p_nope"}, code: protocol.ErrNoSuchTarget},
		{name: "duplicate stable IDs are ambiguous", arrange: func(d *Daemon) {
			addControlSession(t, d, "one", "t_shared", "p_shared")
			addControlSession(t, d, "two", "t_shared", "p_shared")
		}, request: protocol.CommandRequest{Slug: "toast", Args: []string{"hello"}, TargetTab: "t_shared", TargetPane: "p_shared"}, code: protocol.ErrAmbiguousTarget},
		{name: "self requires both IDs", arrange: func(d *Daemon) {
			addControlSession(t, d, "work", "t_work", "p_work")
		}, request: protocol.CommandRequest{Slug: "split-right", Self: true, TargetSession: "work", TargetTab: "t_work"}, code: protocol.ErrNoSuchTarget},
		{name: "self rejects pane from another tab", arrange: func(d *Daemon) {
			sess := addControlSession(t, d, "work", "t_work", "p_work")
			other := newTabWithStableID("t_other", "p_other", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
			other.ctx, other.cancel = context.WithCancel(d.serveCtx)
			sess.tabs = append(sess.tabs, other)
		}, request: protocol.CommandRequest{Slug: "split-right", Self: true, TargetSession: "work", TargetTab: "t_work", TargetPane: "p_other"}, code: protocol.ErrNoSuchTarget},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, nil, newStubClock(t))
				if tt.arrange != nil {
					tt.arrange(d)
				}
				result := sendCommand(t, d, tt.request)
				require.False(t, result.Outcome == protocol.CommandSucceeded)
				require.Equal(t, tt.code, result.Code)
			})
		})
	}
}

func TestHandleCommandResolvesStaleSessionNameByStableIDs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		sess := addControlSession(t, d, "renamed", "t_work", "p_work")

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "toast", Args: []string{"hello"},
			TargetSession: "old-name", TargetTab: "t_work", TargetPane: "p_work",
		})

		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		require.Equal(t, uint64(1), sess.mruAt.Load())
	})
}

func TestHandleCommandStableIDsResolveSessionWithoutSelectingTab(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		sess := addControlSession(t, d, "work", "t_first", "p_first")
		first := sess.tabs[0]
		second := newTabWithStableID("t_second", "p_second", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		second.ctx, second.cancel = context.WithCancel(d.serveCtx)
		sess.mu.Lock()
		sess.tabs = append(sess.tabs, second)
		selectTestAttachmentTabLocked(sess, 0)
		sess.mu.Unlock()

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "rename-tab", Args: []string{"targeted"}, TargetSession: "work",
			TargetTab: "t_second", TargetPane: "p_second",
		})

		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		first.mu.Lock()
		require.Equal(t, "targeted", first.name)
		first.mu.Unlock()
		second.mu.Lock()
		require.Empty(t, second.name)
		second.mu.Unlock()
		sess.mu.Lock()
		require.Zero(t, testAttachmentTabIndexLocked(sess))
		sess.mu.Unlock()
	})
}

func TestHandleCommandStableIDsDoNotRedirectSplitFromCurrentFocus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, closeFactory := newControlPTYFactory(t, nil)
		d := newTestDaemon(t, factory, newStubClock(t))
		t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
		sess := addControlSession(t, d, "work", "t_active", "p_active")
		active := sess.tabs[0]
		originFocus := active.tree.Focus
		origin := active.focusedPane()
		second := newTabWithStableID("t_origin", "p_origin", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		second.ctx, second.cancel = context.WithCancel(d.serveCtx)
		sess.mu.Lock()
		sess.tabs = append(sess.tabs, second)
		selectTestAttachmentTabLocked(sess, 0)
		sess.mu.Unlock()

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "split-right", TargetSession: "work",
			TargetTab: "t_origin", TargetPane: "p_origin",
		})

		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		sess.mu.Lock()
		activeIndex := testAttachmentTabIndexLocked(sess)
		sess.mu.Unlock()
		require.Zero(t, activeIndex)
		active.mu.Lock()
		activePaneCount := len(active.panes)
		activeFocus := active.tree.Focus
		originRetained := active.panes[origin.id] == origin
		active.mu.Unlock()
		require.Equal(t, 2, activePaneCount, "split must mutate the daemon-focused tab")
		require.NotEqual(t, originFocus, activeFocus, "split must focus the new pane beside the daemon-focused pane")
		require.True(t, originRetained)
		second.mu.Lock()
		secondPaneCount := len(second.panes)
		second.mu.Unlock()
		require.Equal(t, 1, secondPaneCount, "stable IDs are only a session locator")
	})
}

func TestHandleCommandSelfTargetsNonActiveTabAndPane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, closeFactory := newControlPTYFactory(t, nil)
		d := newTestDaemon(t, factory, newStubClock(t))
		t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
		sess := addControlSession(t, d, "work", "t_active", "p_active")
		active := sess.tabs[0]
		invoking := newTabWithStableID("t_invoking", "p_invoking", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		invoking.ctx, invoking.cancel = context.WithCancel(d.serveCtx)
		sess.mu.Lock()
		sess.tabs = append(sess.tabs, invoking)
		selectTestAttachmentTabLocked(sess, 0)
		sess.mu.Unlock()

		rename := sendCommand(t, d, protocol.CommandRequest{
			Slug: "rename-tab", Args: []string{"invoking"}, Self: true,
			TargetSession: "work", TargetTab: "t_invoking", TargetPane: "p_invoking",
		})
		require.True(t, rename.Outcome == protocol.CommandSucceeded, rename.Text)
		active.mu.Lock()
		require.Empty(t, active.name)
		active.mu.Unlock()
		invoking.mu.Lock()
		require.Equal(t, "invoking", invoking.name)
		invoking.mu.Unlock()

		split := sendCommand(t, d, protocol.CommandRequest{
			Slug: "split-right", Self: true,
			TargetSession: "work", TargetTab: "t_invoking", TargetPane: "p_invoking",
		})
		require.True(t, split.Outcome == protocol.CommandSucceeded, split.Text)
		active.mu.Lock()
		require.Len(t, active.panes, 1)
		active.mu.Unlock()
		invoking.mu.Lock()
		require.Len(t, invoking.panes, 2)
		beforeFocus := invoking.tree.Focus
		beforeGeneration := invoking.layoutGeneration
		invoking.mu.Unlock()

		grow := sendCommand(t, d, protocol.CommandRequest{
			Slug: "grow-pane-width", Self: true,
			TargetSession: "work", TargetTab: "t_invoking", TargetPane: "p_invoking",
		})
		require.True(t, grow.Outcome == protocol.CommandSucceeded, grow.Text)
		invoking.mu.Lock()
		require.Equal(t, beforeFocus, invoking.tree.Focus, "targeted resize must not refocus the tab")
		require.Equal(t, beforeGeneration+1, invoking.layoutGeneration)
		require.NotZero(t, invoking.tree.Root.Children[0].Weight, "resize must update the invoking tab's shares")
		invoking.mu.Unlock()
		active.mu.Lock()
		require.Len(t, active.panes, 1, "--self resize must not mutate the active tab")
		active.mu.Unlock()

		equalize := sendCommand(t, d, protocol.CommandRequest{
			Slug: "equalize-panes", Self: true,
			TargetSession: "work", TargetTab: "t_invoking", TargetPane: "p_invoking",
		})
		require.True(t, equalize.Outcome == protocol.CommandSucceeded, equalize.Text)
		invoking.mu.Lock()
		require.Equal(t, beforeFocus, invoking.tree.Focus, "targeted equalize must not refocus the tab")
		for _, child := range invoking.tree.Root.Children {
			require.Zero(t, child.Weight, "equalize must clear each target-tab share")
		}
		invoking.mu.Unlock()
	})
}

func TestResizeControlOneShotsTargetDetachedSessions(t *testing.T) {
	targets := []struct {
		name    string
		request func() protocol.CommandRequest
	}{
		{"named", func() protocol.CommandRequest { return protocol.CommandRequest{TargetSession: "work"} }},
		{"unique", func() protocol.CommandRequest { return protocol.CommandRequest{} }},
	}
	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			{
				for _, slug := range []string{"grow-pane-width", "shrink-pane-width", "grow-pane-height", "shrink-pane-height", "equalize-panes"} {
					t.Run(slug, func(t *testing.T) {
						synctest.Test(t, func(t *testing.T) {
							factory, closeFactory := newControlPTYFactory(t, nil)
							d := newTestDaemon(t, factory, newStubClock(t))
							t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
							sess := addControlSession(t, d, "work", "t_work", "p_work")
							require.True(t, sendCommand(t, d, protocol.CommandRequest{Slug: "split-right", TargetSession: "work"}).Outcome == protocol.CommandSucceeded)
							require.True(t, sendCommand(t, d, protocol.CommandRequest{Slug: "split-down", TargetSession: "work"}).Outcome == protocol.CommandSucceeded)
							tb := testAttachmentTab(sess)
							tb.mu.Lock()
							generation := tb.layoutGeneration
							tb.mu.Unlock()
							sess.snapEligible.Store(true)
							sess.snapshotMu.Lock()
							snapshotGeneration := sess.snapshotGeneration
							sess.snapshotMu.Unlock()
							request := target.request()
							request.Slug = slug
							result := sendCommand(t, d, request)
							require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
							require.Empty(t, result.Output)
							tb.mu.Lock()
							require.Equal(t, generation+1, tb.layoutGeneration, "one accepted action has one layout generation boundary")
							tb.mu.Unlock()
							sess.snapshotMu.Lock()
							require.Equal(t, snapshotGeneration+1, sess.snapshotGeneration, "one accepted action has one snapshot dirty boundary")
							sess.snapshotMu.Unlock()
							sess.mu.Lock()
							require.Empty(t, sess.snapshotAttachmentsLocked(), "one-shots must work headless")
							sess.mu.Unlock()
						})
					})
				}
			}
		})
	}
}

func TestResizeControlNonSelfVEVLocatorUsesActiveTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, closeFactory := newControlPTYFactory(t, nil)
		d := newTestDaemon(t, factory, newStubClock(t))
		t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
		sess := addControlSession(t, d, "work", "t_active", "p_active")
		require.True(t, sendCommand(t, d, protocol.CommandRequest{Slug: "split-right", TargetSession: "work"}).Outcome == protocol.CommandSucceeded)
		active := sess.tabs[0]
		locator := newTabWithStableID("t_locator", "p_locator", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		locator.ctx, locator.cancel = context.WithCancel(d.serveCtx)
		sess.mu.Lock()
		sess.tabs = append(sess.tabs, locator)
		selectTestAttachmentTabLocked(sess, 0)
		sess.mu.Unlock()
		active.mu.Lock()
		before := active.layoutGeneration
		active.mu.Unlock()

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "grow-pane-width", TargetSession: "work", TargetTab: "t_locator", TargetPane: "p_locator",
		})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		active.mu.Lock()
		require.Equal(t, before+1, active.layoutGeneration, "stable IDs locate the session but must not redirect a non-self action")
		active.mu.Unlock()
		locator.mu.Lock()
		require.Zero(t, locator.layoutGeneration)
		locator.mu.Unlock()
		sess.mu.Lock()
		require.Zero(t, testAttachmentTabIndexLocked(sess))
		sess.mu.Unlock()
	})
}

func TestResizeControlTooSmallUsesStableFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, closeFactory := newControlPTYFactory(t, nil)
		d := newTestDaemon(t, factory, newStubClock(t))
		t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
		sess := addControlSession(t, d, "work", "t_work", "p_work")
		require.True(t, sendCommand(t, d, protocol.CommandRequest{Slug: "split-right", TargetSession: "work"}).Outcome == protocol.CommandSucceeded)
		tb := testAttachmentTab(sess)
		tb.mu.Lock()
		tb.size.Cols = 41
		tb.bumpLayoutGenerationLocked()
		tb.mu.Unlock()

		result := sendCommand(t, d, protocol.CommandRequest{Slug: "grow-pane-width", TargetSession: "work"})
		require.False(t, result.Outcome == protocol.CommandSucceeded)
		require.Equal(t, protocol.ErrNoSuchTarget, result.Code)
		require.Equal(t, "pane cannot be resized further", result.Text)
	})
}

func TestHandleCommandSelfListPanesUsesInvokingTab(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		sess := addControlSession(t, d, "work", "t_active", "p_active")
		invoking := newTabWithStableID("t_invoking", "p_invoking", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		invoking.ctx, invoking.cancel = context.WithCancel(d.serveCtx)
		sess.mu.Lock()
		sess.tabs = append(sess.tabs, invoking)
		selectTestAttachmentTabLocked(sess, 0)
		sess.mu.Unlock()

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "list-panes", Self: true, JSON: true,
			TargetSession: "work", TargetTab: "t_invoking", TargetPane: "p_invoking",
		})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		require.Contains(t, result.Output, "p_invoking")
		require.NotContains(t, result.Output, "p_active")
	})
}

func TestHandleCommandRenameSessionRejectsInvalidNameAsCommandArgs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		addControlSession(t, d, "work", "t_work", "p_work")

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "rename-session", Args: []string{"invalid name"}, TargetSession: "work",
		})

		require.False(t, result.Outcome == protocol.CommandSucceeded)
		require.Equal(t, protocol.ErrInvalidCommandArgs, result.Code)
	})
}

func TestCloseCommandsReportMutationOutcome(t *testing.T) {
	t.Run("stale close tab target fails", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := newTestDaemon(t, nil, newStubClock(t))
			sess := addControlSession(t, d, "work", "t_work", "p_work")
			stale := newTabWithStableID("t_stale", "p_stale", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
			cmd, ok := command.BySlug("close-tab")
			require.True(t, ok)

			result := d.runControl(cmd, controlExec{
				d: d, sess: sess, tab: stale,
				target: daemonActionTarget{session: sess, tab: stale},
			}, protocol.CommandRequest{Slug: "close-tab"})

			require.False(t, result.Outcome == protocol.CommandSucceeded)
			require.Equal(t, protocol.ErrInternal, result.Code)
			require.Len(t, sess.tabs, 1, "a stale close must retain the live tab")
		})
	})

	t.Run("failed final pane close fails and retains session", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			factory, closeFactory := newControlPTYFactory(t, nil)
			t.Cleanup(closeFactory)
			d := newTestDaemon(t, factory, newStubClock(t))
			d.snapsEnabled = true
			d.persistEnabled = true
			d.snapshotRepository = portsmocks.NewMockSnapshotRepository(t)
			sess := addControlSession(t, d, "work", "t_work", "p_work")
			sess.mu.Lock()
			sess.ephemeral = false
			sess.mu.Unlock()
			sess.snapEligible.Store(true)

			result := sendCommand(t, d, protocol.CommandRequest{Slug: "close-pane", TargetSession: "work"})

			require.False(t, result.Outcome == protocol.CommandSucceeded)
			require.Equal(t, protocol.ErrInternal, result.Code)
			d.mu.Lock()
			require.Same(t, sess, d.sessions[sess.id], "failed final-pane close must retain the session")
			d.mu.Unlock()
			sess.mu.Lock()
			require.Len(t, sess.tabs, 1)
			sess.mu.Unlock()
		})
	})

	t.Run("successful close tab remains successful", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			d := newTestDaemon(t, nil, newStubClock(t))
			sess := addControlSession(t, d, "work", "t_first", "p_first")
			second := newTabWithStableID("t_second", "p_second", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
			second.ctx, second.cancel = context.WithCancel(d.serveCtx)
			sess.mu.Lock()
			sess.tabs = append(sess.tabs, second)
			selectTestAttachmentTabLocked(sess, 1)
			sess.mu.Unlock()

			result := sendCommand(t, d, protocol.CommandRequest{Slug: "close-tab", TargetSession: "work"})

			require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
			sess.mu.Lock()
			require.Len(t, sess.tabs, 1)
			require.Equal(t, "t_second", sess.tabs[0].stableID)
			sess.mu.Unlock()
		})
	})
}

func TestHandleCommandHeadlessMutations(t *testing.T) {
	tests := []struct {
		name   string
		slug   string
		args   []string
		verify func(*testing.T, *Daemon, *session)
	}{
		{name: "split focused pane", slug: "split-right", verify: func(t *testing.T, _ *Daemon, sess *session) {
			tb := testAttachmentTab(sess)
			tb.mu.Lock()
			defer tb.mu.Unlock()
			require.Len(t, tb.panes, 2)
		}},
		{name: "create tab from retained viewport", slug: "new-tab", verify: func(t *testing.T, _ *Daemon, sess *session) {
			sess.mu.Lock()
			defer sess.mu.Unlock()
			require.Len(t, sess.tabs, 2)
			require.Equal(t, 0, testAttachmentTabIndexLocked(sess))
		}},
		{name: "rename tab", slug: "rename-tab", args: []string{"logs"}, verify: func(t *testing.T, _ *Daemon, sess *session) {
			tb := testAttachmentTab(sess)
			tb.mu.Lock()
			defer tb.mu.Unlock()
			require.Equal(t, "logs", tb.name)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				factory, closeFactory := newControlPTYFactory(t, nil)
				d := newTestDaemon(t, factory, newStubClock(t))
				t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
				sess := addControlSession(t, d, "work", "t_work", "p_work")

				result := sendCommand(t, d, protocol.CommandRequest{Slug: tt.slug, Args: tt.args, TargetSession: "work"})

				require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
				tt.verify(t, d, sess)
			})
		})
	}
}

func TestHandleCommandNewSessionInheritsHeadlessIdentityAndViewport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, closeFactory := newControlPTYFactory(t, nil)
		d := newTestDaemon(t, factory, newStubClock(t))
		t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
		source := addControlSession(t, d, "work", "t_work", "p_work")
		source.mu.Lock()
		source.cwd = "/tmp/work"
		source.env = []string{"INHERITED=yes"}
		source.tabs[0].size = domain.Size{Cols: 118, Rows: 38}
		source.mu.Unlock()

		result := sendCommand(t, d, protocol.CommandRequest{Slug: "new-session", Args: []string{"scripted"}, TargetSession: "work"})

		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		d.mu.Lock()
		created := d.findByNameLocked("scripted")
		d.mu.Unlock()
		require.NotNil(t, created)
		created.mu.Lock()
		require.Empty(t, created.snapshotAttachmentsLocked())
		require.Equal(t, "/tmp/work", created.cwd)
		require.Equal(t, []string{"INHERITED=yes"}, created.env)
		tb := created.tabs[0]
		created.mu.Unlock()
		tb.mu.Lock()
		require.Equal(t, domain.Size{Cols: 118, Rows: 38}, tb.size)
		tb.mu.Unlock()
		require.Empty(t, source.snapshotAttachments())

		taken := sendCommand(t, d, protocol.CommandRequest{Slug: "new-session", Args: []string{"scripted"}, TargetSession: "work"})
		require.False(t, taken.Outcome == protocol.CommandSucceeded)
		require.Equal(t, protocol.ErrNameTaken, taken.Code)
	})
}

func TestHandleCommandNewSessionPreservesSourceGeometry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, closeFactory := newControlPTYFactory(t, nil)
		d := newTestDaemon(t, factory, newStubClock(t))
		t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
		source := addControlSession(t, d, "work", "t_work", "p_work")
		client := &attachedClient{}
		client.setGeometry(domain.Geometry{
			Size: domain.Size{Cols: 120, Rows: 40}, PixelWidth: 1200, PixelHeight: 800,
		})
		require.True(t, source.registerAttachment(client))

		result := sendCommand(t, d, protocol.CommandRequest{Slug: "new-session", Args: []string{"scripted"}, TargetSession: "work"})

		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		d.mu.Lock()
		created := d.findByNameLocked("scripted")
		d.mu.Unlock()
		require.NotNil(t, created)
		created.mu.Lock()
		tb := created.tabs[0]
		created.mu.Unlock()
		tb.mu.Lock()
		pane := tb.focusedPane()
		require.NotNil(t, pane)
		require.Equal(t, domain.Geometry{
			Size: domain.Size{Cols: 120, Rows: 38}, PixelWidth: 1200, PixelHeight: 760,
		}, pane.geometry)
		tb.mu.Unlock()
	})
}

func TestHandleCommandValidatesToastAndQueuesForDetachedSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		sess := addControlSession(t, d, "work", "t_work", "p_work")

		bad := sendCommand(t, d, protocol.CommandRequest{Slug: "toast", Args: []string{"-l", "loud", "hello"}, TargetSession: "work"})
		require.False(t, bad.Outcome == protocol.CommandSucceeded)
		require.Equal(t, protocol.ErrInvalidCommandArgs, bad.Code)

		good := sendCommand(t, d, protocol.CommandRequest{Slug: "toast", Args: []string{"-l", "warn", "hello"}, TargetSession: "work"})
		require.True(t, good.Outcome == protocol.CommandSucceeded, good.Text)
		d.notices.mu.Lock()
		require.Len(t, d.notices.pending, 1)
		require.Equal(t, domain.NoticeUser, d.notices.pending[0].Code)
		require.Equal(t, sess.id, d.notices.pending[0].SessionID)
		d.notices.mu.Unlock()
	})
}

func TestHandleCommandListingsContainStableIDsMarkersAndCWD(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		sess := addControlSession(t, d, "work", "t_work", "p_work")
		sess.tabs[0].name = "shell"

		sessions := sendCommand(t, d, protocol.CommandRequest{Slug: "list-sessions"})
		require.True(t, sessions.Outcome == protocol.CommandSucceeded, sessions.Text)
		require.Contains(t, sessions.Output, "NAME\tSTATE\tTABS\tATTACHED\tACTIVE")
		require.Contains(t, sessions.Output, "work\tephemeral\t1\tfalse\ttrue")

		tabs := sendCommand(t, d, protocol.CommandRequest{Slug: "list-tabs", TargetSession: "work"})
		require.True(t, tabs.Outcome == protocol.CommandSucceeded, tabs.Text)
		require.Contains(t, tabs.Output, "0\tt_work\tshell\t1\ttrue")

		panes := sendCommand(t, d, protocol.CommandRequest{Slug: "list-panes", TargetSession: "work", JSON: true})
		require.True(t, panes.Outcome == protocol.CommandSucceeded, panes.Text)
		var decoded []map[string]any
		require.NoError(t, json.Unmarshal([]byte(panes.Output), &decoded))
		require.Len(t, decoded, 1)
		require.Equal(t, "p_work", decoded[0]["id"])
		require.Equal(t, "/tmp/work", decoded[0]["cwd"])
		require.Equal(t, true, decoded[0]["focused"])
	})
}

func TestHandleCommandEnvExportsTargetSessionEnvironment(t *testing.T) {
	tests := []struct {
		name    string
		request protocol.CommandRequest
		want    string
	}{
		{
			name:    "text by session name",
			request: protocol.CommandRequest{Slug: "env", TargetSession: "work"},
			want:    "WAYLAND_DISPLAY=wayland-1\n",
		},
		{
			name:    "json from inside a pane",
			request: protocol.CommandRequest{Slug: "env", TargetTab: "t_work", TargetPane: "p_work", JSON: true},
			want:    `{"DISPLAY":null,"SSH_AGENT_PID":null,"SSH_AUTH_SOCK":null,"SSH_CLIENT":null,"SSH_CONNECTION":null,"SSH_TTY":null,"WAYLAND_DISPLAY":"wayland-1","XAUTHORITY":null,"XDG_CURRENT_DESKTOP":null,"XDG_SESSION_CLASS":null,"XDG_SESSION_DESKTOP":null,"XDG_SESSION_ID":null,"XDG_SESSION_TYPE":null}` + "\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, nil, newStubClock(t))
				sess := addControlSession(t, d, "work", "t_work", "p_work")
				sess.mu.Lock()
				sess.env = []string{"SHELL=/bin/sh", "SECRET=hidden", "WAYLAND_DISPLAY=wayland-1"}
				sess.mu.Unlock()

				result := sendCommand(t, d, tt.request)
				require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
				require.Equal(t, tt.want, result.Output)
			})
		})
	}
}

func TestRemoteCatalogLeavesStoppedSessionsStopped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		d.mu.Lock()
		d.inactive["old"] = inactiveSession{name: "old", cwd: "/tmp/old", createdAt: 1, incarnation: domain.IncarnationID{3}, state: protocol.SessionDown}
		d.mu.Unlock()

		result := sendCommand(t, d, protocol.CommandRequest{Slug: "remote-catalog", JSON: true})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)

		// Observation is read-only: the stopped record stays stopped, is not
		// resumed into a live session, and is not purged.
		d.mu.Lock()
		defer d.mu.Unlock()
		entry, ok := d.inactive["old"]
		require.True(t, ok, "stopped record must survive observation")
		require.Equal(t, protocol.SessionDown, entry.state)
		for _, sess := range d.sessions {
			sess.mu.Lock()
			name := sess.name
			sess.mu.Unlock()
			require.NotEqual(t, "old", name, "observation must not resume stopped sessions")
		}
	})
}

func TestRemoteCatalogJSONOutput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		work := addControlSession(t, d, "work", "t_work", "p_work")
		work.incarnation[0] = 1
		work.ephemeral = false
		work.registerAttachment(&attachedClient{})
		work.mruAt.Store(2)
		tb := newTabWithStableID("t_work_2", "p_work_2", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		tb.ctx, tb.cancel = context.WithCancel(d.serveCtx)
		work.mu.Lock()
		work.tabs = append(work.tabs, tb)
		work.mu.Unlock()

		build := addControlSession(t, d, "build", "t_build", "p_build")
		build.incarnation[0] = 2
		build.ephemeral = true
		build.mruAt.Store(1)

		d.mu.Lock()
		d.inactive["old"] = inactiveSession{name: "old", cwd: "/tmp/old", createdAt: 1, incarnation: domain.IncarnationID{3}, state: protocol.SessionDown}
		// Live runtime authority wins if both registries contain the same name.
		d.inactive["work"] = inactiveSession{name: "work", cwd: "/tmp/work", createdAt: 1, incarnation: domain.IncarnationID{4}, state: protocol.SessionDown}
		d.mu.Unlock()

		listBefore := sendCommand(t, d, protocol.CommandRequest{Slug: "list-sessions"})
		require.True(t, listBefore.Outcome == protocol.CommandSucceeded, listBefore.Text)

		missingJSON := sendCommand(t, d, protocol.CommandRequest{Slug: "remote-catalog"})
		require.False(t, missingJSON.Outcome == protocol.CommandSucceeded)
		require.Equal(t, protocol.ErrInvalidCommandArgs, missingJSON.Code)

		withArgs := sendCommand(t, d, protocol.CommandRequest{Slug: "remote-catalog", Args: []string{"extra"}, JSON: true})
		require.False(t, withArgs.Outcome == protocol.CommandSucceeded)
		require.Equal(t, protocol.ErrInvalidCommandArgs, withArgs.Code)

		result := sendCommand(t, d, protocol.CommandRequest{Slug: "remote-catalog", JSON: true})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		require.True(t, strings.HasSuffix(result.Output, "\n"), "catalog output must be newline-terminated")

		var catalog catalogue.RemoteCatalog
		require.NoError(t, json.Unmarshal([]byte(result.Output), &catalog))
		require.Equal(t, protocol.Version, catalog.ProtocolVersion)

		raw := map[string]json.RawMessage{}
		require.NoError(t, json.Unmarshal([]byte(result.Output), &raw))
		require.Len(t, raw, 3)
		_, hasProtocol := raw["protocol_version"]
		_, hasSchema := raw["schema_version"]
		_, hasSessions := raw["sessions"]
		require.True(t, hasProtocol && hasSchema && hasSessions)

		require.Equal(t, []catalogue.RemoteCatalogSession{
			{LifecycleID: build.incarnation, Name: "build", State: "up", Ephemeral: true, Tabs: []catalogue.RemoteCatalogTab{{ID: "t_build", Name: "1", Detail: " (sh)"}}, ActiveTabID: "t_build", LastUsedSeq: 1},
			{LifecycleID: domain.IncarnationID{3}, Name: "old", State: "down", Tabs: []catalogue.RemoteCatalogTab{}},
			{LifecycleID: work.incarnation, Name: "work", State: "up", Tabs: []catalogue.RemoteCatalogTab{{ID: "t_work", Name: "1", Detail: " (sh)"}, {ID: "t_work_2", Index: 1, Name: "2", Detail: " (sh)"}}, Attached: true, ActiveTabID: "t_work", LastUsedSeq: 2},
		}, catalog.Sessions)

		require.Equal(t, catalogue.RemoteCatalogSessionDown, catalog.Sessions[1].State)

		listAfter := sendCommand(t, d, protocol.CommandRequest{Slug: "list-sessions"})
		require.True(t, listAfter.Outcome == protocol.CommandSucceeded, listAfter.Text)
		require.Equal(t, listBefore.Output, listAfter.Output)
		require.Contains(t, listAfter.Output, "work\tnamed\t2\ttrue\t")
		require.NotContains(t, listAfter.Output, "old")
	})
}

func TestRemoteCatalogExportsAgentActivity(t *testing.T) {
	tests := []struct {
		name    string
		status  *agentPaneStatus
		off     bool
		stopped bool
		want    domain.AgentActivity
	}{
		{name: "working", status: &agentPaneStatus{state: agentactivity.Working}, want: domain.AgentActivityWorking},
		{name: "done", status: &agentPaneStatus{state: agentactivity.Idle, done: true}, want: domain.AgentActivityDone},
		{name: "blocked", status: &agentPaneStatus{state: agentactivity.Blocked}, want: domain.AgentActivityBlocked},
		{name: "idle", status: &agentPaneStatus{state: agentactivity.Idle}, want: domain.AgentActivityNone},
		{name: "no agent", want: domain.AgentActivityNone},
		// The scheduler has not run yet, so the indicator is still published.
		{name: "activity off", status: &agentPaneStatus{state: agentactivity.Working}, off: true, want: domain.AgentActivityNone},
		{name: "stopped session", stopped: true, want: domain.AgentActivityNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, nil, newStubClock(t))
				if tt.stopped {
					d.mu.Lock()
					d.inactive["work"] = inactiveSession{name: "work", cwd: "/tmp/work", createdAt: 1, incarnation: domain.IncarnationID{1}, state: protocol.SessionDown, tabNames: []string{"shell"}}
					d.mu.Unlock()
				} else {
					sess := addControlSession(t, d, "work", "t_work", "p_work")
					sess.incarnation[0] = 1
					if tt.status != nil {
						seedAgentStatus(d, sess, sess.tabs[0], sess.tabs[0].focusedPane(), *tt.status)
					}
				}
				if tt.off {
					cfg := domain.Defaults()
					cfg.Agents.Activity = false
					d.ApplyConfig(cfg)
				}

				result := sendCommand(t, d, protocol.CommandRequest{Slug: "remote-catalog", JSON: true})
				require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
				var catalog catalogue.RemoteCatalog
				require.NoError(t, json.Unmarshal([]byte(result.Output), &catalog))
				require.Len(t, catalog.Sessions, 1)
				require.Len(t, catalog.Sessions[0].Tabs, 1)
				require.Equal(t, tt.want, catalog.Sessions[0].Tabs[0].Agent)
			})
		})
	}
}

func TestRemoteCatalogRefreshesFocusedTabTitle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		sess := addControlSession(t, d, "work", "t_work", "p_work")
		sess.incarnation[0] = 1
		tb := sess.tabs[0]
		tb.name = "shell"
		p := tb.focusedPane()
		pty := portsmocks.NewMockPTY(t)
		pty.EXPECT().ForegroundPgid().Return(1234, nil).Once()
		p.pty = pty
		d.proc = newProcessInspector(t, processInspectorFuncs{comm: func(pid int) (string, error) {
			require.Equal(t, 1234, pid)
			return "fish", nil
		}})

		result := sendCommand(t, d, protocol.CommandRequest{Slug: "remote-catalog", JSON: true})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
		var catalog catalogue.RemoteCatalog
		require.NoError(t, json.Unmarshal([]byte(result.Output), &catalog))
		require.Equal(t, []catalogue.RemoteCatalogSession{{
			LifecycleID: sess.incarnation,
			Name:        "work",
			State:       "up",
			Ephemeral:   true,
			Tabs: []catalogue.RemoteCatalogTab{{
				ID:     "t_work",
				Index:  0,
				Name:   "shell",
				Detail: " (fish)",
			}},
			ActiveTabID: "t_work",
			LastUsedSeq: 1,
		}}, catalog.Sessions)
	})
}

func TestRemoteCatalogRejectsTooManyTabs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		sess := addControlSession(t, d, "work", "t_work", "p_work")
		sess.mu.Lock()
		sess.tabs = make([]*tab, catalogue.RemoteCatalogMaxTabsPerSess+1)
		for i := range sess.tabs {
			sess.tabs[i] = newTabWithStableID(
				fmt.Sprintf("tab-%d", i), fmt.Sprintf("pane-%d", i), newQuietPTY(t), domain.Size{Cols: 80, Rows: 22},
			)
		}
		sess.mu.Unlock()

		result := sendCommand(t, d, protocol.CommandRequest{Slug: "remote-catalog", JSON: true})
		require.False(t, result.Outcome == protocol.CommandSucceeded)
		require.Contains(t, result.Text, "too many tabs")
	})
}

//testpolicy:realtime the serialized second command parks on a sync.Mutex, which is not durably blocked, so synctest.Wait cannot observe it.
func TestHandleCommandSerializesSelfTargetOnNonActiveTab(t *testing.T) {
	gate := &ptyOpenGate{entered: make(chan struct{}), release: make(chan struct{})}
	factory, closeFactory := newControlPTYFactory(t, gate)
	t.Cleanup(closeFactory)
	d := newTestDaemon(t, factory, newStubClock(t))
	t.Cleanup(func() { closeFactory(); d.sessWg.Wait() })
	sess := addControlSession(t, d, "work", "t_active", "p_active")
	target := newTabWithStableID("t_invoking", "p_invoking", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
	target.ctx, target.cancel = context.WithCancel(d.serveCtx)
	sess.mu.Lock()
	sess.tabs = append(sess.tabs, target)
	selectTestAttachmentTabLocked(sess, 0)
	sess.mu.Unlock()
	original := target.tree.Focus

	firstFrame := commandFrame(t, protocol.CommandRequest{
		Slug: "split-right", Self: true, TargetSession: "work",
		TargetTab: "t_invoking", TargetPane: "p_invoking",
	})
	firstTransport, firstSends, _ := newConn(t, firstFrame)
	firstDone := make(chan struct{})
	go func() {
		if err := d.handleCommandFrame(firstTransport, firstFrame); err != nil {
			t.Errorf("handle first command: %v", err)
		}
		close(firstDone)
	}()
	select {
	case <-gate.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first command did not enter its blocked action")
	}

	secondFrame := commandFrame(t, protocol.CommandRequest{
		Slug: "focus-pane-right", Self: true, TargetSession: "work",
		TargetTab: "t_invoking", TargetPane: "p_invoking",
	})
	secondTransport, secondSends, _ := newConn(t, secondFrame)
	secondDone := make(chan struct{})
	go func() {
		if err := d.handleCommandFrame(secondTransport, secondFrame); err != nil {
			t.Errorf("handle second command: %v", err)
		}
		close(secondDone)
	}()
	select {
	case <-secondDone:
		t.Fatal("second command bypassed serialization")
	case <-time.After(100 * time.Millisecond):
	}
	close(gate.release)
	<-firstDone
	<-secondDone
	// Both handlers returned, so their results are already queued.
	for _, sends := range []chan wire.Envelope{firstSends, secondSends} {
		reply := <-sends
		for envelopeMessageName(t, reply.Payload) != "CommandResult" {
			reply = <-sends
		}
		require.True(t, decodeServerMessage(t, reply).(protocol.CommandResult).Outcome == protocol.CommandSucceeded)
	}

	sess.mu.Lock()
	require.Zero(t, testAttachmentTabIndexLocked(sess), "self commands must not select the invoking tab")
	sess.mu.Unlock()
	target.mu.Lock()
	defer target.mu.Unlock()
	require.Len(t, target.panes, 2)
	require.NotEqual(t, original, target.tree.Focus, "second command must execute after the split creates its right neighbor")
}

func TestControlMoveRejectsMissingAttachmentCapability(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		source := addControlSession(t, d, "work", "t_work", "p_work")
		destination := addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")
		tb := source.tabs[0]
		tb.mu.Lock()
		pane := tb.focusedPane()
		tb.mu.Unlock()
		ac := &attachedClient{tr: newQuietConnection(t)}
		ac.setSession(source)

		source.mu.Lock()
		require.True(t, source.registerAttachmentLocked(ac))
		target := daemonActionTarget{session: source, attachment: ac, tab: tb, pane: pane}
		require.True(t, source.unregisterAttachmentLocked(ac))
		source.mu.Unlock()

		err := (controlExec{d: d, sess: source, tab: tb, target: target}).MovePane(destination.name, destination.tabs[0].stableID)
		require.ErrorIs(t, err, errMoveStaleTarget)
	})
}

func TestHandleCommandMovePaneUsesActiveFocusedSourceWithSessionFlag(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		source := addControlSession(t, d, "work", "t_active", "p_active")
		inactive := newTabWithStableID("t_inactive", "p_inactive", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		inactive.ctx, inactive.cancel = context.WithCancel(d.serveCtx)
		publishTiledPaneOwners(source, inactive)
		source.mu.Lock()
		source.tabs = append(source.tabs, inactive)
		selectTestAttachmentTabLocked(source, 0)
		source.mu.Unlock()
		destination := addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "move-pane", Args: []string{"dest", "t_dest"}, TargetSession: "work",
		})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)

		source.mu.Lock()
		require.Len(t, source.tabs, 1)
		require.Equal(t, "t_inactive", source.tabs[0].stableID)
		source.mu.Unlock()
		destination.mu.Lock()
		destTab := destination.tabs[0]
		destination.mu.Unlock()
		destTab.mu.Lock()
		var moved *pane
		for _, candidate := range destTab.panes {
			if candidate.stableID == "p_active" {
				moved = candidate
			}
		}
		require.NotNil(t, moved)
		destTab.mu.Unlock()
	})
}

// TestHandleCommandMovePanePurgeAdmissionMapsToRetryableError proves a move
// command rejected because a transient KillAll purge owns the exact lifecycle
// set surfaces the same retryable internal outcome as the create path, instead
// of misreporting the destination as gone.
func TestHandleCommandMovePanePurgeAdmissionMapsToRetryableError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		addControlSession(t, d, "work", "t_work", "p_work")
		addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")

		beginTestPurgeAdmission(t, d)
		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "move-pane", Args: []string{"dest", "t_dest"}, TargetSession: "work",
		})
		require.False(t, result.Outcome == protocol.CommandSucceeded)
		require.Equal(t, protocol.ErrInternal, result.Code)
		require.Equal(t, errPurgeAdmissionClosed.Error(), result.Text)
		d.endPurgeAdmission()
	})
}

func TestHandleCommandMovePaneSelfUsesStableSourceIDs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		source := addControlSession(t, d, "work", "t_active", "p_active")
		inactive := newTabWithStableID("t_inactive", "p_inactive", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		inactive.ctx, inactive.cancel = context.WithCancel(d.serveCtx)
		publishTiledPaneOwners(source, inactive)
		source.mu.Lock()
		source.tabs = append(source.tabs, inactive)
		selectTestAttachmentTabLocked(source, 0)
		source.mu.Unlock()
		destination := addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "move-pane", Args: []string{"dest", "t_dest"}, Self: true,
			TargetSession: "work", TargetTab: "t_inactive", TargetPane: "p_inactive",
		})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)

		active := source.tabs[0]
		active.mu.Lock()
		require.Len(t, active.panes, 1)
		require.Equal(t, "p_active", active.panes[layout.PaneID("pane-1")].stableID)
		active.mu.Unlock()
		destination.mu.Lock()
		destTab := destination.tabs[0]
		destination.mu.Unlock()
		destTab.mu.Lock()
		var moved *pane
		for _, candidate := range destTab.panes {
			if candidate.stableID == "p_inactive" {
				moved = candidate
			}
		}
		require.NotNil(t, moved)
		destTab.mu.Unlock()
	})
}

func TestHandleCommandMoveTabUsesActiveTabWithoutSelf(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		source := addControlSession(t, d, "work", "t_first", "p_first")
		publishTiledPaneOwners(source, source.tabs[0])
		second := newTabWithStableID("t_second", "p_second", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		second.ctx, second.cancel = context.WithCancel(d.serveCtx)
		publishTiledPaneOwners(source, second)
		source.mu.Lock()
		source.tabs = append(source.tabs, second)
		selectTestAttachmentTabLocked(source, 0)
		source.mu.Unlock()
		destination := addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "move-tab", Args: []string{"dest"}, TargetSession: "work", Self: false,
			TargetTab: "t_second", TargetPane: "p_second",
		})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)

		source.mu.Lock()
		require.Len(t, source.tabs, 1)
		require.Equal(t, "t_second", source.tabs[0].stableID)
		source.mu.Unlock()
		destination.mu.Lock()
		require.Len(t, destination.tabs, 2)
		require.Equal(t, "t_first", destination.tabs[1].stableID)
		destination.mu.Unlock()
	})
}

func TestHandleCommandMoveTabSelfUsesStableTab(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		source := addControlSession(t, d, "work", "t_first", "p_first")
		second := newTabWithStableID("t_second", "p_second", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		second.ctx, second.cancel = context.WithCancel(d.serveCtx)
		publishTiledPaneOwners(source, second)
		source.mu.Lock()
		source.tabs = append(source.tabs, second)
		selectTestAttachmentTabLocked(source, 0)
		source.mu.Unlock()
		destination := addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "move-tab", Args: []string{"dest"}, Self: true,
			TargetSession: "work", TargetTab: "t_second", TargetPane: "p_second",
		})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)

		source.mu.Lock()
		require.Len(t, source.tabs, 1)
		require.Equal(t, "t_first", source.tabs[0].stableID)
		source.mu.Unlock()
		destination.mu.Lock()
		require.Len(t, destination.tabs, 2)
		require.Equal(t, "t_second", destination.tabs[1].stableID)
		destination.mu.Unlock()
	})
}

func TestHandleCommandMoveCommandsRejectInvalidArgsAndTargets(t *testing.T) {
	tests := []struct {
		name    string
		arrange func(*Daemon) protocol.CommandRequest
		code    uint16
		text    string
	}{
		{
			name: "move-pane missing destination session",
			arrange: func(d *Daemon) protocol.CommandRequest {
				addControlSession(t, d, "work", "t_work", "p_work")
				return protocol.CommandRequest{Slug: "move-pane", Args: []string{"work", "t_work"}, TargetSession: "work"}
			},
			code: protocol.ErrNoSuchTarget,
			text: "move request is invalid",
		},
		{
			name: "move-pane unknown destination session",
			arrange: func(d *Daemon) protocol.CommandRequest {
				addControlSession(t, d, "work", "t_work", "p_work")
				return protocol.CommandRequest{Slug: "move-pane", Args: []string{"missing", "t_dest"}, TargetSession: "work"}
			},
			code: protocol.ErrNoSuchTarget,
			text: "move target is no longer available",
		},
		{
			name: "move-pane destination tab not in session",
			arrange: func(d *Daemon) protocol.CommandRequest {
				addControlSession(t, d, "work", "t_work", "p_work")
				addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")
				return protocol.CommandRequest{Slug: "move-pane", Args: []string{"dest", "t_other"}, TargetSession: "work"}
			},
			code: protocol.ErrNoSuchTarget,
			text: "move target is no longer available",
		},
		{
			name: "move-pane same source tab",
			arrange: func(d *Daemon) protocol.CommandRequest {
				addControlSession(t, d, "work", "t_work", "p_work")
				return protocol.CommandRequest{Slug: "move-pane", Args: []string{"work", "t_work"}, TargetSession: "work"}
			},
			code: protocol.ErrNoSuchTarget,
			text: "move request is invalid",
		},
		{
			name: "move-tab same session",
			arrange: func(d *Daemon) protocol.CommandRequest {
				addControlSession(t, d, "work", "t_work", "p_work")
				return protocol.CommandRequest{Slug: "move-tab", Args: []string{"work"}, TargetSession: "work"}
			},
			code: protocol.ErrNoSuchTarget,
			text: "move request is invalid",
		},
		{
			name: "move-tab stopping destination",
			arrange: func(d *Daemon) protocol.CommandRequest {
				addControlSession(t, d, "work", "t_work", "p_work")
				destination := addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")
				destination.teardownMu.Lock()
				destination.teardownActive = true
				destination.teardownMu.Unlock()
				return protocol.CommandRequest{Slug: "move-tab", Args: []string{"dest"}, TargetSession: "work"}
			},
			code: protocol.ErrNoSuchTarget,
			text: "move target is no longer available",
		},
		{
			name: "move-pane too few args",
			arrange: func(d *Daemon) protocol.CommandRequest {
				addControlSession(t, d, "work", "t_work", "p_work")
				return protocol.CommandRequest{Slug: "move-pane", Args: []string{"dest"}, TargetSession: "work"}
			},
			code: protocol.ErrInvalidCommandArgs,
		},
		{
			name: "move-pane too many args",
			arrange: func(d *Daemon) protocol.CommandRequest {
				addControlSession(t, d, "work", "t_work", "p_work")
				return protocol.CommandRequest{Slug: "move-pane", Args: []string{"dest", "t_dest", "extra"}, TargetSession: "work"}
			},
			code: protocol.ErrInvalidCommandArgs,
		},
		{
			name: "move-tab missing destination",
			arrange: func(d *Daemon) protocol.CommandRequest {
				addControlSession(t, d, "work", "t_work", "p_work")
				return protocol.CommandRequest{Slug: "move-tab", TargetSession: "work"}
			},
			code: protocol.ErrInvalidCommandArgs,
		},
		{
			name: "explicit session name without IDs remains authoritative",
			arrange: func(d *Daemon) protocol.CommandRequest {
				addControlSession(t, d, "renamed", "t_work", "p_work")
				addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")
				return protocol.CommandRequest{Slug: "move-pane", Args: []string{"dest", "t_dest"}, TargetSession: "old-name"}
			},
			code: protocol.ErrNoSuchTarget,
			text: "no such session: old-name",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, nil, newStubClock(t))
				request := tt.arrange(d)
				result := sendCommand(t, d, request)
				require.False(t, result.Outcome == protocol.CommandSucceeded)
				require.Equal(t, tt.code, result.Code)
				if tt.text != "" {
					require.Equal(t, tt.text, result.Text)
				}
			})
		})
	}
}

func TestHandleCommandMovePaneRelocatedStableIDsOverrideAdvisorySessionName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		advisory := addControlSession(t, d, "old-name", "t_other", "p_other")
		source := addControlSession(t, d, "renamed", "t_work", "p_work")
		destination := addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "move-pane", Args: []string{"dest", "t_dest"}, Self: true,
			TargetSession: "old-name", TargetTab: "t_work", TargetPane: "p_work",
		})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)

		source.mu.Lock()
		require.Len(t, source.tabs, 0)
		source.mu.Unlock()
		advisory.mu.Lock()
		require.Len(t, advisory.tabs, 1, "the advisory session-name match must remain untouched")
		advisory.mu.Unlock()
		destination.mu.Lock()
		destTab := destination.tabs[0]
		destination.mu.Unlock()
		destTab.mu.Lock()
		require.Len(t, destTab.panes, 2)
		destTab.mu.Unlock()
	})
}

func TestHandleCommandMovePaneStableIDsLocateSessionWithoutSelfRedirect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		source := addControlSession(t, d, "renamed", "t_active", "p_active")
		inactive := newTabWithStableID("t_inactive", "p_inactive", newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
		inactive.ctx, inactive.cancel = context.WithCancel(d.serveCtx)
		publishTiledPaneOwners(source, inactive)
		source.mu.Lock()
		source.tabs = append(source.tabs, inactive)
		selectTestAttachmentTabLocked(source, 1)
		source.mu.Unlock()
		destination := addNamedMoveDestination(t, d, "dest", "t_dest", "p_dest")

		result := sendCommand(t, d, protocol.CommandRequest{
			Slug: "move-pane", Args: []string{"dest", "t_dest"}, Self: true,
			TargetSession: "old-name", TargetTab: "t_inactive", TargetPane: "p_inactive",
		})
		require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)

		source.mu.Lock()
		require.Len(t, source.tabs, 1)
		require.Equal(t, "t_active", source.tabs[0].stableID)
		source.mu.Unlock()
		destination.mu.Lock()
		destTab := destination.tabs[0]
		destination.mu.Unlock()
		destTab.mu.Lock()
		var moved *pane
		for _, candidate := range destTab.panes {
			if candidate.stableID == "p_inactive" {
				moved = candidate
			}
		}
		require.NotNil(t, moved)
		destTab.mu.Unlock()
	})
}

func TestHandleCommandOppositeMoveCommandsDoNotDeadlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, left, _, _ := newManualSessionWithPTYs(t, newQuietPTY(t), newQuietPTY(t))
		left.mu.Lock()
		left.name = "left"
		left.tabs[0].stableID = "left-moved"
		selectTestAttachmentTabLocked(left, 0)
		left.mu.Unlock()

		right := addMoveTabTestSession(t, d, "right", "right-stays")
		rightMoved := newTabWithStableID("right-moved", "right-pane", newQuietPTY(t), domain.Size{Cols: 80, Rows: 23})
		rightMoved.ctx, rightMoved.cancel = context.WithCancel(right.ctx)
		publishTiledPaneOwners(right, rightMoved)
		right.mu.Lock()
		right.tabs = append(right.tabs, rightMoved)
		selectTestAttachmentTabLocked(right, 1)
		right.mu.Unlock()

		leftFrame := commandFrame(t, protocol.CommandRequest{
			Slug: "move-tab", Args: []string{"right"}, TargetSession: "left",
		})
		rightFrame := commandFrame(t, protocol.CommandRequest{
			Slug: "move-tab", Args: []string{"left"}, TargetSession: "right",
		})
		leftTransport, leftSends, _ := newConn(t, leftFrame)
		rightTransport, rightSends, _ := newConn(t, rightFrame)
		start := make(chan struct{})
		done := make(chan struct{}, 2)
		go func() {
			<-start
			if err := d.handleCommandFrame(leftTransport, leftFrame); err != nil {
				t.Errorf("handle left command: %v", err)
			}
			done <- struct{}{}
		}()
		go func() {
			<-start
			if err := d.handleCommandFrame(rightTransport, rightFrame); err != nil {
				t.Errorf("handle right command: %v", err)
			}
			done <- struct{}{}
		}()
		close(start)
		for _, sends := range []chan wire.Envelope{leftSends, rightSends} {
			select {
			case <-done:
				result := awaitCommandResult(t, sends)
				require.True(t, result.Outcome == protocol.CommandSucceeded, result.Text)
			case <-time.After(5 * time.Second):
				t.Fatal("opposite-direction move commands deadlocked")
			}
		}
	})
}

func addNamedMoveDestination(t *testing.T, d *Daemon, name, tabID, paneID string) *session {
	ctx, cancel := context.WithCancel(d.serveCtx)
	tb := newTabWithStableID(tabID, paneID, newQuietPTY(t), domain.Size{Cols: 80, Rows: 23})
	tb.ctx, tb.cancel = context.WithCancel(ctx)
	sess := &session{sessionCore: sessionCore{id: domain.SessionID("sess-" + name), name: name, incarnation: domain.IncarnationID{5},
		ephemeral: true}, ctx: ctx, cancel: cancel, tabs: []*tab{tb},
	}
	publishTiledPaneOwners(sess, tb)
	d.mu.Lock()
	d.sessions[sess.id] = sess
	d.mu.Unlock()
	return sess
}

func commandFrame(t *testing.T, request protocol.CommandRequest) wire.Envelope {
	t.Helper()
	if request.Version == 0 {
		request.Version = protocol.Version
	}
	return mustClientEnvelope(request)
}

func sendCommand(t *testing.T, d *Daemon, request protocol.CommandRequest) protocol.CommandResult {
	t.Helper()
	frame := commandFrame(t, request)
	tr, sends, _ := newConn(t, frame)
	require.NoError(t, d.handleCommandFrame(tr, frame))
	return awaitCommandResult(t, sends)
}

func awaitCommandResult(t *testing.T, sends chan wire.Envelope) protocol.CommandResult {
	t.Helper()
	reply := requireFrame(t, sends, "CommandResult")
	return decodeServerMessage(t, reply).(protocol.CommandResult)
}

// ptyOpenGate coordinates the first Open without implementing a port.
type ptyOpenGate struct {
	entered chan struct{}
	release chan struct{}
}

func newControlPTYFactory(t testing.TB, gate *ptyOpenGate) (*portsmocks.MockPTYFactory, func()) {
	t.Helper()
	var mu sync.Mutex
	var once sync.Once
	var ptys []*portsmocks.MockPTY
	closed := false
	factory := portsmocks.NewMockPTYFactory(t)
	factory.EXPECT().Open(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(context.Context, string, []string, []string, string, domain.Geometry) (appports.PTY, error) {
		once.Do(func() {
			if gate != nil {
				close(gate.entered)
				<-gate.release
			}
		})
		pty := newQuietPTY(t)
		mu.Lock()
		defer mu.Unlock()
		if closed {
			_ = pty.Close()
		} else {
			ptys = append(ptys, pty)
		}
		return pty, nil
	}).Maybe()
	closeAll := func() {
		if gate != nil {
			select {
			case <-gate.release:
			default:
				close(gate.release)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		closed = true
		for _, pty := range ptys {
			_ = pty.Close()
		}
	}
	return factory, closeAll
}

func addControlSession(t *testing.T, d *Daemon, name, tabID, paneID string) *session {
	tb := newTabWithStableID(tabID, paneID, newQuietPTY(t), domain.Size{Cols: 80, Rows: 22})
	tb.ctx, tb.cancel = context.WithCancel(d.serveCtx)
	sess := &session{sessionCore: sessionCore{id: domain.SessionID("sess-" + name), name: name, ephemeral: true}, cwd: "/tmp/" + name,
		ctx: d.serveCtx, cancel: func() {}, tabs: []*tab{tb}, env: []string{"MARK=" + name},
	}
	sess.mruAt.Store(1)
	d.mu.Lock()
	d.sessions[sess.id] = sess
	d.mu.Unlock()
	return sess
}

// TestHandleKillSessionParticipantsChangedReportsRetryable proves a direct
// session kill whose teardown snapshot a concurrent token resume invalidated
// reports a clear retryable outcome instead of a permanent delete failure, and
// leaves the session live.
func TestHandleKillSessionParticipantsChangedReportsRetryable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, ac, _ := newManualSessionWithPTYs(t, newQuietPTY(t))

		d.afterAttachmentEffectParticipantsSnapshotted = func(action string, _ []*attachedClient) {
			if action != "" {
				return
			}
			d.afterAttachmentEffectParticipantsSnapshotted = nil
			// A token resume replaces the exact transport after the participant
			// snapshot was taken, so the kill aborts before removing anything.
			fresh := newQuietConnection(t)
			ac.replaceTransport(fresh)
			ac.installTestAttachmentCapability(sess.captureAttachmentCapability(ac, fresh))
		}
		t.Cleanup(func() { d.afterAttachmentEffectParticipantsSnapshotted = nil })

		tr, sends := newCapturingTransport(t)
		d.handleKill(tr, protocol.Kill{RequestID: 1, Scope: protocol.KillSession, Name: "work"})

		frame := requireFrame(t, sends, "KillResult")
		result, ok := decodeServerMessage(t, frame).(protocol.KillResult)
		require.True(t, ok)
		require.Equal(t, uint64(1), result.RequestID)
		require.Equal(t, protocol.KillFailed, result.Outcome)
		require.Equal(t, protocol.ErrInternal, result.Code)
		require.Equal(t, sessionKillRetryMessage, result.Text)
		require.Equal(t, 1, sessionCount(d), "an aborted direct kill must leave the session live")
		require.Same(t, sess, firstSession(d))
	})
}

// TestCloseTabParticipantsChangedReportsRetryable proves a last-tab close whose
// teardown snapshot a concurrent token resume invalidated reports a clear
// retryable outcome to both the command result and the attached client, and
// leaves the session and its tab live.
func TestCloseTabParticipantsChangedReportsRetryable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, sess, ac, _ := newManualSessionWithPTYs(t, newQuietPTY(t))

		d.afterAttachmentEffectParticipantsSnapshotted = func(action string, _ []*attachedClient) {
			if action != "" {
				return
			}
			d.afterAttachmentEffectParticipantsSnapshotted = nil
			fresh := newQuietConnection(t)
			ac.replaceTransport(fresh)
			ac.installTestAttachmentCapability(sess.captureAttachmentCapability(ac, fresh))
		}
		t.Cleanup(func() { d.afterAttachmentEffectParticipantsSnapshotted = nil })

		result := sendCommand(t, d, protocol.CommandRequest{Slug: "close-tab", TargetSession: "work"})
		require.False(t, result.Outcome == protocol.CommandSucceeded)
		require.Equal(t, protocol.ErrInternal, result.Code)
		require.Equal(t, sessionKillRetryMessage, result.Text)

		toasts := requireToastCount(t, ac, 1)
		require.Contains(t, toasts[0].Message, "couldn't close tab")
		require.Contains(t, toasts[0].Message, "try again")

		sess.mu.Lock()
		tabs := len(sess.tabs)
		sess.mu.Unlock()
		require.Equal(t, 1, tabs, "an aborted last-tab close must retain the tab")
		require.Equal(t, 1, sessionCount(d), "an aborted last-tab close must retain the session")
		// Retire the toast expiry timer so the bubble can exit.
		ac.overlays.noticeMu.Lock()
		ac.overlays.noticeTimer.stop()
		ac.overlays.noticeMu.Unlock()
	})
}

func TestDispatchActionLifecycle(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		name      string
		runErr    error
		serialize bool
		// callerHolds enters dispatchAction already inside the dispatch
		// boundary, as the palette and control paths do.
		callerHolds bool
		wantChanged bool
		wantErr     error
		wantRender  bool
	}{
		{name: "change renders the attachment", wantChanged: true, wantRender: true},
		{name: "no change is success without render", runErr: errDaemonActionNoChange},
		{name: "failure skips render", runErr: boom, wantErr: boom},
		{name: "serialized change holds dispatch boundary", serialize: true, wantChanged: true, wantRender: true},
		{name: "caller-held boundary is reused and still renders", callerHolds: true, wantChanged: true, wantRender: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newTestDaemon(t, nil, newStubClock(t))
				sess := addControlSession(t, d, "work", "t_work", "p_work")
				ac := &attachedClient{}
				ac.setSession(sess)
				sess.mu.Lock()
				sess.registerAttachmentLocked(ac)
				sess.mu.Unlock()
				invalidations := make(chan renderInvalidation, 2)
				rc := newRenderCoordinator(renderCoordinatorOptions{onInvalidate: func(inv renderInvalidation) { invalidations <- inv }})
				rc.attach(ac)
				sess.installRenderCoordinator(rc)

				runner := newMockdaemonActionRunner(t)
				runner.EXPECT().Run(mock.Anything).RunAndReturn(func(request daemonActionRequest) error {
					require.Same(t, sess, request.target.session, "unset target resolves from the attachment")
					require.Same(t, ac, request.target.attachment)
					held := !sess.dispatchMu.TryLock()
					if !held {
						sess.dispatchMu.Unlock()
					}
					require.Equal(t, tt.serialize || tt.callerHolds, held, "dispatch boundary ownership")
					return tt.runErr
				}).Once()
				x := daemonActionDispatch{runner: runner, request: daemonActionRequest{kind: daemonActionEqualizePanes}, resolveFrom: sess, attachment: ac, producer: "test"}
				if tt.serialize {
					x.serialize = sess
				}

				if tt.callerHolds {
					sess.dispatchMu.Lock()
				}
				changed, err := d.dispatchAction(x)
				if tt.callerHolds {
					sess.dispatchMu.Unlock()
				}

				require.ErrorIs(t, err, tt.wantErr)
				require.NotErrorIs(t, err, errDaemonActionNoChange)
				require.Equal(t, tt.wantChanged, changed)
				require.True(t, sess.dispatchMu.TryLock(), "dispatchAction must not leave the boundary held")
				sess.dispatchMu.Unlock()
				if tt.wantRender {
					require.Equal(t, "test", awaitInvalidation(t, invalidations).producer)
				} else {
					requireNoInvalidation(t, invalidations)
				}
			})
		})
	}
}

func TestListSessionsReportsMarks(t *testing.T) {
	for _, ephemeral := range []bool{false, true} {
		for _, tc := range []struct {
			marked bool
			color  domain.MarkColor
		}{{false, domain.MarkColorNone}, {true, domain.MarkColorNone}, {true, domain.MarkColorRed}} {
			marked, color := tc.marked, tc.color
			t.Run(fmt.Sprintf("ephemeral=%t/marked=%t/color=%q", ephemeral, marked, color.String()), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					d := newTestDaemon(t, nil, newStubClock(t))
					sess := addControlSession(t, d, "work", "t_work", "p_work")
					sess.mu.Lock()
					sess.ephemeral = ephemeral
					// A bell before a marked tab must not short-circuit aggregation.
					sess.tabs[0].attention = true
					sess.tabs = append(sess.tabs, &tab{marked: marked})
					if marked && color != domain.MarkColorNone {
						sess.tabs[1].markColor = color
					}
					sess.mu.Unlock()
					text := sendCommand(t, d, protocol.CommandRequest{Slug: "list-sessions"})
					require.Equal(t, protocol.CommandSucceeded, text.Outcome)
					state := "named"
					if ephemeral {
						state = "ephemeral"
					}
					if marked {
						state += " marked"
						if color != domain.MarkColorNone {
							state += " " + color.String()
						}
					}
					require.Equal(t, "NAME\tSTATE\tTABS\tATTACHED\tACTIVE\nwork\t"+state+"\t2\tfalse\ttrue\n", text.Output)
					output := sendCommand(t, d, protocol.CommandRequest{Slug: "list-sessions", JSON: true})
					require.Equal(t, protocol.CommandSucceeded, output.Outcome)
					var rows []map[string]any
					require.NoError(t, json.Unmarshal([]byte(output.Output), &rows))
					want := map[string]any{"name": "work", "ephemeral": ephemeral, "tabs": float64(2), "attached": false, "active": true, "marked": marked}
					if color != domain.MarkColorNone {
						want["mark_color"] = color.String()
					}
					require.Equal(t, []map[string]any{want}, rows)
				})
			})
		}
	}
}

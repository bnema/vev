package client

import (
	"errors"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
)

func contentTestController(t *testing.T) *pickerController {
	t.Helper()
	controller, clock := pickerTestController(t)
	controller.ApplySnapshot(ports.BrokerSnapshot{Epoch: 3, Revision: 1, Daemons: []ports.BrokerDaemonObservation{
		pickerTestLocalObservation(clock.port.Now(), pickerTestTabbed("work", 1, catalogue_Up, 2, "t1",
			pickerTestTab("t_shell", "shell", "", false),
			pickerTestTab("t_logs", "logs", "", false),
		)),
	}})
	return controller
}

// TestPickerControllerContentTab drives the Content tab end to end on the
// client: Tab switches, typing asks for one search, and the answer's hits
// open their tab row through the ordinary commit path.
func TestPickerControllerContentTab(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller := contentTestController(t)
		require.True(t, controller.ConsumeTerminalRead([]byte("\t/panic")))

		request, ok := controller.ContentRequest()
		require.True(t, ok)
		require.Equal(t, "panic", request.Query)
		_, ok = controller.ContentRequest()
		require.False(t, ok, "the same query is asked once")

		route, ok := controller.LocalRoute()
		require.True(t, ok)
		require.True(t, route.Destination.Local)
		require.Equal(t, ports.BrokerEpoch(3), route.Epoch)

		_, _, ok = controller.PreviewRequest(domain.Size{Cols: 120, Rows: 40})
		require.False(t, ok, "the Content tab draws no preview")

		result := catalogue.ContentSearchResult{SchemaVersion: catalogue.ContentSearchSchemaVersion, Hits: []catalogue.ContentSearchHit{
			{LifecycleID: pickerTestLifecycle(1), Session: "work", TabID: "t_logs", Tab: "logs", Text: "panic: nil map"},
			{LifecycleID: pickerTestLifecycle(7), Session: "gone", TabID: "t_x", Tab: "x", Text: "panic elsewhere"},
		}}
		require.True(t, controller.ApplyContent(request.Generation, result, nil))

		require.True(t, controller.ConsumeTerminalRead([]byte("\r")))
		op, key := controller.TakeOp()
		require.True(t, op.commit)
		_, tab, err := controller.ResolveCommit(key, pickerResolveBase{Connection: ports.BrokerConnectionID{1}, Stream: 1})
		require.NoError(t, err)
		require.Equal(t, "t_logs", string(tab.preferred), "the hit opens its own tab")

		// The second hit has no row: it is shown but cannot be opened.
		require.True(t, controller.ConsumeTerminalRead([]byte("\x1b[B\r")))
		op, key = controller.TakeOp()
		require.True(t, op.commit)
		require.Empty(t, key)
	})
}

func TestPickerControllerContentErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "no daemon", err: errPickerContentUnavailable, want: "search unavailable: no local daemon"},
		{name: "not sent", err: ErrBrokerOperationNotSent, want: "search unavailable: daemon not reachable"},
		{name: "too many words", err: pickerContentFailure(protocol.ErrInvalidCommandArgs), want: "too many words to search"},
		{name: "older daemon", err: pickerContentFailure(protocol.ErrUnknownCommand), want: "restart the daemon to search scrollback"},
		{name: "refused", err: pickerContentFailure(protocol.ErrInternal), want: "search failed"},
		{name: "other", err: errors.New("boom"), want: "search failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, pickerContentErrorText(tt.err))
		})
	}
}

// TestPickerControllerContentRetire pins that clearing the query after a
// search was issued asks the supervisor once to retire it, and that its late
// answer is dropped.
func TestPickerControllerContentRetire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller := contentTestController(t)
		require.True(t, controller.ConsumeTerminalRead([]byte("\t/panic")))
		request, ok := controller.ContentRequest()
		require.True(t, ok)

		require.True(t, controller.ConsumeTerminalRead([]byte("\x15")))
		retire, ok := controller.ContentRequest()
		require.True(t, ok)
		require.True(t, retire.Retire())
		_, ok = controller.ContentRequest()
		require.False(t, ok, "a retire is asked once")

		result := catalogue.ContentSearchResult{SchemaVersion: catalogue.ContentSearchSchemaVersion, Hits: []catalogue.ContentSearchHit{
			{LifecycleID: pickerTestLifecycle(1), Session: "work", TabID: "t_logs", Tab: "logs", Text: "panic: nil map"},
		}}
		require.False(t, controller.ApplyContent(request.Generation, result, nil), "the retired answer is dropped")
	})
}

// TestPickerControllerRenameDecision pins that a confirmed rename wakes the
// supervisor with the source key and new name, revalidated by ResolveRename.
func TestPickerControllerRenameDecision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller := contentTestController(t)
		require.True(t, controller.ConsumeTerminalRead([]byte("r\x15api\r")))
		select {
		case <-controller.OpsReady():
		default:
			t.Fatal("a rename must wake the supervisor")
		}
		rename, ok := controller.TakeRename()
		require.True(t, ok)
		require.Equal(t, "api", rename.name)
		_, ok = controller.TakeRename()
		require.False(t, ok, "a rename is taken once")

		target, err := controller.ResolveRename(rename.key, rename.name)
		require.NoError(t, err)
		require.Equal(t, "work", target.name)
		require.Equal(t, "api", target.to)
		require.True(t, target.route.Destination.Local)

		_, err = controller.ResolveRename(rename.key, "bad name")
		require.Error(t, err)
	})
}

func TestPickerOpNoticeRename(t *testing.T) {
	target := pickerRenameTarget{name: "work", to: "api"}
	tests := []struct {
		name    string
		outcome pickerOpOutcome
		want    string
	}{
		{name: "renamed", outcome: pickerOpOutcome{kind: pickerOpRename, rename: target, command: protocol.CommandResult{Outcome: protocol.CommandSucceeded}}, want: "renamed work to api"},
		{name: "refused", outcome: pickerOpOutcome{kind: pickerOpRename, rename: target, command: protocol.CommandResult{Outcome: protocol.CommandFailed, Code: 1, Text: "name in use"}}, want: "couldn't rename work: name in use"},
		{name: "not sent", outcome: pickerOpOutcome{kind: pickerOpRename, rename: target, err: ErrBrokerOperationNotSent}, want: "couldn't rename work: not sent"},
		{name: "unknown", outcome: pickerOpOutcome{kind: pickerOpRename, rename: target, command: protocol.CommandResult{Outcome: protocol.CommandOutcomeUnknown}}, want: "rename work: outcome unknown"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, pickerOpNotice(tt.outcome).Message)
		})
	}
}

package client

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
)

// contentLaneRig is a supervisor with only its picker and clock, plus a broker
// whose control streams answer content searches.
type contentLaneRig struct {
	sup     *Supervisor
	picker  *Picker
	clock   *supervisorTestClock
	service *brokerOpsTestService
	streams chan *brokerOpsTestStream
}

func newContentLaneRig(t *testing.T) *contentLaneRig {
	t.Helper()
	clock := newSupervisorTestClock(t)
	picker := NewPicker(clock.port, pickerTestFreshness, terminalcap.ColorCapabilities{Mode: terminalcap.TrueColor})
	t.Cleanup(func() {
		picker.controller.mu.Lock()
		picker.controller.disarmFlushLocked()
		picker.controller.mu.Unlock()
	})
	snapshot := brokerOpsTestLocalSnapshot()
	snapshot.Daemons[0].Sessions = []catalogue.RemoteCatalogSession{pickerTestTabbed("work", 1, catalogue_Up, 2, "t_shell", pickerTestTab("t_shell", "shell", "", false))}
	picker.ApplySnapshot(snapshot)
	picker.SetOwnsInput(true)
	rig := &contentLaneRig{
		sup:     &Supervisor{cfg: SupervisorConfig{Clock: clock.port, Picker: picker}},
		picker:  picker,
		clock:   clock,
		service: newBrokerOpsTestService(t, ports.BrokerConnectionID{7}, snapshot),
		streams: make(chan *brokerOpsTestStream, 8),
	}
	rig.service.open = func(_ context.Context, _ ports.BrokerOpenStreamRequest) (ports.BrokerLogicalConnection, error) {
		stream := newBrokerOpsTestStream(t)
		rig.streams <- stream
		return stream.port, nil
	}
	t.Cleanup(rig.sup.retirePickerContent)
	return rig
}

func (r *contentLaneRig) typeKeys(t *testing.T, keys string) {
	t.Helper()
	require.True(t, r.picker.ConsumeTerminalRead([]byte(keys)))
	r.sup.pollPickerContent()
}

// contentLaneSize is a terminal wide enough for whole content lines.
var contentLaneSize = domain.Size{Cols: 120, Rows: 30}

func contentReply(t *testing.T, text string) protocol.CommandResult {
	t.Helper()
	output, err := json.Marshal(catalogue.ContentSearchResult{SchemaVersion: catalogue.ContentSearchSchemaVersion, Hits: []catalogue.ContentSearchHit{
		{LifecycleID: pickerTestLifecycle(1), Session: "work", TabID: "t_shell", Tab: "shell", Text: text},
	}})
	require.NoError(t, err)
	return protocol.CommandResult{RequestID: brokerOperationRequestID, Outcome: protocol.CommandSucceeded, Output: string(output)}
}

// TestSupervisorContentSearchDebouncesAndAnswers pins the lane: typing arms
// one debounce, nothing is sent before it fires, and the answer reaches the
// picker.
func TestSupervisorContentSearchDebouncesAndAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newContentLaneRig(t)
		rig.typeKeys(t, "\t/pa")
		rig.typeKeys(t, "nic")
		require.Nil(t, rig.sup.picker.content.answers(), "nothing runs before the debounce")
		select {
		case <-rig.streams:
			t.Fatal("no stream opens while typing")
		default:
		}

		timer := rig.clock.awaitTimer(t)
		require.Equal(t, pickerContentDebounce, timer.delay)
		timer.fire()
		<-rig.sup.picker.content.wake()
		rig.sup.startPickerContent(rig.service.port)

		stream := <-rig.streams
		stream.deliver(contentReply(t, "panic: nil map"))
		answer := <-rig.sup.picker.content.answers()
		rig.sup.finishPickerContent(answer)

		request := stream.messages()[0].(protocol.CommandRequest)
		require.Equal(t, []string{"panic"}, request.Args, "only the settled query is sent")
		frame := string(rig.picker.Render(contentLaneSize))
		require.Contains(t, frame, "work › shell")
		require.Contains(t, frame, ": nil map")
	})
}

// TestSupervisorContentSearchRetiresOnClear pins that clearing the query
// cancels the running search and disarms the debounce.
func TestSupervisorContentSearchRetiresOnClear(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newContentLaneRig(t)
		rig.typeKeys(t, "\t/old")
		rig.clock.awaitTimer(t)
		rig.sup.startPickerContent(rig.service.port)
		first := <-rig.streams

		rig.typeKeys(t, "\x15")
		synctest.Wait()
		first.mu.Lock()
		closes := first.closes
		first.mu.Unlock()
		require.Equal(t, 1, closes, "the retired search's stream is closed")
		require.Nil(t, rig.sup.picker.content.answers())
		require.Nil(t, rig.sup.picker.content.wake())
	})
}

// TestSupervisorContentSearchRetriesAfterAFailure pins that the keystroke
// after a failed search, even a cursor move, runs the same query again.
func TestSupervisorContentSearchRetriesAfterAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newContentLaneRig(t)
		rig.typeKeys(t, "\t/panic")
		rig.clock.awaitTimer(t)
		rig.sup.startPickerContent(rig.service.port)
		first := <-rig.streams
		first.deliver(protocol.CommandResult{RequestID: brokerOperationRequestID, Outcome: protocol.CommandFailed, Code: protocol.ErrInternal, Text: "boom"})
		rig.sup.finishPickerContent(<-rig.sup.picker.content.answers())
		require.Contains(t, string(rig.picker.Render(contentLaneSize)), "search failed")

		// Leave the query line, then move: the query is unchanged.
		rig.typeKeys(t, "\x1b[B")
		require.NotNil(t, rig.sup.picker.content.wake(), "the failed query is armed again")
		rig.sup.startPickerContent(rig.service.port)
		second := <-rig.streams
		second.deliver(contentReply(t, "panic: nil map"))
		rig.sup.finishPickerContent(<-rig.sup.picker.content.answers())
		require.Equal(t, []string{"panic"}, second.messages()[0].(protocol.CommandRequest).Args)
		require.NotContains(t, string(rig.picker.Render(contentLaneSize)), "search failed")
	})
}

// TestSupervisorContentSearchCancelsTheOlderSearch pins that a newer query
// cancels the running search, whose late answer is never shown.
func TestSupervisorContentSearchCancelsTheOlderSearch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newContentLaneRig(t)
		rig.typeKeys(t, "\t/old")
		rig.clock.awaitTimer(t)
		rig.sup.startPickerContent(rig.service.port)
		first := <-rig.streams

		rig.typeKeys(t, "er")
		rig.sup.startPickerContent(rig.service.port)
		synctest.Wait()
		first.mu.Lock()
		closes := first.closes
		first.mu.Unlock()
		require.Equal(t, 1, closes, "the older search's stream is closed")

		second := <-rig.streams
		second.deliver(contentReply(t, "older line"))
		rig.sup.finishPickerContent(<-rig.sup.picker.content.answers())
		require.Contains(t, string(rig.picker.Render(contentLaneSize)), " line")
		require.Equal(t, []string{"older"}, second.messages()[0].(protocol.CommandRequest).Args)
	})
}

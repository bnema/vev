package daemon

import (
	"errors"
	"runtime"
	"testing"
	"testing/synctest"

	"bnema.dev/libnefer/mux/layout"
	vt "bnema.dev/libnefer/vt"
	renderer "bnema.dev/libnefer/vt/ansi"
	"bnema.dev/libnefer/vt/graphics"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/wire"
	"github.com/stretchr/testify/require"
)

func TestAttachmentOutputBuildsPipelinedDependencyChain(t *testing.T) {
	stream := newOutputStateStream()
	firstFrame := renderer.NewFrame(3, 1)
	fillOutputStateRows(firstFrame, []string{"abc"})
	first, ok, err := drawOutputState(t, stream, firstFrame, nil, true, 7)
	require.NoError(t, err)
	require.True(t, ok)
	firstOut := unmarshalTestOutput(t, first.Payload)
	require.Equal(t, uint64(0), firstOut.Base)
	require.Equal(t, uint64(1), firstOut.New)
	require.Equal(t, uint64(7), firstOut.Echo)

	secondFrame := firstFrame.Clone()
	secondFrame.Set(0, 0, renderer.Cell{Rune: 'x', Style: renderer.DefaultStyle()})
	second, ok, err := drawOutputState(t, stream, secondFrame, []renderer.Damage{{Kind: renderer.DamageText, Width: 1, Height: 1}}, false, 8)
	require.NoError(t, err)
	require.True(t, ok)
	secondOut := unmarshalTestOutput(t, second.Payload)
	require.Equal(t, firstOut.New, secondOut.Base)
	require.Equal(t, uint64(2), secondOut.New)
	require.Equal(t, uint64(2), stream.outstanding())
}

func TestAttachmentOutputUsesTerminalColorProfile(t *testing.T) {
	frame := renderer.NewFrame(1, 1)
	frame.Set(0, 0, renderer.Cell{Rune: 'X', Style: renderer.Style{
		Foreground:           -1,
		Background:           -1,
		HasForegroundRGB:     true,
		ForegroundRGB:        renderer.RGB{R: 255, G: 0, B: 0},
		HasBackgroundRGB:     true,
		BackgroundRGB:        renderer.RGB{R: 0, G: 0, B: 255},
		HasUnderlineColorRGB: true,
		UnderlineColorRGB:    renderer.RGB{R: 0, G: 255, B: 0},
	}})

	cases := []struct {
		name         string
		capabilities terminalcap.Capabilities
		want         string
	}{
		{
			name:         "truecolor",
			capabilities: terminalcap.Capabilities{Color: terminalcap.ColorCapabilities{Mode: terminalcap.TrueColor}},
			want:         "\x1b[1;1H\x1b[0;38;2;255;0;0;48;2;0;0;255;58;2;0;255;0mX\x1b[0m",
		},
		{
			name:         "indexed 256",
			capabilities: terminalcap.Capabilities{Color: terminalcap.ColorCapabilities{Mode: terminalcap.ANSI256}},
			want:         "\x1b[1;1H\x1b[0;38;5;196;48;5;21;58;5;46mX\x1b[0m",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stream := newOutputStateStreamForCapabilities(tc.capabilities)
			prepared, err := stream.prepare(frame, nil, true)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(prepared.data))
		})
	}
}

func TestAttachmentOutputCapacityProbeDoesNotRaceWithSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := newOutputStateStream(1)
		frame := renderer.NewFrame(3, 1)
		fillOutputStateRows(frame, []string{"abc"})
		prepared, err := stream.prepareTestOutput(frame, nil, true)
		require.NoError(t, err)

		entered := make(chan struct{})
		release := make(chan struct{})
		sendDone := make(chan error, 1)
		go func() {
			sendDone <- prepared.send(prepared.data, 0, outputFrameSender(func(wire.Envelope) error {
				close(entered)
				<-release
				return nil
			}))
		}()
		requireReceived(t, entered, "output send was not admitted")

		probed := make(chan struct{})
		go func() {
			for range 100_000 {
				_ = stream.atCapacity()
				runtime.Gosched()
			}
			close(probed)
		}()
		close(release)
		require.NoError(t, <-sendDone)
		<-probed
		require.True(t, stream.atCapacity())

		stream.ack(1, 1)
		require.False(t, stream.atCapacity())
		stream.rebase()
		require.False(t, stream.atCapacity())
	})
}

func TestAttachmentOutputEpochsAreAttachmentLocalAndPreparedFramesAreFenced(t *testing.T) {
	frame := renderer.NewFrame(3, 1)
	fillOutputStateRows(frame, []string{"abc"})
	newAttachment := func() *attachmentOutput {
		stream := newOutputStateStream()
		ac := &attachedClient{output: stream, geometry: domain.Geometry{Size: domain.Size{Cols: 3, Rows: 1}}}
		stream.attachment = ac
		return stream
	}

	first := newAttachment()
	second := newAttachment()
	firstPrepared, err := first.prepareTestOutput(frame, nil, true)
	require.NoError(t, err)
	var firstFrame wire.Envelope
	require.NoError(t, firstPrepared.send(firstPrepared.data, 0, outputFrameSender(func(frame wire.Envelope) error {
		firstFrame = frame
		return nil
	})))
	firstOutput := unmarshalTestOutput(t, firstFrame.Payload)
	require.Equal(t, uint64(1), firstOutput.Epoch)
	require.Equal(t, uint64(1), firstOutput.New)
	require.True(t, firstOutput.Full)
	first.ack(firstOutput.Epoch, firstOutput.New)

	secondPrepared, err := second.prepareTestOutput(frame, nil, true)
	require.NoError(t, err)
	require.NoError(t, secondPrepared.send(secondPrepared.data, 0, outputFrameSender(func(wire.Envelope) error { return nil })))
	require.Equal(t, uint64(1), second.epoch)
	require.Equal(t, uint64(1), second.next)
	require.Equal(t, uint64(1), first.next)

	changed := frame.Clone()
	changed.Set(0, 0, renderer.Cell{Rune: 'x', Style: renderer.DefaultStyle()})
	pending, err := first.prepareTestOutput(changed, []renderer.Damage{{Kind: renderer.DamageText, Width: 1, Height: 1}}, false)
	require.NoError(t, err)
	first.rebase()
	require.Equal(t, uint64(2), first.epoch)
	require.Zero(t, first.next)
	require.Zero(t, first.acked)
	var staleSent bool
	require.NoError(t, pending.send(pending.data, 0, outputFrameSender(func(wire.Envelope) error {
		staleSent = true
		return nil
	})))
	require.False(t, staleSent)
	require.Zero(t, first.next)
	first.ack(1, 1)
	require.Zero(t, first.acked, "an ACK from the retired epoch must not advance the new epoch")

	reset, err := first.prepareTestOutput(changed, []renderer.Damage{{Kind: renderer.DamageText, Width: 1, Height: 1}}, false)
	require.NoError(t, err)
	var resetFrame wire.Envelope
	require.NoError(t, reset.send(reset.data, 0, outputFrameSender(func(frame wire.Envelope) error {
		resetFrame = frame
		return nil
	})))
	resetOutput := unmarshalTestOutput(t, resetFrame.Payload)
	require.Equal(t, uint64(2), resetOutput.Epoch)
	require.Zero(t, resetOutput.Base)
	require.Equal(t, uint64(1), resetOutput.New)
	require.True(t, resetOutput.Full)
}

func TestPreparedOutputDropsReplacedConnectionAndView(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(*attachedClient)
	}{
		{name: "connection generation", change: func(ac *attachedClient) { ac.lifecycle.generation.Add(1) }},
		{name: "view revision", change: func(ac *attachedClient) {
			ac.viewMu.Lock()
			ac.view.revision++
			ac.viewMu.Unlock()
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stream := newOutputStateStream()
			ac := &attachedClient{output: stream, geometry: domain.Geometry{Size: domain.Size{Cols: 3, Rows: 1}}}
			stream.attachment = ac
			frame := renderer.NewFrame(3, 1)
			fillOutputStateRows(frame, []string{"abc"})
			initial, err := stream.prepareTestOutput(frame, nil, true)
			require.NoError(t, err)
			require.NoError(t, initial.send(initial.data, 0, outputFrameSender(func(wire.Envelope) error { return nil })))
			changed := frame.Clone()
			changed.Set(0, 0, renderer.Cell{Rune: 'x', Style: renderer.DefaultStyle()})
			pending, err := stream.prepareTestOutput(changed, []renderer.Damage{{Kind: renderer.DamageText, Width: 1, Height: 1}}, false)
			require.NoError(t, err)
			tt.change(ac)
			var sent bool
			require.NoError(t, pending.send(pending.data, 0, outputFrameSender(func(wire.Envelope) error {
				sent = true
				return nil
			})))
			require.False(t, sent)
			require.Equal(t, uint64(1), stream.next)

			retry, err := stream.prepareTestOutput(changed, []renderer.Damage{{Kind: renderer.DamageText, Width: 1, Height: 1}}, false)
			require.NoError(t, err)
			require.NoError(t, retry.send(retry.data, 0, outputFrameSender(func(wire.Envelope) error { return nil })))
			require.Equal(t, uint64(2), stream.next)
		})
	}
}

func TestOutputStateAckRequiresCurrentEpoch(t *testing.T) {
	stream := newOutputStateStream()
	stream.next = 2
	stream.ack(2, 1)
	require.Zero(t, stream.acked, "a stale epoch must not retire output state")
	stream.ack(1, 1)
	require.Equal(t, uint64(1), stream.acked)
	stream.ack(1, 3)
	require.Equal(t, uint64(1), stream.acked, "a future state must not advance the ACK window")
}

func TestOutputStateSideEffectsDoNotAdvanceEpochStateOrACK(t *testing.T) {
	stream := newOutputStateStream()
	stream.ack(1, 0)
	beforeEpoch, beforeNext, beforeAck := stream.epoch, stream.next, stream.acked
	out, err := stream.sideEffect([]byte("pty"), 9)
	require.NoError(t, err)
	require.Equal(t, beforeEpoch, out.Epoch)
	require.Zero(t, out.Base)
	require.Zero(t, out.New)
	require.False(t, out.Full)
	require.Equal(t, uint64(9), out.Echo)
	require.Equal(t, beforeNext, stream.next)
	require.Equal(t, beforeAck, stream.acked)
}

func TestAttachmentOutputFailedSendRetriesSnapshotWithoutAdvancing(t *testing.T) {
	stream := newOutputStateStream()
	initial := renderer.NewFrame(3, 1)
	fillOutputStateRows(initial, []string{"abc"})
	first, err := stream.prepareTestOutput(initial, nil, true)
	require.NoError(t, err)
	require.NoError(t, first.send(first.data, 0, outputFrameSender(func(wire.Envelope) error { return nil })))
	require.Equal(t, uint64(1), stream.next)

	changed := initial.Clone()
	changed.Set(0, 0, renderer.Cell{Rune: 'x', Style: renderer.DefaultStyle()})
	pending, err := stream.prepareTestOutput(changed, []renderer.Damage{{Kind: renderer.DamageText, Width: 1, Height: 1}}, false)
	require.NoError(t, err)
	probe, err := stream.renderer.Prepare(initial, nil, false)
	require.NoError(t, err)
	require.Empty(t, probe.Bytes(), "preparation must not advance the renderer shadow")

	sendErr := errors.New("send failed")
	require.ErrorIs(t, pending.send(pending.data, 0, outputFrameSender(func(wire.Envelope) error { return sendErr })), sendErr)
	require.Equal(t, uint64(1), stream.next, "failed send must not advance the state chain")
	pending.commitNoSend()
	probe, err = stream.renderer.Prepare(initial, nil, false)
	require.NoError(t, err)
	require.Empty(t, probe.Bytes(), "failed send must retain the committed renderer shadow")

	retry, err := stream.prepareTestOutput(changed, []renderer.Damage{{Kind: renderer.DamageText, Width: 1, Height: 1}}, false)
	require.NoError(t, err)
	var sent wire.Envelope
	require.NoError(t, retry.send(retry.data, 0, outputFrameSender(func(frame wire.Envelope) error {
		sent = frame
		return nil
	})))
	out := unmarshalTestOutput(t, sent.Payload)
	require.Zero(t, out.Base, "retry after ambiguous send failure must be dependency-free")
	require.Equal(t, uint64(2), out.New, "state numbers remain monotonic across rebases")
	require.Equal(t, uint64(2), stream.next, "successful retry advances the chain exactly once")
	require.NoError(t, retry.send(retry.data, 0, outputFrameSender(func(wire.Envelope) error {
		t.Fatal("completed output sent twice")
		return nil
	})))
	require.Equal(t, uint64(2), stream.next)
	probe, err = stream.renderer.Prepare(changed, nil, false)
	require.NoError(t, err)
	require.Empty(t, probe.Bytes(), "successful retry commits the candidate shadow")
}

func TestAttachmentOutputNoByteCommitAdvancesShadowWithoutState(t *testing.T) {
	stream := newOutputStateStream()
	frame := renderer.NewFrame(3, 1)
	fillOutputStateRows(frame, []string{"abc"})
	initial, err := stream.prepareTestOutput(frame, nil, true)
	require.NoError(t, err)
	require.NoError(t, initial.send(initial.data, 0, outputFrameSender(func(wire.Envelope) error { return nil })))

	noOp, err := stream.prepare(frame, nil, false)
	require.NoError(t, err)
	require.Empty(t, noOp.data)
	noOp.commitNoSend()
	noOp.commitNoSend()
	require.Equal(t, uint64(1), stream.next, "no-byte commit must not create a state frame")

	probe, err := stream.renderer.Prepare(frame, nil, false)
	require.NoError(t, err)
	require.Empty(t, probe.Bytes(), "no-byte commit retains the prepared visual candidate")
}

func TestAttachmentOutputRepeatedUnackedScrollRemainsClientCorrect(t *testing.T) {
	stream := newOutputStateStream()
	client := vt.NewScreen(4, 3)
	initial := renderer.NewFrame(4, 3)
	fillOutputStateRows(initial, []string{"AAAA", "BBBB", "CCCC"})
	first, ok, err := drawOutputState(t, stream, initial, nil, true, 0)
	require.NoError(t, err)
	require.True(t, ok)
	mustApplyOutput(t, client, first)
	stream.ack(1, 1)

	scrolled := renderer.NewFrame(4, 3)
	fillOutputStateRows(scrolled, []string{"BBBB", "CCCC", "N   "})
	damage := []renderer.Damage{
		{Kind: renderer.DamageScrollUp, X: 0, Y: 0, Width: 4, Height: 3, Count: 1},
		{Kind: renderer.DamageText, X: 0, Y: 2, Width: 4, Height: 1},
	}
	second, ok, err := drawOutputState(t, stream, scrolled, damage, false, 0)
	require.NoError(t, err)
	require.True(t, ok)
	mustApplyOutput(t, client, second)

	// The renderer baseline is the preceding emitted frame, so repeating stale
	// scroll damage falls back to an overwrite instead of applying a second
	// incompatible scroll program.
	third, ok, err := drawOutputState(t, stream, scrolled, damage, false, 0)
	require.NoError(t, err)
	require.True(t, ok)
	mustApplyOutput(t, client, third)
	for y, want := range []string{"BBBB", "CCCC", "N   "} {
		require.Equal(t, want, outputStateRow(client.RowCells(y)))
	}
}

func (s *attachmentOutput) render(frame renderer.Frame, damage []renderer.Damage, reset bool) ([]byte, error) {
	prepared, err := s.prepare(frame, damage, reset)
	if err != nil {
		return nil, err
	}
	if len(prepared.data) == 0 {
		prepared.commitNoSend()
		return nil, nil
	}
	// This helper tests renderer replay bytes without publishing a wire frame.
	// Production state advancement happens only through preparedOutput.send.
	prepared.draw.Commit()
	s.forceSnapshot = false
	return prepared.data, nil
}

func outputStateFrame(stream *attachmentOutput, data []byte, reset bool, echoAck uint64) wire.Envelope {
	stream.next++
	base := stream.next - 1
	if reset {
		base = 0
	}
	context := publicationTestContext()
	context.Publication = stream.next
	output := protocol.Output{
		Epoch: 1, Base: base, New: stream.next, Echo: echoAck,
		Size: domain.Size{Cols: 1, Rows: 1}, Full: reset, Data: data, Context: &context,
	}
	return mustServerEnvelope(output)
}

// prepareTestOutput gives replay-only fixtures explicit semantic ownership;
// production obtains this from capturedRenderState in prepareFrame.
func (s *attachmentOutput) prepareTestOutput(frame renderer.Frame, damage []renderer.Damage, reset bool) (*preparedOutput, error) {
	prepared, err := s.prepare(frame, damage, reset)
	if err == nil {
		context := publicationTestContext()
		prepared.context = &context
	}
	return prepared, err
}

func drawOutputState(t *testing.T, stream *attachmentOutput, frame renderer.Frame, damage []renderer.Damage, reset bool, echoAck uint64) (wire.Envelope, bool, error) {
	t.Helper()
	prepared, err := stream.prepareTestOutput(frame, damage, reset)
	if err != nil || len(prepared.data) == 0 {
		if prepared != nil {
			prepared.commitNoSend()
		}
		return wire.Envelope{}, false, err
	}
	var output wire.Envelope
	err = prepared.send(prepared.data, echoAck, outputFrameSender(func(frame wire.Envelope) error {
		output = frame
		return nil
	}))
	if err != nil {
		return wire.Envelope{}, false, err
	}
	return output, true, nil
}

// A resize is a state reset, but it must not turn subsequent idle or damaged
// renders into full frames.
func TestAttachmentOutputResizeFrameThenNoopAndDamageAreDifferential(t *testing.T) {
	screen := vt.NewScreen(4, 2)
	screen.Write([]byte("abcd"))
	screen.ClearDamage()
	screen.Resize(6, 2)

	stream := newOutputStateStream()
	resized, ok, err := drawOutputState(t, stream, captureTestFrame(screen), screen.Damage(), true, 0)
	require.NoError(t, err)
	require.True(t, ok)
	resizeOutput := unmarshalTestOutput(t, resized.Payload)
	require.Zero(t, resizeOutput.Base, "resize must emit the one reset frame")
	screen.ClearDamage()

	_, ok, err = drawOutputState(t, stream, captureTestFrame(screen), screen.Damage(), false, 0)
	require.NoError(t, err)
	require.False(t, ok, "an unchanged render after resize must emit nothing")

	screen.Write([]byte("\x1b[1;1Hx"))
	damaged, ok, err := drawOutputState(t, stream, captureTestFrame(screen), []renderer.Damage{{Kind: renderer.DamageText, Width: 1, Height: 1}}, false, 0)
	require.NoError(t, err)
	require.True(t, ok)
	damageOutput := unmarshalTestOutput(t, damaged.Payload)
	require.Equal(t, resizeOutput.New, damageOutput.Base, "later damage must remain incremental")
}

func TestAttachmentOutputFailedSendKeepsTextCursorAndGraphicsSpeculative(t *testing.T) {
	scene := graphics.NewScene(graphics.Limits{})
	asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: []byte("asset"), Width: 1, Height: 1})
	require.NoError(t, err)
	_, err = scene.PlaceAsset(asset, graphics.PixelRect{Width: 1, Height: 1})
	require.NoError(t, err)
	state := &capturedRenderState{
		route: protocol.CommittedRouteIdentity{Target: protocol.ExactSessionTarget{LifecycleID: domain.SessionLifecycleID{1}, SessionName: "work"}},
		view:  attachmentView{tabID: "tab-1"},
		panes: []capturedPaneRenderState{{
			stableID: "pane-1", focused: true,
			graphics:         scene.Snapshot(),
			graphicsGeometry: domain.Geometry{Size: domain.Size{Cols: 1, Rows: 1}, PixelWidth: 1, PixelHeight: 1},
			placement:        layout.Placement{Content: domain.Rect{Width: 1, Height: 1}},
		}}}
	graphicsState := newGraphicsOutputState()
	output := attachmentOutputWithGraphics(graphicsState)
	output.lastCursor = cursorOut{valid: true, row: 1, col: 1}
	ac := &attachedClient{output: output, terminalCapabilities: terminalcap.Capabilities{KittyGraphics: true}}
	output.attachment = ac
	frame := renderer.NewFrame(1, 1)
	prepared, err := output.prepareFrame(nil, state, frame, []renderer.Damage{renderer.FullRedraw()}, true, cursorOut{row: 2, col: 3})
	require.NoError(t, err)

	sendErr := errors.New("send failed")
	require.ErrorIs(t, prepared.send(0, outputFrameSender(func(wire.Envelope) error { return sendErr })), sendErr)

	require.Equal(t, cursorOut{valid: true, row: 1, col: 1}, output.lastCursor)
	require.Empty(t, graphicsState.assets)
	require.Empty(t, graphicsState.placements)
	require.Len(t, graphicsState.pendingImages, 1)
	require.Len(t, graphicsState.pendingPlaces, 1)
	for _, imageID := range graphicsState.pendingPlaces {
		require.Contains(t, graphicsState.pendingImages, imageID, "a pending placement must name its own image")
	}
}

func TestAttachmentOutputRebaseRetiresAttachmentState(t *testing.T) {
	output := newOutputStateStream()
	output.next = 3
	output.acked = 2
	output.lastCursor = cursorOut{valid: true, row: 2, col: 3}
	output.lastRoutePosition = protocol.RoutePosition{ActiveTabID: "tab"}

	output.rebaseAttachment()

	require.Equal(t, uint64(2), output.epoch)
	require.Zero(t, output.next)
	require.Zero(t, output.acked)
	require.True(t, output.forceSnapshot)
	require.Equal(t, cursorOut{valid: true, row: 2, col: 3}, output.lastCursor, "the forced frame will reassert cursor state")
	require.Equal(t, protocol.RoutePosition{}, output.lastRoutePosition)
}

func TestAttachmentOutputDefaultsAndNormalizesWindow(t *testing.T) {
	for _, tt := range []struct {
		name   string
		window []uint8
		want   uint64
	}{
		{name: "omitted", want: 8},
		{name: "zero", window: []uint8{0}, want: 8},
		{name: "oversized", window: []uint8{9}, want: 8},
		{name: "exact window", window: []uint8{1}, want: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, newOutputStateStream(tt.window...).maxOutstanding)
		})
	}

	output := newOutputStateStream()
	output.setWindow(2)
	require.Equal(t, uint64(2), output.maxOutstanding)
	require.Equal(t, uint64(2), output.maxOutstandingAtomic.Load())
}

func TestNormalizeOutputWindow(t *testing.T) {
	for _, tt := range []struct {
		input, want uint8
	}{{0, 8}, {1, 1}, {8, 8}, {9, 8}, {255, 8}} {
		require.Equal(t, tt.want, normalizeOutputWindow(tt.input))
	}
}

// TestAttachmentOutputByteWindow covers the unacknowledged byte budget that
// runs alongside the frame window: it fills on large frames and side effects,
// never blocks the only frame that can release it, and an ACK or a new epoch
// releases exactly what it covers.
func TestAttachmentOutputByteWindow(t *testing.T) {
	const big = protocol.MaxOutputWindowBytes / 2
	type step struct {
		frame      int // state frame of this many data bytes
		sideEffect int // side effect of this many data bytes
		ack        uint64
		rebase     bool
	}
	tests := []struct {
		name         string
		steps        []step
		wantBytes    uint64
		wantCapacity bool
	}{
		{name: "small frames stay under the byte window", steps: []step{{frame: 100}, {frame: 100}}, wantBytes: 200},
		{name: "large frames fill the byte window", steps: []step{{frame: big}, {frame: big}}, wantBytes: 2 * big, wantCapacity: true},
		{name: "one oversized frame in flight blocks the next", steps: []step{{frame: protocol.MaxOutputWindowBytes + 1}}, wantBytes: protocol.MaxOutputWindowBytes + 1, wantCapacity: true},
		{name: "side effects alone never block a state frame", steps: []step{{sideEffect: protocol.MaxOutputWindowBytes}}, wantBytes: protocol.MaxOutputWindowBytes},
		{name: "side effects count once a frame is in flight", steps: []step{{frame: 100}, {sideEffect: protocol.MaxOutputWindowBytes}}, wantBytes: protocol.MaxOutputWindowBytes + 100, wantCapacity: true},
		{name: "ack releases the frames it covers", steps: []step{{frame: big}, {frame: big}, {ack: 1}}, wantBytes: big},
		{name: "a side effect is released by the next state's ack", steps: []step{{sideEffect: 50}, {frame: 100}, {ack: 1}}, wantBytes: 0},
		{name: "a new epoch forgets every charge", steps: []step{{frame: big}, {frame: big}, {rebase: true}}, wantBytes: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := newOutputStateStream()
			stream.ack(1, 0)
			for _, s := range tt.steps {
				switch {
				case s.frame > 0:
					stream.lockView()
					stream.next++
					stream.chargeBytesLocked(stream.next, s.frame)
					stream.publishOutstanding()
					stream.unlockView()
				case s.sideEffect > 0:
					out, err := stream.sideEffect(make([]byte, s.sideEffect), 0)
					require.NoError(t, err)
					stream.lockView()
					stream.sideEffectSentLocked(out)
					stream.unlockView()
				case s.ack > 0:
					require.True(t, stream.ack(stream.currentEpoch(), s.ack))
				case s.rebase:
					stream.rebase()
				}
			}
			require.Equal(t, tt.wantBytes, stream.unackedBytesAtomic.Load())
			require.Equal(t, tt.wantCapacity, stream.atCapacity())
		})
	}
}

// TestAttachmentOutputPrepareFrameRacesViewRebase proves a paint transaction
// reads the output reset state under the view lock: a view publication rebases
// the stream (writing forceSnapshot) without holding sendMu, concurrently with
// prepareFrame. Run with -race.
func TestAttachmentOutputPrepareFrameRacesViewRebase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		output := newOutputStateStream()
		ac := &attachedClient{output: output}
		output.attachment = ac
		state := &capturedRenderState{view: attachmentView{tabID: "tab-1"}}

		done := make(chan struct{})
		go func() {
			defer close(done)
			for revision := range uint64(50) {
				ac.publishView(attachmentView{tabID: "tab-1", revision: revision + 1})
			}
		}()
		for range 50 {
			prepared, err := output.prepareFrame(nil, state, renderer.NewFrame(1, 1), []renderer.Damage{renderer.FullRedraw()}, false, cursorOut{})
			require.NoError(t, err)
			prepared.abort()
		}
		<-done
	})
}

// TestAttachmentOutputPrepareFrameGraphicsReset pins when a paint transaction
// resets graphics: after a view rebase or a failed send, never merely because
// the stream has not painted yet.
func TestAttachmentOutputPrepareFrameGraphicsReset(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, output *attachmentOutput, ac *attachedClient)
		want  bool
	}{
		{name: "first frame", setup: func(*testing.T, *attachmentOutput, *attachedClient) {}, want: false},
		{name: "after view rebase", setup: func(_ *testing.T, output *attachmentOutput, ac *attachedClient) {
			ac.publishView(attachmentView{tabID: "tab-1", revision: 1})
		}, want: true},
		{name: "after failed send", setup: func(t *testing.T, output *attachmentOutput, _ *attachedClient) {
			frame := renderer.NewFrame(1, 1)
			fillOutputStateRows(frame, []string{"x"})
			prepared, err := output.prepareFrame(nil, graphicsResetTestState(), frame, []renderer.Damage{renderer.FullRedraw()}, false, cursorOut{})
			require.NoError(t, err)
			sendErr := errors.New("send failed")
			require.ErrorIs(t, prepared.send(0, outputFrameSender(func(wire.Envelope) error { return sendErr })), sendErr)
		}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			output := newOutputStateStream()
			ac := &attachedClient{output: output}
			output.attachment = ac
			tt.setup(t, output, ac)

			prepared, err := output.prepareFrame(nil, graphicsResetTestState(), renderer.NewFrame(1, 1), []renderer.Damage{renderer.FullRedraw()}, false, cursorOut{})
			require.NoError(t, err)
			require.Equal(t, tt.want, prepared.ansi.graphicsReset)
		})
	}
}

func graphicsResetTestState() *capturedRenderState {
	return &capturedRenderState{
		route: protocol.CommittedRouteIdentity{Target: protocol.ExactSessionTarget{LifecycleID: domain.SessionLifecycleID{1}, SessionName: "work"}},
		view:  attachmentView{tabID: "tab-1"},
		panes: []capturedPaneRenderState{{
			stableID: "pane-1", focused: true,
			placement: layout.Placement{Content: domain.Rect{Width: 1, Height: 1}},
		}},
	}
}

// TestAttachmentOutputFullByteWindowKeepsImages proves the byte window gates
// when a frame goes out, never what it carries: an upload must fit one frame,
// so trimming images to the remaining byte budget would drop them for good.
func TestAttachmentOutputFullByteWindowKeepsImages(t *testing.T) {
	scene := graphics.NewScene(graphics.Limits{})
	asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: []byte("asset"), Width: 1, Height: 1})
	require.NoError(t, err)
	_, err = scene.PlaceAsset(asset, graphics.PixelRect{Width: 1, Height: 1})
	require.NoError(t, err)
	state := &capturedRenderState{
		route: protocol.CommittedRouteIdentity{Target: protocol.ExactSessionTarget{LifecycleID: domain.SessionLifecycleID{1}, SessionName: "work"}},
		view:  attachmentView{tabID: "tab-1"},
		panes: []capturedPaneRenderState{{
			stableID: "pane-1", focused: true,
			graphics:         scene.Snapshot(),
			graphicsGeometry: domain.Geometry{Size: domain.Size{Cols: 1, Rows: 1}, PixelWidth: 1, PixelHeight: 1},
			placement:        layout.Placement{Content: domain.Rect{Width: 1, Height: 1}},
		}}}
	output := attachmentOutputWithGraphics(newGraphicsOutputState())
	ac := &attachedClient{output: output, terminalCapabilities: terminalcap.Capabilities{KittyGraphics: true}}
	output.attachment = ac
	// Side effects filled the byte window while no state frame is in flight.
	output.lockView()
	output.chargeBytesLocked(output.next+1, protocol.MaxOutputWindowBytes)
	output.unlockView()
	require.False(t, output.atCapacity(), "the only frame that can release side-effect bytes is allowed")

	prepared, err := output.prepareFrame(nil, state, renderer.NewFrame(1, 1), []renderer.Damage{renderer.FullRedraw()}, true, cursorOut{})
	require.NoError(t, err)
	require.NotNil(t, prepared.graphics, "a full byte window must not drop the frame's images")
	require.NotEmpty(t, prepared.graphics.data)
	require.Equal(t, protocol.MaxOutputDataLen, prepared.graphics.maxBytes+len(prepared.data)-len(prepared.graphics.data),
		"images keep the whole frame data limit")
}

func TestAttachmentOutputSentFrameChargesItsBytes(t *testing.T) {
	stream := newOutputStateStream()
	frame := renderer.NewFrame(3, 1)
	fillOutputStateRows(frame, []string{"abc"})
	prepared, err := stream.prepareTestOutput(frame, nil, true)
	require.NoError(t, err)
	require.NoError(t, prepared.send(prepared.data, 0, outputFrameSender(func(wire.Envelope) error { return nil })))
	require.Equal(t, uint64(len(prepared.data)), stream.unackedBytesAtomic.Load())
	require.True(t, stream.ack(stream.currentEpoch(), stream.next))
	require.Zero(t, stream.unackedBytesAtomic.Load())

	failed, err := stream.prepareTestOutput(frame, nil, true)
	require.NoError(t, err)
	require.Error(t, failed.send(failed.data, 0, outputFrameSender(func(wire.Envelope) error { return errors.New("send failed") })))
	require.Zero(t, stream.unackedBytesAtomic.Load(), "a frame that never left must not be charged")
}

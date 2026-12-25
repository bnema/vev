package daemon

import (
	"bytes"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/layout"
	vt "bnema.dev/libnefer/vt"
	"bnema.dev/libnefer/vt/copymode"
	"bnema.dev/libnefer/vt/graphics"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/wire"
)

// Kitty delete records: a placement delete names its image and placement,
// an image delete names only the image.
var (
	placementDeleteRecord = regexp.MustCompile(`a=d,d=i,i=\d+,p=\d+,q=2;`)
	imageDeleteRecord     = regexp.MustCompile(`a=d,d=i,i=\d+,q=2;`)
	uploadRecordPrefix    = regexp.MustCompile(`a=t,i=`)
)

// requireRecordBefore asserts both records exist and first precedes second.
func requireRecordBefore(t *testing.T, text string, first, second *regexp.Regexp, msgAndArgs ...any) {
	t.Helper()
	a, b := first.FindStringIndex(text), second.FindStringIndex(text)
	require.NotNil(t, a, "missing %s", first)
	require.NotNil(t, b, "missing %s", second)
	require.Less(t, a[0], b[0], msgAndArgs...)
}

func attachmentOutputWithGraphics(state *graphicsOutputState) *attachmentOutput {
	output := newOutputStateStream()
	output.graphicsOutput = state
	return output
}

func kittenGraphicsSnapshot(t *testing.T) *graphics.Snapshot {
	t.Helper()
	data, err := os.ReadFile("testdata/kitten-icat-stream-chunk.bin")
	require.NoError(t, err)
	screen := vt.NewScreen(80, 24)
	for len(data) > 0 {
		n := 791
		if n > len(data) {
			n = len(data)
		}
		screen.Write(data[:n])
		data = data[n:]
	}
	snapshot := screen.GraphicsSnapshot()
	require.NotNil(t, snapshot)
	require.Equal(t, uint64(1), snapshot.Usage().Assets)
	require.Equal(t, uint64(1), snapshot.Usage().Placements)
	return snapshot
}

func recordIndex(data []byte, record string) int {
	return bytes.Index(data, []byte(record))
}

// lateGraphicsCleanup holds one cleanup send open until released, then
// delivers the stale frame, so a test can prove a late success is not a
// terminal ACK.
type lateGraphicsCleanup struct {
	*sendGate
	sends    chan wire.Envelope
	finished chan struct{}
}

func newLateGraphicsCleanupConnection(t testing.TB) (*mockServerConnection, *lateGraphicsCleanup) {
	t.Helper()
	late := &lateGraphicsCleanup{sendGate: newSendGate(), sends: make(chan wire.Envelope, 1), finished: make(chan struct{})}
	var finishOnce sync.Once
	conn, _ := newTrackedConnection(t, withSendFunc(func(frame wire.Envelope, log *connLog) error {
		late.enter()
		late.wait()
		log.record(frame)
		late.sends <- frame
		finishOnce.Do(func() { close(late.finished) })
		return nil
	}))
	return conn, late
}

func TestGraphicsOutputReplaysStaticKittenIcatFixture(t *testing.T) {
	state := newGraphicsOutputState()
	snapshot := kittenGraphicsSnapshot(t)

	first, err := state.prepare(snapshot, true)
	require.NoError(t, err)
	require.NotNil(t, first)
	require.Contains(t, string(first.data), "\x1b_Ga=t,i=")
	require.Contains(t, string(first.data), ",f=100")
	require.Contains(t, string(first.data), "\x1b_Ga=p,i=")
	require.Contains(t, string(first.data), ",q=2")
	require.Less(t, recordIndex(first.data, "\x1b_Ga=t,"), recordIndex(first.data, "\x1b_Ga=p,"), "upload must precede placement")
	outer := vt.NewScreen(80, 24)
	outer.Write(first.data)
	require.Equal(t, uint64(1), outer.GraphicsSnapshot().Usage().Assets)
	require.Equal(t, uint64(1), outer.GraphicsSnapshot().Usage().Placements)
	first.commit()

	unchanged, err := state.prepare(snapshot, false)
	require.NoError(t, err)
	require.Empty(t, unchanged.data, "unchanged graphics must not enter ordinary text output")
	unchanged.commit()

	replay, err := state.prepare(snapshot, true)
	require.NoError(t, err)
	text := string(replay.data)
	requireRecordBefore(t, text, placementDeleteRecord, imageDeleteRecord, "placement cleanup must precede image cleanup")
	requireRecordBefore(t, text, imageDeleteRecord, uploadRecordPrefix, "delete must precede replay upload")
	require.Less(t, strings.Index(text, "a=t,i="), strings.Index(text, "a=p,i="), "upload must precede replay placement")
}

func TestKittyAttachmentPaintCarriesGraphicsInTheOutputStateRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, releasePTY := newBlockingPTY(t)
		defer releasePTY()
		d, sess, ac, sends := newManualSessionWithPTYs(t, p)
		ac.terminalCapabilities.KittyGraphics = true
		ac.output.graphicsOutput = newGraphicsOutputState()
		fixture, err := os.ReadFile("testdata/kitten-icat-stream-chunk.bin")
		require.NoError(t, err)
		pane := sess.tabs[0].focusedPane()
		// This fixture contains pixel-space Kitty output without cell metadata;
		// provide the terminal pixel geometry explicitly so attachment clipping can
		// map its placement safely.
		geometry := domain.Geometry{Size: domain.Size{Cols: 80, Rows: 23}, PixelWidth: 800, PixelHeight: 460}
		pane.geometry = geometry
		setScreenGeometry(pane.screen, geometry)
		pane.screen.Write(fixture)

		d.paint(sess, ac, true, nil)
		frame := requireFrame(t, sends, "Output")
		output := unmarshalTestOutput(t, frame.Payload)
		require.Contains(t, string(output.Data), "\x1b_Ga=t,i=")
		require.Contains(t, string(output.Data), ",f=100")
		require.Contains(t, string(output.Data), "\x1b_Ga=p,i=")
		require.Contains(t, string(output.Data), ",q=2")
		require.Positive(t, output.New, "graphics must ride the ordinary state-bearing output")

		outer := vt.NewScreen(output.Size.Cols, output.Size.Rows)
		outer.Write(output.Data)
		require.Equal(t, uint64(1), outer.GraphicsSnapshot().Usage().Assets)
		require.Equal(t, uint64(1), outer.GraphicsSnapshot().Usage().Placements)
	})
}

func TestFreshCapabilityDowngradePreservesForeignTerminalGraphics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, releasePTY := newBlockingPTY(t)
		defer releasePTY()
		d, sess, ac, sends := newManualSessionWithPTYs(t, p)
		ac.terminalCapabilities.KittyGraphics = true
		ac.output.graphicsOutput = newGraphicsOutputState()
		ac.output.graphicsUnsupportedWarned.Store(true)
		d.mu.Lock()
		d.reconfigureAttachmentOutput(sess, ac, protocol.Hello{KittyDirectGraphics: false})
		d.mu.Unlock()
		require.False(t, ac.terminalCapabilities.SupportsKittyGraphics())
		require.Nil(t, ac.output.graphicsOutput)
		require.False(t, ac.output.graphicsUnsupportedWarned.Load(), "replacement terminal must receive its own unsupported-graphics warning")

		d.paint(sess, ac, true, nil)
		frame := requireFrame(t, sends, "Output")
		output := unmarshalTestOutput(t, frame.Payload)
		require.Positive(t, output.New)
		require.NotContains(t, string(output.Data), "\x1b_Ga=d,d=A", "the daemon must never globally delete terminal images")

		outer := vt.NewScreen(80, 24)
		foreign := newGraphicsOutputState()
		foreignOutput, err := foreign.prepare(kittenGraphicsSnapshot(t), true)
		require.NoError(t, err)
		outer.Write(foreignOutput.data)
		require.Equal(t, uint64(1), outer.GraphicsSnapshot().Usage().Placements)
		outer.Write(output.Data)
		require.Equal(t, uint64(1), outer.GraphicsSnapshot().Usage().Assets)
		require.Equal(t, uint64(1), outer.GraphicsSnapshot().Usage().Placements)
	})
}

func TestReplacementKittyTerminalGetsFreshGraphicsState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		sess := &session{sessionCore: sessionCore{id: "work"}}
		ac := &attachedClient{clientID: [16]byte{1}, output: newOutputStateStream()}

		d.mu.Lock()
		oldBase, oldFence := d.reserveGraphicsNamespaceLeaseLocked(graphicsNamespaceKey(sess, ac.clientID))
		oldState := newGraphicsOutputStateWithLease(oldBase, oldFence)
		oldState.mayHaveEmitted = true
		ac.output.graphicsOutput = oldState
		ac.output.graphicsUnsupportedWarned.Store(true)
		d.reconfigureAttachmentOutput(sess, ac, protocol.Hello{KittyDirectGraphics: true})
		d.mu.Unlock()

		require.True(t, ac.terminalCapabilities.SupportsKittyGraphics())
		require.NotNil(t, ac.output.graphicsOutput)
		require.NotSame(t, oldState, ac.output.graphicsOutput)
		require.NotEqual(t, oldBase, ac.output.graphicsOutput.namespaceBase, "replacement terminal must not reuse terminal-global Kitty IDs")
		require.False(t, ac.output.graphicsUnsupportedWarned.Load())
	})
}

func TestPaneGraphicsCoordinateGeometrySurvivesAttachmentResize(t *testing.T) {
	fixture, err := os.ReadFile("testdata/kitten-icat-stream-chunk.bin")
	require.NoError(t, err)
	p := newPane("pane", nil, domain.Size{Cols: 80, Rows: 24})
	oldGeometry := domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}, PixelWidth: 800, PixelHeight: 480}
	newGeometry := domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}, PixelWidth: 1600, PixelHeight: 960}

	p.mu.Lock()
	setScreenGeometry(p.screen, oldGeometry)
	writePaneScreenLocked(p, fixture)
	first := capturePaneRenderStateLockedInto(p, domain.Rect{Width: 80, Height: 24}, capturedPaneRenderState{})
	setScreenGeometry(p.screen, newGeometry)
	second := capturePaneRenderStateLockedInto(p, domain.Rect{Width: 80, Height: 24}, capturedPaneRenderState{})
	p.mu.Unlock()

	require.Equal(t, oldGeometry, first.graphicsGeometry)
	require.Equal(t, oldGeometry, second.graphicsGeometry, "retained scene pixels must not be reinterpreted as the resized cell units")
}

func TestGraphicsOutputChunksLargeRGBUpload(t *testing.T) {
	const width, height = 300, 300
	raw := make([]byte, width*height*3)
	state := uint32(1)
	for i := range raw {
		state = state*1664525 + 1013904223
		raw[i] = byte(state >> 24)
	}
	scene := graphics.NewScene(graphics.Limits{})
	asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: raw, Format: graphics.AssetFormatRGB, Width: width, Height: height})
	require.NoError(t, err)
	_, err = scene.PlaceAsset(asset, graphics.PixelRect{Width: width, Height: height})
	require.NoError(t, err)

	prepared, err := newGraphicsOutputState().prepare(scene.Snapshot(), true)
	require.NoError(t, err)
	var uploadHeaders []string
	for data := prepared.data; ; {
		start := bytes.Index(data, []byte("\x1b_G"))
		if start < 0 {
			break
		}
		end := bytes.Index(data[start+3:], []byte("\x1b\\"))
		require.NotEqual(t, -1, end)
		body := data[start+3 : start+3+end]
		header, payload, _ := bytes.Cut(body, []byte(";"))
		if bytes.Contains(header, []byte("a=t")) {
			uploadHeaders = append(uploadHeaders, string(header))
			require.LessOrEqual(t, len(payload), graphicsUploadChunkBytes)
		}
		data = data[start+3+end+2:]
	}
	require.Greater(t, len(uploadHeaders), 1, "large RGB data must use Kitty continuation chunks")
	require.Contains(t, uploadHeaders[0], "f=24")
	require.Contains(t, uploadHeaders[0], "m=1")
	require.Contains(t, uploadHeaders[len(uploadHeaders)-1], "m=0")
}

func TestGraphicsOutputCompressesLargeRGBUpload(t *testing.T) {
	const width, height = 100, 100
	raw := bytes.Repeat([]byte{0x7f}, width*height*3)
	scene := graphics.NewScene(graphics.Limits{})
	asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: raw, Format: graphics.AssetFormatRGB, Width: width, Height: height})
	require.NoError(t, err)
	_, err = scene.PlaceAsset(asset, graphics.PixelRect{Width: width, Height: height})
	require.NoError(t, err)

	prepared, err := newGraphicsOutputState().prepare(scene.Snapshot(), true)
	require.NoError(t, err)
	require.Contains(t, string(prepared.data), ",f=24,s=100,v=100,o=z")
}

func TestGraphicsOutputRelaysLargeKittenIcatRGBWithinWireBudget(t *testing.T) {
	const width, height = 2048, 1200
	raw := make([]byte, width*height*3)
	state := uint32(1)
	for i := range raw {
		state = state*1664525 + 1013904223
		raw[i] = byte(state >> 24)
	}
	scene := graphics.NewScene(graphics.Limits{})
	asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: raw, Format: graphics.AssetFormatRGB, Width: width, Height: height})
	require.NoError(t, err)
	_, err = scene.PlaceAsset(asset, graphics.PixelRect{Width: width, Height: height})
	require.NoError(t, err)

	prepared, err := newGraphicsOutputState().prepare(scene.Snapshot(), true)
	require.NoError(t, err)
	require.Greater(t, len(prepared.data), 8<<20, "valid icat RGB replay must not be suppressed by the old graphics-only cap")
	context := publicationTestContext()
	context.Publication = 1
	_, err = marshalOutputState(prepared.data, 1, 0, 1, 0, 0, domain.Size{Cols: 80, Rows: 24}, true, &context)
	require.NoError(t, err, "the relayed graphics stream must fit the real Output wire budget")
}

func TestGraphicsOutputDefersCleanupThatDoesNotFitFrameBudget(t *testing.T) {
	graphicsState := newGraphicsOutputState()
	seed, err := graphicsState.prepare(kittenGraphicsSnapshot(t), true)
	require.NoError(t, err)
	seed.commit()
	ac := &attachedClient{
		output:               attachmentOutputWithGraphics(graphicsState),
		terminalCapabilities: terminalcap.Capabilities{KittyGraphics: true},
	}

	deferred, err := graphicsOutputDataWithDaemonLimit(nil, &capturedRenderState{}, ac, false, 0)
	require.NoError(t, err, "graphics cleanup must not abort an ANSI frame when no graphics budget remains")
	require.Nil(t, deferred)
	require.NotEmpty(t, graphicsState.assets, "required image deletes must remain pending for a later frame")
	require.NotEmpty(t, graphicsState.placements, "required placement deletes must remain pending for a later frame")

	cleanup, err := graphicsOutputDataWithDaemonLimit(nil, &capturedRenderState{}, ac, false, maxGraphicsOutputBytes)
	require.NoError(t, err)
	require.NotNil(t, cleanup)
	require.Regexp(t, placementDeleteRecord, string(cleanup.data))
	require.Regexp(t, imageDeleteRecord, string(cleanup.data))
	cleanup.commit()
	require.Empty(t, graphicsState.assets)
	require.Empty(t, graphicsState.placements)
}

func TestGraphicsOutputIDsAreIsolatedAcrossAttachments(t *testing.T) {
	snapshot := kittenGraphicsSnapshot(t)
	left, right := newGraphicsOutputState(), newGraphicsOutputState()
	leftPrepared, err := left.prepare(snapshot, true)
	require.NoError(t, err)
	rightPrepared, err := right.prepare(snapshot, true)
	require.NoError(t, err)
	var leftID, rightID uint64
	for _, asset := range leftPrepared.state.assets {
		leftID = asset.id
		break
	}
	for _, asset := range rightPrepared.state.assets {
		rightID = asset.id
		break
	}
	require.NotZero(t, leftID)
	require.NotZero(t, rightID)
	require.NotEqual(t, leftID, rightID, "terminal-global image IDs must not be reused by another attachment")
}

func TestUnsupportedGraphicsWarningIsBoundedForLateSceneCreation(t *testing.T) {
	pty, releasePTY := newBlockingPTY(t)
	defer releasePTY()
	d, sess, ac, _ := newManualSessionWithPTYs(t, pty)
	ac.terminalCapabilities.KittyGraphics = false
	fixture, err := os.ReadFile("testdata/kitten-icat-stream-chunk.bin")
	require.NoError(t, err)
	sess.tabs[0].focusedPane().screen.Write(fixture)

	require.True(t, d.warnUnsupportedGraphics(ac), "late graphics creation should explain suppression")
	require.False(t, d.warnUnsupportedGraphics(ac), "suppression warning must be bounded per attachment")
	toasts, _ := visibleToasts(ac)
	require.Len(t, toasts, 1)
}

func TestGraphicsNamespacesAreDeterministicAndCollisionSafe(t *testing.T) {
	d := &Daemon{}
	d.mu.Lock()
	defer d.mu.Unlock()
	first, firstFence := d.reserveGraphicsNamespaceLeaseLocked("session:work:attachment")
	second, _ := d.reserveGraphicsNamespaceLeaseLocked("session:work:attachment")
	require.NotZero(t, first)
	require.NotZero(t, second)
	require.NotEqual(t, first, second, "equal attachment/session keys still need a collision-safe namespace")
	d.releaseGraphicsNamespaceLeaseLocked(&graphicsOutputState{namespaceBase: first, namespaceFence: firstFence})
	reused, _ := d.reserveGraphicsNamespaceLeaseLocked("session:work:attachment")
	require.Equal(t, first, reused, "released namespaces should deterministically return to their preferred block")
}

func TestGraphicsOutputExhaustionResetsInsideItsNamespace(t *testing.T) {
	base := graphicsIDNamespaceSize + 1
	state := newGraphicsOutputStateWithBase(base)
	state.nextID = base + graphicsIDNamespaceSize - 1
	snapshot := kittenGraphicsSnapshot(t)
	prepared, err := state.prepare(snapshot, false)
	require.NoError(t, err, "namespace exhaustion must recover through an attachment-local replay")
	require.NotNil(t, prepared)
	limit := base + graphicsIDNamespaceSize - 1
	for _, asset := range prepared.state.assets {
		require.GreaterOrEqual(t, asset.id, base)
		require.LessOrEqual(t, asset.id, limit)
	}
	for _, placement := range prepared.state.placements {
		require.GreaterOrEqual(t, placement.id, base)
		require.LessOrEqual(t, placement.id, limit)
	}
	require.Equal(t, base+2, prepared.state.nextID, "the replay should restart at the reserved block base")
}

func TestGraphicsNamespaceQuarantinesOnParkExpiryAndFailedCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		base := graphicsIDNamespaceSize + 1
		block := (base - 1) / graphicsIDNamespaceSize

		parkedState := newGraphicsOutputStateWithBase(base)
		parked := &parkedAttachment{
			sess: &session{sessionCore: sessionCore{name: "parked"}},
			ac:   &attachedClient{output: attachmentOutputWithGraphics(parkedState)},
			done: make(chan struct{}),
		}
		d.mu.Lock()
		d.graphics.reserved[block] = struct{}{}
		d.resume.parked[1] = parked
		d.mu.Unlock()
		d.expireParked(1, parked)
		require.Nil(t, parked.ac.output.graphicsOutput)
		d.mu.Lock()
		_, reserved := d.graphics.reserved[block]
		d.mu.Unlock()
		require.False(t, reserved, "park expiry with no outer objects may release the attachment namespace")

		failedState := newGraphicsOutputStateWithBase(base)
		seed, err := failedState.prepare(kittenGraphicsSnapshot(t), true)
		require.NoError(t, err)
		seed.commit()
		failed := &attachedClient{
			tr:     newFailingConnection(t),
			output: attachmentOutputWithGraphics(failedState),
		}
		d.mu.Lock()
		d.graphics.reserved[block] = struct{}{}
		d.mu.Unlock()
		require.Error(t, d.cleanupAttachmentOutput(failed), "failing transport must surface the cleanup send error")
		require.Nil(t, failed.output.graphicsOutput)
		d.mu.Lock()
		_, reserved = d.graphics.reserved[block]
		d.mu.Unlock()
		require.True(t, reserved, "failed terminal cleanup must quarantine the namespace")
	})
}

func TestGraphicsNamespaceStaysQuarantinedAfterSocketSendSuccessWithoutTerminalFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		key := "session:unflushed:attachment"
		d.mu.Lock()
		oldBase, oldFence := d.reserveGraphicsNamespaceLeaseLocked(key)
		d.mu.Unlock()

		state := newGraphicsOutputStateWithLease(oldBase, oldFence)
		seed, err := state.prepare(kittenGraphicsSnapshot(t), true)
		require.NoError(t, err)
		seed.markSendAttempted()
		seed.commit()

		// This transport models only successful delivery to the client socket. It
		// deliberately provides no evidence that the client flushed the side effect
		// to its outer terminal before being lost.
		transport, transportLog := newTrackedConnection(t)
		ac := &attachedClient{tr: transport, output: attachmentOutputWithGraphics(state)}
		require.NoError(t, d.cleanupAttachmentOutput(ac))
		require.Nil(t, ac.output.graphicsOutput)
		sends := transportLog.Sends()
		require.Len(t, sends, 1)
		cleanup := unmarshalTestOutput(t, sends[0].Payload)
		require.Zero(t, cleanup.New, "graphics cleanup is an unacknowledged side-effect frame")

		d.mu.Lock()
		_, quarantined := d.graphics.quarantines[(oldBase-1)/graphicsIDNamespaceSize]
		newBase, _ := d.reserveGraphicsNamespaceLeaseLocked(key)
		d.mu.Unlock()
		require.True(t, quarantined, "socket-send success cannot prove terminal cleanup")
		require.NotEqual(t, oldBase, newBase, "an unflushed cleanup must not expose the old IDs to another attachment")
	})
}

func TestGraphicsNamespaceStaysQuarantinedAfterFinalDeleteAndParkExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		key := "session:empty-park:attachment"
		d.mu.Lock()
		oldBase, oldFence := d.reserveGraphicsNamespaceLeaseLocked(key)
		d.mu.Unlock()

		state := newGraphicsOutputStateWithLease(oldBase, oldFence)
		seed, err := state.prepare(kittenGraphicsSnapshot(t), true)
		require.NoError(t, err)
		seed.markSendAttempted()
		seed.commit()
		finalDelete, err := state.prepare(nil, false)
		require.NoError(t, err)
		require.NotEmpty(t, finalDelete.data)
		finalDelete.markSendAttempted()
		finalDelete.commit()
		require.Empty(t, state.assets)
		require.Empty(t, state.placements)

		parked := &parkedAttachment{
			sess: &session{sessionCore: sessionCore{name: "parked"}},
			ac:   &attachedClient{output: attachmentOutputWithGraphics(state)},
			done: make(chan struct{}),
		}
		d.mu.Lock()
		d.resume.parked[1] = parked
		d.mu.Unlock()
		d.expireParked(1, parked)

		d.mu.Lock()
		_, quarantined := d.graphics.quarantines[(oldBase-1)/graphicsIDNamespaceSize]
		newBase, _ := d.reserveGraphicsNamespaceLeaseLocked(key)
		d.mu.Unlock()
		require.True(t, quarantined, "an apparently empty parked state still has unacknowledged terminal history")
		require.NotEqual(t, oldBase, newBase, "park expiry must not recycle IDs after the final delete")
	})
}

func TestGraphicsNamespacePoolExhaustionFallsBackToText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newTestDaemon(t, nil, newStubClock(t))
		d.mu.Lock()
		for block := uint64(0); block < graphicsIDNamespaceCount; block++ {
			d.graphics.reserved[block] = struct{}{}
		}
		ac := d.prepareAttachedClientLocked(
			&session{sessionCore: sessionCore{id: "work"}},
			newQuietConnection(t),
			domain.Geometry{Size: defaultSize},
			attachClientOptions{
				capabilitiesSet:      true,
				terminalCapabilities: terminalcap.Capabilities{KittyGraphics: true, Color: terminalcap.ColorCapabilities{Mode: terminalcap.TrueColor}},
			},
		)
		d.mu.Unlock()

		require.Nil(t, ac.output.graphicsOutput)
		require.False(t, ac.terminalCapabilities.SupportsKittyGraphics())
		require.NotNil(t, ac.output, "namespace exhaustion must preserve the ordinary text renderer")
	})
}

func TestGraphicsNamespaceQuarantineFencesTimedOutLateDelete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock, clockTimers := newSignalClock(t, 1)
		d := newTestDaemon(t, nil, clock)
		key := "session:stale:attachment"
		d.mu.Lock()
		oldBase, oldFence := d.reserveGraphicsNamespaceLeaseLocked(key)
		d.mu.Unlock()
		oldState := newGraphicsOutputStateWithLease(oldBase, oldFence)
		seed, err := oldState.prepare(kittenGraphicsSnapshot(t), true)
		require.NoError(t, err)
		seed.commit()
		var oldID uint64
		for _, asset := range oldState.assets {
			oldID = asset.id
			break
		}
		require.NotZero(t, oldID)

		transport, late := newLateGraphicsCleanupConnection(t)
		ac := &attachedClient{tr: transport, output: attachmentOutputWithGraphics(oldState)}
		cleanupDone := make(chan struct{})
		go func() {
			_ = d.cleanupAttachmentOutput(ac)
			close(cleanupDone)
		}()
		requireReceived(t, late.entered, "timed-out cleanup did not reach the stale transport")
		timer := requireReceived(t, clockTimers, "cleanup watchdog timer was not armed")
		timer.ch <- time.Time{}
		requireReceived(t, cleanupDone, "timed-out cleanup did not retire the attachment")

		d.mu.Lock()
		newBase, newFence := d.reserveGraphicsNamespaceLeaseLocked(key)
		_, quarantined := d.graphics.quarantines[(oldBase-1)/graphicsIDNamespaceSize]
		d.mu.Unlock()
		require.True(t, quarantined, "timed-out cleanup must keep its namespace quarantined")
		require.NotEqual(t, oldBase, newBase, "new allocation must skip the quarantined namespace")

		newState := newGraphicsOutputStateWithLease(newBase, newFence)
		fresh, err := newState.prepare(kittenGraphicsSnapshot(t), true)
		require.NoError(t, err)
		var newID uint64
		for _, asset := range fresh.state.assets {
			newID = asset.id
			break
		}
		require.NotZero(t, newID)
		require.NotEqual(t, oldID, newID, "fresh attachment IDs must not share the quarantined block")

		late.open()
		staleFrame := requireReceived(t, late.sends, "late stale cleanup did not execute")
		requireReceived(t, late.finished, "late stale cleanup did not return")
		staleOutput := unmarshalTestOutput(t, staleFrame.Payload)
		require.Contains(t, string(staleOutput.Data), "i="+strconv.FormatUint(oldID, 10))
		require.NotContains(t, string(staleOutput.Data), "i="+strconv.FormatUint(newID, 10), "late cleanup must never target the fresh attachment")
		d.mu.Lock()
		_, retained := d.graphics.quarantines[(oldBase-1)/graphicsIDNamespaceSize]
		d.mu.Unlock()
		require.True(t, retained, "late transport success is not a terminal ACK and must not release the namespace")
	})
}

func TestGraphicsOutputKeysIncludeSourceSceneContent(t *testing.T) {
	makeSnapshot := func(data []byte) *graphics.Snapshot {
		scene := graphics.NewScene(graphics.Limits{})
		asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: data, Width: 1, Height: 1})
		require.NoError(t, err)
		_, err = scene.PlaceAsset(asset, graphics.PixelRect{Width: 1, Height: 1})
		require.NoError(t, err)
		return scene.Snapshot()
	}
	state := newGraphicsOutputState()
	first, err := state.prepare(makeSnapshot([]byte("first")), true)
	require.NoError(t, err)
	first.commit()
	second, err := state.prepare(makeSnapshot([]byte("second")), false)
	require.NoError(t, err)
	require.Contains(t, string(second.data), "a=t,i=", "a new a1/p1 scene must not alias the stale outer image")
}

func TestGraphicsOutputPreSendAbortDoesNotCreateCleanupRecords(t *testing.T) {
	state := newGraphicsOutputState()
	prepared, err := state.prepare(kittenGraphicsSnapshot(t), true)
	require.NoError(t, err)
	prepared.abort()

	cleanup, err := state.prepare(nil, true)
	require.NoError(t, err)
	require.Empty(t, cleanup.data, "IDs allocated by a preparation that never reached the transport are not owned by the terminal")
}

func TestGraphicsOutputOversizeSuppressesGraphicsWithoutCompositionError(t *testing.T) {
	scene := graphics.NewScene(graphics.Limits{})
	asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: bytes.Repeat([]byte{'x'}, maxGraphicsOutputBytes), Width: 1, Height: 1})
	require.NoError(t, err)
	_, err = scene.PlaceAsset(asset, graphics.PixelRect{Width: 1, Height: 1})
	require.NoError(t, err)
	state := &capturedRenderState{panes: []capturedPaneRenderState{{
		graphics:  scene.Snapshot(),
		placement: layout.Placement{Content: domain.Rect{Width: 1, Height: 1}},
	}}}
	ac := &attachedClient{
		output:               attachmentOutputWithGraphics(newGraphicsOutputState()),
		terminalCapabilities: terminalcap.Capabilities{KittyGraphics: true},
	}
	prepared, err := graphicsOutputData(state, ac, true)
	require.NoError(t, err, "ANSI composition must continue when optional graphics exceed the bound")
	require.Empty(t, prepared.data, "oversized graphics are suppressed")
}

func TestGraphicsOutputClipsPlacementToPaneContent(t *testing.T) {
	scene := graphics.NewScene(graphics.Limits{})
	asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: []byte("asset"), Width: 10, Height: 10})
	require.NoError(t, err)
	_, err = scene.PlaceAsset(asset, graphics.PixelRect{X: -2, Y: -1, Width: 10, Height: 10})
	require.NoError(t, err)
	state := &capturedRenderState{panes: []capturedPaneRenderState{{
		graphics:         scene.Snapshot(),
		graphicsGeometry: domain.Geometry{Size: domain.Size{Cols: 4, Rows: 3}, PixelWidth: 4, PixelHeight: 3},
		placement:        layout.Placement{Content: domain.Rect{X: 3, Y: 4, Width: 4, Height: 3}},
	}}}
	ac := &attachedClient{
		output:               attachmentOutputWithGraphics(newGraphicsOutputState()),
		terminalCapabilities: terminalcap.Capabilities{KittyGraphics: true},
	}
	prepared, err := graphicsOutputData(state, ac, true)
	require.NoError(t, err)
	text := string(prepared.data)
	require.Contains(t, text, "\x1b[6;4H", "placement must move to the clipped pane-local destination")
	require.Contains(t, text, ",x=2,y=1,w=4,h=3", "lowercase coordinates must preserve the source crop")
	require.NotContains(t, text, ",X=2,Y=1", "source coordinates must not become destination offsets")
}

func TestGraphicsOutputClipsEachAttachmentToOuterContentFrame(t *testing.T) {
	scene := graphics.NewScene(graphics.Limits{})
	asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: []byte("attachment-frame"), Width: 80, Height: 24})
	require.NoError(t, err)
	_, err = scene.Place(graphics.PlacementSpec{
		Asset:       asset,
		Destination: graphics.PixelRect{Width: 800, Height: 480},
		Cells:       graphics.CellRect{Width: 80, Height: 24},
	})
	require.NoError(t, err)

	makeState := func(window domain.Size) *capturedRenderState {
		return &capturedRenderState{
			window: window,
			layout: capturedTabLayout{area: domain.Rect{Width: 80, Height: 24}, valid: true},
			panes: []capturedPaneRenderState{{
				id:               "pane",
				graphics:         scene.Snapshot(),
				graphicsGeometry: domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}, PixelWidth: 800, PixelHeight: 480},
				placement:        layout.Placement{ID: "pane", Content: domain.Rect{Width: 80, Height: 24}},
			}},
		}
	}

	small, err := graphicsOutputData(makeState(domain.Size{Cols: 40, Rows: 10}), graphicsPaneTestClient(), true)
	require.NoError(t, err)
	require.Len(t, small.state.placements, 1)
	for _, placement := range small.state.placements {
		require.Equal(t, graphics.PixelRect{Width: 400, Height: 160}, placement.dest, "small attachment must clip pixels to its content frame")
		require.Equal(t, graphics.CellRect{Width: 40, Height: 8}, placement.cells, "status bar row must stay outside the graphics cells")
	}
	require.Contains(t, string(small.data), ",c=40,r=8")
	require.NotContains(t, string(small.data), ",c=80,r=24")

	large, err := graphicsOutputData(makeState(domain.Size{Cols: 100, Rows: 30}), graphicsPaneTestClient(), true)
	require.NoError(t, err)
	require.Len(t, large.state.placements, 1)
	for _, placement := range large.state.placements {
		require.Equal(t, graphics.PixelRect{Width: 800, Height: 480}, placement.dest, "a larger attachment must retain the pane portion it can display")
	}
	require.Contains(t, string(large.data), ",c=80,r=24")
}

func TestGraphicsOutputCellOnlyViewportPreservesSourceMapping(t *testing.T) {
	scene := graphics.NewScene(graphics.Limits{})
	asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: []byte("cell-only"), Width: 100, Height: 50})
	require.NoError(t, err)
	_, err = scene.Place(graphics.PlacementSpec{
		Asset:       asset,
		Destination: graphics.PixelRect{X: 10, Y: 20, Width: 200, Height: 100},
		Cells:       graphics.CellRect{X: 2, Y: 3, Width: 20, Height: 10},
	})
	require.NoError(t, err)

	viewport, ok := graphicsOutputViewportRect(domain.Rect{X: 7, Y: 5, Width: 5, Height: 5}, domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}})
	require.True(t, ok)
	require.Equal(t, graphics.PixelRect{}, viewport.Pixels, "cell-only geometry must not become a pixel viewport")
	require.Equal(t, graphics.CellRect{X: 7, Y: 5, Width: 5, Height: 5}, viewport.Cells)

	_, placements := graphicsSnapshotRecords(scene.Snapshot(), viewport)
	require.Len(t, placements, 1)
	for _, placement := range placements {
		require.Equal(t, graphics.PixelRect{X: 25, Y: 10, Width: 25, Height: 25}, placement.source)
		require.Equal(t, graphics.PixelRect{X: 60, Y: 40, Width: 50, Height: 50}, placement.dest)
	}

	pixelOnly := graphics.NewScene(graphics.Limits{})
	pixelAsset, err := pixelOnly.AddAsset(graphics.AssetBlob{Encoded: []byte("pixel-only"), Width: 10, Height: 10})
	require.NoError(t, err)
	_, err = pixelOnly.PlaceAsset(pixelAsset, graphics.PixelRect{Width: 10, Height: 10})
	require.NoError(t, err)
	_, unsuitable := graphicsSnapshotRecords(pixelOnly.Snapshot(), viewport)
	require.Empty(t, unsuitable, "pixel-space fragments without cell metadata must be suppressed")
}

func TestGraphicsOutputComposesPaneOriginAndPixelGeometry(t *testing.T) {
	placement := graphicsOutputPlacement{
		id:     1,
		source: graphics.PixelRect{Width: 20, Height: 10},
		dest:   graphics.PixelRect{X: 103, Y: 50, Width: 20, Height: 10},
		cells:  graphics.CellRect{Width: 2, Height: 1},
	}
	record := placementRecordWithTransform(1, placement, graphicsOutputTransform{
		originX:        3,
		originY:        2,
		sourceGeometry: domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}, PixelWidth: 800, PixelHeight: 480},
	})
	text := string(record)
	require.Contains(t, text, "\x1b7\x1b[5;14H", "destination cells must be expressed through cursor position")
	require.Contains(t, text, ",X=3,Y=10", "destination pixel remainder must use uppercase offsets")
	require.NotContains(t, text, ",x=13,y=4", "destination cells must never become source crop controls")
	require.Contains(t, text, ",C=1", "placement must not move or scroll the text cursor")
	require.True(t, strings.HasSuffix(text, "\x1b8"), "placement must restore the outer text cursor")
}

func TestGraphicsOutputPreservesKittenIcatCenteredPlacement(t *testing.T) {
	placement := graphicsOutputPlacement{
		id:     1,
		source: graphics.PixelRect{Width: 103, Height: 128},
		dest:   graphics.PixelRect{X: 343, Width: 103, Height: 128},
	}
	record := placementRecordWithTransform(1, placement, graphicsOutputTransform{
		originY:        1,
		sourceGeometry: domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}, PixelWidth: 800, PixelHeight: 480},
	})
	text := string(record)
	require.Contains(t, text, "\x1b[2;35H", "icat's centered cursor column must survive composition")
	require.Contains(t, text, ",w=103,h=128", "natural image dimensions must be preserved")
	require.Contains(t, text, ",X=3", "sub-cell destination offset must be preserved")
	require.NotContains(t, text, ",x=34", "center position must not crop the image source")
}

func TestGraphicsOutputFailedSendRetainsSpeculativeIDsForCleanup(t *testing.T) {
	state := newGraphicsOutputState()
	first, err := state.prepare(kittenGraphicsSnapshot(t), true)
	require.NoError(t, err)
	first.markSendAttempted()
	first.abort()

	retry, err := state.prepare(kittenGraphicsSnapshot(t), true)
	require.NoError(t, err)
	text := string(retry.data)
	requireRecordBefore(t, text, placementDeleteRecord, imageDeleteRecord)
	requireRecordBefore(t, text, imageDeleteRecord, uploadRecordPrefix)
	require.Contains(t, text, "a=p,i=")
}

func TestGraphicsOutputCleanupRemovesPlacementsBeforeImages(t *testing.T) {
	state := newGraphicsOutputState()
	snapshot := kittenGraphicsSnapshot(t)
	prepared, err := state.prepare(snapshot, true)
	require.NoError(t, err)
	prepared.commit()

	// A nil snapshot models the attachment losing its visible graphics scene.
	cleared, err := state.prepare(nil, false)
	require.NoError(t, err)
	requireRecordBefore(t, string(cleared.data), placementDeleteRecord, imageDeleteRecord)
	cleared.commit()
	require.Empty(t, state.assets)
	require.Empty(t, state.placements)
}

func graphicsPaneTestScene(t *testing.T, data string, destination graphics.PixelRect, layer int64) *graphics.Snapshot {
	t.Helper()
	scene := graphics.NewScene(graphics.Limits{})
	asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: []byte(data), Width: 20, Height: 10})
	require.NoError(t, err)
	_, err = scene.Place(graphics.PlacementSpec{Asset: asset, Destination: destination, Layer: layer, HasLayer: true})
	require.NoError(t, err)
	return scene.Snapshot()
}

func graphicsPaneTestState(tab domain.TabStableID, panes ...capturedPaneRenderState) *capturedRenderState {
	for i := range panes {
		if panes[i].graphicsGeometry.PixelsKnown() || panes[i].placement.Content.Width <= 0 || panes[i].placement.Content.Height <= 0 {
			continue
		}
		content := panes[i].placement.Content
		panes[i].graphicsGeometry = domain.Geometry{
			Size:        domain.Size{Cols: content.Width, Rows: content.Height},
			PixelWidth:  content.Width,
			PixelHeight: content.Height,
		}
	}
	return &capturedRenderState{view: attachmentView{tabID: tab}, panes: panes}
}

func graphicsPaneTestClient() *attachedClient {
	return &attachedClient{
		output:               attachmentOutputWithGraphics(newGraphicsOutputState()),
		terminalCapabilities: terminalcap.Capabilities{KittyGraphics: true},
	}
}

func TestGraphicsOutputComposesSplitPanesWithStableOrderAndChildIDIsolation(t *testing.T) {
	left := graphicsPaneTestScene(t, "left", graphics.PixelRect{X: -2, Y: 0, Width: 8, Height: 4}, 2)
	right := graphicsPaneTestScene(t, "right", graphics.PixelRect{X: 1, Y: 0, Width: 8, Height: 4}, -1)
	state := graphicsPaneTestState("tab-a",
		capturedPaneRenderState{id: "left", graphics: left, placement: layout.Placement{ID: "left", Content: domain.Rect{X: 0, Width: 20, Height: 4}}},
		capturedPaneRenderState{id: "right", graphics: right, placement: layout.Placement{ID: "right", Content: domain.Rect{X: 21, Width: 20, Height: 4}}},
	)
	ac := graphicsPaneTestClient()
	prepared, err := graphicsOutputData(state, ac, true)
	require.NoError(t, err)
	require.Len(t, prepared.state.assets, 2, "raw a1 IDs from separate child scenes must not alias")
	require.Len(t, prepared.state.placements, 2)
	text := string(prepared.data)
	require.Less(t, strings.Index(text, "\x1b[2;1H"), strings.Index(text, "\x1b[2;23H"), "pane traversal order must be deterministic")
	var ids []uint64
	for _, asset := range prepared.state.assets {
		ids = append(ids, asset.id)
	}
	require.NotEqual(t, ids[0], ids[1])
}

func TestGraphicsOutputSplitResizeReplacesTranslatedPlacementWithoutSceneMutation(t *testing.T) {
	snapshot := graphicsPaneTestScene(t, "resize", graphics.PixelRect{Width: 8, Height: 4}, 0)
	ac := graphicsPaneTestClient()
	firstState := graphicsPaneTestState("tab-a", capturedPaneRenderState{id: "left", graphics: snapshot, placement: layout.Placement{ID: "left", Content: domain.Rect{Width: 20, Height: 4}}})
	first, err := graphicsOutputData(firstState, ac, true)
	require.NoError(t, err)
	first.commit()

	resized := graphicsPaneTestState("tab-a", capturedPaneRenderState{id: "left", graphics: snapshot, placement: layout.Placement{ID: "left", Content: domain.Rect{X: 7, Width: 20, Height: 4}}})
	second, err := graphicsOutputData(resized, ac, false)
	require.NoError(t, err)
	require.Regexp(t, placementDeleteRecord, string(second.data))
	require.Contains(t, string(second.data), "a=p,i=")
	require.NotContains(t, string(second.data), "a=t,i=", "layout-only recomputation must retain the immutable asset")
}

func TestGraphicsOutputPaneReorderRetainsAssetsButReplaysPlacementsInLayoutOrder(t *testing.T) {
	left := graphicsPaneTestScene(t, "left-reorder", graphics.PixelRect{Width: 8, Height: 4}, 0)
	right := graphicsPaneTestScene(t, "right-reorder", graphics.PixelRect{Width: 8, Height: 4}, 0)
	ac := graphicsPaneTestClient()
	firstState := graphicsPaneTestState("tab-a",
		capturedPaneRenderState{id: "left", graphics: left, placement: layout.Placement{ID: "left", Content: domain.Rect{Width: 20, Height: 4}}},
		capturedPaneRenderState{id: "right", graphics: right, placement: layout.Placement{ID: "right", Content: domain.Rect{X: 21, Width: 20, Height: 4}}},
	)
	first, err := graphicsOutputData(firstState, ac, true)
	require.NoError(t, err)
	first.commit()

	reordered := graphicsPaneTestState("tab-a",
		capturedPaneRenderState{id: "right", graphics: right, placement: layout.Placement{ID: "right", Content: domain.Rect{Width: 20, Height: 4}}},
		capturedPaneRenderState{id: "left", graphics: left, placement: layout.Placement{ID: "left", Content: domain.Rect{X: 21, Width: 20, Height: 4}}},
	)
	second, err := graphicsOutputData(reordered, ac, false)
	require.NoError(t, err)
	require.NotContains(t, string(second.data), "a=t,i=", "moving panes must not re-upload immutable assets")
	require.Regexp(t, placementDeleteRecord, string(second.data))
	require.Contains(t, string(second.data), "a=p,i=")
	require.Less(t, strings.Index(string(second.data), "\x1b[2;1H"), strings.Index(string(second.data), "\x1b[2;22H"))
}

func TestGraphicsOutputTabSwitchReplaysSameRawChildIDsInNewSourceNamespace(t *testing.T) {
	snapshot := graphicsPaneTestScene(t, "tab", graphics.PixelRect{Width: 8, Height: 4}, 0)
	ac := graphicsPaneTestClient()
	first, err := graphicsOutputData(graphicsPaneTestState("tab-a", capturedPaneRenderState{id: "pane", graphics: snapshot, placement: layout.Placement{ID: "pane", Content: domain.Rect{Width: 20, Height: 4}}}), ac, true)
	require.NoError(t, err)
	first.commit()
	second, err := graphicsOutputData(graphicsPaneTestState("tab-b", capturedPaneRenderState{id: "pane", graphics: snapshot, placement: layout.Placement{ID: "pane", Content: domain.Rect{Width: 20, Height: 4}}}), ac, false)
	require.NoError(t, err)
	require.Regexp(t, placementDeleteRecord, string(second.data))
	require.Regexp(t, imageDeleteRecord, string(second.data))
	require.Contains(t, string(second.data), "a=t,i=")
}

func TestGraphicsOutputFloatingPaneCoversTiledGraphicsAndRetainsItsOwnScene(t *testing.T) {
	tiled := graphicsPaneTestScene(t, "tiled", graphics.PixelRect{Width: 20, Height: 6}, 0)
	floating := graphicsPaneTestScene(t, "floating", graphics.PixelRect{Width: 3, Height: 2}, 3)
	state := graphicsPaneTestState("tab-a", capturedPaneRenderState{id: "tiled", graphics: tiled, placement: layout.Placement{ID: "tiled", Content: domain.Rect{Width: 20, Height: 6}}})
	state.floating = capturedFloatingRenderState{
		visible: true,
		pane: capturedPaneRenderState{id: "floating", graphics: floating, graphicsGeometry: domain.Geometry{
			Size: domain.Size{Cols: 3, Rows: 2}, PixelWidth: 3, PixelHeight: 2,
		}},
		geometry: floatingGeometry{Bounds: domain.Rect{X: 5, Y: 1, Width: 6, Height: 4}, Inner: domain.Rect{X: 6, Y: 2, Width: 3, Height: 2}},
	}
	ac := graphicsPaneTestClient()
	prepared, err := graphicsOutputData(state, ac, true)
	require.NoError(t, err)
	require.Len(t, prepared.state.assets, 2)
	require.GreaterOrEqual(t, len(prepared.state.placements), 2, "floating and uncovered tiled fragments both remain visible")
	for _, placement := range prepared.state.placements {
		if strings.Contains(placement.asset, "floating") {
			continue
		}
		cover := graphics.PixelRect{X: 5, Y: 1, Width: 6, Height: 4}
		_, overlaps := placement.dest.Intersect(cover)
		require.False(t, overlaps, "tiled placement must not survive under floating coverage")
	}
}

func TestGraphicsOutputOverlayDismissalHidesAndRestoresImmutableSnapshots(t *testing.T) {
	snapshot := graphicsPaneTestScene(t, "overlay", graphics.PixelRect{Width: 8, Height: 4}, 0)
	ac := graphicsPaneTestClient()
	state := graphicsPaneTestState("tab-a", capturedPaneRenderState{id: "pane", graphics: snapshot, placement: layout.Placement{ID: "pane", Content: domain.Rect{Width: 20, Height: 4}}})
	first, err := graphicsOutputData(state, ac, true)
	require.NoError(t, err)
	first.commit()

	state.overlays.paletteActive = true
	hidden, err := graphicsOutputData(state, ac, true)
	require.NoError(t, err)
	require.Regexp(t, placementDeleteRecord, string(hidden.data))
	hidden.commit()
	state.overlays.paletteActive = false
	restored, err := graphicsOutputData(state, ac, false)
	require.NoError(t, err)
	require.Contains(t, string(restored.data), "a=t,i=")
	require.Equal(t, uint64(1), snapshot.Usage().Assets, "composition must not mutate the child scene")
}

func TestGraphicsOutputMixedTextAndGraphicsKeepsANSIBeforeGraphics(t *testing.T) {
	snapshot := graphicsPaneTestScene(t, "mixed", graphics.PixelRect{Width: 8, Height: 4}, 0)
	ac := graphicsPaneTestClient()
	state := graphicsPaneTestState("tab-a", capturedPaneRenderState{id: "pane", graphics: snapshot, placement: layout.Placement{ID: "pane", Content: domain.Rect{Width: 20, Height: 4}}})
	prepared, err := graphicsOutputData(state, ac, true)
	require.NoError(t, err)
	ansi := []byte("text-before-graphics")
	combined := append(append([]byte(nil), ansi...), prepared.data...)
	require.Less(t, bytes.Index(combined, ansi), bytes.Index(combined, []byte("\x1b_Ga=t,")))
}

func TestGraphicsOutputCollapsedAndHiddenPanesDoNotUploadRetainedAssets(t *testing.T) {
	snapshot := graphicsPaneTestScene(t, "collapsed", graphics.PixelRect{Width: 8, Height: 4}, 0)
	ac := graphicsPaneTestClient()
	state := graphicsPaneTestState("tab-a", capturedPaneRenderState{
		id:        "pane",
		graphics:  snapshot,
		placement: layout.Placement{ID: "pane", Content: domain.Rect{Width: 20, Height: 4}},
	})
	first, err := graphicsOutputData(state, ac, true)
	require.NoError(t, err)
	first.commit()

	state.panes[0].placement.Collapsed = true
	collapsed, err := graphicsOutputData(state, ac, false)
	require.NoError(t, err)
	require.Empty(t, collapsed.state.assets)
	require.Empty(t, collapsed.state.placements)
	require.Regexp(t, placementDeleteRecord, string(collapsed.data))
	collapsed.commit()

	state.panes = nil
	hidden, err := graphicsOutputData(state, ac, false)
	require.NoError(t, err)
	require.Empty(t, hidden.data, "a collapsed scene was already retired")
	hidden.commit()
}

func TestGraphicsOutputViewportProjectionDropsUnplacedAssets(t *testing.T) {
	scene := graphics.NewScene(graphics.Limits{})
	placed, err := scene.AddAsset(graphics.AssetBlob{Encoded: []byte("placed"), Width: 4, Height: 2})
	require.NoError(t, err)
	_, err = scene.AddAsset(graphics.AssetBlob{Encoded: []byte("retained"), Width: 4, Height: 2})
	require.NoError(t, err)
	_, err = scene.PlaceAsset(placed, graphics.PixelRect{Width: 4, Height: 2})
	require.NoError(t, err)

	state := graphicsPaneTestState("tab-a", capturedPaneRenderState{
		id:        "pane",
		graphics:  scene.Snapshot(),
		placement: layout.Placement{ID: "pane", Content: domain.Rect{Width: 8, Height: 4}},
	})
	ac := graphicsPaneTestClient()
	prepared, err := graphicsOutputData(state, ac, true)
	require.NoError(t, err)
	require.Len(t, prepared.state.assets, 1, "viewport projection must not upload an unplaced retained image")
	require.Len(t, prepared.state.placements, 1)
}

// copyGraphicsTestScreen returns a 4x4 screen with 10x20 pixel cells holding
// one 2x2-cell image placed on rows 2..3, then scrolled up by scrolls rows.
func copyGraphicsTestScreen(t *testing.T, scrolls int) *vt.Screen {
	t.Helper()
	screen := vt.NewScreenWithHistory(4, 4, vt.HistoryConfig{MaxRows: 64, MaxBytes: 1 << 20, ChunkRows: 4})
	screen.SetGeometry(vt.Geometry{Cols: 4, Rows: 4, PixelWidth: 40, PixelHeight: 80})
	screen.Write([]byte("\x1b[3;1H\x1b_Ga=T,f=24,s=1,v=1,c=2,r=2,C=1;AAAA\x1b\\\x1b[4;1H" + strings.Repeat("\n", scrolls)))
	require.Equal(t, scrolls, screen.History().Len())
	return screen
}

func copyGraphicsTestState(screen *vt.Screen, mode *copymode.Mode) *capturedRenderState {
	state := graphicsPaneTestState("tab-a", capturedPaneRenderState{
		id:               "pane",
		graphics:         screen.GraphicsSnapshot(),
		graphicsGeometry: domain.Geometry{Size: domain.Size{Cols: 4, Rows: 4}, PixelWidth: 40, PixelHeight: 80},
		placement:        layout.Placement{ID: "pane", Content: domain.Rect{Width: 4, Height: 4}},
	})
	state.layout.focus = "pane"
	if mode != nil {
		state.overlays.copyActive = true
		state.overlays.copyMode = mode
	}
	return state
}

func copyGraphicsTestMode(screen *vt.Screen, viewportTop int) *copymode.Mode {
	mode := copymode.NewMode(copymode.NewDocument(copymode.NewSnapshotFromScreen(screen.History(), screen), ""))
	mode.ViewportTop = viewportTop
	return mode
}

func copyGraphicsDestinations(state *capturedRenderState) []graphics.PixelRect {
	_, placements := composedGraphicsRecords(state, nil)
	destinations := make([]graphics.PixelRect, 0, len(placements))
	for _, placement := range placements {
		destinations = append(destinations, placement.dest)
	}
	return destinations
}

func TestGraphicsOutputCopyModeProjectsFrozenScene(t *testing.T) {
	tests := []struct {
		name        string
		scrolls     int
		viewportTop int
		outerRows   int
		mutate      func(*vt.Screen)
		floating    bool
		want        []graphics.PixelRect
	}{
		{
			name:        "live placements deleted after entry keep frozen image",
			scrolls:     2,
			viewportTop: 2,
			mutate:      func(screen *vt.Screen) { screen.Write([]byte("\x1b_Ga=d,d=A\x1b\\")) },
			want:        []graphics.PixelRect{{X: 0, Y: 0, Width: 20, Height: 40}},
		},
		{
			name:        "floating copy target projects frozen scene",
			scrolls:     2,
			viewportTop: 1,
			floating:    true,
			want:        []graphics.PixelRect{{X: 0, Y: 20, Width: 20, Height: 40}},
		},
		{
			name:        "bottom matches live placement",
			scrolls:     2,
			viewportTop: 2,
			want:        []graphics.PixelRect{{X: 0, Y: 0, Width: 20, Height: 40}},
		},
		{
			name:        "scrolled up moves image down and clips at pane bottom",
			scrolls:     2,
			viewportTop: 1,
			outerRows:   2,
			want:        []graphics.PixelRect{{X: 0, Y: 20, Width: 20, Height: 20}},
		},
		{
			name:        "image fully in scrollback is hidden at bottom",
			scrolls:     4,
			viewportTop: 4,
			want:        []graphics.PixelRect{},
		},
		{
			name:        "image fully in scrollback shows when scrolled to",
			scrolls:     4,
			viewportTop: 1,
			want:        []graphics.PixelRect{{X: 0, Y: 20, Width: 20, Height: 40}},
		},
		{
			name:        "placements added or moved after entry stay hidden",
			scrolls:     2,
			viewportTop: 2,
			mutate: func(screen *vt.Screen) {
				screen.Write([]byte("\x1b[1;3H\x1b_Ga=T,f=24,s=1,v=1,c=1,r=1,C=1;AAAA\x1b\\\x1b[4;1H\n"))
			},
			want: []graphics.PixelRect{{X: 0, Y: 0, Width: 20, Height: 40}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			screen := copyGraphicsTestScreen(t, test.scrolls)
			mode := copyGraphicsTestMode(screen, test.viewportTop)
			if test.mutate != nil {
				test.mutate(screen)
			}
			state := copyGraphicsTestState(screen, mode)
			if test.outerRows != 0 {
				state.layout.area = domain.Rect{Width: 4, Height: test.outerRows}
			}
			if test.floating {
				floatingPane := state.panes[0]
				floatingPane.id = "float"
				state.panes = nil
				state.overlays.copyPaneID = "float"
				state.floating = capturedFloatingRenderState{
					visible:  true,
					pane:     floatingPane,
					geometry: floatingGeometry{Bounds: domain.Rect{Width: 6, Height: 6}, Inner: domain.Rect{X: 1, Y: 1, Width: 4, Height: 4}},
				}
			}
			require.ElementsMatch(t, test.want, copyGraphicsDestinations(state))
		})
	}
}

func TestGraphicsOutputCopyModeAtBottomMatchesLiveProjection(t *testing.T) {
	screen := copyGraphicsTestScreen(t, 2)
	live := copyGraphicsTestState(screen, nil)
	copied := copyGraphicsTestState(screen, copyGraphicsTestMode(screen, 2))
	_, livePlacements := composedGraphicsRecords(live, nil)
	_, copyPlacements := composedGraphicsRecords(copied, nil)
	require.Len(t, livePlacements, 1)
	require.Equal(t, livePlacements, copyPlacements, "keys and records must match the live projection")

	scrolled := copyGraphicsTestState(screen, copyGraphicsTestMode(screen, 1))
	scrolled.layout.area = domain.Rect{Width: 4, Height: 2}
	prepared, err := graphicsOutputData(scrolled, graphicsPaneTestClient(), true)
	require.NoError(t, err)
	require.Contains(t, string(prepared.data), ",c=2,r=1", "clipped copy placement must shrink its cell box")
}

// graphicsDeleteTestRecords builds attachment records for one scene asset.
// Each named placement shows the whole 4x2 asset at a cell position; the outer
// test screen uses one pixel per cell, so its placement destination is the
// same rectangle. Position-keyed records replace a moved placement under a new
// key; name-keyed ones re-place it under the same key.
func graphicsDeleteTestRecords(asset graphics.AssetView, positions map[string][2]int64, nameKeyed bool) (map[string]graphics.AssetView, map[string]graphicsOutputPlacement) {
	assets := map[string]graphics.AssetView{"asset": asset}
	placements := make(map[string]graphicsOutputPlacement, len(positions))
	for name, at := range positions {
		dest := graphics.PixelRect{X: at[0], Y: at[1], Width: 4, Height: 2}
		key := name
		if !nameKeyed {
			key += "@" + strconv.FormatInt(at[0], 10) + "," + strconv.FormatInt(at[1], 10)
		}
		placements[key] = graphicsOutputPlacement{asset: "asset", source: graphics.PixelRect{Width: 4, Height: 2}, dest: dest}
	}
	return assets, placements
}

func graphicsDeleteTestDestinations(screen *vt.Screen) []graphics.PixelRect {
	out := []graphics.PixelRect{}
	for _, placement := range screen.GraphicsSnapshot().Placements() {
		out = append(out, placement.Destination())
	}
	return out
}

// kittyTestRecord matches one relayed Kitty record, including the cursor
// save/move/restore wrapping a placement put. Base64 payloads hold no ESC.
var kittyTestRecord = regexp.MustCompile(`(?:\x1b7\x1b\[\d+;\d+H)?\x1b_G([^;\x1b]*);[^\x1b]*\x1b\\(?:\x1b8)?`)

// kittyTestIDs reads the i= and p= keys of a Kitty record header.
var kittyTestIDs = regexp.MustCompile(`(?:^|,)([ip])=(\d+)`)

// splitGraphicsDeleteTestFrame separates a graphics frame into its placement
// deletes and every other record, each in frame order, and counts the puts.
// It also checks the frame order: an ID must be deleted before this frame
// puts it again, or the delete would remove the new object. With leading,
// every delete must also come before the first upload or put, so a replay
// cleans up before it can recycle IDs.
func splitGraphicsDeleteTestFrame(t *testing.T, data []byte, leading bool) (deletes, rest []byte, puts int) {
	t.Helper()
	matches := kittyTestRecord.FindAllSubmatchIndex(data, -1)
	covered := 0
	reused := map[string]bool{}
	created := false
	for _, m := range matches {
		require.Equal(t, covered, m[0], "frame must be only Kitty records")
		covered = m[1]
		record, header := data[m[0]:m[1]], string(data[m[2]:m[3]])
		ids := kittyTestIDs.FindAllStringSubmatch(header, -1)
		switch {
		case placementDeleteRecord.MatchString(header + ";"):
			require.False(t, leading && created, "replay placement deletes must precede every upload and put")
			for _, id := range ids {
				require.False(t, id[1] == "p" && reused["p"+id[2]], "placement %s is deleted after this frame put it again", id[2])
			}
			deletes = append(deletes, record...)
		case strings.HasPrefix(header, "a=p,"):
			created = true
			puts++
			for _, id := range ids {
				reused[id[1]+id[2]] = true
			}
			rest = append(rest, record...)
		default:
			if strings.HasPrefix(header, "a=t,") {
				created = true
			}
			rest = append(rest, record...)
		}
	}
	require.Equal(t, len(data), covered, "frame must be only Kitty records")
	return deletes, rest, puts
}

// TestGraphicsOutputPlacementDeletesMatchOuterTerminal replays attachment
// output into a Kitty-capable outer screen. Each step either reaches the
// terminal and commits, or reaches it and fails (the terminal may have
// consumed it, so the IDs become pending). After the last step the outer
// screen must hold exactly the wanted placements: a stale or mis-addressed
// delete leaves an extra one behind or removes a sibling.
func TestGraphicsOutputPlacementDeletesMatchOuterTerminal(t *testing.T) {
	type step struct {
		positions map[string][2]int64
		reset     bool
		recycle   bool
		fail      bool
	}
	tests := []struct {
		name      string
		nameKeyed bool
		steps     []step
	}{
		{name: "re-placing one placement under its key keeps its sibling", nameKeyed: true, steps: []step{
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 4}}, reset: true},
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 6}}},
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 8}}},
		}},
		{name: "moving one placement keeps its sibling", steps: []step{
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 4}}, reset: true},
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 6}}},
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 8}}},
		}},
		{name: "failed send of a new placement on a committed image", steps: []step{
			{positions: map[string][2]int64{"a": {0, 0}}, reset: true},
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 4}}, fail: true},
			{positions: map[string][2]int64{"a": {0, 2}}, reset: true},
		}},
		{name: "failed send of a move then incremental frame and replay", steps: []step{
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 4}}, reset: true},
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 6}}, fail: true},
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 8}}},
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 8}}, reset: true},
		}},
		{name: "replay that recycles IDs", steps: []step{
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 4}}, reset: true},
			{positions: map[string][2]int64{"a": {0, 0}, "b": {0, 6}}, fail: true},
			{positions: map[string][2]int64{"a": {0, 2}, "b": {0, 8}}, reset: true, recycle: true},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scene := graphics.NewScene(graphics.Limits{})
			id, err := scene.AddAsset(graphics.AssetBlob{Encoded: bytes.Repeat([]byte{0xff}, 4*2*4), Format: graphics.AssetFormatRGBA, Width: 4, Height: 2})
			require.NoError(t, err)
			asset, ok := scene.Snapshot().Asset(id)
			require.True(t, ok)

			outer := vt.NewScreen(20, 12)
			outer.SetGeometry(vt.Geometry{Cols: 20, Rows: 12, PixelWidth: 20, PixelHeight: 12})
			state := newGraphicsOutputState()
			var want []graphics.PixelRect
			// unsynced is set after a failed send: the outer screen may then hold
			// speculative objects until the next replay cleans them up.
			unsynced := false
			for i, s := range test.steps {
				assets, placements := graphicsDeleteTestRecords(asset, s.positions, test.nameKeyed)
				var prepared *preparedGraphicsOutput
				if s.recycle {
					prepared, err = state.prepareWithRecordsOnce(assets, placements, true, graphicsOutputTransform{}, true, maxGraphicsOutputBytes)
				} else {
					prepared, err = state.prepareWithRecords(assets, placements, s.reset, graphicsOutputTransform{})
				}
				require.NoError(t, err, "step %d", i)
				if s.fail {
					outer.Write(prepared.data)
					prepared.markSendAttempted()
					prepared.abort()
					unsynced = true
					continue
				}
				want = want[:0]
				for _, placement := range placements {
					want = append(want, placement.dest)
				}
				// Apply the placement deletes before anything else. A replay or
				// re-place re-puts the same placement ID and a replay re-uploads
				// each image, and either alone would drop an old placement. So
				// only the deletes may remove the old placements here, leaving
				// exactly the placements this frame does not put again.
				deletes, rest, puts := splitGraphicsDeleteTestFrame(t, prepared.data, s.reset)
				outer.Write(deletes)
				if !unsynced || s.reset {
					kept := graphicsDeleteTestDestinations(outer)
					require.Len(t, kept, len(want)-puts, "step %d: placement deletes must remove exactly the replaced placements", i)
					require.Subset(t, want, kept, "step %d: placement deletes must keep untouched siblings", i)
				}
				outer.Write(rest)
				prepared.commit()
				unsynced = unsynced && !s.reset
				if !unsynced {
					require.ElementsMatch(t, want, graphicsDeleteTestDestinations(outer), "step %d: outer terminal must hold exactly the committed placements", i)
				}
			}
			require.False(t, unsynced, "every case must end with a replay after its failed send")
		})
	}
}

func TestGraphicsOutputCopyModeSuppression(t *testing.T) {
	tests := []struct {
		name   string
		mode   func(*vt.Screen) *copymode.Mode
		modify func(*capturedRenderState)
	}{
		{name: "palette", mode: func(s *vt.Screen) *copymode.Mode { return copyGraphicsTestMode(s, 2) }, modify: func(st *capturedRenderState) { st.overlays.paletteActive = true }},
		{name: "prompt", mode: func(s *vt.Screen) *copymode.Mode { return copyGraphicsTestMode(s, 2) }, modify: func(st *capturedRenderState) { st.overlays.promptActive = true }},
		{name: "copy search", mode: func(s *vt.Screen) *copymode.Mode { return copyGraphicsTestMode(s, 2) }, modify: func(st *capturedRenderState) { st.overlays.copySearchActive = true }},
		{name: "no frozen graphics", mode: func(*vt.Screen) *copymode.Mode {
			return copymode.NewMode(copymode.NewDocument(rowsSnapshot(t, nil, 4, 4), ""))
		}},
		{name: "unknown pixels", mode: func(s *vt.Screen) *copymode.Mode { return copyGraphicsTestMode(s, 2) }, modify: func(st *capturedRenderState) {
			st.panes[0].graphicsGeometry = domain.Geometry{Size: domain.Size{Cols: 4, Rows: 4}}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			screen := copyGraphicsTestScreen(t, 2)
			state := copyGraphicsTestState(screen, test.mode(screen))
			if test.modify != nil {
				test.modify(state)
			}
			require.Empty(t, copyGraphicsDestinations(state))
		})
	}
}

func TestGraphicsOutputPixelOnlyViewportKeepsCellPlacements(t *testing.T) {
	tests := []struct {
		name     string
		viewport graphics.Viewport
		want     graphics.PixelRect
		cells    graphics.CellRect
	}{
		{name: "full", viewport: graphics.Viewport{Pixels: graphics.PixelRect{Width: 40, Height: 80}}, want: graphics.PixelRect{Y: 20, Width: 20, Height: 40}, cells: graphics.CellRect{Width: 2, Height: 2}},
		{name: "clipped", viewport: graphics.Viewport{Pixels: graphics.PixelRect{Width: 40, Height: 40}}, want: graphics.PixelRect{Y: 20, Width: 20, Height: 20}, cells: graphics.CellRect{Width: 2, Height: 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scene := graphics.NewScene(graphics.Limits{})
			asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: []byte("cells"), Width: 2, Height: 4})
			require.NoError(t, err)
			_, err = scene.Place(graphics.PlacementSpec{Asset: asset, Destination: graphics.PixelRect{Y: 20, Width: 20, Height: 40}, Cells: graphics.CellRect{Width: 2, Height: 2}})
			require.NoError(t, err)
			_, placements := graphicsSnapshotRecordsForSourceOrdered(scene.Snapshot(), "pane", 0, test.viewport)
			require.Len(t, placements, 1)
			for _, placement := range placements {
				require.Equal(t, test.want, placement.dest)
				require.Equal(t, test.cells, placement.cells, "cells must follow the pixel-only clip")
			}
		})
	}
}

func TestGraphicsOutputRelaysOnlyExplicitCellAxes(t *testing.T) {
	full := graphics.Viewport{Pixels: graphics.PixelRect{Width: 40, Height: 80}}
	tests := []struct {
		name          string
		columns, rows bool
		viewport      graphics.Viewport
		want          []string
		absent        []string
	}{
		{name: "columns only", columns: true, viewport: full, want: []string{",w=4,h=4,c=2,"}, absent: []string{",r="}},
		{name: "rows only", rows: true, viewport: full, want: []string{",w=4,h=4,r=2,"}, absent: []string{",c="}},
		{name: "both", columns: true, rows: true, viewport: full, want: []string{",c=2,r=2,"}},
		{name: "clipped columns only", columns: true, viewport: graphics.Viewport{Pixels: graphics.PixelRect{Width: 40, Height: 20}}, want: []string{",w=4,h=2,c=2,"}, absent: []string{",r="}},
		{name: "neither keeps both", viewport: full, want: []string{",c=2,r=2,"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scene := graphics.NewScene(graphics.Limits{})
			asset, err := scene.AddAsset(graphics.AssetBlob{Encoded: []byte("axes"), Width: 4, Height: 4})
			require.NoError(t, err)
			_, err = scene.Place(graphics.PlacementSpec{
				Asset:           asset,
				Destination:     graphics.PixelRect{Width: 20, Height: 40},
				Cells:           graphics.CellRect{Width: 2, Height: 2},
				ExplicitColumns: test.columns,
				ExplicitRows:    test.rows,
			})
			require.NoError(t, err)
			_, placements := graphicsSnapshotRecords(scene.Snapshot(), test.viewport)
			require.Len(t, placements, 1)
			for _, placement := range placements {
				text := string(placementRecordWithTransform(1, placement, graphicsOutputTransform{}))
				for _, want := range test.want {
					require.Contains(t, text, want)
				}
				for _, absent := range test.absent {
					require.NotContains(t, text, absent)
				}
			}
		})
	}
}

func TestGraphicsOutputTopClippedPlacementOmitsRelativeOffsets(t *testing.T) {
	screen := vt.NewScreenWithHistory(10, 6, vt.HistoryConfig{MaxRows: 64, MaxBytes: 1 << 20, ChunkRows: 4})
	screen.SetGeometry(vt.Geometry{Cols: 10, Rows: 6, PixelWidth: 100, PixelHeight: 120})
	// Place a 4x4-cell image at row 1, then scroll up 1 row so 3 rows remain visible.
	screen.Write([]byte("\x1b[1;1H\x1b_Ga=T,f=24,s=1,v=1,c=4,r=4,C=1;AAAA\x1b\\\x1b[6;1H\n"))

	state := graphicsPaneTestState("tab-a", capturedPaneRenderState{
		id:               "pane",
		graphics:         screen.GraphicsSnapshot(),
		graphicsGeometry: domain.Geometry{Size: domain.Size{Cols: 10, Rows: 6}, PixelWidth: 100, PixelHeight: 120},
		placement:        layout.Placement{ID: "pane", Content: domain.Rect{Width: 10, Height: 6}},
	})
	prepared, err := graphicsOutputData(state, graphicsPaneTestClient(), true)
	require.NoError(t, err)
	text := string(prepared.data)
	require.Contains(t, text, ",c=4,r=3,")
	require.NotContains(t, text, ",H=")
	require.NotContains(t, text, ",V=")

	outer := vt.NewScreen(10, 7)
	outer.SetGeometry(vt.Geometry{Cols: 10, Rows: 7, PixelWidth: 100, PixelHeight: 140})
	outer.Write(prepared.data)
	require.Len(t, outer.GraphicsSnapshot().Placements(), 1, "outer terminal must accept top-clipped placement")
}

func TestGraphicsOutputLiveScrollReusesUploadedAsset(t *testing.T) {
	screen := vt.NewScreenWithHistory(10, 6, vt.HistoryConfig{MaxRows: 64, MaxBytes: 1 << 20, ChunkRows: 4})
	screen.SetGeometry(vt.Geometry{Cols: 10, Rows: 6, PixelWidth: 100, PixelHeight: 120})
	screen.Write([]byte("\x1b[3;1H\x1b_Ga=T,f=24,s=1,v=1,c=2,r=2,C=1;AAAA\x1b\\"))

	ac := graphicsPaneTestClient()
	makeState := func() *capturedRenderState {
		return graphicsPaneTestState("tab-a", capturedPaneRenderState{
			id:               "pane",
			graphics:         screen.GraphicsSnapshot(),
			graphicsGeometry: domain.Geometry{Size: domain.Size{Cols: 10, Rows: 6}, PixelWidth: 100, PixelHeight: 120},
			placement:        layout.Placement{ID: "pane", Content: domain.Rect{Width: 10, Height: 6}},
		})
	}

	first, err := graphicsOutputData(makeState(), ac, true)
	require.NoError(t, err)
	first.commit()
	require.Contains(t, string(first.data), "a=t,")

	screen.Write([]byte("\x1b[6;1H\n"))
	second, err := graphicsOutputData(makeState(), ac, false)
	require.NoError(t, err)
	second.commit()
	require.NotContains(t, string(second.data), "a=t,", "scrolling must move the placement without re-uploading the asset")
	require.Contains(t, string(second.data), "a=p,")
}

func TestGraphicsOutputFloatingCoverageKeepsUncoveredCellPlacement(t *testing.T) {
	screen := vt.NewScreenWithHistory(20, 10, vt.HistoryConfig{MaxRows: 64, MaxBytes: 1 << 20, ChunkRows: 4})
	screen.SetGeometry(vt.Geometry{Cols: 20, Rows: 10, PixelWidth: 200, PixelHeight: 200})
	screen.Write([]byte("\x1b[7;1H\x1b_Ga=T,f=24,s=1,v=1,c=2,r=2,C=1;AAAA\x1b\\"))

	state := graphicsPaneTestState("tab-a", capturedPaneRenderState{
		id:               "pane",
		graphics:         screen.GraphicsSnapshot(),
		graphicsGeometry: domain.Geometry{Size: domain.Size{Cols: 20, Rows: 10}, PixelWidth: 200, PixelHeight: 200},
		placement:        layout.Placement{ID: "pane", Content: domain.Rect{Width: 20, Height: 10}},
	})
	state.floating = capturedFloatingRenderState{
		visible: true,
		geometry: floatingGeometry{
			Bounds: domain.Rect{X: 0, Y: 0, Width: 20, Height: 4},
			Inner:  domain.Rect{X: 1, Y: 1, Width: 18, Height: 2},
		},
	}
	_, placements := composedGraphicsRecords(state, nil)
	require.Len(t, placements, 1, "an uncovered cell placement below a floating pane must stay visible")
}

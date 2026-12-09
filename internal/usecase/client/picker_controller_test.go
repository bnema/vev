package client

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/domain/terminalcap"
	"bnema.dev/vev/internal/ports"
	portsmocks "bnema.dev/vev/internal/ports/mocks"
	"bnema.dev/vev/internal/protocol/catalogue"
	"bnema.dev/vev/internal/usecase/ui"
)

// Client-owned picker controller tests (Plan 001 P5.2b): rendering, local
// search/cursor behaviour across live updates, and the input-ownership proof
// that picker input never reaches a session.

// pickerChunkReader yields pre-pushed chunks to the supervisor's single input
// lifetime. push blocks until the lifetime reads the chunk, so a test can
// order a read deterministically without a sleep.
type pickerChunkReader struct {
	chunks chan []byte
}

func newPickerChunkReader() *pickerChunkReader {
	return &pickerChunkReader{chunks: make(chan []byte)}
}

func (r *pickerChunkReader) push(data []byte) {
	r.chunks <- append([]byte(nil), data...)
}

func (r *pickerChunkReader) close() { close(r.chunks) }

func (r *pickerChunkReader) Read(buffer []byte) (int, error) {
	chunk, ok := <-r.chunks
	if !ok {
		return 0, io.EOF
	}
	return copy(buffer, chunk), nil
}

// pickerInputSpy forwards each read to the real consumer and signals that it
// was delivered, so a test can wait exactly for consumption.
type pickerInputSpy struct {
	inner pickerInputConsumer
	done  chan struct{}
}

func newPickerInputSpy(inner pickerInputConsumer) *pickerInputSpy {
	return &pickerInputSpy{inner: inner, done: make(chan struct{}, 1)}
}

func (s *pickerInputSpy) ConsumeTerminalRead(data []byte) bool {
	consumed := s.inner.ConsumeTerminalRead(data)
	select {
	case s.done <- struct{}{}:
	default:
	}
	return consumed
}

func (s *pickerInputSpy) await(t *testing.T) {
	t.Helper()
	synctest.Wait()
	select {
	case <-s.done:
	default:
		t.Fatal("terminal input was not consumed")
	}
}

// pickerRecordingTerminal records every byte written to the terminal output,
// which is where a leaked picker key would surface if it reached a session.
type pickerRecordingTerminal struct {
	port   *portsmocks.MockTerminal
	in     io.Reader
	out    bytes.Buffer
	mu     sync.Mutex
	enters int
}

func newPickerRecordingTerminal(t *testing.T, in io.Reader) *pickerRecordingTerminal {
	r := &pickerRecordingTerminal{in: in}
	r.port = portsmocks.NewMockTerminal(t)
	r.port.EXPECT().EnableKittyKeyboard(mock.Anything).Return(nil).Maybe()
	r.port.EXPECT().EnterRaw().RunAndReturn(func() (func() error, error) {
		r.mu.Lock()
		r.enters++
		r.mu.Unlock()
		return func() error { return nil }, nil
	}).Maybe()
	r.port.EXPECT().Geometry().Return(domain.Geometry{Size: domain.Size{Cols: 80, Rows: 24}}, nil).Maybe()
	r.port.EXPECT().ResizeEvents().Return(nil).Maybe()
	r.port.EXPECT().In().RunAndReturn(func() io.Reader { return r.in }).Maybe()
	r.port.EXPECT().Out().RunAndReturn(func() io.Writer { return &r.out }).Maybe()
	r.port.EXPECT().Flush().Return(nil).Maybe()
	return r
}

func pickerTestSnapshot(epoch ports.BrokerEpoch, revision ports.BrokerRevision, now time.Time, sessions ...string) ports.BrokerSnapshot {
	catalogSessions := make([]catalogue.RemoteCatalogSession, 0, len(sessions))
	for i, name := range sessions {
		catalogSessions = append(catalogSessions, pickerTestSession(name, byte(i+1), catalogue_Up))
	}
	return ports.BrokerSnapshot{Epoch: epoch, Revision: revision, Daemons: []ports.BrokerDaemonObservation{
		pickerTestLocalObservation(now, catalogSessions...),
	}}
}

func pickerTestController(t *testing.T) (*pickerController, *supervisorTestClock) {
	t.Helper()
	clock := newSupervisorTestClock(t)
	controller := newPickerController(clock.port, pickerTestFreshness, terminalcap.ColorCapabilities{Mode: terminalcap.TrueColor})
	// An armed escape flush parks a goroutine on its timer; retire it so no
	// goroutine outlives the synctest bubble.
	t.Cleanup(func() {
		controller.mu.Lock()
		controller.disarmFlushLocked()
		controller.mu.Unlock()
	})
	return controller, clock
}

func pickerRowKeyByLabel(t *testing.T, controller *pickerController, label string) string {
	t.Helper()
	line, ok := pickerLineByLabel(controller.Catalogue().Lines(), label)
	require.True(t, ok, "row %q must be projected", label)
	return line.Key
}

func mustCursorKey(t *testing.T, controller *pickerController) string {
	t.Helper()
	key, ok := controller.CursorKey()
	require.True(t, ok, "the picker must have a selected row")
	return key
}

func (p *pickerController) modelState(t *testing.T) pickerState {
	t.Helper()
	state := p.state()
	require.True(t, state.hasModel, "the picker must have a model")
	return state
}

func (p *pickerController) modelQuery(t *testing.T) string {
	t.Helper()
	return p.modelState(t).query
}

func (p *pickerController) modelSearchActive(t *testing.T) bool {
	t.Helper()
	return p.modelState(t).searchActive
}

func TestPickerControllerRendersLatestSnapshotImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha", "beta"))
		firstRender := controller.Render(domain.Size{Cols: 80, Rows: 24})
		require.NotEmpty(t, firstRender)
		alphaKey := pickerRowKeyByLabel(t, controller, "alpha")
		require.Equal(t, alphaKey, mustCursorKey(t, controller))

		// A newer publication is folded synchronously: the very next render already
		// reflects it, with no debounce or intervening frame.
		controller.ApplySnapshot(pickerTestSnapshot(3, 2, clock.port.Now(), "beta"))
		require.Equal(t, pickerRowKeyByLabel(t, controller, "beta"), mustCursorKey(t, controller))
		require.NotEmpty(t, controller.Render(domain.Size{Cols: 80, Rows: 24}))
	})
}

func TestPickerControllerSearchSurvivesHostUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha", "beta"))

		spy := newPickerInputSpy(controller)
		reader := newPickerChunkReader()
		t.Cleanup(reader.close)
		_ = startTerminalInputLifetime(reader, spy)

		reader.push([]byte("/alp"))
		spy.await(t)
		require.Equal(t, "alp", controller.modelQuery(t))
		require.True(t, controller.modelSearchActive(t))

		// A host update while the query is typed keeps the editor and the matched
		// cursor; it never resets the local search.
		controller.ApplySnapshot(pickerTestSnapshot(3, 2, clock.port.Now(), "alpha", "beta", "gamma"))
		require.Equal(t, "alp", controller.modelQuery(t))
		require.True(t, controller.modelSearchActive(t))
		require.Equal(t, pickerRowKeyByLabel(t, controller, "alpha"), mustCursorKey(t, controller))
	})
}

// TestPickerControllerInputNeverReachesPTY feeds every input shape a picker can
// receive and proves the only effects are local: each batch is consumed, the
// terminal receives no bytes, and the decisions are presentation facts, never a
// session write.
func TestPickerControllerInputNeverReachesPTY(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha", "beta"))

		alphaKey := pickerRowKeyByLabel(t, controller, "alpha")
		betaKey := pickerRowKeyByLabel(t, controller, "beta")

		spy := newPickerInputSpy(controller)
		reader := newPickerChunkReader()
		t.Cleanup(reader.close)
		terminal := newPickerRecordingTerminal(t, reader)
		_ = startTerminalInputLifetime(terminal.port.In(), spy)

		chunks := [][]byte{
			[]byte("\x1b[B"),                     // Down -> beta
			[]byte("k"),                          // up -> alpha
			[]byte("j"),                          // down -> beta
			[]byte("\x1b[A"),                     // Up -> alpha
			[]byte("\x1b[<0;10;5M"),              // mouse report: consumed and dropped
			[]byte("\x00\x7f"),                   // control bytes: consumed and dropped
			[]byte("\x1b[200~rm -rf /\x1b[201~"), // bracketed paste: only ever query text
			[]byte("\x1b"),                       // lone ESC withheld for disambiguation
		}
		for _, chunk := range chunks {
			reader.push(chunk)
			spy.await(t)
		}
		require.Equal(t, betaKey, pickerRowKeyByLabel(t, controller, "beta"))
		require.Equal(t, "rm -rf /", controller.modelQuery(t), "a paste became query text, never commands")

		// A withheld lone ESC resolves through the bounded window as one Escape:
		// it leaves the query line, then two more clear the filter and close.
		controller.FlushPending()
		require.False(t, controller.modelSearchActive(t))
		op, _ := controller.TakeOp()
		require.False(t, op.close)
		reader.push([]byte("\x1b"))
		spy.await(t)
		controller.FlushPending()
		require.Empty(t, controller.modelQuery(t))
		require.Equal(t, alphaKey, mustCursorKey(t, controller), "arrow keys moved the local cursor")
		reader.push([]byte("\x1b"))
		spy.await(t)
		controller.FlushPending()
		op, _ = controller.TakeOp()
		require.True(t, op.close, "Escape retires the picker locally")

		require.Empty(t, terminal.out.Bytes(), "the picker wrote nothing to the terminal")
	})
}

func TestPickerControllerInputRouting(t *testing.T) {
	tests := []struct {
		name            string
		chunk           []byte
		flush           bool
		wantCursor      string
		wantNoSelection bool
		wantSearch      bool
		wantQuery       string
		wantOp          pickerOp
	}{
		{name: "down", chunk: []byte("\x1b[B"), wantCursor: "beta"},
		{name: "up reaches the section header", chunk: []byte("\x1b[A"), wantNoSelection: true},
		{name: "left climbs to the section header", chunk: []byte("\x1b[D"), wantNoSelection: true},
		{name: "ss3 left climbs to the section header", chunk: []byte("\x1bOD"), wantNoSelection: true},
		{name: "right off a section keeps the row", chunk: []byte("\x1b[C"), wantCursor: "alpha"},
		{name: "left right fold and unfold", chunk: []byte("\x1b[D\x1b[D\x1bOC\x1b[B"), wantCursor: "alpha"},
		{name: "h climbs to the section header", chunk: []byte("h"), wantNoSelection: true},
		{name: "fold and unfold keep the list", chunk: []byte("hhl\x1b[B"), wantCursor: "alpha"},
		{name: "enter on a section header does not commit", chunk: []byte("h\r\r\x1b[B"), wantCursor: "alpha"},
		{name: "h and l are literal in search", chunk: []byte("/hl"), wantNoSelection: true, wantSearch: true, wantQuery: "hl"},
		{name: "search entry", chunk: []byte("/"), wantCursor: "alpha", wantSearch: true},
		{name: "search text", chunk: []byte("/al"), wantCursor: "alpha", wantSearch: true, wantQuery: "al"},
		{name: "enter commits", chunk: []byte("/al\r"), wantCursor: "alpha", wantSearch: true, wantQuery: "al", wantOp: pickerOp{commit: true}},
		{name: "kill asks then deletes", chunk: []byte("xy"), wantCursor: "alpha", wantOp: pickerOp{kill: true}},
		{name: "tab switches to content and back", chunk: []byte("\t\t"), wantCursor: "alpha"},
		{name: "home end and arrows edit the query", chunk: []byte("/lp\x1b[H\x1b[3~a\x1b[F\x1b[Dh"), wantNoSelection: true, wantSearch: true, wantQuery: "ahp"},
		{name: "ctrl+w deletes a word", chunk: []byte("/al be\x17"), wantCursor: "alpha", wantSearch: true, wantQuery: "al "},
		{name: "paste types into the query", chunk: []byte("/\x1b[200~al\x1b[201~"), wantCursor: "alpha", wantSearch: true, wantQuery: "al"},
		{name: "escape keeps the filter", chunk: []byte("/al\x1b"), flush: true, wantCursor: "alpha", wantQuery: "al"},
		{name: "escape exits search first", chunk: []byte("/al\x1b"), flush: true, wantCursor: "alpha"},
		{name: "escape closes", chunk: []byte("\x1b"), flush: true, wantCursor: "alpha", wantOp: pickerOp{close: true}},
		{name: "f1 is consumed", chunk: []byte("\x1b[11~"), wantCursor: "alpha"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				controller, clock := pickerTestController(t)
				controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha", "beta"))
				alphaKey := pickerRowKeyByLabel(t, controller, "alpha")
				spy := newPickerInputSpy(controller)
				reader := newPickerChunkReader()
				t.Cleanup(reader.close)
				_ = startTerminalInputLifetime(reader, spy)

				reader.push(tt.chunk)
				spy.await(t)
				if tt.flush {
					controller.FlushPending()
				}
				if tt.wantOp != (pickerOp{}) {
					op, _ := controller.TakeOp()
					require.Equal(t, tt.wantOp, op)
				}
				require.Equal(t, tt.wantSearch, controller.modelSearchActive(t))
				if tt.wantQuery != "" {
					require.Equal(t, tt.wantQuery, controller.modelQuery(t))
				}
				if tt.wantNoSelection {
					_, ok := controller.CursorKey()
					require.False(t, ok, "the cursor row is not a selection")
					return
				}
				want := alphaKey
				if tt.wantCursor == "beta" {
					want = pickerRowKeyByLabel(t, controller, "beta")
				}
				require.Equal(t, want, mustCursorKey(t, controller))
			})
		})
	}
}

// TestPickerControllerNotOwningInputLeavesReadUnconsumed pins the ownership
// boundary: once the picker releases input, a read is not consumed, so a later
// attach slice keeps its ordinary pipeline.
func TestPickerControllerNotOwningInputLeavesReadUnconsumed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha"))
		controller.SetOwnsInput(false)
		require.False(t, controller.ConsumeTerminalRead([]byte("j")))
		controller.SetOwnsInput(true)
		require.True(t, controller.ConsumeTerminalRead([]byte("j")))
	})
}

func TestPickerControllerKeepsProgressInRowsAndSurfacesFailuresAsNotices(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		checking := pickerTestRemoteObservation("user@arch", 1, 1, clock.port.Now(), pickerTestSession("alpha", 1, catalogue_Up))
		checking.Checking = true
		controller.ApplySnapshot(ports.BrokerSnapshot{Epoch: 3, Revision: 1, Daemons: []ports.BrokerDaemonObservation{checking}})
		require.Empty(t, controller.RenderNotice(domain.Size{Cols: 80, Rows: 24}), "ordinary refreshing progress stays in the rows")

		unreachable := pickerTestRemoteObservation("user@arch", 1, 1, clock.port.Now())
		unreachable.Availability = domain.RemoteAvailabilityUnreachable
		unreachable.FailureEpisode = 1
		controller.ApplySnapshot(ports.BrokerSnapshot{Epoch: 3, Revision: 2, Daemons: []ports.BrokerDaemonObservation{unreachable}})
		require.NotEmpty(t, controller.RenderNotice(domain.Size{Cols: 80, Rows: 24}), "an unavailable host is surfaced as a failure")
	})
}

// TestPickerControllerResolveInspectableRowStillResolvesExplicitly: a stale row
// the picker displays for inspection still resolves to one exact request,
// because freshness is presentation information and only the destination may
// refuse the exact identity. The informational row stays dimmed and badged.
func TestPickerControllerResolveInspectableRowStillResolvesExplicitly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		stale := pickerTestLocalObservation(clock.port.Now().Add(-2*pickerTestFreshness), pickerTestSession("alpha", 1, catalogue_Up))
		controller.ApplySnapshot(ports.BrokerSnapshot{Epoch: 3, Revision: 1, Daemons: []ports.BrokerDaemonObservation{stale}})

		// The stale session row stays a cursor destination and admits an explicit
		// attempt; only the host status row itself is never committable.
		key, ok := controller.CursorKey()
		require.True(t, ok, "a stale session row stays a cursor destination")
		require.NotEmpty(t, key)
		require.False(t, controller.modelSearchActive(t))

		request, err := controller.Resolve(pickerTestBase())
		require.NoError(t, err)
		require.Equal(t, ports.BrokerAdmissionExact, request.Admission)
		require.Equal(t, "alpha", request.Target.SessionName)
	})
}

// TestPickerControllerResolveUsesLatestSnapshot proves resolution revalidates
// against the snapshot in force at resolve time, not the one displayed.
func TestPickerControllerResolveUsesLatestSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha"))
		key := mustCursorKey(t, controller)

		// The host disappears before the selection resolves.
		controller.ApplySnapshot(ports.BrokerSnapshot{Epoch: 3, Revision: 2})

		_, err := controller.Resolve(pickerTestBase())
		require.Error(t, err)
		require.True(t, pickerCatalogueErrorIs(err, pickerCatalogueNoSelection), "the vanished row leaves no selection")
		_, err = controller.Catalogue().Resolve(key, pickerTestBase())
		require.Error(t, err)
		require.True(t, pickerCatalogueErrorIs(err, pickerCatalogueGone))
		require.NotEmpty(t, controller.RenderNotice(domain.Size{Cols: 80, Rows: 24}), "the refusal is surfaced as a bounded notice")
	})
}

func TestPickerControllerResolveReturnsExactRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha"))

		request, err := controller.Resolve(pickerTestBase())
		require.NoError(t, err)
		require.NoError(t, request.Validate())
		require.Equal(t, ports.BrokerAdmissionExact, request.Admission)
		require.Equal(t, ports.BrokerStreamAttachment, request.Purpose)
		require.Equal(t, "alpha", request.Target.SessionName)
	})
}

// TestPickerControllerConcurrentUpdatesAndInput exercises the mutex boundaries
// under -race: publications, input consumption, rendering, and resolution run
// concurrently and must not race or panic.
func TestPickerControllerConcurrentUpdatesAndInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const iterations = 200
		controller, clock := pickerTestController(t)
		controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha"))

		var wait sync.WaitGroup
		wait.Add(3)

		go func() {
			defer wait.Done()
			for revision := ports.BrokerRevision(2); revision < 2+iterations; revision++ {
				controller.ApplySnapshot(pickerTestSnapshot(3, revision, clock.port.Now(), "alpha", "beta"))
			}
		}()

		go func() {
			defer wait.Done()
			for range iterations {
				controller.ConsumeTerminalRead([]byte("\x1b[B\x1b[Aj"))
				controller.FlushPending()
				controller.TakeOp()
			}
		}()

		go func() {
			defer wait.Done()
			for range iterations {
				_ = controller.Render(domain.Size{Cols: 80, Rows: 24})
				_ = controller.RenderNotice(domain.Size{Cols: 80, Rows: 24})
				_, _ = controller.Resolve(pickerTestBase())
				_, _ = controller.CursorKey()
			}
		}()

		wait.Wait()
	})
}

// TestSupervisorPickerFoldsPublicationsAndInput proves the supervisor wiring:
// a broker publication reaches the picker through the established connection's
// subscription, and terminal input is consumed by the picker from the same
// single input lifetime the supervisor uses for EOF, never written to the
// terminal.
func TestSupervisorPickerFoldsPublicationsAndInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		clock := newSupervisorTestClock(t)
		reader := newPickerChunkReader()
		t.Cleanup(reader.close)
		terminal := newPickerRecordingTerminal(t, reader)
		connector := newSupervisorTestConnector(t, func(context.Context, int) (ports.BrokerNavigator, error) {
			service := newSupervisorTestService(t, ports.BrokerConnectionID{1})
			service.hub.publish(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha", "beta"))
			return service.port, nil
		})
		controller := newPickerController(clock.port, pickerTestFreshness, terminalcap.ColorCapabilities{Mode: terminalcap.TrueColor})
		sup := mustSupervisor(t, SupervisorConfig{Connector: connector.port, Terminal: terminal.port, Clock: clock.port, Picker: controller})

		runErr := make(chan error, 1)
		go func() { runErr <- sup.Run(ctx) }()

		synctest.Wait()
		require.True(t, controller.Catalogue().Epoch() == 3, "the supervisor folds the committed publication into the picker")
		require.Equal(t, []string{"alpha", "beta"}, pickerSessionLabels(controller.Catalogue().Lines()))
		require.True(t, controller.OwnsInput())

		// The same input lifetime the supervisor uses for EOF delivers the read to
		// the picker: the cursor moves locally and nothing is written anywhere.
		betaKey := pickerRowKeyByLabel(t, controller, "beta")
		reader.push([]byte("\x1b[B"))
		synctest.Wait()
		require.True(t, func() bool {
			key, ok := controller.CursorKey()
			return ok && key == betaKey
		}(), "the picker consumed the terminal read")

		cancel()
		require.ErrorIs(t, <-runErr, context.Canceled)
		require.Empty(t, terminal.out.Bytes(), "the picker never wrote a session or terminal byte")
	})
}

// TestSupervisorPickerFoldsLaterPublication covers the second-and-later
// publication: a snapshot delivered after the connection is established must
// reach the picker through the subscription awaitLoss parks on. This is the
// core of P5.2b and the fake hub's non-blocking, never-replaced channel is what
// keeps it from busy-spinning.
func TestSupervisorPickerFoldsLaterPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		clock := newSupervisorTestClock(t)
		reader := newPickerChunkReader()
		t.Cleanup(reader.close)
		terminal := newPickerRecordingTerminal(t, reader)

		service := newSupervisorTestService(t, ports.BrokerConnectionID{1})
		connector := newSupervisorTestConnector(t, func(context.Context, int) (ports.BrokerNavigator, error) {
			service.hub.publish(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha"))
			return service.port, nil
		})
		controller := newPickerController(clock.port, pickerTestFreshness, terminalcap.ColorCapabilities{Mode: terminalcap.TrueColor})
		sup := mustSupervisor(t, SupervisorConfig{Connector: connector.port, Terminal: terminal.port, Clock: clock.port, Picker: controller})

		runErr := make(chan error, 1)
		go func() { runErr <- sup.Run(ctx) }()

		synctest.Wait()
		require.True(t, controller.Catalogue().Revision() == 1, "the first committed publication reaches the picker")
		require.Equal(t, []string{"alpha"}, pickerSessionLabels(controller.Catalogue().Lines()))

		service.publishSnapshot(pickerTestSnapshot(3, 2, clock.port.Now(), "alpha", "beta"))
		synctest.Wait()
		require.True(t, controller.Catalogue().Revision() == 2, "a publication delivered after the connection is established reaches the picker")
		require.Equal(t, []string{"alpha", "beta"}, pickerSessionLabels(controller.Catalogue().Lines()))

		cancel()
		require.ErrorIs(t, <-runErr, context.Canceled)
	})
}

// TestPickerControllerResolveKeyUsesCommittedRow proves commit and resolve are
// one action: the key captured with the commit decision resolves the committed
// row even when a concurrent publication moved the cursor afterwards.
func TestPickerControllerResolveKeyUsesCommittedRow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha", "beta"))
		alphaKey := pickerRowKeyByLabel(t, controller, "alpha")

		// The user commits the row under the cursor.
		require.True(t, controller.ConsumeTerminalRead([]byte("\r")))
		op, committedKey := controller.TakeOp()
		require.True(t, op.commit)
		require.Equal(t, alphaKey, committedKey)

		// A concurrent publication moves the cursor to another row, and the driver
		// commits a row different from the one the user selected.
		controller.ApplySnapshot(pickerTestSnapshot(3, 2, clock.port.Now(), "alpha", "beta", "gamma"))
		require.True(t, controller.ConsumeTerminalRead([]byte("j")))

		// Plain Resolve describes the row displayed now...
		displayed, err := controller.Resolve(pickerTestBase())
		require.NoError(t, err)
		require.Equal(t, "beta", displayed.Target.SessionName)

		// ...while the captured key resolves exactly the committed row.
		committed, _, err := controller.ResolveCommit(committedKey, pickerTestBase())
		require.NoError(t, err)
		require.Equal(t, "alpha", committed.Target.SessionName)
	})
}

// TestPickerControllerCommittedKeySurvivesConcurrentApply runs the commit path
// under -race against a driver that keeps republishing. The captured key must
// always resolve the row the user committed, never the row a publication left
// under the cursor.
func TestPickerControllerCommittedKeySurvivesConcurrentApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha", "beta"))

		stop := make(chan struct{})
		var applying sync.WaitGroup
		applying.Add(1)
		go func() {
			defer applying.Done()
			revision := ports.BrokerRevision(2)
			for {
				select {
				case <-stop:
					return
				default:
				}
				controller.ApplySnapshot(pickerTestSnapshot(3, revision, clock.port.Now(), "alpha", "beta"))
				revision++
			}
		}()

		for range 200 {
			require.True(t, controller.ConsumeTerminalRead([]byte("\r")))
			op, key := controller.TakeOp()
			if !op.commit || key == "" {
				continue
			}
			request, _, err := controller.ResolveCommit(key, pickerTestBase())
			if err != nil {
				continue
			}
			require.Equal(t, "alpha", request.Target.SessionName, "the committed key must never resolve another row")
		}
		close(stop)
		applying.Wait()
	})
}

// TestPickerControllerApplySnapshotRejectsInvalidSnapshot proves the controller
// keeps the previous projection and surfaces a bounded notice when a publication
// fails the broker snapshot contract.
func TestPickerControllerApplySnapshotRejectsInvalidSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		controller.ApplySnapshot(pickerTestSnapshot(3, 1, clock.port.Now(), "alpha"))
		before := controller.Catalogue().Lines()

		invalid := pickerTestSnapshot(3, 2, clock.port.Now(), "beta")
		invalid.Daemons[0].Availability = 0
		controller.ApplySnapshot(invalid)

		require.Equal(t, before, controller.Catalogue().Lines(), "the previous projection is kept")
		require.Equal(t, ports.BrokerRevision(1), controller.Catalogue().Revision())

		active := controller.state().notices
		require.Equal(t, []string{"broker catalogue update rejected"}, active)
	})
}

// TestPickerControllerUnobservedDaemonIsRefreshingNotVersionMismatch pins the
// availability-first classification at the controller boundary: an unobserved
// daemon (Availability Unknown, ProtocolVersion 0) keeps refreshing on its
// row and surfaces no failure toast.
func TestPickerControllerUnobservedDaemonIsRefreshingNotVersionMismatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		controller, clock := pickerTestController(t)
		unobserved := pickerTestUnobservedObservation(clock.port.Now())
		controller.ApplySnapshot(ports.BrokerSnapshot{Epoch: 3, Revision: 1, Daemons: []ports.BrokerDaemonObservation{unobserved}})

		require.Empty(t, controller.state().notices)
		lines := controller.Catalogue().Lines()
		host, ok := pickerHostLine(lines)
		require.True(t, ok)
		require.Equal(t, domain.RemoteReasonRefreshing, host.StatusDetail)
		require.NotEqual(t, domain.RemoteReasonVersionMismatch, host.StatusDetail)
	})
}

// TestPickerControllerRenderNoticeStacksQueuesAndBlanks pins the picker notice
// stack: the newest notice sits at the top-right corner, a burst beyond the
// visible slots waits for a free slot, and a box that goes away is blanked.
func TestPickerControllerRenderNoticeStacksQueuesAndBlanks(t *testing.T) {
	size := domain.Size{Cols: 80, Rows: 24}
	notice := func(msg string) domain.Notification {
		return domain.Notification{Code: domain.NoticeSessionKill, Severity: domain.NoticeInfo, Message: msg, Scope: msg}
	}
	tests := []struct {
		name        string
		notices     []string
		advance     time.Duration
		wantShown   []string
		wantHidden  []string
		wantBlanked bool
	}{
		{name: "distinct subjects stack", notices: []string{"killed session 1", "killed session 2"}, wantShown: []string{"killed session 1", "killed session 2"}},
		{name: "burst waits for a slot", notices: []string{"killed session 1", "killed session 2", "killed session 3", "killed session 4"}, wantShown: []string{"killed session 1", "killed session 2", "killed session 3"}, wantHidden: []string{"killed session 4"}},
		{name: "expiry promotes the next notice", notices: []string{"killed session 1", "killed session 2", "killed session 3", "killed session 4"}, advance: pickerNoticeLifetime, wantShown: []string{"killed session 4"}, wantBlanked: true},
		{name: "expiry of the last notice blanks it", notices: []string{"killed session 1"}, advance: pickerNoticeLifetime, wantHidden: []string{"killed session 1"}, wantBlanked: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				controller, clock := pickerTestController(t)
				for _, msg := range tt.notices {
					controller.Notify(notice(msg))
				}
				first := string(controller.RenderNotice(size))
				if tt.advance > 0 {
					clock.mu.Lock()
					clock.now = clock.now.Add(tt.advance)
					clock.mu.Unlock()
				}
				got := first
				if tt.advance > 0 {
					got = string(controller.RenderNotice(size))
				}
				for _, msg := range tt.wantShown {
					require.Contains(t, got, msg)
				}
				for _, msg := range tt.wantHidden {
					require.NotContains(t, got, msg)
				}
				blank := strings.Repeat(" ", ui.ToastBounds(size, ui.Toast{Message: "killed session 1", Anchor: domain.AnchorTopRight}).Width)
				require.Equal(t, tt.wantBlanked, tt.advance > 0 && strings.Contains(got, blank))
			})
		})
	}
}

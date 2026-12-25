package daemon

import (
	"crypto/rand"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/adapters/sessionwire"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/persist"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	recoveryusecase "bnema.dev/vev/internal/usecase/recovery"
)

// TestFailedCreatorKeepsAnAdoptedSession stalls the handshake of the client that
// creates "work" until its budget ends, and lets somebody else use the session
// in the meantime. The session and its saved record are removed only if nobody
// did.
//
// real I/O: the catalogue is a file.
func TestFailedCreatorKeepsAnAdoptedSession(t *testing.T) {
	visit := func(t *testing.T, d *Daemon) { visitAndDetach(t, d, "work", false) }
	moveTabIn := func(t *testing.T, d *Daemon) {
		other, err := createSessionForTest(d, "other", false, "/tmp", defaultAdoptionSize, terminalEnv{}, d.baseEnv)
		require.NoError(t, err)
		require.NoError(t, d.createTab(other, defaultAdoptionSize))
		runAdoptionCommand("move-tab", "other", "work")(t, d)
	}

	tests := []struct {
		name string
		// use runs while the creator's Welcome is blocked.
		use func(*testing.T, *Daemon)
		// useDuringKill runs between the snapshot and the publication of the
		// creator's rollback.
		useDuringKill func(*testing.T, *Daemon)
		wantName      string
		wantKept      bool
	}{
		{name: "nobody else used it", wantName: "work"},
		{name: "another client attached and left", use: visit, wantName: "work", wantKept: true},
		{name: "another client attached and left during the rollback", useDuringKill: visit, wantName: "work", wantKept: true},
		{name: "a command opened a tab", use: runAdoptionCommand("new-tab", "work"), wantName: "work", wantKept: true},
		{name: "a command split a pane", use: runAdoptionCommand("split-right", "work"), wantName: "work", wantKept: true},
		{name: "a command renamed it", use: runAdoptionCommand("rename-session", "work", "renamed"), wantName: "renamed", wantKept: true},
		{name: "a command named its tab", use: runAdoptionCommand("rename-tab", "work", "logs"), wantName: "work", wantKept: true},
		{name: "a command opened a tab during the rollback", useDuringKill: runAdoptionCommand("new-tab", "work"), wantName: "work", wantKept: true},
		{name: "a tab was moved into it", use: moveTabIn, wantName: "work", wantKept: true},
		{name: "it was only listed", use: runAdoptionCommand("list-tabs", "work"), wantName: "work"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clock, timers := newSignalClock(t, 64)
				d, opened := newAdoptionDaemon(t, clock)

				creator, creatorLog := newHandshakeBlockingConnection(t, true)
				done := make(chan struct{})
				go func() {
					d.handleHello(creator, adoptionHello(protocol.IntentNew, "work"))
					close(done)
				}()
				<-creatorLog.welcome
				budget := <-timers
				require.Equal(t, protocol.HandshakeTimeout, budget.duration)
				created, ok, err := opened.Catalogue.Record("work")
				require.NoError(t, err)
				require.True(t, ok)

				if tt.use != nil {
					tt.use(t, d)
				}
				usedDuringKill := false
				if tt.useDuringKill != nil {
					d.afterAttachmentEffectParticipantsSnapshotted = func(string, []*attachedClient) {
						d.afterAttachmentEffectParticipantsSnapshotted = nil
						usedDuringKill = true
						tt.useDuringKill(t, d)
					}
				}

				budget.ch <- time.Time{}
				requireReceived(t, done, "the creator's handshake did not end")

				require.Equal(t, tt.useDuringKill != nil, usedDuringKill)
				record, saved, err := opened.Catalogue.Record(tt.wantName)
				require.NoError(t, err)
				require.Equal(t, tt.wantKept, saved, "saved record")
				d.mu.Lock()
				live := d.findByNameLocked(tt.wantName)
				d.mu.Unlock()
				require.Equal(t, tt.wantKept, live != nil, "live session")
				if tt.wantKept {
					require.Equal(t, created.IncarnationID, record.IncarnationID)
					require.Equal(t, created.IncarnationID, live.incarnation)
				}
			})
		})
	}
}

var defaultAdoptionSize = domain.Size{Cols: 80, Rows: 24}

func adoptionHello(intent uint8, name string) protocol.Hello {
	return protocol.Hello{Version: protocol.Version, Intent: intent, Name: name, Size: defaultAdoptionSize, TermEnv: "xterm-256color"}
}

// newAdoptionDaemon returns a daemon with a file-backed catalogue, and ends its
// sessions when the test does. Call it inside a synctest bubble.
func newAdoptionDaemon(t *testing.T, clock ports.Clock) (*Daemon, persist.OpenResult) {
	t.Helper()
	opened, err := persist.OpenOrCreate(filepath.Join(t.TempDir(), "state"))
	require.NoError(t, err)
	repository := newSnapshotRepositoryMock(t)
	repository.EXPECT().DeleteIncarnation(mock.Anything, mock.Anything).Return(nil).Maybe()
	d := newTestDaemon(t, newFactorySeq(t), clock)
	WithCatalogue(opened.Catalogue, opened.Records)(d)
	WithRecoveryCoordinator(recoveryusecase.NewCoordinator(opened.Catalogue, repository, rand.Reader))(d)
	t.Cleanup(func() {
		d.mu.Lock()
		live := sessionsSnapshot(d.sessions)
		d.mu.Unlock()
		for _, sess := range live {
			require.NoError(t, d.killSession(sess, protocol.ReasonServerShutdown, false))
		}
		d.sessWg.Wait()
		d.attachmentCleanupWg.Wait()
		require.NoError(t, opened.Catalogue.Close())
	})
	return d, opened
}

// visitAndDetach attaches to name through a whole handshake, then detaches.
// closed reports the visitor's process ending, not only its user detaching.
func visitAndDetach(t *testing.T, d *Daemon, name string, closed bool) {
	t.Helper()
	tr, log := newHandshakeBlockingConnection(t, false, mustClientEnvelope(protocol.Detach{Closed: closed}))
	d.handleHello(tr, adoptionHello(protocol.IntentAttach, name))
	requireClosedHandshakeTransport(t, log)
	// It committed: welcomed, then detached at its own request.
	var detached []uint8
	for _, frame := range log.Sends() {
		message, err := sessionwire.DecodeServerEnvelope(frame.Payload)
		require.NoError(t, err)
		if value, ok := message.(protocol.Detached); ok {
			detached = append(detached, value.Reason)
		}
	}
	require.Equal(t, []uint8{protocol.ReasonDetach}, detached)
}

func runAdoptionCommand(slug, session string, args ...string) func(*testing.T, *Daemon) {
	return func(t *testing.T, d *Daemon) {
		result := adoptionCommandResult(t, d, slug, session, args...)
		require.Equal(t, protocol.CommandSucceeded, result.Outcome, result.Text)
	}
}

func adoptionCommandResult(t *testing.T, d *Daemon, slug, session string, args ...string) protocol.CommandResult {
	t.Helper()
	tr, log := newTrackedConnection(t)
	require.NoError(t, d.handleCommand(tr, protocol.CommandRequest{
		Version: protocol.Version, RequestID: 1, Slug: slug, Args: args, TargetSession: session,
	}))
	require.Len(t, log.Sends(), 1)
	message, err := sessionwire.DecodeServerEnvelope(log.Sends()[0].Payload)
	require.NoError(t, err)
	result, ok := message.(protocol.CommandResult)
	require.True(t, ok, "got %T", message)
	return result
}

// liveSession returns the registered session called name, or nil.
func liveSession(d *Daemon, name string) *session {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.findByNameLocked(name)
}

// TestFailedRouteAttachKeepsAnAdoptedSession replaces the creator's link while
// the session it just created is being rolled back, so that its attach fails.
//
// real I/O: the catalogue is a file.
func TestFailedRouteAttachKeepsAnAdoptedSession(t *testing.T) {
	tests := []struct {
		name    string
		visited bool
	}{
		{name: "nobody else used it"},
		{name: "another client attached and left", visited: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, opened := newAdoptionDaemon(t, newStubClock(t))
				creator, _ := newTrackedConnection(t)
				other, _ := newTrackedConnection(t)
				d.afterAttachmentEffectParticipantsSnapshotted = func(_ string, clients []*attachedClient) {
					d.afterAttachmentEffectParticipantsSnapshotted = nil
					if tt.visited {
						visitAndDetach(t, d, "work", false)
					}
					clients[0].replaceTransport(other)
				}

				_, _, err := d.route(adoptionHello(protocol.IntentNew, "work"), creator)

				require.ErrorIs(t, err, errAttachmentTransition)
				require.Equal(t, tt.visited, liveSession(d, "work") != nil, "live session")
				_, saved, err := opened.Catalogue.Record("work")
				require.NoError(t, err)
				require.Equal(t, tt.visited, saved, "saved record")
			})
		})
	}
}

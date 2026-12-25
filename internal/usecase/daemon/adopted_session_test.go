package daemon

import (
	"bytes"
	"crypto/rand"
	"io"
	"log/slog"
	"path/filepath"
	"sync/atomic"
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
	"bnema.dev/vev/internal/protocol/wire"
	"bnema.dev/vev/internal/usecase/picker"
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

	refusedMove := func(t *testing.T, d *Daemon) {
		_, err := createSessionForTest(d, "other", false, "/tmp", defaultAdoptionSize, terminalEnv{}, d.baseEnv)
		require.NoError(t, err)
		refusedCommand("move-pane", "work", "other", "no-such-tab")(t, d)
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
		{name: "a focus change was refused", use: refusedCommand("focus-pane-left", "work"), wantName: "work"},
		{name: "a command went to the next tab", use: runAdoptionCommand("next-tab", "work"), wantName: "work"},
		{name: "a command went to the previous tab", use: runAdoptionCommand("previous-tab", "work"), wantName: "work"},
		{name: "a change was refused", use: refusedCommand("grow-pane-width", "work"), wantName: "work", wantKept: true},
		{name: "a move out of it was refused", use: refusedMove, wantName: "work", wantKept: true},
		{name: "a command from its own pane named its tab", use: ownPaneCommand("rename-tab", "work", "logs"), wantName: "work", wantKept: true},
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
		name      string
		ephemeral bool
		// restored attaches to a stopped session instead of creating one: the
		// rollback stops it again and keeps its saved record.
		restored bool
		visited  bool
		kept     bool
	}{
		{name: "nobody else used it"},
		{name: "another client attached and left", visited: true, kept: true},
		{name: "ephemeral, another client attached and left", ephemeral: true, visited: true},
		{name: "restored, nobody else used it", restored: true},
		{name: "restored, another client attached and left", restored: true, visited: true, kept: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, opened := newAdoptionDaemon(t, newStubClock(t))
				creator, _ := newTrackedConnection(t)
				other, _ := newTrackedConnection(t)
				hello := adoptionHello(protocol.IntentNew, "work")
				if tt.ephemeral {
					hello = adoptionHello(protocol.IntentEphemeral, "")
				}
				if tt.restored {
					stopSession(t, d, "work")
					hello = adoptionHello(protocol.IntentAttach, "work")
				}
				var name string
				d.afterAttachmentEffectParticipantsSnapshotted = func(_ string, clients []*attachedClient) {
					d.afterAttachmentEffectParticipantsSnapshotted = nil
					name = liveSessions(d)[0].nameSnapshot()
					if tt.visited {
						visitAndDetach(t, d, name, false)
					}
					clients[0].replaceTransport(other)
				}

				_, _, err := d.route(hello, creator)

				require.ErrorIs(t, err, errAttachmentTransition)
				require.Equal(t, tt.kept, liveSession(d, name) != nil, "live session")
				if !tt.ephemeral {
					_, saved, err := opened.Catalogue.Record(name)
					require.NoError(t, err)
					require.Equal(t, tt.kept || tt.restored, saved, "saved record")
				}
			})
		})
	}
}

// stopSession creates a named session and stops it, keeping its saved record.
func stopSession(t *testing.T, d *Daemon, name string) {
	t.Helper()
	sess, err := createSessionForTest(d, name, false, "/tmp", defaultAdoptionSize, terminalEnv{}, d.baseEnv)
	require.NoError(t, err)
	require.NoError(t, d.killSession(sess, protocol.ReasonSessionKilled, false))
}

// switchCreations are the four ways an attached client creates a session and
// switches to it.
var switchCreations = []struct {
	name      string
	ephemeral bool
	run       func(d *Daemon, sess *session, ac *attachedClient, effect func() *attachmentEffect) error
}{
	{name: "named", run: func(d *Daemon, sess *session, ac *attachedClient, _ func() *attachmentEffect) error {
		return d.createSessionAndSwitch(sess, ac, "work")
	}},
	{name: "named, for an attachment", run: func(d *Daemon, _ *session, _ *attachedClient, effect func() *attachmentEffect) error {
		return d.createSessionAndSwitchForAttachment(effect(), "work")
	}},
	{name: "ephemeral", ephemeral: true, run: func(d *Daemon, sess *session, ac *attachedClient, _ func() *attachmentEffect) error {
		return d.createEphemeralSessionAndSwitch(sess, ac)
	}},
	{name: "ephemeral, for an attachment", ephemeral: true, run: func(d *Daemon, _ *session, _ *attachedClient, effect func() *attachmentEffect) error {
		return d.createEphemeralSessionAndSwitchForAttachment(effect())
	}},
}

// failSwitch attaches a client, then runs switchTo with the send of its route
// identity failing, after during used the destination. It returns the name of
// that destination.
func failSwitch(t *testing.T, d *Daemon, during func(name string), switchTo func(*session, *attachedClient, func() *attachmentEffect) error) string {
	t.Helper()
	var broken atomic.Bool
	tr, _ := newTrackedConnection(t, withSendFunc(func(f wire.Envelope, log *connLog) error {
		if broken.Load() {
			return io.ErrClosedPipe
		}
		log.record(f)
		return nil
	}))
	sess, ac, err := d.route(adoptionHello(protocol.IntentNew, "home"), tr)
	require.NoError(t, err)
	ac.setRouteSnapshot(protocol.RecentRouteSnapshot{Generation: 1})
	var destination string
	d.beforeAttachmentTransitionIdentityAdmission = func(published attachmentCapability) {
		d.beforeAttachmentTransitionIdentityAdmission = nil
		destination = published.sess.nameSnapshot()
		during(destination)
		broken.Store(true)
	}
	err = switchTo(sess, ac, func() *attachmentEffect {
		effect, admitted := ac.beginAttachmentEffect(sess.captureAttachmentCapability(ac, tr))
		require.True(t, admitted)
		return effect
	})
	require.Error(t, err)
	require.NotEmpty(t, destination, "the switch did not reach the route identity")
	d.attachmentCleanupWg.Wait()
	return destination
}

func liveSessions(d *Daemon) []*session {
	d.mu.Lock()
	defer d.mu.Unlock()
	return sessionsSnapshot(d.sessions)
}

// TestFailedSwitchKeepsAnAdoptedSession fails the switch to a session the client
// has just created.
//
// real I/O: the catalogue is a file.
func TestFailedSwitchKeepsAnAdoptedSession(t *testing.T) {
	visitors := []struct {
		name  string
		visit func(t *testing.T, d *Daemon, name string)
		kept  bool
		// reaped marks an ephemeral session that the failed creator, the last
		// to go, leaves to close-on-exit.
		reaped bool
		// keepOnExit turns ephemeral.close-on-exit off, so that only the
		// rollback itself can remove an ephemeral session.
		keepOnExit bool
	}{
		{name: "nobody else used it"},
		{name: "nobody else used it, close-on-exit off", keepOnExit: true},
		{name: "a visitor left", visit: func(t *testing.T, d *Daemon, name string) { visitAndDetach(t, d, name, false) }, kept: true, reaped: true},
		{name: "a visitor's client ended", visit: func(t *testing.T, d *Daemon, name string) { visitAndDetach(t, d, name, true) }, kept: true, reaped: true},
		{name: "a visitor is attached", visit: func(t *testing.T, d *Daemon, name string) {
			tr, _ := newTrackedConnection(t)
			_, _, err := d.route(adoptionHello(protocol.IntentAttach, name), tr)
			require.NoError(t, err)
		}, kept: true},
	}
	for _, creation := range switchCreations {
		for _, visitor := range visitors {
			t.Run(creation.name+"/"+visitor.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					d, opened := newAdoptionDaemon(t, newStubClock(t))
					if visitor.keepOnExit {
						updateRuntimeConfig(d, func(rc *runtimeConfig) { rc.ephemeral = domain.EphemeralConfig{CloseOnExit: false} })
					}

					name := failSwitch(t, d, func(name string) {
						if visitor.visit != nil {
							visitor.visit(t, d, name)
						}
					}, func(sess *session, ac *attachedClient, effect func() *attachmentEffect) error {
						return creation.run(d, sess, ac, effect)
					})

					for _, attached := range liveSessions(d) {
						for _, ac := range attached.snapshotAttachments() {
							require.Nil(t, ac.routeCreatedCore, "a later attach must count as an adoption")
						}
					}
					kept := visitor.kept && !(creation.ephemeral && visitor.reaped)
					require.Equal(t, kept, liveSession(d, name) != nil, "live session")
					if !creation.ephemeral {
						_, saved, err := opened.Catalogue.Record(name)
						require.NoError(t, err)
						require.Equal(t, visitor.kept, saved, "saved record")
					}
				})
			})
		}
	}
}

func TestSuccessfulSwitchForgetsTheCreation(t *testing.T) {
	for _, creation := range switchCreations {
		t.Run(creation.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, _ := newAdoptionDaemon(t, newStubClock(t))
				tr, _ := newTrackedConnection(t)
				sess, ac, err := d.route(adoptionHello(protocol.IntentNew, "home"), tr)
				require.NoError(t, err)

				require.NoError(t, creation.run(d, sess, ac, func() *attachmentEffect {
					effect, admitted := ac.beginAttachmentEffect(sess.captureAttachmentCapability(ac, tr))
					require.True(t, admitted)
					return effect
				}))
				d.attachmentCleanupWg.Wait()

				require.NotSame(t, sess, ac.currentSession())
				require.Nil(t, ac.routeCreatedCore)
			})
		})
	}
}

// TestFailedCreatorReapsAnAbandonedEphemeralSession fails the creator of an
// ephemeral session after somebody else attached to it.
//
// real I/O: the catalogue is a file.
func TestFailedCreatorReapsAnAbandonedEphemeralSession(t *testing.T) {
	tests := []struct {
		name string
		use  func(t *testing.T, d *Daemon, name string)
		kept bool
	}{
		{name: "nobody else used it"},
		{name: "a visitor's client ended", use: func(t *testing.T, d *Daemon, name string) { visitAndDetach(t, d, name, true) }},
		// The creator is then the last to go, and it does not choose to keep it.
		{name: "a visitor detached", use: func(t *testing.T, d *Daemon, name string) { visitAndDetach(t, d, name, false) }},
		{name: "a visitor is attached", use: func(t *testing.T, d *Daemon, name string) {
			tr, _ := newTrackedConnection(t)
			_, _, err := d.route(adoptionHello(protocol.IntentAttach, name), tr)
			require.NoError(t, err)
		}, kept: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clock, timers := newSignalClock(t, 64)
				d, _ := newAdoptionDaemon(t, clock)
				creator, creatorLog := newHandshakeBlockingConnection(t, true)
				done := make(chan struct{})
				go func() {
					d.handleHello(creator, adoptionHello(protocol.IntentEphemeral, ""))
					close(done)
				}()
				<-creatorLog.welcome
				budget := <-timers
				live := liveSessions(d)
				require.Len(t, live, 1)
				name := live[0].nameSnapshot()
				if tt.use != nil {
					tt.use(t, d, name)
				}

				budget.ch <- time.Time{}
				requireReceived(t, done, "the creator's handshake did not end")
				d.attachmentCleanupWg.Wait()

				require.Equal(t, tt.kept, liveSession(d, name) != nil, "live session")
			})
		})
	}
}

// TestCompletedHandshakeAdoptsTheSession fails a creation late, after one of the
// session's handshakes has completed, as the first handshake of a client that
// reconnected would.
//
// real I/O: the catalogue is a file.
func TestCompletedHandshakeAdoptsTheSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, opened := newAdoptionDaemon(t, newStubClock(t))
		var ac *attachedClient
		d.afterAttachmentEffectAdmitted = func(capability attachmentCapability) { ac = capability.ac }
		tr, log := newHandshakeBlockingConnection(t, false, mustClientEnvelope(protocol.Detach{}))
		d.handleHello(tr, adoptionHello(protocol.IntentNew, "work"))
		requireClosedHandshakeTransport(t, log)
		sess := liveSession(d, "work")
		require.NotNil(t, sess)
		require.NotNil(t, ac)

		d.failHandshakeAttachment(sess, ac, tr, true)

		require.Same(t, sess, liveSession(d, "work"))
		_, saved, err := opened.Catalogue.Record("work")
		require.NoError(t, err)
		require.True(t, saved, "saved record")
	})
}

func refusedCommand(slug, session string, args ...string) func(*testing.T, *Daemon) {
	return func(t *testing.T, d *Daemon) {
		result := adoptionCommandResult(t, d, slug, session, args...)
		require.Equal(t, protocol.CommandFailed, result.Outcome, result.Text)
	}
}

// ownPaneCommand runs a command as a program in the session's pane does.
func ownPaneCommand(slug, session string, args ...string) func(*testing.T, *Daemon) {
	return func(t *testing.T, d *Daemon) {
		sess := liveSession(d, session)
		require.NotNil(t, sess)
		tb := sess.firstTab()
		tb.mu.Lock()
		tabID, paneID := tb.stableID, tb.focusedPane().stableID
		tb.mu.Unlock()
		tr, log := newTrackedConnection(t)
		require.NoError(t, d.handleCommand(tr, protocol.CommandRequest{
			Version: protocol.Version, RequestID: 1, Slug: slug, Args: args,
			Self: true, TargetSession: session, TargetTab: tabID, TargetPane: paneID,
		}))
		require.Len(t, log.Sends(), 1)
		message, err := sessionwire.DecodeServerEnvelope(log.Sends()[0].Payload)
		require.NoError(t, err)
		result, ok := message.(protocol.CommandResult)
		require.True(t, ok, "got %T", message)
		require.Equal(t, protocol.CommandSucceeded, result.Outcome, result.Text)
	}
}

// TestFailedSwitchToStoppedSessionKeepsItsRecord fails the switch to a stopped
// session the switch has just resumed. That session is older than the client's
// use of it, so it is stopped again, unless somebody else used it meanwhile.
//
// real I/O: the catalogue is a file.
func TestFailedSwitchToStoppedSessionKeepsItsRecord(t *testing.T) {
	tests := []struct {
		name    string
		visited bool
	}{
		{name: "nobody else used it"},
		{name: "a visitor left", visited: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d, opened := newAdoptionDaemon(t, newStubClock(t))
				stopSession(t, d, "work")

				// The daemon resumes a stopped target itself when the target was
				// still live as the switch began.
				failSwitch(t, d, func(name string) {
					if tt.visited {
						visitAndDetach(t, d, name, false)
					}
				}, func(sess *session, ac *attachedClient, effect func() *attachmentEffect) error {
					return d.switchToTargetGuardedForAttachment(sess, ac, picker.Target{Name: "work", Stopped: true}, sessionHandoffGuard{}, effect(), "stopped-session")
				})

				require.Equal(t, tt.visited, liveSession(d, "work") != nil, "live session")
				_, saved, err := opened.Catalogue.Record("work")
				require.NoError(t, err)
				require.True(t, saved, "saved record")
				for _, sess := range liveSessions(d) {
					for _, ac := range sess.snapshotAttachments() {
						require.Nil(t, ac.routeCreatedCore, "a later attach must count as an adoption")
					}
				}
			})
		})
	}
}

// real I/O: the catalogue is a file.
func TestSuccessfulSwitchToStoppedSessionForgetsTheCreation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := newAdoptionDaemon(t, newStubClock(t))
		stopSession(t, d, "work")
		tr, _ := newTrackedConnection(t)
		sess, ac, err := d.route(adoptionHello(protocol.IntentNew, "home"), tr)
		require.NoError(t, err)
		effect, admitted := ac.beginAttachmentEffect(sess.captureAttachmentCapability(ac, tr))
		require.True(t, admitted)

		require.NoError(t, d.switchToTargetGuardedForAttachment(sess, ac, picker.Target{Name: "work", Stopped: true}, sessionHandoffGuard{}, effect, "stopped-session"))
		d.attachmentCleanupWg.Wait()

		require.Same(t, liveSession(d, "work"), ac.currentSession())
		require.Nil(t, ac.routeCreatedCore)
	})
}

// TestReapKeepsASessionWithAClientParkedMeanwhile parks a client between the
// snapshot of the reap and its publication.
//
// real I/O: the catalogue is a file.
func TestReapKeepsASessionWithAClientParkedMeanwhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := newAdoptionDaemon(t, newStubClock(t))
		sess, err := createSessionForTest(d, "0", true, "/tmp", defaultAdoptionSize, terminalEnv{}, d.baseEnv)
		require.NoError(t, err)
		var parked bool
		d.afterAttachmentEffectParticipantsSnapshotted = func(string, []*attachedClient) {
			d.afterAttachmentEffectParticipantsSnapshotted = nil
			tr, _ := newTrackedConnection(t)
			_, ac, err := d.route(helloResumeCapable(protocol.IntentAttach, "0", 0), tr)
			require.NoError(t, err)
			d.clientGone(sess, ac, tr, false)
			d.mu.Lock()
			parked = d.sessionHasPendingResumeLocked(sess)
			d.mu.Unlock()
		}

		d.reapAbandonedEphemeral(sess)

		require.True(t, parked, "the visitor was not parked during the reap")
		require.Same(t, sess, liveSession(d, "0"))
	})
}

// real I/O: the catalogue is a file.
func TestRollBackDoesNotReportARemovedSessionAsReaped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := newAdoptionDaemon(t, newStubClock(t))
		var logs bytes.Buffer
		d.log = slog.New(slog.NewTextHandler(&logs, nil))
		sess, err := createSessionForTest(d, "work", false, "/tmp", defaultAdoptionSize, terminalEnv{}, d.baseEnv)
		require.NoError(t, err)

		require.NoError(t, d.rollBackCreatedSession(sess, true))
		d.sessWg.Wait()

		require.Nil(t, liveSession(d, "work"))
		require.NotContains(t, logs.String(), "ephemeral session gone")
	})
}

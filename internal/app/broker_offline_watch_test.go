//go:build linux

package app

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/adapters/brokeripc"
	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
	"bnema.dev/vev/internal/protocol/catalogue"
)

// TestBrokerServePushesDaemonBellToSubscriber proves a bell on a real daemon
// reaches a subscribed broker client through the catalogue watch. The broker's
// clock advances only over the minimum interval between two pushes and stays
// short of the probe cadence, so no scheduled probe can have delivered it.
// real I/O: real unix-socket broker/daemon stack, a real PTY.
func TestBrokerServePushesDaemonBellToSubscriber(t *testing.T) {
	// The local push spacing, and the 1 s local probe cadence less its jitter.
	const watchSpacing, shortestProbeCadence = 100 * time.Millisecond, 900 * time.Millisecond
	fixture := startRealLocalDaemon(t, `read line; printf '\a'; while :; do read line || exit; done`)

	clock, clockState := newSandboxClockMock(t)
	deps, ready := testBrokerServeDeps(clock)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runSandbox(ctx, brokerServeOptions{}, deps)
	socketPath := awaitSandboxReady(t, ready, done)

	// The session exists and its client is not looking, so the bell stays.
	attachment := fixture.openStream(t, ports.BrokerOpenStreamRequest{
		Purpose: ports.BrokerStreamAttachment, Admission: ports.BrokerAdmissionCreateNamed,
		Name: "watched", StartMode: ports.BrokerDaemonStartIfNeeded,
	})
	require.NoError(t, attachment.SendClient(protocol.Hello{
		Version: protocol.Version, Intent: protocol.IntentNew, Name: "watched",
		Size: domain.Size{Cols: 80, Rows: 24}, EnvironmentPolicy: protocol.EnvironmentPolicyClientOwned,
	}))
	awaitWelcome(t, attachment)
	go func() {
		for {
			if _, err := attachment.ReceiveServer(); err != nil {
				return
			}
		}
	}()
	require.NoError(t, attachment.SendClient(protocol.TerminalFocus{Focus: domain.TerminalFocusUnfocused}))

	clientCtx, clientCancel := context.WithTimeout(context.Background(), brokerTestWait)
	defer clientCancel()
	service, err := brokeripc.Dial(clientCtx, socketPath, brokeripc.Config{})
	require.NoError(t, err)
	defer func() { _ = service.Close() }()
	subscription, err := service.Subscribe()
	require.NoError(t, err)
	defer subscription.Close()

	await := func(what string, matches func(catalogue.RemoteCatalogSession) bool) {
		t.Helper()
		deadline := time.After(brokerTestWait)
		for {
			for _, daemon := range service.Snapshot().Daemons {
				for _, session := range daemon.Sessions {
					if daemon.Local && session.Name == "watched" && len(session.Tabs) == 1 && matches(session) {
						return
					}
				}
			}
			select {
			case <-clockState.armed:
				clockState.advanceToTimerWithin(watchSpacing)
			case <-subscription.Changed():
			case <-deadline:
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}
	await("the first observation", func(s catalogue.RemoteCatalogSession) bool { return !s.Tabs[0].Attention && s.Attached })

	start := time.Now()
	require.NoError(t, attachment.SendClient(protocol.Input{InputSeq: 1, Data: []byte("\r")}))
	await("the bell", func(s catalogue.RemoteCatalogSession) bool { return s.Tabs[0].Attention })
	t.Logf("daemon bell reached the subscriber after %s", time.Since(start))

	// The bell proved the watch is live, so this one is a push on its stream.
	start = time.Now()
	require.NoError(t, attachment.SendClient(protocol.Detach{}))
	await("the detach", func(s catalogue.RemoteCatalogSession) bool { return !s.Attached })
	t.Logf("daemon detach reached the subscriber after %s", time.Since(start))

	require.Less(t, clockState.elapsed(), shortestProbeCadence, "a scheduled probe may have run")
	awaitSandboxCancel(t, cancel, done)
}

package sessionwire

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	wiremocks "bnema.dev/vev/internal/protocol/wire/mocks"
)

// TestAwaitPreambleExpiryWins proves expiry beats a result that is ready at the
// same time. select picks at random there, so one attempt would prove nothing.
func TestAwaitPreambleExpiryWins(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan preambleResult, 1)

	for range 100 {
		// A wait that ended on ctx leaves the previous result in the channel.
		if len(done) == 0 {
			done <- preambleResult{ceilings: defaultProtoCeilings()}
		}

		ceilings, err := awaitPreamble(ctx, done)

		require.ErrorIs(t, err, ErrPreambleTimeout)
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, ceilings)
	}
}

// TestProtoPreambleExpiredDeadline proves an already expired deadline fails the
// preamble before any transport I/O.
func TestProtoPreambleExpiredDeadline(t *testing.T) {
	tests := []struct {
		name string
		run  preambleRunner
	}{
		{name: "client", run: runProtoClientPreamble},
		{name: "server", run: runProtoServerPreamble},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// No expectations: any call on the transport fails the test.
				transport := wiremocks.NewMockTransport(t)
				ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
				defer cancel()

				_, err := tt.run(ctx, transport, defaultProtoCeilings())

				require.ErrorIs(t, err, ErrPreambleTimeout)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				synctest.Wait()
			})
		})
	}
}

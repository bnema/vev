package broker

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// nextDelay must be zero only for work the next dispatch can start: anything
// else spins the run loop until the observation in flight completes.
func TestNextDelayIgnoresWorkInFlight(t *testing.T) {
	tests := []struct {
		name                        string
		demand                      int
		pending, inflight           bool
		localPending, localInflight bool
		want                        time.Duration
	}{
		{name: "idle", want: time.Hour},
		{name: "requested", pending: true, want: 0},
		{name: "requested behind a probe", pending: true, inflight: true, localInflight: true, want: time.Hour},
		{name: "local requested", localPending: true, want: 0},
		{name: "local requested behind a probe", localPending: true, localInflight: true, inflight: true, want: time.Hour},
		{name: "subscribed, requested behind a probe", demand: 1, pending: true, inflight: true, localInflight: true, want: time.Hour},
		{name: "subscribed, local requested behind a probe", demand: 1, localPending: true, localInflight: true, inflight: true, want: time.Hour},
		{name: "subscribed, requested beside a local probe", demand: 1, pending: true, localInflight: true, want: 0},
		{name: "subscribed, local due beside a probe", demand: 1, inflight: true, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clock := newManualClock(t, time.Unix(100, 0))
				registry := newLocalTestRegistry(t, newTestStore(), newTestProbe(1), newLocalProbeMock(t), clock)
				require.NoError(t, registry.setHosts(hostRecords(registration(t, watchEndpoint, 1))))
				registry.demand = tt.demand
				registry.localPending = tt.localPending
				if tt.pending {
					registry.pending[watchEndpoint] = true
				}
				if tt.inflight {
					registry.inflight[watchEndpoint] = &probeAttempt{}
				}
				if tt.localInflight {
					registry.localAttempt = &probeAttempt{}
				}
				require.Equal(t, tt.want, registry.nextDelay(clock.Now()))
			})
		})
	}
}

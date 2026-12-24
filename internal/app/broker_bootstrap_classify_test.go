package app

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"bnema.dev/libnefer/mux/ssh"
	"bnema.dev/libnefer/mux/sshquic"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
)

func TestClassifyBootstrapFailureKeepsKindThroughTheDialChain(t *testing.T) {
	cause := errors.New("exit status 255")
	tests := []struct {
		name   string
		output string // of ssh, on standard error
		want   domain.RemoteFailureKind
	}{
		{name: "auth failure is typed", output: "user@example.test: Permission denied (publickey).", want: domain.RemoteFailureAuthentication},
		{name: "host key failure is typed", output: "Host key verification failed.", want: domain.RemoteFailureTrust},
		{name: "timeout is typed", output: "ssh: connect to host example.test port 22: Connection timed out", want: domain.RemoteFailureTimeout},
		{name: "a cause before a long text is typed", output: "Host key verification failed.\n" + strings.Repeat("more text\n", 100), want: domain.RemoteFailureTrust},
		{name: "unclassified output stays untyped", output: "connect: connection refused", want: domain.RemoteFailureNone},
		{name: "no output stays untyped", want: domain.RemoteFailureNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stderr := ssh.NewStderr(0)
			_, err := stderr.Write([]byte(tt.output))
			require.NoError(t, err)
			stage, err := brokerQUICDialFailure(nil, &sshquic.Error{
				Stage: sshquic.StageBootstrap, Action: "read bootstrap readiness", Stderr: stderr.String(), Failure: stderr.Failure(), Err: cause,
			})
			require.Equal(t, brokerDialStageBootstrap, stage)
			// The pool wraps dial failures as a BrokerError cause.
			wrapped := ports.BrokerError{Code: ports.BrokerErrorUnavailable, Cause: err}

			require.ErrorIs(t, wrapped, cause, "the original cause stays in the chain")
			var typed domain.RemoteFailure
			if tt.want == domain.RemoteFailureNone {
				require.False(t, errors.As(wrapped, &typed))
				return
			}
			require.True(t, errors.As(wrapped, &typed))
			require.Equal(t, tt.want, typed.Kind)
			require.Contains(t, err.Error(), cause.Error(), "the error text keeps the cause")
		})
	}
}

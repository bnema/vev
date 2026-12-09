package client

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/ports"
	"bnema.dev/vev/internal/protocol"
)

// TestBrokerOperationsQuery pins the read-only query path: it never starts a
// daemon, sends one JSON command, returns the reply, and a wrong or lost
// reply is an error without a reconcile.
func TestBrokerOperationsQuery(t *testing.T) {
	tests := []struct {
		name    string
		reply   protocol.ServerMessage
		lose    bool
		wantErr bool
		want    protocol.CommandResult
	}{
		{name: "result", reply: protocol.CommandResult{RequestID: 1, Outcome: protocol.CommandSucceeded, Output: "{}\n"}, want: protocol.CommandResult{RequestID: 1, Outcome: protocol.CommandSucceeded, Output: "{}\n"}},
		{name: "failure is a result", reply: protocol.CommandResult{RequestID: 1, Outcome: protocol.CommandFailed, Code: 3, Text: "bad"}, want: protocol.CommandResult{RequestID: 1, Outcome: protocol.CommandFailed, Code: 3, Text: "bad"}},
		{name: "wrong request ID", reply: protocol.CommandResult{RequestID: 9, Outcome: protocol.CommandSucceeded}, wantErr: true},
		{name: "wrong reply type", reply: protocol.Sessions{}, wantErr: true},
		{name: "lost reply", lose: true, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stream := newBrokerOpsTestStream(t)
				if tt.lose {
					stream.failReceive(context.Canceled)
				} else {
					stream.deliver(tt.reply)
				}
				ops, service, _ := brokerOpsTestOperation(t, brokerOpsTestLocalSnapshot(), stream)
				result, err := ops.Query(context.Background(), brokerOpsTestLocalRoute(), "content-search", []string{"fail"})
				if tt.wantErr {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
					require.Equal(t, tt.want, result)
				}
				require.Empty(t, service.reconcileHints(), "a query never asks for a reconcile")
				requests := service.openedRequests()
				require.Len(t, requests, 1)
				require.Equal(t, ports.BrokerDaemonExistingOnly, requests[0].StartMode, "a query never starts a daemon")
				sent := stream.messages()
				require.Len(t, sent, 1)
				request, ok := sent[0].(protocol.CommandRequest)
				require.True(t, ok)
				require.Equal(t, "content-search", request.Slug)
				require.Equal(t, []string{"fail"}, request.Args)
				require.True(t, request.JSON)
			})
		})
	}
}

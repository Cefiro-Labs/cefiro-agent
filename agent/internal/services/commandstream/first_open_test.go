package commandstream

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// refusingOpens refuses the first opens with refusals, in order, then opens
// stream; it records when each open came.
type refusingOpens struct {
	v1.AgentCommandClient
	mu       sync.Mutex
	refusals []error
	stream   *bidirectionalCommandStream
	opens    []time.Time
}

func (c *refusingOpens) CommandStream(ctx context.Context, _ ...grpc.CallOption) (v1.AgentCommand_CommandStreamClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opens = append(c.opens, time.Now())
	if n := len(c.opens); n <= len(c.refusals) {
		return nil, c.refusals[n-1]
	}
	c.stream.setCtx(ctx)
	return c.stream, nil
}

func (c *refusingOpens) openTimes() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Time(nil), c.opens...)
}

// Spec: docs/specs/agent-connection.md, criterion 53. Start never fails for a
// remote reason: a first open that fails is the stream's reconnector's to
// retry, like any reopen, and the service runs meanwhile, sending nothing
// (no heartbeat, nothing from the telemetry lane) until a round brings the
// stream up. That round starts the stream's work and its reader, and the
// stream is healthy once the API answers. An identity conflict waits its lease
// hint before the next open, the first retry included. cmd/server used to
// retry a failed first Start itself, on a policy of its own.
func TestFirstStreamOpenFailureIsRetriedByReconnector(t *testing.T) {
	conflict, err := status.New(codes.AlreadyExists, "identity leased").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(90 * time.Second)})
	require.NoError(t, err)
	for _, tc := range []struct {
		name     string
		refusals []error
		// next is when the open after the first came, or 0 to check only
		// that it came within the reconnector's first round.
		next time.Duration
	}{
		{"unavailable", []error{status.Error(codes.Unavailable, "down"), status.Error(codes.Unavailable, "down")}, 0},
		{"identity conflict", []error{conflict.Err()}, 90 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stream := &bidirectionalCommandStream{recvCh: make(chan *v1.Command, 1)}
				client := &refusingOpens{refusals: tc.refusals, stream: stream}
				svc := testCommandStreamServiceOn(t, client)
				defer func() { require.NoError(t, svc.StopContext(context.Background())) }()

				require.NoError(t, svc.Start(t.Context()), "a remote failure is the reconnector's, never Start's")
				require.True(t, svc.IsRunning())
				require.False(t, svc.IsHealthy())
				require.Equal(t, status.Code(tc.refusals[0]), status.Code(svc.LastDownErr()))
				require.NoError(t, svc.SendTelemetry(&v1.CommandResult{CommandId: "telemetry"}))

				time.Sleep(10 * time.Second)
				synctest.Wait()
				opens := client.openTimes()
				if tc.next > 0 {
					require.Len(t, opens, 1, "an open before the lease hint")
					time.Sleep(tc.next)
					synctest.Wait()
					opens = client.openTimes()
					require.Len(t, opens, 2)
					require.Equal(t, tc.next, opens[1].Sub(opens[0]), "the first retry waits the lease hint")
				}
				require.Len(t, opens, len(tc.refusals)+1, "the reconnector opened the stream")
				require.False(t, svc.IsHealthy(), "opening is not acceptance")

				stream.recvCh <- &v1.Command{Id: "accepted", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}
				synctest.Wait()
				require.True(t, svc.IsHealthy(), "the reconnector's round started the reader")
				var sent []string
				for _, r := range stream.sentResults() {
					sent = append(sent, r.GetCommandId())
				}
				require.Contains(t, sent, "telemetry", "the round started the telemetry lane, which kept its message")
			})
		})
	}
}

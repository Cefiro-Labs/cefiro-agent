package commandstream

import (
	"context"
	"io"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A first open the API refused for an identity conflict is the reconnector's
// to retry (agent-connection criterion 53), and its reason is what the
// connection monitor's restart decision reads.
func TestInitialIdentityConflictIsVisibleToSupervisor(t *testing.T) {
	svc, stream := testCommandStreamService(t)
	stream.sendErr, stream.failsLeft, stream.recvErr = io.EOF, -1, status.Error(codes.AlreadyExists, "identity held")
	require.NoError(t, svc.Start(t.Context()), "a remote failure is the reconnector's, never Start's")
	defer func() { require.NoError(t, svc.StopContext(context.Background())) }()
	require.Equal(t, codes.AlreadyExists, status.Code(svc.LastDownErr()))
	require.True(t, svc.IsRunning())
	require.False(t, svc.IsHealthy())
	require.True(t, svc.streamManager.reconnector.IsReconnecting(), "the reconnector owns the stream")
}

func TestOpeningDoesNotPublishRecoveryBeforeAcceptance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, stream := testCommandStreamService(t)
		var callbacks atomic.Int32
		accepted := svc.streamManager.streamAccepted
		svc.streamManager.streamAccepted = func() { callbacks.Add(1); accepted() }
		require.NoError(t, svc.Start(t.Context()))
		defer func() { _ = svc.StopContext(context.Background()) }()
		require.Zero(t, callbacks.Load())
		require.False(t, svc.IsHealthy())
		stream.recvCh <- &v1.Command{Id: "accepted", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}
		synctest.Wait()
		require.EqualValues(t, 1, callbacks.Load())
		require.True(t, svc.IsHealthy())
		stream.recvCh <- &v1.Command{Id: "ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}
		synctest.Wait()
		require.True(t, slices.ContainsFunc(stream.sentResults(), func(r *v1.CommandResult) bool { return r.CommandId == "ping" }))
		require.EqualValues(t, 1, callbacks.Load())
	})
}

// Spec: agent-connection.md criterion 91. The API ends an accepted stream
// with a planned renewal: while its reconnector reopens it, for MinStableUp
// from the renewal, the service is healthy (readiness and the connection
// monitor read IsHealthy); a reopen that has not come by then is not.
func TestStreamsReopeningAfterAPlannedRenewalStayHealthy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, stream := testCommandStreamService(t)
		stream.endCh = make(chan error, 1)
		r := svc.streamManager.reconnector
		ctx, cancel := context.WithCancel(t.Context())
		require.NoError(t, svc.Start(ctx))
		defer func() { cancel(); _ = svc.StopContext(context.Background()) }()
		stream.recvCh <- &v1.Command{Id: "accepted", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}
		synctest.Wait()
		require.True(t, svc.IsHealthy())

		// The reopen is held, so the stream stays down.
		r.Reestablish = func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
		stream.endCh <- agentwire.RenewalRequired()
		synctest.Wait()
		require.False(t, svc.streamManager.IsStreamHealthy(), "the API ended the stream")
		require.True(t, svc.IsHealthy(), "reopening after a planned renewal")
		require.Zero(t, svc.DownSince(), "a planned renewal opens no down period")
		time.Sleep(r.MinStableUp)
		require.False(t, svc.IsHealthy(), "not reopened within MinStableUp")
		require.False(t, svc.DownSince().IsZero())
	})
}

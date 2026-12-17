package commandstream

import (
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Spec: agent-connection.md criteria 17 and 48, Error classification. The
// down reason the connection monitor reads is the watchdog's own error: on a
// stream the API accepted it is a local failure, so the monitor may restart
// the agent for it; an opening the API never answered is remote, so a slow API
// does not restart the fleet.
func TestReceiveWatchdogRecoversSilentAcceptedAndUnacceptedStreams(t *testing.T) {
	for _, accepted := range []bool{false, true} {
		name := "acceptance"
		if accepted {
			name = "progress"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				sm := testStreamManager(t, nil)
				sm.run.set(ctx)
				stream := &bidirectionalCommandStream{}
				installStream(t, sm, stream)
				_, generation := sm.mgr.Snapshot()
				timeout := 45 * time.Second
				if accepted {
					sm.noteServerMessage(generation)
					timeout = 90 * time.Second
				}
				var recovery atomic.Int32
				sm.reconnector.Launch = func(func()) bool { recovery.Add(1); return false }
				hm := testHeartbeatManager(t, 30*time.Second)
				hm.SetStreamManager(sm)
				go sm.watchReceiveProgress(ctx, generation)
				synctest.Wait()
				time.Sleep(timeout - 5*time.Second)
				synctest.Wait()
				require.Zero(t, recovery.Load())
				require.Zero(t, hm.sendHeartbeat(ctx, 0), "successful send must not reset receive deadline")
				time.Sleep(5 * time.Second)
				synctest.Wait()
				require.EqualValues(t, 1, recovery.Load())
				require.False(t, sm.IsStreamHealthy())
				downErr := sm.reconnector.LastDownErr()
				require.Equal(t, codes.DeadlineExceeded, status.Code(downErr))
				require.Equal(t, accepted, agenterrors.IsLocalFailure(downErr), "only a stall after acceptance is the agent's own detection")
				require.Equal(t, !accepted, agenterrors.ExternalConnectionFailure(downErr), "the monitor may restart only for the accepted stream's stall")
			})
		})
	}
}

// Spec: agent-connection.md criterion 17, Error classification. A control
// reply the agent's own full queue cannot hold retires the generation with a
// local failure: its ResourceExhausted is the agent's queue, not the API's
// slots, so the connection monitor may restart the agent for it.
func TestControlQueueSaturationAllowsRestart(t *testing.T) {
	sm := testStreamManager(t, nil)
	for i := 0; i < cap(sm.controlResults); i++ {
		sm.controlResults <- outgoingResult{result: &v1.CommandResult{}}
	}
	var recovery int
	sm.reconnector.Launch = func(func()) bool { recovery++; return false }
	require.True(t, sm.queueControlResult(t.Context(), currentGeneration(sm), outgoingResult{result: &v1.CommandResult{CommandId: "overflow"}}))
	require.Equal(t, 1, recovery, "the saturated generation is retired")
	downErr := sm.reconnector.LastDownErr()
	require.Equal(t, codes.ResourceExhausted, status.Code(downErr))
	require.True(t, agenterrors.IsLocalFailure(downErr), "the full queue is the agent's own detection")
	require.False(t, agenterrors.ExternalConnectionFailure(downErr), "the monitor may restart for a full control-reply queue")
}

func TestReceiveWatchdogIgnoresRetiredGenerationAndResetsOnProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, nil)
		installStream(t, sm, &bidirectionalCommandStream{})
		_, old := sm.mgr.Snapshot()
		opened := time.Now()
		sm.noteServerMessage(old)
		var recovery int
		sm.reconnector.Launch = func(func()) bool { recovery++; return false }
		time.Sleep(85 * time.Second)
		sm.noteServerMessage(old)
		time.Sleep(10 * time.Second)
		require.False(t, sm.recoverSilentGeneration(t.Context(), old, opened))
		installStream(t, sm, &bidirectionalCommandStream{})
		time.Sleep(2 * time.Minute)
		require.True(t, sm.recoverSilentGeneration(t.Context(), old, opened))
		require.Zero(t, recovery, "retired watchdog cannot close replacement")
	})
}

// Spec: agent-connection.md criterion 48. Once accepted, a generation is
// recovered when no server response arrived for max(90 s, 3 ×
// heartbeat_interval): a longer heartbeat interval stretches the limit, a
// shorter one never shortens it below 90 s. Readiness (IsStreamHealthy)
// turns false at the same instant.
func TestReceiveWatchdogProgressLimitFollowsTheHeartbeat(t *testing.T) {
	for _, tc := range []struct{ heartbeat, limit time.Duration }{
		{5 * time.Second, 90 * time.Second},
		{30 * time.Second, 90 * time.Second},
		{60 * time.Second, 180 * time.Second},
	} {
		t.Run(tc.heartbeat.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sm := testStreamManager(t, nil)
				sm.heartbeatInterval = tc.heartbeat
				installStream(t, sm, &bidirectionalCommandStream{})
				_, generation := sm.mgr.Snapshot()
				opened := time.Now()
				sm.noteServerMessage(generation)
				var recovery int
				sm.reconnector.Launch = func(func()) bool { recovery++; return false }
				time.Sleep(tc.limit - time.Nanosecond)
				require.True(t, sm.IsStreamHealthy())
				require.False(t, sm.recoverSilentGeneration(t.Context(), generation, opened))
				require.Zero(t, recovery)
				time.Sleep(time.Nanosecond)
				require.False(t, sm.IsStreamHealthy(), "readiness and the watchdog share the limit")
				require.True(t, sm.recoverSilentGeneration(t.Context(), generation, opened))
				require.Equal(t, 1, recovery, "the silent generation goes to the reconnector")
			})
		})
	}
}

type silentThenAcceptedServer struct {
	v1.UnimplementedAgentCommandServer
	calls atomic.Int32
	first chan struct{}
}

func (s *silentThenAcceptedServer) CommandStream(stream v1.AgentCommand_CommandStreamServer) error {
	if s.calls.Add(1) == 1 {
		close(s.first)
	} else {
		if err := stream.Send(&v1.Command{Id: "accepted", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}); err != nil {
			return err
		}
	}
	for {
		if _, err := stream.Recv(); err != nil {
			return err
		}
	}
}

func TestSilentCommandStreamReconnectsOverGRPCWithoutRestart(t *testing.T) {
	handler := &silentThenAcceptedServer{first: make(chan struct{})}
	server := grpc.NewServer()
	v1.RegisterAgentCommandServer(server, handler)
	listener := bufconn.Listen(1 << 20)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	defer listener.Close()
	conn, err := grpc.NewClient("passthrough:///watchdog", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sm := testStreamManager(t, v1.NewAgentCommandClient(conn))
	sm.run.set(ctx)
	sm.wg = &background.Group{}
	// The gRPC transport keeps this test on the wall clock; the random
	// reconnect spread is not under test, so it does not cost up to 1 s.
	sm.reconnector.InitialSpread = -1
	defer func() { cancel(); sm.CloseStream(); _ = sm.wg.Wait(context.Background()) }()
	require.NoError(t, sm.createStream(sm.run.get()))
	sm.StartReceiving()
	select {
	case <-handler.first:
	case <-time.After(time.Second):
		t.Fatal("first stream not received")
	}
	_, generation := sm.mgr.Snapshot()
	require.True(t, sm.recoverSilentGeneration(ctx, generation, time.Now().Add(-46*time.Second)))
	require.Eventually(t, sm.IsStreamHealthy, 3*time.Second, time.Millisecond)
	require.EqualValues(t, 2, handler.calls.Load())
	require.False(t, sm.mgr.IsCurrentGeneration(generation))
}

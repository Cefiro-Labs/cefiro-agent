package commandstream

import (
	"context"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
)

func TestCommandReceiveSeparatesControlAndWorkQueues(t *testing.T) {
	sm := testStreamManager(t, nil)
	stream := &bidirectionalCommandStream{}
	installStream(t, sm, stream)
	ctx := context.Background()
	require.True(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), nil))
	command := &v1.Command{Id: "work"}
	require.True(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), command), "a missing queue does not stop heartbeat processing")
	work := make(chan receivedCommand, 1)
	sm.commandChan = work
	require.True(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), command))
	require.Same(t, command, (<-work).cmd)
	controlled := make(chan *v1.Command, 1)
	sm.controlHandler = func(c receivedCommand) { controlled <- c.cmd }
	shutdown := &v1.Command{Id: "shutdown", Payload: &v1.Command_ShutdownNotification{ShutdownNotification: &v1.ShutdownNotification{Reason: "restart"}}}
	require.True(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), shutdown))
	require.Same(t, shutdown, <-controlled)
	require.Empty(t, work)
	ping := &v1.Command{Id: "ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{ValidationId: "challenge"}}}
	require.True(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), ping))
	sent := []*v1.CommandResult{(<-sm.controlResults).result}
	require.Empty(t, stream.sentResults())
	require.Equal(t, "ping", sent[0].CommandId)
	require.Equal(t, "challenge", sent[0].GetPongResponse().GetValidationId())
	require.Empty(t, work)
}

// A command the full queue refuses is answered at once on the control lane,
// whether or not a stream is installed (results travel over
// SubmitCommandResult). The answer never waits for queue space.
func TestCommandReceiveSaturationIsExplicit(t *testing.T) {
	for _, mode := range []string{"saturated", "send unavailable"} {
		t.Run(mode, func(t *testing.T) {
			sm := testStreamManager(t, nil)
			stream := &bidirectionalCommandStream{}
			installStream(t, sm, stream)
			if mode == "send unavailable" {
				sm.mgr.Close()
			}
			work := make(chan receivedCommand)
			require.True(t, sm.enqueueReceivedCommand(context.Background(), currentGeneration(sm), work, receivedCommand{cmd: &v1.Command{Id: "rejected"}}))
			sent := []*v1.CommandResult{(<-sm.controlResults).result}
			require.Empty(t, stream.sentResults())
			require.Equal(t, "rejected", sent[0].CommandId)
			require.Contains(t, sent[0].GetErrorResponse().GetError(), "saturated")
		})
	}
}

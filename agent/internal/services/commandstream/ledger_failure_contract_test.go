package commandstream

import (
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"github.com/stretchr/testify/require"
	"io"
	"log/slog"
	"testing"
)

func TestCancelledProcessorRejectsQueuedMutationBeforeDispatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	executor := &countingAdmin{}
	cp := NewCommandProcessor(logger, nil, withoutPolicyGate(NewCommandDispatcher(logger, nil, nil, executor, newRunContext(ctx))), newRunContext(ctx), commandQueues{})
	cp.processCommand(&pb.Command{Id: "cancelled", Payload: &pb.Command_CephAdminCommandRequest{CephAdminCommandRequest: &pb.CephAdminCommandRequest{Operation: "osd_set_flag"}}})
	require.Zero(t, executor.calls.Load())
	require.Empty(t, cp.ledger.entries)
}

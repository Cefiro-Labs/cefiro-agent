package commandstream

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestPendingCommandCapacityNeverEvictsUncertainMutations(t *testing.T) {
	var ledger commandLedger
	for i := 0; i < 4096; i++ {
		record, result, reserved := ledger.reserve(context.Background(), fmt.Sprint(i), [32]byte{})
		require.True(t, reserved)
		require.NotNil(t, record)
		require.Nil(t, result)
	}
	record, result, reserved := ledger.reserve(context.Background(), "excess", [32]byte{})
	require.False(t, reserved)
	require.Nil(t, record)
	require.Contains(t, result.GetErrorResponse().Error, "capacity exhausted")
	require.Len(t, ledger.entries, 4096)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	record, result, reserved = ledger.reserve(ctx, "0", [32]byte{})
	require.False(t, reserved)
	require.Nil(t, record)
	require.Nil(t, result)
	require.Len(t, ledger.entries, 4096)
}

// The ledger runs a mutation once per command ID: a duplicate delivery that
// arrives while the first runs waits for it, one that arrives later gets a copy
// of the kept result, and neither runs it again. A different payload under
// the same ID is refused without running.
func TestCommandLedgerRunsAMutationOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ledger commandLedger
		var runs atomic.Int32
		release := make(chan struct{})
		exec := func() *v1.CommandResult {
			runs.Add(1)
			<-release
			return &v1.CommandResult{CommandId: "m", Payload: &v1.CommandResult_ApplyYamlResponse{ApplyYamlResponse: &v1.ApplyYamlResponse{JsonOutput: "applied"}}}
		}
		cmd := imperativeWrite(1)
		cmd.Id = "m"
		first, duplicate := make(chan *v1.CommandResult, 1), make(chan *v1.CommandResult, 1)
		go func() { first <- ledger.run(t.Context(), cmd, exec) }()
		synctest.Wait()
		go func() { duplicate <- ledger.run(t.Context(), cmd, exec) }()
		synctest.Wait()
		require.True(t, ledger.has("m"))
		require.Empty(t, duplicate, "the duplicate did not wait for the running delivery")
		close(release)
		original := <-first
		replay := <-duplicate
		require.True(t, proto.Equal(original, replay))
		require.NotSame(t, original, replay, "a replay is a copy of the kept result")
		require.True(t, proto.Equal(original, ledger.run(t.Context(), cmd, exec)))
		require.EqualValues(t, 1, runs.Load())

		changed := imperativeWrite(1)
		changed.Id = "m"
		changed.GetApplyYamlRequest().Yaml = "kind: ConfigMap"
		require.Equal(t, "command ID reused with different payload", ledger.run(t.Context(), changed, exec).GetErrorResponse().GetError())
		require.EqualValues(t, 1, runs.Load())
	})
}

func TestMutationWithoutIDCannotReachExecutor(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	executor := &countingAdmin{}
	cp := NewCommandProcessor(logger, nil, withoutPolicyGate(NewCommandDispatcher(logger, nil, nil, executor, newRunContext(context.Background()))), newRunContext(context.Background()), commandQueues{})
	results := make(chan outgoingResult, 1)
	cp.commandChan, cp.resultChan = nil, results
	cp.processCommand(nil)
	cp.processCommand(&v1.Command{Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Operation: "osd_set_flag", Namespace: "rook"}}})
	require.Zero(t, executor.calls.Load())
	require.Len(t, results, 1)
	require.Contains(t, (<-results).result.GetErrorResponse().Error, "requires a command ID")
}

func TestMountMaintenanceReadsDoNotUseMutationJournal(t *testing.T) {
	// Only status is a read; "plan", never sent, is an unknown action and so
	// an effect.
	for _, action := range []string{"status", "start", "resume", "step", "cancel", "plan"} {
		cmd := &v1.Command{Payload: &v1.Command_CephxMountMaintenanceRequest{CephxMountMaintenanceRequest: &v1.CephxMountMaintenanceRequest{Action: action}}}
		require.Equal(t, action != "status", commandNeedsDedup(cmd), action)
	}
}

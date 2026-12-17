package commandstream

import (
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"fmt"
	"google.golang.org/protobuf/proto"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
)

type countingAdmin struct{ calls atomic.Int32 }

func (a *countingAdmin) ExecuteBoundAdminCommand(context.Context, string, string, map[string]string, string) (string, string, error) {
	a.calls.Add(1)
	return `{}`, "ok", nil
}
func TestDuplicateMutationExecutesOnceAndRejectsDifferentPayload(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	executor := &countingAdmin{}
	dispatcher := withoutPolicyGate(NewCommandDispatcher(logger, nil, nil, executor, newRunContext(context.Background())))
	cp := NewCommandProcessor(logger, nil, dispatcher, newRunContext(context.Background()), commandQueues{})
	results := make(chan outgoingResult, 20)
	cp.commandChan, cp.resultChan = nil, results
	cmd := &pb.Command{Id: "mutation-1", Payload: &pb.Command_CephAdminCommandRequest{CephAdminCommandRequest: &pb.CephAdminCommandRequest{Namespace: "rook", Operation: "osd_set_flag", Args: map[string]string{"flag": "noout"}}}}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); cp.processCommand(cmd) }()
	}
	wg.Wait()
	if executor.calls.Load() != 1 {
		t.Fatalf("mutation executed %d times", executor.calls.Load())
	}
	cp.run.set(context.Background())
	cp.processCommand(cmd)
	if executor.calls.Load() != 1 {
		t.Fatal("in-process reconnect forgot mutation result")
	}
	changed := proto.Clone(cmd).(*pb.Command)
	changed.GetCephAdminCommandRequest().Args["flag"] = "norebalance"
	cp.processCommand(changed)
	if executor.calls.Load() != 1 {
		t.Fatal("same ID accepted with different arguments")
	}
	var last *pb.CommandResult
	for len(results) > 0 {
		last = (<-results).result
	}
	if last.GetErrorResponse() == nil {
		t.Fatal("payload conflict was not reported")
	}
}

func TestStatelessLedgerRemainsBoundedWithoutRejectingCompletedWork(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	executor := &countingAdmin{}
	cp := NewCommandProcessor(logger, nil, withoutPolicyGate(NewCommandDispatcher(logger, nil, nil, executor, newRunContext(context.Background()))), newRunContext(context.Background()), commandQueues{})
	results := make(chan outgoingResult, 1)
	cp.commandChan, cp.resultChan = nil, results
	for i := 0; i < 4200; i++ {
		cmd := &pb.Command{Id: fmt.Sprint(i), Payload: &pb.Command_CephAdminCommandRequest{CephAdminCommandRequest: &pb.CephAdminCommandRequest{Namespace: "rook", Operation: "osd_set_flag", Args: map[string]string{"flag": "noout"}}}}
		cp.processCommand(cmd)
		if r := (<-results).result; r.GetErrorResponse() != nil {
			t.Fatalf("mutation %d: %v", i, r)
		}
	}
	if executor.calls.Load() != 4200 || len(cp.ledger.entries) > 4096 {
		t.Fatal("stateless cache saturated or exceeded its bound")
	}
}

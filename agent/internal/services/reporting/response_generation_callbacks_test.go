package reporting

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

type callbackGenerationReply struct {
	response *v1.ChangeResponse
	err      error
}

// This transport deliberately ignores context cancellation while in Recv.
// Retirement must fence callbacks without joining that blocked network read.
type callbackGenerationStream struct {
	v1.AgentCommand_ReportChangesClient
	entered chan struct{}
	replies chan callbackGenerationReply
	once    sync.Once
	closed  sync.Once
}

func newCallbackGenerationStream() *callbackGenerationStream {
	return &callbackGenerationStream{
		entered: make(chan struct{}),
		replies: make(chan callbackGenerationReply, 1),
	}
}

func (s *callbackGenerationStream) closeReads() {
	s.closed.Do(func() { close(s.replies) })
}

func (s *callbackGenerationStream) Recv() (*v1.ChangeResponse, error) {
	s.once.Do(func() { close(s.entered) })
	reply, ok := <-s.replies
	if !ok {
		return nil, context.Canceled
	}
	return reply.response, reply.err
}

func awaitCallbackGeneration(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("callback generation barrier did not complete")
	}
}

func TestReporting_CallbackRetirementWaitsForInFlightCallbacks(t *testing.T) {
	for _, kind := range []string{"response", "error"} {
		for _, replacement := range []bool{false, true} {
			name := kind + "/stop"
			if replacement {
				name = kind + "/replace"
			}
			t.Run(name, func(t *testing.T) {
				runCallbackRetirementCase(t, kind, replacement)
			})
		}
	}
}

func runCallbackRetirementCase(t *testing.T, kind string, replacement bool) {
	t.Helper()
	svc := testReportingServiceWithClient(t, nil)
	old, next := newCallbackGenerationStream(), newCallbackGenerationStream()
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	cleanupCallbackRetirementCase(t, svc, old, next, unblock)
	var errorsDelivered atomic.Int32
	svc.responseHandler.onResponse = func(response *v1.ChangeResponse) {
		close(entered)
		<-release
		svc.queueProcessor.handleResponse(response)
	}
	svc.responseHandler.onStreamError = func(error) {
		close(entered)
		<-release
		errorsDelivered.Add(1)
	}
	// The old stream's reply is the receipt of a report still awaited.
	svc.queueProcessor.receipts = map[string]*pendingReceipt{callbackReceipt: {done: make(chan struct{})}}
	svc.startResponseHandler(svc.ctx, old)
	awaitCallbackGeneration(t, old.entered)
	old.replies <- callbackReply(kind)
	awaitCallbackGeneration(t, entered)
	retiring, retired := make(chan struct{}), make(chan struct{})
	go retireCallbackGeneration(svc, next, replacement, &errorsDelivered, retiring, retired)
	awaitCallbackGeneration(t, retiring)
	select {
	case <-retired:
		t.Error("retirement completed while an old callback was still executing")
	case <-time.After(25 * time.Millisecond):
	}
	unblock()
	awaitCallbackGeneration(t, retired)
	if replacement {
		awaitCallbackGeneration(t, next.entered)
	}
	svc.stopResponseHandler()
	old.closeReads()
	next.closeReads()
	_ = svc.workers.Wait(context.Background())
	if svc.queueProcessor.lastAck.Load() != 0 || errorsDelivered.Load() != 0 {
		t.Error("retired callback changed the replacement's state")
	}
}

func cleanupCallbackRetirementCase(t *testing.T, svc *Service, old, next *callbackGenerationStream, unblock func()) {
	t.Helper()
	t.Cleanup(func() {
		unblock()
		svc.stopResponseHandler()
		old.closeReads()
		next.closeReads()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := svc.StopContext(ctx); err != nil {
			t.Error(err)
		}
	})
}

// callbackReceipt names the report whose receipt the old stream answers.
const callbackReceipt = "old-report"

func callbackReply(kind string) callbackGenerationReply {
	if kind == "error" {
		return callbackGenerationReply{err: errors.New("old stream failed")}
	}
	return callbackGenerationReply{response: &v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: callbackReceipt}}
}

func retireCallbackGeneration(svc *Service, next *callbackGenerationStream, replacement bool, errorsDelivered *atomic.Int32, retiring, retired chan struct{}) {
	close(retiring)
	if replacement {
		svc.startResponseHandler(svc.ctx, next)
	} else {
		svc.stopResponseHandler()
	}
	svc.queueProcessor.lastAck.Store(0)
	errorsDelivered.Store(0)
	close(retired)
}

func TestReporting_CallbackRetirementDoesNotWaitForRecv(t *testing.T) {
	svc := testReportingServiceWithClient(t, nil)
	stream := newCallbackGenerationStream()
	svc.startResponseHandler(svc.ctx, stream)
	awaitCallbackGeneration(t, stream.entered)
	retired := make(chan struct{})
	go func() { svc.stopResponseHandler(); close(retired) }()
	awaitCallbackGeneration(t, retired)
	stream.closeReads()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := svc.StopContext(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestReporting_RetiredReaderCannotDeliverResponseOrError(t *testing.T) {
	for _, kind := range []string{"response", "error"} {
		t.Run(kind, func(t *testing.T) {
			svc := testReportingServiceWithClient(t, nil)
			old, next := newCallbackGenerationStream(), newCallbackGenerationStream()
			var delivered atomic.Int32
			svc.responseHandler.onResponse = func(*v1.ChangeResponse) { delivered.Add(1) }
			svc.responseHandler.onStreamError = func(error) { delivered.Add(1) }
			svc.startResponseHandler(svc.ctx, old)
			awaitCallbackGeneration(t, old.entered)
			svc.startResponseHandler(svc.ctx, next)
			awaitCallbackGeneration(t, next.entered)
			reply := callbackGenerationReply{response: &v1.ChangeResponse{Status: "ack", MessageId: "id"}}
			if kind == "error" {
				reply = callbackGenerationReply{err: errors.New("retired stream failed")}
			}
			old.replies <- reply
			svc.stopResponseHandler()
			old.closeReads()
			next.closeReads()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := svc.StopContext(ctx); err != nil {
				t.Fatal(err)
			}
			if delivered.Load() != 0 {
				t.Fatalf("retired stream delivered %d callbacks", delivered.Load())
			}
		})
	}
}

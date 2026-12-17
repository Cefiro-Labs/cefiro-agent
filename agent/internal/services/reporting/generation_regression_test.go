package reporting

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestReporting_ImmediateRejectionCannotPublishHealthy(t *testing.T) {
	synctest.Test(t, testImmediateRejectionCannotPublishHealthy)
}

func testImmediateRejectionCannotPublishHealthy(t *testing.T) {
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: &mockReportChangesStream{recvErr: status.Error(codes.AlreadyExists, "lease owned")}})
	svc.running = true
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := svc.StopContext(ctx); err != nil {
			t.Error(err)
		}
	}()
	svc.radosResync = func() { t.Error("rejected negotiation must not trigger a resync") }
	var ups atomic.Int32
	original := svc.reconnector.OnUp
	svc.reconnector.OnUp = func() { ups.Add(1); original() }
	// The rejected round ends, then the identity-conflict cooldown runs to
	// the next opening attempt.
	var failedAt time.Time
	roundFailed := svc.reconnector.OnRoundFailed
	svc.reconnector.OnRoundFailed = func() {
		failedAt = time.Now()
		if ups.Load() != 0 || svc.IsTransportHealthy() {
			t.Error("rejected stream was published healthy")
		}
		roundFailed()
	}
	reestablish, attempts := svc.reconnector.Reestablish, 0
	svc.reconnector.Reestablish = func(ctx context.Context) error {
		if attempts++; attempts == 1 {
			return reestablish(ctx)
		}
		if waited := time.Since(failedAt); waited != 5*time.Minute {
			t.Errorf("lost identity pacing: %s", waited)
		}
		svc.cancel()
		return ctx.Err()
	}
	recoverInline(svc)
	if attempts != 2 {
		t.Fatalf("opening attempts=%d", attempts)
	}
	if ups.Load() != 0 {
		t.Fatalf("up callbacks=%d", ups.Load())
	}
}

type delayedGenerationReportStream struct {
	v1.AgentCommand_ReportChangesClient
	entered chan struct{}
	reply   <-chan *v1.ChangeResponse
}

func (s *delayedGenerationReportStream) Recv() (*v1.ChangeResponse, error) {
	close(s.entered)
	return <-s.reply, nil
}

func TestReporting_RetiredReaderCannotDeliverDelayedAck(t *testing.T) {
	// The bubble makes "the retired reader had every chance to deliver" exact:
	// synctest.Wait returns only once that reader has finished or parked.
	synctest.Test(t, testRetiredReaderCannotDeliverDelayedAck)
}

func testRetiredReaderCannotDeliverDelayedAck(t *testing.T) {
	svc := testReportingServiceWithClient(t, nil)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := svc.StopContext(ctx); err != nil {
			t.Error(err)
		}
	}()
	oldReply, newReply := make(chan *v1.ChangeResponse, 1), make(chan *v1.ChangeResponse, 1)
	old := &delayedGenerationReportStream{entered: make(chan struct{}), reply: oldReply}
	next := &delayedGenerationReportStream{entered: make(chan struct{}), reply: newReply}
	var callbacks atomic.Int32
	svc.responseHandler.onResponse = func(*v1.ChangeResponse) { callbacks.Add(1) }
	svc.startResponseHandler(svc.ctx, old)
	<-old.entered
	svc.startResponseHandler(svc.ctx, next)
	<-next.entered
	oldReply <- &v1.ChangeResponse{Status: "ack", MessageId: "same-id"}
	synctest.Wait()
	if callbacks.Load() != 0 {
		t.Fatal("retired stream delivered its ACK")
	}
	svc.responseMu.Lock()
	active := svc.responseActive
	svc.responseMu.Unlock()
	if !active {
		t.Fatal("retired reader cleared the active replacement")
	}
	svc.stopResponseHandler()
	newReply <- nil
}

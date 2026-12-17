package reporting

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
)

type flakyReportClient struct {
	mockAgentCommandClient
	fails int32 // openings that fail before one succeeds
	calls atomic.Int32
}

func (f *flakyReportClient) ReportChanges(ctx context.Context, opts ...grpc.CallOption) (v1.AgentCommand_ReportChangesClient, error) {
	n := f.calls.Add(1)
	if n <= f.fails {
		return nil, errors.New("stream down")
	}
	return f.mockAgentCommandClient.ReportChanges(ctx, opts...)
}

func TestReconnectLoop_CooldownRetryUntilSuccess(t *testing.T) {
	synctest.Test(t, testReconnectLoopCooldownRetryUntilSuccess)
}

func testReconnectLoopCooldownRetryUntilSuccess(t *testing.T) {
	stream := &mockReportChangesStream{}
	client := &flakyReportClient{mockAgentCommandClient: mockAgentCommandClient{stream: stream}, fails: 2}

	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: stream})
	defer func() { assert.NoError(t, svc.StopContext(t.Context())) }()
	svc.streamManager = testStreamMgr(client, time.Second)
	svc.reconnector.Policy = retry.Policy{Backoff: retry.Backoff{Initial: time.Millisecond, Max: time.Millisecond}, Attempts: 2, Metrics: svc.metrics}
	svc.reconnector.InitialSpread = -1

	// Two failed openings exhaust the first round; the third, after the
	// cooldown, succeeds. Each opening settles first; the cooldown and the
	// wait inside the round are jittered within their steps.
	start := time.Now()
	recoverInline(svc)
	assert.EqualValues(t, 3, client.calls.Load())
	assert.LessOrEqual(t, time.Since(start), 3*svc.runtime.settleDelay+time.Millisecond+svc.reconnector.Cooldown)
}

func TestReconnectAttemptDoesNotNestRetryBudget(t *testing.T) {
	runtime := defaultReportingRuntime()
	runtime.settleDelay = time.Millisecond
	client := &flakyReportClient{fails: 2}
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{}, runtime)
	svc.streamManager = testStreamMgr(client, time.Second)
	assert.Error(t, svc.reconnectContext(svc.ctx))
	assert.EqualValues(t, 1, client.calls.Load(), "the supervisor owns the next attempt")
}

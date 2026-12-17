package commandstream

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeResultPort stands in for the command stream behind the result lanes. It
// records each attempt by command ID; submit answers with submitErrs in order,
// then with submitErr, send with sendErr, and an attempt with block set waits
// for its context.
type fakeResultPort struct {
	mu         sync.Mutex
	sent       []string
	submitted  []string
	submitErrs []error
	submitErr  error
	sendErr    error
	block      bool
}

func (p *fakeResultPort) send(ctx context.Context, r *v1.CommandResult) error {
	p.mu.Lock()
	p.sent = append(p.sent, r.CommandId)
	err, block := p.sendErr, p.block
	p.mu.Unlock()
	if block {
		<-ctx.Done()
		return ctx.Err()
	}
	return err
}

func (p *fakeResultPort) submit(ctx context.Context, r *v1.CommandResult) error {
	p.mu.Lock()
	p.submitted = append(p.submitted, r.CommandId)
	err := p.submitErr
	if len(p.submitErrs) > 0 {
		err, p.submitErrs = p.submitErrs[0], p.submitErrs[1:]
	}
	block := p.block
	p.mu.Unlock()
	if block {
		<-ctx.Done()
		return ctx.Err()
	}
	return err
}

func (p *fakeResultPort) attempts() (sent, submitted []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.sent...), append([]string(nil), p.submitted...)
}

// testResultLanes builds result lanes over port, without a stream manager.
func testResultLanes(t *testing.T, port resultPort) (*resultLanes, chan outgoingResult, chan outgoingResult, chan *v1.CommandResult) {
	t.Helper()
	eh := agenterrors.NewErrorHandler(discardLogger())
	results, control, telemetry := make(chan outgoingResult, 8), make(chan outgoingResult, 8), make(chan *v1.CommandResult, 8)
	return &resultLanes{port: port, logger: discardLogger(), errorHandler: eh, results: results, control: control, telemetry: telemetry}, results, control, telemetry
}

func withDeliveryID(id string) outgoingResult {
	return outgoingResult{result: &v1.CommandResult{CommandId: id, ResultDeliveryId: id}, deadline: time.Now().Add(time.Minute)}
}

// A result with a delivery ID is submitted, one without it and telemetry go
// over the stream, from the results and the control lane alike.
func TestResultLanesRouteByDeliveryID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		port := &fakeResultPort{}
		lanes, results, control, telemetry := testResultLanes(t, port)
		ctx, cancel := context.WithCancel(t.Context())
		wg := &background.Group{}
		lanes.start(ctx, wg)
		results <- withDeliveryID("receipted")
		results <- outgoingResult{result: &v1.CommandResult{CommandId: "streamed"}}
		control <- withDeliveryID("pong")
		telemetry <- &v1.CommandResult{CommandId: "telemetry"}
		synctest.Wait()
		cancel()
		_ = wg.Wait(context.Background())

		sent, submitted := port.attempts()
		require.ElementsMatch(t, []string{"streamed", "telemetry"}, sent)
		require.ElementsMatch(t, []string{"receipted", "pong"}, submitted)
	})
}

// A submit the API may yet accept is retried until it is; one the API refuses
// for good is attempted once and its loss counted. Neither holds the lane.
func TestResultLanesRetryOnlyWhatTheAPIMayAccept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unavailable := status.Error(codes.Unavailable, "API replica restarting")
		port := &fakeResultPort{submitErrs: []error{unavailable, unavailable}}
		lanes, results, _, _ := testResultLanes(t, port)
		drops := commandDropDelta(t)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); lanes.scheduleDeliveries(ctx, results, 1) }()

		results <- withDeliveryID("retried")
		time.Sleep(10 * time.Second) // Two backoffs of at most 1s and 2s.
		synctest.Wait()
		_, submitted := port.attempts()
		require.Equal(t, []string{"retried", "retried", "retried"}, submitted)
		require.Empty(t, drops())

		want := []string{"retried", "retried", "retried"}
		for i, code := range []codes.Code{codes.InvalidArgument, codes.PermissionDenied, codes.ResourceExhausted} {
			id := fmt.Sprintf("refused-%d", i)
			port.mu.Lock()
			port.submitErrs = []error{status.Error(code, "the API refuses this result")}
			port.mu.Unlock()
			results <- withDeliveryID(id)
			time.Sleep(10 * time.Second)
			synctest.Wait()
			want = append(want, id)
			_, submitted = port.attempts()
			require.Equal(t, want, submitted, "%s is attempted once", code)
			require.Equal(t, map[string]float64{"delivery_failed": float64(i + 1)}, drops())
		}
		cancel()
		<-done
	})
}

// Stop waits for every admitted attempt, and counts each result the lane still
// held, attempts in flight included, as stopping.
func TestResultLanesStopWaitsForAdmittedAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		port := &fakeResultPort{block: true}
		lanes, results, _, _ := testResultLanes(t, port)
		drops := commandDropDelta(t)
		ctx, cancel := context.WithCancel(t.Context())
		wg := &background.Group{}
		lanes.start(ctx, wg)
		for _, id := range []string{"a", "b", "c", "d", "e", "f"} {
			results <- withDeliveryID(id)
		}
		synctest.Wait()
		_, submitted := port.attempts()
		require.Len(t, submitted, 4, "four attempts at a time on the results lane")

		cancel()
		_ = wg.Wait(context.Background())
		require.Equal(t, map[string]float64{"stopping": 6}, drops())
	})
}

// A result with a delivery ID but no deadline of any kind is attempted within
// the window of a result without one; it is not dropped unsent against a
// deadline in 1970.
func TestResultWithDeliveryIDAndNoDeadlineIsStillAttempted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		port := &fakeResultPort{}
		lanes, results, _, _ := testResultLanes(t, port)
		drops := commandDropDelta(t)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); lanes.scheduleDeliveries(ctx, results, 1) }()

		results <- outgoingResult{result: &v1.CommandResult{CommandId: "undated", ResultDeliveryId: "undated"}}
		synctest.Wait()
		_, submitted := port.attempts()
		require.Equal(t, []string{"undated"}, submitted)
		require.Empty(t, drops())
		cancel()
		<-done
	})
}

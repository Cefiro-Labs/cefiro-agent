package commandstream

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A lane admits a result while it holds fewer than maxPendingDeliveries
// entries and fewer than maxPendingDeliveryBytes serialized bytes. It never
// refuses a result for size: fitTransport keeps each one below 16 MiB, so the
// lane retains at most the byte budget plus one result. A full lane leaves the
// next results waiting in their producer's queue until an entry leaves.
const maxPendingDeliveries = 16
const maxPendingDeliveryBytes = 64 << 20

// maxResultRetryWindow is the longest a result is retried, and the longest the
// scheduler sleeps with nothing to do. It is also the cap on the retry budget a
// command is received with (localResultDeadline): the two must agree.
const maxResultRetryWindow = 5 * time.Minute

type pendingDelivery struct {
	result   *v1.CommandResult
	deadline time.Time
	next     time.Time
	attempts int
	bytes    int
}

type deliveryCompletion struct {
	pending *pendingDelivery
	err     error
}

// Slots bound individual attempts, not entire retry lifetimes. A failed owner
// releases its slot during backoff so unrelated results can still be delivered.
// Each lane also bounds retained entries and bytes by closing admission. The
// caller owns this loop and shutdown waits for all admitted attempts to leave.
func (l *resultLanes) scheduleDeliveries(parent context.Context, input <-chan outgoingResult, concurrency int) {
	ctx, cancel := context.WithCancel(parent)
	var workers sync.WaitGroup
	completed := make(chan deliveryCompletion, concurrency)
	lane := deliveryLane{lanes: l, concurrency: concurrency}
	// Results still held at stop never reach the API: count each one.
	defer func() { cancel(); workers.Wait(); lane.abandon(completed) }()
	for ctx.Err() == nil {
		next := lane.dispatch(ctx, &workers, completed)
		admission := input
		if len(lane.waiting)+lane.active >= maxPendingDeliveries || lane.retainedBytes >= maxPendingDeliveryBytes {
			admission = nil
		}
		timer := time.NewTimer(max(0, time.Until(next)))
		select {
		case <-ctx.Done():
		case <-timer.C:
		case out, ok := <-admission:
			if !ok {
				timer.Stop()
				return
			}
			lane.admit(out)
		case got := <-completed:
			lane.complete(got)
		}
		timer.Stop()
	}
}

// retryDelivery reports whether a failed attempt is tried again before the
// deadline. A result without a delivery ID goes over the stream: only a send
// that raced a reconnect is retried, at most three attempts in all.
func retryDelivery(p *pendingDelivery, err error) bool {
	if p.result.ResultDeliveryId == "" {
		return p.attempts < 3 && streamutil.IsExpectedDisconnect(err)
	}
	// ResourceExhausted is the API's size limit: the same bytes fail again.
	switch status.Code(err) {
	case codes.InvalidArgument, codes.PermissionDenied, codes.ResourceExhausted:
		return false
	}
	return true
}

// maxResultTransportBytes is the largest result the API accepts: its gRPC
// receive limit (GRPC_MAX_RECEIVE_MESSAGE_SIZE, 16 MiB by default) minus
// headroom for framing. A larger result can never be delivered, however often
// it is retried.
const maxResultTransportBytes = 16<<20 - 64<<10

// fitTransport replaces a result the API cannot receive with an error that
// keeps its command and delivery identity, so the waiter gets an answer
// instead of a timeout. The flag is cleared: the error claims nothing.
func fitTransport(result *v1.CommandResult) (*v1.CommandResult, int) {
	size := proto.Size(result)
	if size <= maxResultTransportBytes {
		return result, size
	}
	replaced := &v1.CommandResult{
		CommandId:               result.CommandId,
		ResultDeliveryId:        result.ResultDeliveryId,
		ResultDeadlineUnixMilli: result.ResultDeadlineUnixMilli,
		Payload: &v1.CommandResult_ErrorResponse{ErrorResponse: &v1.ErrorResponse{
			Error: fmt.Sprintf("result of %d bytes exceeds transport limit of %d bytes; the command ran, verify its outcome before retrying", size, maxResultTransportBytes),
		}},
	}
	return replaced, proto.Size(replaced)
}

// abandon counts every result the lane still holds when the scheduler stops:
// waiting entries and attempts that ended without a receipt. Called after
// every worker has returned.
func (lane *deliveryLane) abandon(completed <-chan deliveryCompletion) {
	for drained := false; !drained; {
		select {
		case got := <-completed:
			if got.err != nil {
				lane.lanes.logUndelivered(got.pending.result, got.err, "stopping")
			}
		default:
			drained = true
		}
	}
	for _, p := range lane.waiting {
		lane.lanes.logUndelivered(p.result, context.Canceled, "stopping")
	}
	lane.waiting = nil
}

// Only the scheduler goroutine owns lane state; workers report through completed.
type deliveryLane struct {
	lanes                 *resultLanes
	concurrency           int
	waiting               []*pendingDelivery
	active, retainedBytes int
}

func (lane *deliveryLane) dispatch(ctx context.Context, workers *sync.WaitGroup, completed chan<- deliveryCompletion) time.Time {
	now := time.Now()
	next := now.Add(maxResultRetryWindow)
	for i := 0; i < len(lane.waiting); {
		p := lane.waiting[i]
		if !now.Before(p.deadline) {
			lane.retainedBytes -= p.bytes
			lane.lanes.logUndelivered(p.result, context.DeadlineExceeded, "delivery_failed")
			lane.waiting = slices.Delete(lane.waiting, i, i+1)
			continue
		}
		if lane.active < lane.concurrency && !now.Before(p.next) {
			lane.waiting = slices.Delete(lane.waiting, i, i+1)
			lane.active++
			workers.Add(1)
			go func() {
				defer workers.Done()
				completed <- deliveryCompletion{p, lane.lanes.attemptDelivery(ctx, p)}
			}()
			continue
		}
		next = minTime(next, p.deadline)
		if lane.active < lane.concurrency {
			next = minTime(next, p.next)
		}
		i++
	}
	return next
}

// admit takes a result into the lane. A result with a delivery ID is retried
// until the local result deadline of its command, at most 5 minutes: the
// monotonic deadline the command was received with, so a step of the node's
// clock neither drops a fresh result nor extends an old one. Only a result
// whose command had no local deadline falls back to the wall-clock value it
// carries.
func (lane *deliveryLane) admit(out outgoingResult) {
	if out.releaseBudget != nil {
		defer out.releaseBudget()
	}
	if out.result == nil {
		return
	}
	result, size := fitTransport(out.result)
	now := time.Now()
	deadline := now.Add(resultSendTimeout)
	if result.ResultDeliveryId != "" {
		local := out.deadline
		if local.IsZero() && result.ResultDeadlineUnixMilli > 0 {
			local = time.UnixMilli(result.ResultDeadlineUnixMilli)
		}
		// A result that carries no deadline at all (a delivery ID without one)
		// keeps the window of a result without a delivery ID instead of a
		// deadline in 1970 that would drop it unsent.
		if !local.IsZero() {
			deadline = minTime(local, now.Add(maxResultRetryWindow))
		}
	}
	lane.waiting = append(lane.waiting, &pendingDelivery{result: result, deadline: deadline, bytes: size})
	lane.retainedBytes += size
}

// deliveryRetryBackoff paces a result's redelivery: 1s doubling to 5s.
var deliveryRetryBackoff = retry.Backoff{Initial: time.Second, Max: 5 * time.Second, Multiplier: 2}

func (lane *deliveryLane) complete(got deliveryCompletion) {
	lane.active--
	p := got.pending
	p.attempts++
	if got.err == nil || !retryDelivery(p, got.err) || !time.Now().Before(p.deadline) {
		lane.retainedBytes -= p.bytes
		if got.err != nil {
			lane.lanes.logUndelivered(p.result, got.err, "delivery_failed")
		}
	} else {
		p.next = time.Now().Add(retry.JitterDelay(deliveryRetryBackoff.Step(p.attempts)))
		lane.waiting = append(lane.waiting, p)
	}
}

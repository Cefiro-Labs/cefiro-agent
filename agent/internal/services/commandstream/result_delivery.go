package commandstream

import (
	"context"
	"fmt"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"google.golang.org/protobuf/proto"
)

// receivedCommand is a command as the stream reader received it, with its
// local result deadline: time.Now() on receipt plus the budget. A time.Time
// read from time.Now() keeps Go's monotonic reading, so inside the process the
// deadline does not move when the node's clock steps. The command's
// result_deadline_unix_milli carries the same deadline as wall-clock
// milliseconds for the wire; time.UnixMilli drops the monotonic reading, so
// that copy only ever compares on the wall clock. deadline is zero when the
// command has no local deadline (no delivery ID or no budget).
type receivedCommand struct {
	cmd      *v1.Command
	deadline time.Time
}

// outgoingResult is a result on its way to a delivery lane, with the local
// result deadline of the command it answers (zero when it has none).
type outgoingResult struct {
	result        *v1.CommandResult
	deadline      time.Time
	releaseBudget func() // processor results only; the queue's single consumer releases them
}

// Start the budget on receipt, before command queueing/execution. API time is
// not authoritative for the clock in the customer's cluster. Keeping this local
// deadline on queued results also prevents a long outage restarting a fresh
// retry window for every old result in the queue.
func localResultDeadline(command *v1.Command) receivedCommand {
	if command.ResultDeliveryId == "" || command.ResultRetryBudgetMillis <= 0 {
		return receivedCommand{cmd: command}
	}
	command = proto.Clone(command).(*v1.Command)
	budget := time.Duration(min(command.ResultRetryBudgetMillis, int64(maxResultRetryWindow/time.Millisecond))) * time.Millisecond
	deadline := time.Now().Add(budget)
	command.ResultDeadlineUnixMilli = deadline.UnixMilli()
	return receivedCommand{cmd: command, deadline: deadline}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// submit makes one SubmitCommandResult attempt for a result with a delivery
// ID, within 10 s; the result lanes call it (resultPort). The connection
// authenticates the call (saas.Dial), the token included: a token the API
// refuses is dropped there, so the next attempt renews.
func (sm *StreamManager) submit(ctx context.Context, result *v1.CommandResult) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	receipt, err := sm.client.SubmitCommandResult(ctx, result)
	if err != nil {
		return err
	}
	if receipt.GetDeliveryId() != result.ResultDeliveryId {
		return fmt.Errorf("mismatched command result receipt")
	}
	return nil
}

package commandstream

import (
	"context"
	"fmt"
	"log/slog"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// resultPort is what the result lanes need from the command stream: a send on
// the stream, for a result without a delivery ID and for telemetry, and one
// SubmitCommandResult attempt, for a result with one. StreamManager
// implements it; its send keeps the stream's single serialized send turn.
type resultPort interface {
	send(ctx context.Context, result *v1.CommandResult) error
	submit(ctx context.Context, result *v1.CommandResult) error
}

// resultLanes deliver what the agent sends besides heartbeats and the opening
// handshake: the processor's command results, the stream reader's control
// replies and telemetry, each on its own lane. A delivery lane replaces a
// result the API cannot receive, counts every result it gives up on and
// never holds the others behind a slow one; telemetry never waits for either
// delivery lane. The stream reader decides what a full control queue means
// for the stream; the lanes only drain it.
type resultLanes struct {
	port         resultPort
	logger       *slog.Logger
	errorHandler *agenterrors.ErrorHandler

	// results are the processor's command results, control the reader's
	// replies (pongs, saturation and half-close answers, acknowledgments of a
	// retired generation's shutdown) and telemetry the drop-oldest lane for
	// scraped metrics and nodefs; a nil telemetry lane is never picked.
	results   <-chan outgoingResult
	control   <-chan outgoingResult
	telemetry <-chan *v1.CommandResult
}

// start launches the lanes until ctx ends: four attempts at a time for the
// processor's results, two reserved for control replies, and the telemetry
// lane. wg counts them, so the service's StopContext waits for every admitted attempt.
func (l *resultLanes) start(ctx context.Context, wg *background.Group) {
	goTracked(wg, func() { l.scheduleDeliveries(ctx, l.results, 4) })
	goTracked(wg, func() { l.scheduleDeliveries(ctx, l.control, 2) })
	goTracked(wg, func() { l.sendTelemetry(ctx) })
}

// attemptDelivery makes one delivery attempt within the result's deadline: a
// result with a delivery ID over SubmitCommandResult, any other over the
// stream. A panic in the attempt is recovered as its error.
func (l *resultLanes) attemptDelivery(parent context.Context, p *pendingDelivery) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			l.errorHandler.HandlePanic(parent, recovered, "stream_manager", "result_delivery")
			err = fmt.Errorf("result delivery panic: %v", recovered)
		}
	}()
	ctx, cancel := context.WithDeadline(parent, p.deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.result.ResultDeliveryId != "" {
		return l.port.submit(ctx, p.result)
	}
	return l.port.send(ctx, p.result)
}

// logUndelivered logs and counts a result that will never reach the API, by
// reason, in cefiro_storage_agent_data_dropped_total{subsystem="command"}.
func (l *resultLanes) logUndelivered(result *v1.CommandResult, err error, reason string) {
	l.logger.Warn("Command result receipt unavailable; outcome may require reconciliation", "command_id", result.CommandId, "reason", reason, "error", err)
	metrics.CountDrop(metrics.DropCommand, reason)
}

// Telemetry never waits for a result owner or for result admission capacity.
func (l *resultLanes) sendTelemetry(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case result := <-l.telemetry:
			if result == nil {
				continue
			}
			if err := l.port.send(ctx, result); err != nil {
				metrics.LogDrop(l.logger, metrics.DropTelemetry, "send_failed", "Telemetry send failed, dropping batch", "error", err)
			}
		}
	}
}

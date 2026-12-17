package reporting

import (
	"context"
	"errors"
	"log/slog"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"google.golang.org/grpc/status"
)

// StreamErrorCallback is called when a fatal stream error occurs
type StreamErrorCallback func(error)

// ResponseHandler handles responses from the gRPC stream
type ResponseHandler struct {
	onResponse    func(*v1.ChangeResponse)
	logger        *slog.Logger
	errorHandler  *agenterrors.ErrorHandler
	onStreamError StreamErrorCallback
	// streamEnding reports that the ordered shutdown half-closed the stream
	// (streamutil.Manager.End): its end is the shutdown's, not a disconnect.
	streamEnding func() bool
}

// NewResponseHandler creates a new response handler
func NewResponseHandler(logger *slog.Logger, errorHandler *agenterrors.ErrorHandler) *ResponseHandler {
	return &ResponseHandler{
		logger:       logger,
		errorHandler: errorHandler,
	}
}

// SetStreamErrorCallback sets the callback to be invoked on fatal stream errors
func (rh *ResponseHandler) SetStreamErrorCallback(callback StreamErrorCallback) {
	rh.onStreamError = callback
}

// errResponseReaderPanic is the stream error a recovered panic in the receive
// loop reports.
var errResponseReaderPanic = errors.New("ReportChanges response reader panicked")

// HandleResponses listens for and processes responses from the server, then
// hands a failure of its generation to the reconnector. A recovered panic in
// the receive loop is such a failure: returning quietly left the stream open,
// kept alive by the send worker, with nobody reading the API's acknowledgements.
func (rh *ResponseHandler) HandleResponses(ctx context.Context, stream v1.AgentCommand_ReportChangesClient) {
	defer rh.errorHandler.RecoverPanic(ctx, "reporting", "handleResponses")
	err := rh.receiveResponses(ctx, stream)
	// A cancelled context means this handler's generation is already retired —
	// the service is shutting down, or its run was retired and closed the
	// stream on purpose. Exit quietly, exactly like SendWorker's supersession
	// branch: triggering a reconnect for a retired generation would race the
	// current owner of the stream into a second ReportChanges stream.
	if err == nil || ctx.Err() != nil {
		return
	}
	// Trigger reconnection on any stream error
	if rh.onStreamError != nil {
		rh.onStreamError(err)
	}
}

// receiveResponses processes responses until ctx ends (nil) or the stream
// fails (its error). A recovered panic returns errResponseReaderPanic.
func (rh *ResponseHandler) receiveResponses(ctx context.Context, stream v1.AgentCommand_ReportChangesClient) (streamErr error) { // NOSONAR -- explicit orchestration and fail-closed branches preserve this workflow's invariants.
	streamErr = errResponseReaderPanic // kept only when the loop panics
	defer rh.errorHandler.RecoverPanic(ctx, "reporting", "handleResponses")

	rh.logger.Info("Starting response handler goroutine")

	for {
		select {
		case <-ctx.Done():
			rh.logger.Info("Response handler stopping due to context cancellation")
			return nil
		default:
			// Try to receive a response
			response, err := stream.Recv()
			if err != nil && rh.streamEnding != nil && rh.streamEnding() {
				rh.logger.Info("ReportChanges stream ended for shutdown")
				return nil
			}
			if err != nil {
				// CommandStream and ReportChanges multiplex over one persistent
				// ClientConn, so a single conn blip (server restart, rolling
				// deploy, idle LB cutoff) surfaces here as code = Unavailable
				// ("error reading from server: EOF") — NOT a raw io.EOF. These are
				// ordinary, self-healing reconnects: log them at WARN, not ERROR.
				switch {
				case agentwire.IsRenewalRequired(err):
					rh.logger.Info("ReportChanges stream renewal requested by the API, reopening", "error", err)
				case streamutil.IsExpectedDisconnect(err):
					rh.logger.Warn("ReportChanges stream closed/unavailable, reconnecting", "error", err, "code", status.Code(err).String())
				default:
					rh.logger.Error("Error receiving response from stream", "error", err)
				}
				if ctx.Err() != nil {
					rh.logger.Info("Response handler superseded; exiting without reconnecting", "error", err)
					return nil
				}
				return err
			}

			// Process only this live stream generation.
			if ctx.Err() != nil {
				return nil
			}
			if response != nil {
				rh.processResponse(response)
			}
		}
	}
}

// processResponse processes a single response from the server
func (rh *ResponseHandler) processResponse(response *v1.ChangeResponse) {
	if response == nil {
		return
	}

	if rh.onResponse != nil {
		rh.onResponse(response)
	}
	rh.logger.Debug("Received response from server",
		"status", response.Status,
		"message", response.Message)

	// Handle different response types. The capabilities never reach here:
	// the API sends them once, and the opening (acceptReportProtocol) reads
	// them before this reader starts.
	switch response.Status {
	case agentwire.StatusPolicyRejected:
		// A new agent is refused dozens of times in its first second, while
		// its organization's capacity census arrives; the catch-up sends the
		// state again (agent-kinds-and-outbox criteria 64 and 68).
		metrics.LogDrop(rh.logger, metrics.DropReporting, "policy_rejected", "Report excluded by subscription policy, not persisted; the catch-up sends it again", "message", response.Message)
	case agentwire.StatusAck:
		rh.logger.Debug("Changes acknowledged by server", "message", response.Message)
	case agentwire.StatusRejected:
		// The send worker fails the report's send with this reason and logs
		// it at Error (docs/specs/agent-kinds-and-outbox.md, criterion 22).
		rh.logger.Debug("Report rejected by the API as permanently invalid", "message", response.Message)
	default:
		rh.logger.Warn("Received unknown response status",
			"status", response.Status,
			"message", response.Message)
	}
}

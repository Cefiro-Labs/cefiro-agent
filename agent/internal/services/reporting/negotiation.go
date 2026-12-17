package reporting

import (
	"context"
	"slices"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/pginventory"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// negotiateReport waits for the API's answer to the opening before the send
// worker is admitted: every supported API sends its report-v2 capabilities
// right after the lease, before any frame from the agent, so nothing is sent
// first. Any other answer is a protocol error, and silence is a failed
// opening (docs/specs/agent-kinds-and-outbox.md, criterion 43).
func (s *Service) negotiateReport(parent context.Context, stream v1.AgentCommand_ReportChangesClient) error {
	accepted := s.reconnector.AcceptanceObserver()
	ctx, cancel := context.WithTimeout(parent, s.runtime.handshakeTimeout)
	defer cancel()
	type received struct {
		response *v1.ChangeResponse
		err      error
	}
	done := make(chan received, 1)
	if !s.workers.Go(func() { response, err := stream.Recv(); done <- received{response, err} }) {
		return context.Canceled
	}
	select {
	case first := <-done:
		if first.err != nil {
			return first.err
		}
		if err := s.acceptReportProtocol(first.response); err != nil {
			return err
		}
		accepted()
		return nil
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

// acceptReportProtocol takes the API's first answer on a stream, the only
// place the negotiated state is written (applyNegotiation): the API sends its
// capabilities once, before anything else on the stream, so the response
// reader never sees them. Only report-v2 capabilities are accepted. A legacy
// acknowledgement comes from an API older than the agent supports: it is a
// protocol error, never a delivery receipt. A refused answer also turns
// raw-json-only off, so the reports converted while the stream is down carry
// both forms.
func (s *Service) acceptReportProtocol(response *v1.ChangeResponse) error {
	if response == nil {
		return status.Error(codes.Unavailable, "empty report negotiation response")
	}
	v2 := response.Status == agentwire.StatusCapabilities && slices.Contains(response.Capabilities, changewire.Capability)
	s.queueProcessor.applyNegotiation(v2, v2 && slices.Contains(response.Capabilities, resourcewire.RawJSONOnlyCapability))
	if s.pgConfirm != nil {
		s.pgConfirm(v2 && slices.Contains(response.Capabilities, pginventory.ConfirmCapability))
	}
	if v2 {
		return nil
	}
	if response.Status == agentwire.StatusCapabilities {
		return status.Error(codes.FailedPrecondition, "API did not negotiate report-v2")
	}
	return status.Errorf(codes.FailedPrecondition, "API answered the report opening with %q instead of report-v2 capabilities; it is older than this agent supports", response.Status)
}

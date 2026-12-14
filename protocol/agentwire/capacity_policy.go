package agentwire

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// CapacityProtocolHeader set to CapacityProtocolV1, on ReportChanges and
// ShipLogs, says the agent understands the subscription capacity gate's
// refusals: StatusPolicyRejected receipts and CapacityPolicyRejectedError.
// While a subscription is restricted, an agent without it gets
// FailedPrecondition instead (docs/operations/resource-limits.md).
const (
	CapacityProtocolHeader = "x-cefiro-capacity-protocol"
	CapacityProtocolV1     = "1"
)

// CapacityPolicyRejected is the whole message of the PermissionDenied status
// ShipLogs answers when the subscription excludes the batch. Agents match it
// exactly and treat it as terminal: they advance their watermarks without
// the batch being stored and pause shipping
// (docs/specs/agent-log-access.md, criteria 16 and 21).
const CapacityPolicyRejected = "capacity_policy_rejected"

// AnnouncesCapacityProtocol reports whether the incoming metadata md carries
// exactly one supported CapacityProtocolHeader value.
func AnnouncesCapacityProtocol(md metadata.MD) bool {
	values := md.Get(CapacityProtocolHeader)
	return len(values) == 1 && values[0] == CapacityProtocolV1
}

// CapacityPolicyRejectedError is ShipLogs' refusal of a batch the
// subscription excludes.
func CapacityPolicyRejectedError() error {
	return status.Error(codes.PermissionDenied, CapacityPolicyRejected)
}

// IsCapacityPolicyRejected reports whether err is CapacityPolicyRejectedError
// as a ShipLogs caller receives it.
func IsCapacityPolicyRejected(err error) bool {
	return status.Code(err) == codes.PermissionDenied && status.Convert(err).Message() == CapacityPolicyRejected
}

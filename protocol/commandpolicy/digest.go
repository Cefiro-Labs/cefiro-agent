package commandpolicy

import (
	"crypto/sha256"
	"fmt"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"google.golang.org/protobuf/proto"
)

// RequestDigest is the API's identity of a command request: the command ID and
// payload, without the fields that change between attempts of the same request.
// Trace context changes across replicas and retries; the result delivery ID,
// deadline and retry budget are stamped by the dispatch owner on every send;
// the management-policy fields are planned per send from the current policy.
//
// Every API reservation keyed by command ID (agent_command_reservations and
// capacity_reservations) compares this digest, so a reservation made before
// dispatch is found again by the dispatch itself
// (docs/specs/agent-mutation-lifecycle.md, criteria 6 and 34). The agent's
// ledger keeps its own fingerprint, which covers the policy fields.
func RequestDigest(cmd *v1.Command) ([32]byte, error) {
	canonical := proto.Clone(cmd).(*v1.Command)
	canonical.Traceparent = ""
	canonical.ResultDeliveryId = ""
	canonical.ResultDeadlineUnixMilli = 0
	canonical.ResultRetryBudgetMillis = 0
	canonical.ManagementMode = ""
	canonical.PolicyRevision = 0
	canonical.ResourceManagementModes = nil
	canonical.ManagementResourceType = ""
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(canonical)
	if err != nil {
		return [32]byte{}, fmt.Errorf("fingerprint command: %w", err)
	}
	return sha256.Sum256(encoded), nil
}

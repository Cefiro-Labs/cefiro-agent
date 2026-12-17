package handlers

// The dispatch of mirror_peering_request to the agent's mirroring executor
// (docs/specs/mirroring.md, criterion 41).

import (
	"context"
	"encoding/json"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"
)

// MirrorPeeringExecutor runs one mirror peering action. It never fails with an
// error: every refusal is in the response.
type MirrorPeeringExecutor interface {
	Execute(context.Context, *v1.MirrorPeeringRequest) *v1.MirrorPeeringResponse
}

// HandleMirrorPeering answers a mirror_peering_request under the command's ID.
func HandleMirrorPeering(ctx context.Context, id string, req *v1.MirrorPeeringRequest, executor MirrorPeeringExecutor) *v1.CommandResult {
	var r *v1.MirrorPeeringResponse
	if executor == nil {
		const message = "Mirror peering is unavailable; upgrade the agent and enable mirroring.peering in its chart"
		out, _ := json.Marshal(mirroring.PeeringResult{Protocol: mirroring.Protocol, Action: req.GetAction(), PairingID: req.GetPairingId(),
			Code: mirroring.CodeNotConfigured, Message: message})
		r = &v1.MirrorPeeringResponse{Error: message, NotStarted: true, JsonOutput: string(out)}
	} else {
		r = executor.Execute(ctx, req)
	}
	return &v1.CommandResult{CommandId: id, Payload: &v1.CommandResult_MirrorPeeringResponse{MirrorPeeringResponse: r}}
}

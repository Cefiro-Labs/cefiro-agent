package handlers

// The dispatch of mirror_failover_request to the agent's failover executor
// (docs/specs/mirroring-failover.md, criteria 2 and 35).

import (
	"context"
	"encoding/json"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"
)

// MirrorFailoverExecutor runs one mirror failover action. It never fails with an
// error: every refusal is in the response.
type MirrorFailoverExecutor interface {
	Execute(context.Context, *v1.MirrorFailoverRequest) *v1.MirrorFailoverResponse
}

// HandleMirrorFailover answers a mirror_failover_request under the command's ID.
func HandleMirrorFailover(ctx context.Context, id string, req *v1.MirrorFailoverRequest, executor MirrorFailoverExecutor) *v1.CommandResult {
	var r *v1.MirrorFailoverResponse
	if executor == nil {
		const message = "Mirror failover is unavailable; upgrade the agent and enable mirroring.failover in its chart"
		out, _ := json.Marshal(failover.Result{Protocol: failover.Protocol, Action: req.GetAction(), RunID: req.GetRunId(),
			Code: failover.CodeNotConfigured, Message: message})
		r = &v1.MirrorFailoverResponse{Error: message, NotStarted: true, JsonOutput: string(out)}
	} else {
		r = executor.Execute(ctx, req)
	}
	return &v1.CommandResult{CommandId: id, Payload: &v1.CommandResult_MirrorFailoverResponse{MirrorFailoverResponse: r}}
}

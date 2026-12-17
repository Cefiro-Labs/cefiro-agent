package handlers

import (
	"context"
	"encoding/json"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
)

// NodeMaintenanceExecutor runs one node maintenance action
// (docs/specs/node-maintenance.md).
type NodeMaintenanceExecutor interface {
	Execute(context.Context, *v1.NodeMaintenanceRequest) (*nodemaint.Status, error)
}

// HandleNodeMaintenance answers a node_maintenance_request under the command's
// ID. NotStarted is set only for the agent's own refusal that proves no write
// happened; any other failure leaves the outcome uncertain.
func HandleNodeMaintenance(ctx context.Context, id string, req *v1.NodeMaintenanceRequest, executor NodeMaintenanceExecutor) *v1.CommandResult {
	r := &v1.NodeMaintenanceResponse{}
	if executor == nil {
		r.Error = "Node maintenance is unavailable; upgrade and configure the agent"
		r.NotStarted = true
	} else {
		status, err := executor.Execute(ctx, req)
		if err != nil {
			r.Error = err.Error()
			r.NotStarted = nodemaint.NotStarted(err)
		} else {
			data, err := json.Marshal(status)
			if err != nil {
				r.Error = "Cannot encode maintenance status"
			} else {
				r.JsonOutput = string(data)
			}
		}
	}
	return &v1.CommandResult{CommandId: id, Payload: &v1.CommandResult_NodeMaintenanceResponse{NodeMaintenanceResponse: r}}
}

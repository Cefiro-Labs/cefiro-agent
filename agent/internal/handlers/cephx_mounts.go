package handlers

import (
	"context"
	"encoding/json"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
)

type MountMaintenanceExecutor interface {
	Execute(context.Context, *v1.CephxMountMaintenanceRequest) (*cephx.MountMaintenance, error)
}

func HandleMountMaintenance(ctx context.Context, id string, req *v1.CephxMountMaintenanceRequest, executor MountMaintenanceExecutor) *v1.CommandResult {
	r := &v1.CephxMountMaintenanceResponse{}
	if executor == nil {
		r.Error = "Mount maintenance is unavailable; upgrade and configure the agent"
	} else {
		state, err := executor.Execute(ctx, req)
		if err != nil {
			r.Error = err.Error()
			r.NotStarted = cephx.MaintenanceNotStarted(err)
		} else {
			data, err := json.Marshal(state)
			if err != nil {
				r.Error = "Cannot encode maintenance status"
			} else {
				r.JsonOutput = string(data)
			}
		}
	}
	return &v1.CommandResult{CommandId: id, Payload: &v1.CommandResult_CephxMountMaintenanceResponse{CephxMountMaintenanceResponse: r}}
}

package commandstream

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"context"
	"github.com/stretchr/testify/require"
	"log/slog"
	"testing"
)

type mountStatusExecutor struct {
	request *v1.CephxMountMaintenanceRequest
}

func (e *mountStatusExecutor) Execute(_ context.Context, req *v1.CephxMountMaintenanceRequest) (*cephx.MountMaintenance, error) {
	e.request = req
	return &cephx.MountMaintenance{Protocol: 1, Phase: "preflight"}, nil
}

// retiredMountCapability was advertised beside the last-operation one, but
// no API ever read it: the API sends mount maintenance without probing.
const retiredMountCapability = "cephx-mount-maintenance-v1"

func TestMountCapabilityAndDispatchRequireConfiguredExecutor(t *testing.T) {
	d := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	caps := &v1.Command{Id: "capabilities", Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
	require.NotContains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, cephx.MountMaintenanceLastOperationCapability)
	executor := &mountStatusExecutor{}
	d.mountMaintenance = executor
	// Criterion 37: a fresh plan names the journal it stands in for.
	require.Contains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, cephx.MountMaintenanceLastOperationCapability)
	require.NotContains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, retiredMountCapability)
	req := &v1.CephxMountMaintenanceRequest{Action: "status", Namespace: "rook", ClusterName: "ceph"}
	result := d.Dispatch(&v1.Command{Id: "status", Payload: &v1.Command_CephxMountMaintenanceRequest{CephxMountMaintenanceRequest: req}})
	require.Same(t, req, executor.request)
	require.Equal(t, "status", result.CommandId)
	require.Contains(t, result.GetCephxMountMaintenanceResponse().JsonOutput, `"phase":"preflight"`)
}

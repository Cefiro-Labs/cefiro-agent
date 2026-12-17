package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
)

type maintenanceExecutorFunc func(context.Context, *v1.CephxMountMaintenanceRequest) (*cephx.MountMaintenance, error)

func (f maintenanceExecutorFunc) Execute(ctx context.Context, req *v1.CephxMountMaintenanceRequest) (*cephx.MountMaintenance, error) {
	return f(ctx, req)
}

func TestMountMaintenanceCommandPreservesCorrelationAndUncertainty(t *testing.T) {
	for _, mode := range []string{"unavailable", "failure", "not started", "success"} {
		t.Run(mode, func(t *testing.T) {
			testMountMaintenanceCommandPreservesCorrelationAndUncertaintyCase(t, mode)
		})
	}
}

func testMountMaintenanceCommandPreservesCorrelationAndUncertaintyCase(t *testing.T, mode string) {
	t.Helper()
	req := &v1.CephxMountMaintenanceRequest{Action: "start", ClusterUid: "cluster", Generation: 2}
	var executor MountMaintenanceExecutor
	state := &cephx.MountMaintenance{Protocol: 1, ClusterUID: "cluster", Phase: "draining", OperationID: "operation", Blockers: []string{}, Nodes: []cephx.MountNode{}}
	if mode != "unavailable" {
		executor = maintenanceExecutorFunc(func(ctx context.Context, got *v1.CephxMountMaintenanceRequest) (*cephx.MountMaintenance, error) {
			require.Same(t, req, got)
			require.NoError(t, ctx.Err())
			if mode == "failure" {
				return nil, errors.New("connection lost")
			}
			if mode == "not started" {
				return nil, fmt.Errorf("rejected: %w", &cephx.MaintenanceError{Message: "stale review", NotStarted: true})
			}
			return state, nil
		})
	}
	result := HandleMountMaintenance(context.Background(), "command", req, executor)
	require.Equal(t, "command", result.CommandId)
	response := result.GetCephxMountMaintenanceResponse()
	require.NotNil(t, response)
	require.Equal(t, mode == "not started", response.NotStarted)
	if mode == "success" {
		require.Empty(t, response.Error)
		var decoded cephx.MountMaintenance
		require.NoError(t, json.Unmarshal([]byte(response.JsonOutput), &decoded))
		require.Equal(t, *state, decoded)
	} else {
		require.NotEmpty(t, response.Error)
		require.Empty(t, response.JsonOutput)
	}
}

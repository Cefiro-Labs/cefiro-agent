package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
)

type nodeMaintenanceExecutorFunc func(context.Context, *v1.NodeMaintenanceRequest) (*nodemaint.Status, error)

func (f nodeMaintenanceExecutorFunc) Execute(ctx context.Context, req *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
	return f(ctx, req)
}

// Criteria 24 and 32 of node maintenance: the answer keeps the command's ID,
// and NotStarted is set only for the agent's own refusal that proves no write
// happened, never for any other failure.
func TestNodeMaintenanceCommandKeepsTheCommandIDAndTheNotStartedFlag(t *testing.T) {
	status := &nodemaint.Status{Protocol: 1, ClusterUID: "cluster", Phase: nodemaint.PhaseDraining, OperationID: "operation",
		Blockers: []string{}, Notes: []string{}, Daemons: []nodemaint.Daemon{}, Groups: []nodemaint.PodGroup{}, Staying: []nodemaint.PodRef{}, Missing: []string{}}
	for _, tc := range []struct {
		name       string
		executor   NodeMaintenanceExecutor
		notStarted bool
		failed     bool
	}{
		{name: "no executor", failed: true, notStarted: true},
		{name: "failure", failed: true, executor: nodeMaintenanceExecutorFunc(func(context.Context, *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
			return nil, errors.New("connection lost")
		})},
		{name: "plain error wrapping nothing", failed: true, executor: nodeMaintenanceExecutorFunc(func(context.Context, *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
			return nil, fmt.Errorf("checkpoint lost: %w", errors.New("boom"))
		})},
		{name: "not started", failed: true, notStarted: true, executor: nodeMaintenanceExecutorFunc(func(context.Context, *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
			return nil, fmt.Errorf("rejected: %w", &nodemaint.Error{Message: "stale review", NotStarted: true})
		})},
		{name: "refusal that is not proven not started", failed: true, executor: nodeMaintenanceExecutorFunc(func(context.Context, *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
			return nil, &nodemaint.Error{Message: "checkpoint failed after the cordon"}
		})},
		{name: "success", executor: nodeMaintenanceExecutorFunc(func(context.Context, *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
			return status, nil
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &v1.NodeMaintenanceRequest{Action: nodemaint.ActionStart, Node: "node-a"}
			result := HandleNodeMaintenance(context.Background(), "command", req, tc.executor)
			require.Equal(t, "command", result.CommandId)
			response := result.GetNodeMaintenanceResponse()
			require.NotNil(t, response)
			require.Equal(t, tc.notStarted, response.NotStarted)
			if tc.failed {
				require.NotEmpty(t, response.Error)
				require.Empty(t, response.JsonOutput)
				return
			}
			require.Empty(t, response.Error)
			var decoded nodemaint.Status
			require.NoError(t, json.Unmarshal([]byte(response.JsonOutput), &decoded))
			require.Equal(t, *status, decoded)
		})
	}
}

func TestMonitorQuorumRequiresCephToConfirmTheVoterMayStop(t *testing.T) {
	facts := nodemaint.CephFacts{MonMap: []string{"a", "b", "c"}, Quorum: []string{"a", "b", "c"}}
	const message = "Ceph did not confirm mon.a is safe to stop"
	require.Equal(t, message, monitorStopRefusal(facts, "a"))
	facts.MonOkToStop = &nodemaint.Verdict{OK: false}
	require.Equal(t, message, monitorStopRefusal(facts, "a"))
	facts.MonOkToStop.OK = true
	require.Empty(t, monitorStopRefusal(facts, "a"))
}

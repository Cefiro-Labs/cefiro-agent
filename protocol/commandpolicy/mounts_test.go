package commandpolicy

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestMountMaintenanceChecksEveryAffectedPolicyScope(t *testing.T) {
	cmd := &v1.Command{ManagementMode: "advanced", ResourceManagementModes: map[string]string{}, ManagementResourceType: "ceph_clusters", Payload: &v1.Command_CephxMountMaintenanceRequest{CephxMountMaintenanceRequest: &v1.CephxMountMaintenanceRequest{Action: "step"}}}
	for _, r := range ResourceTypes() {
		cmd.ResourceManagementModes[r] = "imperative"
	}
	require.Equal(t, Kubernetes, Classify(cmd))
	require.True(t, AllowsCommand(cmd))
	for _, r := range []string{"ceph_clusters", "volumes", "other_resources"} {
		cmd.ResourceManagementModes[r] = "gitops"
		require.False(t, AllowsCommand(cmd), r)
		cmd.ResourceManagementModes[r] = "imperative"
	}
	cmd.GetCephxMountMaintenanceRequest().Action = "status"
	require.Equal(t, Read, Classify(cmd))
	// The API never sent "plan"; like any action but status it classifies as
	// a Kubernetes effect, the safe side.
	for _, action := range []string{"plan", "approve", ""} {
		cmd.GetCephxMountMaintenanceRequest().Action = action
		require.Equal(t, Kubernetes, Classify(cmd), action)
	}
}

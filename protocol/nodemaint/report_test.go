package nodemaint

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fullNode() map[string]any {
	var obj map[string]any
	if err := json.Unmarshal([]byte(`{
  "apiVersion": "v1", "kind": "Node",
  "metadata": {
    "name": "worker-1", "uid": "u-1", "resourceVersion": "42", "creationTimestamp": "2026-11-17T19:00:00Z",
    "labels": {"kubernetes.io/hostname": "worker-1.lab", "topology.kubernetes.io/zone": "a", "node-role.kubernetes.io/worker": ""},
    "annotations": {"cefiro.io/node-maintenance": "op-1", "cefiro.io/node-maintenance-since": "2026-11-17T19:15:29Z",
      "cefiro.io/cephx-mount-maintenance": "op-2", "node.alpha.kubernetes.io/ttl": "0", "csi.volume.kubernetes.io/nodeid": "{}"},
    "managedFields": [{"manager": "kubelet"}]
  },
  "spec": {"unschedulable": true, "podCIDR": "10.42.1.0/24", "providerID": "talos://worker-1",
    "taints": [{"key": "node.kubernetes.io/unschedulable", "effect": "NoSchedule"}]},
  "status": {
    "addresses": [{"type": "InternalIP", "address": "192.0.2.10"}],
    "capacity": {"cpu": "4"}, "images": [{"names": ["registry.example/app:1"]}],
    "nodeInfo": {"kernelVersion": "6.12", "osImage": "Talos"},
    "conditions": [
      {"type": "MemoryPressure", "status": "False"},
      {"type": "Ready", "status": "True", "reason": "KubeletReady", "lastHeartbeatTime": "2026-11-17T19:16:00Z", "message": "kubelet is posting ready status"}
    ]
  }
}`), &obj); err != nil {
		panic(err)
	}
	return obj
}

// Spec: node-maintenance criterion 42; agent-data-scope criterion 34.
func TestReportedNodeKeepsOnlyTheMaintenanceFields(t *testing.T) {
	obj := fullNode()
	got := ReportedNode(obj)
	want := map[string]any{
		"apiVersion": "v1", "kind": "Node",
		"metadata": map[string]any{
			"name": "worker-1", "uid": "u-1", "resourceVersion": "42",
			"labels": map[string]any{HostnameLabel: "worker-1.lab"},
			"annotations": map[string]any{
				MarkerAnnotation: "op-1", SinceAnnotation: "2026-11-17T19:15:29Z", MountMarkerAnnotation: "op-2",
			},
		},
		"spec":   map[string]any{"unschedulable": true},
		"status": map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}},
	}
	assert.Equal(t, want, got)

	// The source is untouched and the result shares nothing with it.
	require.Equal(t, fullNode(), obj)
	got["metadata"].(map[string]any)["labels"].(map[string]any)[HostnameLabel] = "changed"
	assert.Equal(t, "worker-1.lab", obj["metadata"].(map[string]any)["labels"].(map[string]any)[HostnameLabel])
}

// Spec: node-maintenance criterion 42. A Node without a marker, a cordon or a
// Ready condition reports none of them, never an empty or false value.
func TestReportedNodeOmitsWhatTheNodeDoesNotCarry(t *testing.T) {
	obj := map[string]any{
		"apiVersion": "v1", "kind": "Node",
		"metadata": map[string]any{"name": "worker-2", "annotations": map[string]any{"other": "x"}},
		"spec":     map[string]any{"unschedulable": false},
		"status":   map[string]any{"conditions": []any{map[string]any{"type": "DiskPressure", "status": "False"}}},
	}
	assert.Equal(t, map[string]any{"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{"name": "worker-2"}}, ReportedNode(obj))
	assert.Equal(t, map[string]any{"apiVersion": "v1", "kind": "Node", "metadata": map[string]any{}}, ReportedNode(map[string]any{}))
}

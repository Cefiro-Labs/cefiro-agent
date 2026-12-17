package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

var nodeGVK = schema.GroupVersionKind{Version: "v1", Kind: "Node"}

// markedNode is a Node in node maintenance as the apiserver serves it: the
// marker, a cordon, and fields that must never leave the cluster.
func markedNode(name string) unstructured.Unstructured {
	return unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "Node",
		"metadata": map[string]interface{}{
			"name": name, "uid": "uid-" + name, "resourceVersion": "7",
			"labels": map[string]interface{}{"kubernetes.io/hostname": name, "topology.kubernetes.io/zone": "a"},
			"annotations": map[string]interface{}{
				nodemaint.MarkerAnnotation: "op-1", nodemaint.SinceAnnotation: "2026-11-17T19:15:29Z",
				"node.alpha.kubernetes.io/ttl": "0",
			},
			"managedFields": []interface{}{map[string]interface{}{"manager": "kubelet"}},
		},
		"spec": map[string]interface{}{"unschedulable": true, "podCIDR": "10.42.1.0/24"},
		"status": map[string]interface{}{
			"addresses":  []interface{}{map[string]interface{}{"type": "InternalIP", "address": "192.0.2.10"}},
			"images":     []interface{}{map[string]interface{}{"names": []interface{}{"registry.example/app:1"}}},
			"conditions": []interface{}{map[string]interface{}{"type": "Ready", "status": "True", "message": "kubelet is posting ready status"}},
		},
	}}
}

// wantNodeReport is the document every path reports for markedNode(name).
func wantNodeReport(name string) map[string]interface{} {
	return map[string]interface{}{
		"apiVersion": "v1", "kind": "Node",
		"metadata": map[string]interface{}{
			"name": name, "uid": "uid-" + name, "resourceVersion": "7",
			"labels": map[string]interface{}{"kubernetes.io/hostname": name},
			"annotations": map[string]interface{}{
				nodemaint.MarkerAnnotation: "op-1", nodemaint.SinceAnnotation: "2026-11-17T19:15:29Z",
			},
		},
		"spec":    map[string]interface{}{"unschedulable": true},
		"status":  map[string]interface{}{"conditions": []interface{}{map[string]interface{}{"type": "Ready", "status": "True"}}},
		"_cefiro": map[string]interface{}{"helm_managed": false},
	}
}

// Spec: node-maintenance criterion 42; agent-data-scope criterion 34. The full
// scan reports every Node, cluster-scoped, reduced to its maintenance fields,
// and stays complete, so the API's sweep removes a Node that is gone.
func TestFullScanReportsEveryNodeReducedToItsMaintenanceFields(t *testing.T) {
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{"Node": {markedNode("worker-1"), markedNode("worker-2")}}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{EventSendTimeout: time.Second, ChangeBufferSize: 64})
	reported := map[string]map[string]interface{}{}
	complete := false
	scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		complete = complete || cs.Metadata.IsFinalBatch
		for _, c := range cs.Updated {
			if c.Identifier.Kind == "Node" {
				require.Empty(t, c.Identifier.Namespace)
				reported[c.Identifier.Name] = changeData(t, c)
			}
		}
		return nil
	})
	require.True(t, complete, "the scan stays complete")
	require.Equal(t, map[string]map[string]interface{}{"worker-1": wantNodeReport("worker-1"), "worker-2": wantNodeReport("worker-2")}, reported)
}

// Spec: node-maintenance criterion 42; agent-data-scope criterion 34;
// watch-events criterion 8. A watch event and the echo of the agent's own
// write (the cordon) report the same reduced document as the scan, and a
// Node's deletion ships alone, without a scan.
func TestWatchAndEchoReportANodeReducedLikeTheScan(t *testing.T) {
	d := newCatalogDiscoverer()
	markRunning(d)
	node := markedNode("worker-1")
	d.processWatchEvent(context.Background(), d.logger, nodeGVK, watch.Event{Type: watch.Modified, Object: &node}, false)
	require.True(t, d.NotifyResourcePatched(nodeGVK, &node))
	sets := drainChanges(d)
	require.Len(t, sets, 2)
	for _, cs := range sets {
		require.Len(t, cs.Updated, 1)
		require.Equal(t, "Node", cs.Updated[0].Identifier.Kind)
		require.Equal(t, wantNodeReport("worker-1"), changeData(t, cs.Updated[0]))
	}
	require.Equal(t, "op-1", node.GetAnnotations()[nodemaint.MarkerAnnotation], "the watched object is not modified")
	require.Contains(t, node.Object["status"], "addresses", "the watched object is not modified")
}

func TestIsCoreNodeIsTheCoreV1NodeOnly(t *testing.T) {
	require.True(t, isCoreNode(map[string]interface{}{"apiVersion": "v1", "kind": "Node"}))
	require.True(t, isCoreNode(map[string]interface{}{"kind": "Node"}))
	require.False(t, isCoreNode(map[string]interface{}{"apiVersion": "example.io/v1", "kind": "Node"}))
	require.False(t, isCoreNode(map[string]interface{}{"apiVersion": "v1", "kind": "Pod"}))
	require.False(t, isCoreNode(nil))
}

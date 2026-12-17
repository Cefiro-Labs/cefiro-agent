package capacity

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type capacityLister func(context.Context, schema.GroupVersionKind, kube.ListOptions) (*unstructured.UnstructuredList, error)

func (f capacityLister) ListResources(c context.Context, g schema.GroupVersionKind, o kube.ListOptions) (*unstructured.UnstructuredList, error) {
	return f(c, g, o)
}
func capacityObject(name, uid string) unstructured.Unstructured {
	return unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": name, "uid": uid}}}
}
func TestCapacityUsesPodPlacementAndPreservesUnknownOSDs(t *testing.T) {
	reader := capacityLister(func(_ context.Context, g schema.GroupVersionKind, o kube.ListOptions) (*unstructured.UnstructuredList, error) {
		require.True(t, o.SinglePage)
		list := &unstructured.UnstructuredList{}
		switch g.Kind {
		case "Namespace":
			list.Items = []unstructured.Unstructured{capacityObject("kube-system", "installation")}
		case "CephCluster":
			cl := capacityObject("ceph", "cluster")
			cl.SetNamespace("rook-ceph")
			list.Items = []unstructured.Unstructured{cl}
		case "Pod":
			require.Equal(t, "app=rook-ceph-osd", o.LabelSelector)
			p := capacityObject("osd-0", "pod")
			p.SetLabels(map[string]string{"ceph-osd-id": "0"})
			p.Object["spec"] = map[string]any{"nodeName": "actual-host"}
			list.Items = []unstructured.Unstructured{p}
		default:
			return nil, fmt.Errorf("unexpected kind %s", g.Kind)
		}
		return list, nil
	})
	// Storage reads no Node: the caller's listing comes in.
	nodeUIDs := map[string]string{"actual-host": "actual-uid", "crush-host": "logical-uid", "mon-only": "mon-uid"}
	c, e := Storage(t.Context(), reader, "rook-ceph", json.RawMessage(`{"fsid":"fsid","osds":[{"osd":0},{"osd":1}]}`), json.RawMessage(`[{"id":0,"hostname":"crush-host"}]`), time.Now(), nodeUIDs)
	require.NoError(t, e)
	require.Len(t, c.OSDs, 2)
	require.Equal(t, "actual-uid", c.OSDs[0].NodeUID)
	require.Empty(t, c.OSDs[1].NodeUID)
}
func TestCapacityRejectsPartialPagesAndMissingOSDIdentity(t *testing.T) {
	calls := 0
	reader := capacityLister(func(_ context.Context, _ schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
		calls++
		if calls > 1 {
			return nil, fmt.Errorf("page unavailable")
		}
		p := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{capacityObject("n", "uid")}}
		p.SetContinue("next")
		return p, nil
	})
	c, e := Clusters(t.Context(), reader)
	require.Error(t, e)
	require.Empty(t, c.InstallationUID)
	for _, dump := range []string{`{"fsid":"fsid"}`, `{"fsid":"fsid","osds":[{}]}`, `{"fsid":"fsid","osds":[{"osd":-1}]}`} {
		_, e = Storage(t.Context(), nil, "rook-ceph", json.RawMessage(dump), json.RawMessage(`[]`), time.Now(), nil)
		require.Error(t, e)
	}
}

// Criterion 18 (ceph-connection-and-collection): the Node census is read from the watch
// cache, and a continued page carries no resourceVersion (the apiserver
// refuses both together).
func TestCapacityNodeUIDsReadsFromTheWatchCache(t *testing.T) {
	var seen []kube.ListOptions
	reader := capacityLister(func(_ context.Context, g schema.GroupVersionKind, o kube.ListOptions) (*unstructured.UnstructuredList, error) {
		require.Equal(t, "Node", g.Kind)
		seen = append(seen, o)
		list := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{capacityObject(fmt.Sprintf("n%d", len(seen)), fmt.Sprintf("uid%d", len(seen)))}}
		if len(seen) == 1 {
			list.SetContinue("next")
		}
		return list, nil
	})
	uids, err := NodeUIDs(t.Context(), reader)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"n1": "uid1", "n2": "uid2"}, uids)
	require.Len(t, seen, 2)
	require.Equal(t, "0", seen[0].ResourceVersion)
	require.Empty(t, seen[1].ResourceVersion)
	require.Equal(t, "next", seen[1].Continue)
	require.Equal(t, "0", (&kube.ListOptions{ResourceVersion: "0"}).MetaV1ListOptions().ResourceVersion)
	require.Empty(t, (&kube.ListOptions{ResourceVersion: "0", Continue: "x"}).MetaV1ListOptions().ResourceVersion)
}

// ConfirmKindAbsent: this fake has no CRD read, so it never confirms an absence.
func (capacityLister) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	return fmt.Errorf("fake reader cannot confirm %s is absent", gvk.Kind)
}

// Criterion 7: an osd metadata entry without an id (absent or null) is nobody's
// metadata; it must not read as OSD 0 and hand OSD 0 the row's hostname.
func TestCensusIgnoresMetadataWithoutId(t *testing.T) {
	reader := capacityLister(func(_ context.Context, g schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
		list := &unstructured.UnstructuredList{}
		switch g.Kind {
		case "Namespace":
			list.Items = []unstructured.Unstructured{capacityObject("kube-system", "installation")}
		case "CephCluster":
			cl := capacityObject("ceph", "cluster")
			cl.SetNamespace("rook-ceph")
			list.Items = []unstructured.Unstructured{cl}
		}
		return list, nil
	})
	nodeUIDs := map[string]string{"x": "x-uid", "h0": "h0-uid"}
	c, e := Storage(t.Context(), reader, "rook-ceph", json.RawMessage(`{"fsid":"fsid","osds":[{"osd":0}]}`), json.RawMessage(`[{"hostname":"x"},{"id":null,"hostname":"x"},{"id":0,"hostname":"h0"}]`), time.Now(), nodeUIDs)
	require.NoError(t, e)
	require.Len(t, c.OSDs, 1)
	require.Equal(t, "h0-uid", c.OSDs[0].NodeUID, "only the entry that names OSD 0 places it")

	c, e = Storage(t.Context(), reader, "rook-ceph", json.RawMessage(`{"fsid":"fsid","osds":[{"osd":0}]}`), json.RawMessage(`[{"hostname":"x"},{"id":null,"hostname":"x"}]`), time.Now(), nodeUIDs)
	require.NoError(t, e)
	require.Empty(t, c.OSDs[0].NodeUID, "an anonymous row does not place OSD 0 without a pod")
}

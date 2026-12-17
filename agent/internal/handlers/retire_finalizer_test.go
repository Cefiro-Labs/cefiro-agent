package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"github.com/stretchr/testify/require"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// retireCluster is a small live cluster for the retirement gate: the objects
// a list answers by kind, and the patches it received.
type retireCluster struct {
	*MockResourceManager
	objects map[string][]map[string]any // by kind
	listErr map[string]error
	lists   []string
	patches []retirePatch
	deletes []retireDelete
	// patchErrs answers the patches in order: nil, or past the end, applies.
	patchErrs []error
	// onPatch runs after each patch was recorded, before it is answered.
	onPatch func()
	// metadataReads is each kind a list asked for the metadata alone.
	metadataReads []string
}

type retireDelete struct {
	gvk                  schema.GroupVersionKind
	namespace, name, uid string
	force                bool
}

func (c *retireCluster) DeleteResourceIfUID(_ context.Context, gvk schema.GroupVersionKind, namespace, name, uid, _ string, force bool) error {
	c.deletes = append(c.deletes, retireDelete{gvk: gvk, namespace: namespace, name: name, uid: uid, force: force})
	return nil
}

func (c *retireCluster) ResourceExists(context.Context, schema.GroupVersionKind, string, string) (bool, error) {
	return true, nil
}

type retirePatch struct {
	gvk             schema.GroupVersionKind
	namespace, name string
	patchType       types.PatchType
	ops             []map[string]any
}

func (c *retireCluster) ListResources(_ context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (*unstructured.UnstructuredList, error) {
	c.lists = append(c.lists, gvk.Kind+" "+options.Namespace+" "+options.LabelSelector+options.FieldSelector)
	if err := c.listErr[gvk.Kind]; err != nil {
		return nil, err
	}
	if options.MetadataOnly {
		c.metadataReads = append(c.metadataReads, gvk.Kind)
	}
	out := &unstructured.UnstructuredList{}
	for _, object := range c.objects[gvk.Kind] {
		item := unstructured.Unstructured{Object: object}
		if options.Namespace != "" && item.GetNamespace() != options.Namespace {
			continue
		}
		if options.FieldSelector != "" && options.FieldSelector != "metadata.name="+item.GetName() {
			continue
		}
		if options.LabelSelector != "" && item.GetLabels()["app"] != "rook-ceph-mon" {
			continue
		}
		out.Items = append(out.Items, item)
	}
	return out, nil
}

func (c *retireCluster) PatchResource(_ context.Context, gvk schema.GroupVersionKind, namespace, name string, data []byte, patchType types.PatchType) (*unstructured.Unstructured, error) {
	var ops []map[string]any
	if err := json.Unmarshal(data, &ops); err != nil {
		return nil, err
	}
	c.patches = append(c.patches, retirePatch{gvk: gvk, namespace: namespace, name: name, patchType: patchType, ops: ops})
	if c.onPatch != nil {
		c.onPatch()
	}
	if at := len(c.patches) - 1; at < len(c.patchErrs) && c.patchErrs[at] != nil {
		return nil, c.patchErrs[at]
	}
	if gvk.Group == "" {
		// A patched ConfigMap or Secret answers with its data, the keyring among it.
		return &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": gvk.Kind, "metadata": map[string]any{"name": name}, "data": map[string]any{"keyring": "secret"}}}, nil
	}
	return &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": name}}}, nil
}

var retireStart = time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)

func retireObject(kind, namespace, name, uid string, terminatingFor time.Duration, finalizers ...any) map[string]any {
	metadata := map[string]any{"name": name, "namespace": namespace, "uid": uid, "resourceVersion": "41", "finalizers": finalizers}
	if terminatingFor > 0 {
		metadata["deletionTimestamp"] = retireStart.Add(-terminatingFor).Format(time.RFC3339)
	}
	return map[string]any{"apiVersion": "ceph.rook.io/v1", "kind": kind, "metadata": metadata}
}

func deadCephCluster(namespace string) map[string]any {
	cluster := retireObject("CephCluster", namespace, namespace, "cluster-uid", 0, "cephcluster.ceph.rook.io")
	cluster["spec"] = map[string]any{}
	cluster["status"] = map[string]any{"ceph": map[string]any{"health": "HEALTH_ERR", "details": map[string]any{
		"error": map[string]any{"severity": "Urgent", "message": "failed to get status. . timed out: exit status 1"}}}}
	return cluster
}

func monPod(namespace, name, phase string) map[string]any {
	return map[string]any{"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": name, "namespace": namespace, "labels": map[string]any{"app": "rook-ceph-mon"}},
		"status":   map[string]any{"phase": phase}}
}

// deadClusterWithPool is a dead cluster in rook-ceph with one pool that has
// been Terminating for a minute on Rook's finalizer, behind a foreign one.
func deadClusterWithPool() *retireCluster {
	return &retireCluster{MockResourceManager: &MockResourceManager{}, objects: map[string][]map[string]any{
		"CephCluster":   {deadCephCluster("rook-ceph")},
		"CephBlockPool": {retireObject("CephBlockPool", "rook-ceph", "replicapool", "pool-uid", time.Minute, "example.com/keep", "cephblockpool.ceph.rook.io")},
		"Pod":           {monPod("rook-ceph", "rook-ceph-mon-a", "Pending")},
	}}
}

func poolRemoval() (*pb.UpdateResourceRequest, resourcepolicy.RetirementFinalizerRemoval) {
	removal := resourcepolicy.RetirementFinalizerRemoval{UID: "pool-uid", Index: 1, Finalizer: "cephblockpool.ceph.rook.io"}
	return &pb.UpdateResourceRequest{Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephBlockPool", Namespace: "rook-ceph", Name: "replicapool",
		PatchType: "json", PatchData: resourcepolicy.RetirementFinalizerPatch(removal)}, removal
}

func freezeRetireClock(t *testing.T) {
	t.Helper()
	previous := retireNow
	retireNow = func() time.Time { return retireStart }
	t.Cleanup(func() { retireNow = previous })
}

// The agent proves every precondition of a retirement finalizer removal
// itself, live; each one that does not hold refuses the patch with
// mutation_not_started and nothing is patched
// (docs/specs/cluster-retirement.md, criterion 12).
func TestRetireFinalizerRefusesUnlessTheClusterIsProvenDead(t *testing.T) {
	freezeRetireClock(t)
	healthy := func(c *retireCluster) {
		c.objects["CephCluster"][0]["status"] = map[string]any{"ceph": map[string]any{"health": "HEALTH_OK"}}
	}
	for _, tc := range []struct {
		name   string
		change func(c *retireCluster, req *pb.UpdateResourceRequest, removal *resourcepolicy.RetirementFinalizerRemoval)
		want   string
	}{
		{"the object is gone", func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			c.objects["CephBlockPool"] = nil
		}, "object_gone"},
		{"another object holds the name", func(_ *retireCluster, _ *pb.UpdateResourceRequest, removal *resourcepolicy.RetirementFinalizerRemoval) {
			removal.UID = "older-uid"
		}, "object_replaced"},
		{"the object is not being deleted", func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			delete(c.objects["CephBlockPool"][0]["metadata"].(map[string]any), "deletionTimestamp")
		}, "not_terminating"},
		{"the delete is seconds old", func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			c.objects["CephBlockPool"][0]["metadata"].(map[string]any)["deletionTimestamp"] = retireStart.Add(-2 * time.Second).Format(time.RFC3339)
		}, "terminating_too_recently"},
		{"the finalizer is at another index", func(_ *retireCluster, _ *pb.UpdateResourceRequest, removal *resourcepolicy.RetirementFinalizerRemoval) {
			removal.Index = 0
		}, "finalizer_moved"},
		{"the index is past the list", func(_ *retireCluster, _ *pb.UpdateResourceRequest, removal *resourcepolicy.RetirementFinalizerRemoval) {
			removal.Index = 2
		}, "finalizer_moved"},
		{"Rook reports a healthy cluster", func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			healthy(c)
		}, "rook_reaches_ceph"},
		{"the cluster is external", func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			c.objects["CephCluster"][0]["spec"] = map[string]any{"external": map[string]any{"enable": true}}
		}, "external_cluster"},
		{"a monitor Pod is Running", func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			c.objects["Pod"] = append(c.objects["Pod"], monPod("rook-ceph", "rook-ceph-mon-b", "Running"))
		}, "mon_running"},
		{"the namespace holds two CephClusters", func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			second := deadCephCluster("rook-ceph")
			second["metadata"].(map[string]any)["name"] = "second"
			c.objects["CephCluster"] = append(c.objects["CephCluster"], second)
		}, "namespace_shared"},
		{"the namespace holds no CephCluster", func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			c.objects["CephCluster"] = nil
		}, "namespace_shared"},
		{"the CephCluster cannot be read", func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			c.listErr = map[string]error{"CephCluster": errors.New("apiserver timeout")}
		}, "cannot read the CephCluster"},
		{"the monitor Pods cannot be read", func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			c.listErr = map[string]error{"Pod": errors.New("apiserver timeout")}
		}, "cannot read the monitor Pods"},
		{"a dry run", func(_ *retireCluster, req *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			req.DryRun = true
		}, "no dry run"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := deadClusterWithPool()
			req, removal := poolRemoval()
			tc.change(cluster, req, &removal)
			result := HandleRetireFinalizer(context.Background(), "cmd", cluster, req, removal)
			require.Contains(t, result.GetUpdateResourceResponse().GetError(), tc.want)
			require.True(t, result.GetMutationNotStarted())
			require.Empty(t, cluster.patches, "nothing is patched")
		})
	}

	t.Run("a claim is judged by the cluster its bucket class names", func(t *testing.T) {
		claim := func(class string) map[string]any {
			object := retireObject("ObjectBucketClaim", "apps", "bucket", "claim-uid", time.Minute, "objectbucket.io/finalizer")
			object["apiVersion"] = "objectbucket.io/v1alpha1"
			object["spec"] = map[string]any{"storageClassName": class}
			return object
		}
		class := func(name, provisioner, namespace string) map[string]any {
			return map[string]any{"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass", "metadata": map[string]any{"name": name},
				"provisioner": provisioner, "parameters": map[string]any{"objectStoreNamespace": namespace}}
		}
		removal := resourcepolicy.RetirementFinalizerRemoval{UID: "claim-uid", Index: 0, Finalizer: "objectbucket.io/finalizer"}
		req := &pb.UpdateResourceRequest{Group: "objectbucket.io", ApiVersion: "v1alpha1", Kind: "ObjectBucketClaim", Namespace: "apps", Name: "bucket",
			PatchType: "json", PatchData: resourcepolicy.RetirementFinalizerPatch(removal)}
		for _, tc := range []struct {
			name    string
			classes []map[string]any
			live    bool // the named cluster is alive
			want    string
		}{
			{"its class is gone", nil, false, "claim_unattributed"},
			{"its class names no namespace", []map[string]any{class("buckets", "rook-ceph.ceph.rook.io/bucket", "")}, false, "claim_unattributed"},
			{"its class is no bucket class", []map[string]any{class("buckets", "rook-ceph.rbd.csi.ceph.com", "rook-ceph")}, false, "claim_unattributed"},
			{"its class names a namespace without a CephCluster", []map[string]any{class("buckets", "rook-ceph.ceph.rook.io/bucket", "elsewhere")}, false, "namespace_shared"},
			{"its cluster is alive", []map[string]any{class("buckets", "rook-ceph.ceph.rook.io/bucket", "rook-ceph")}, true, "rook_reaches_ceph"},
			{"its cluster is dead", []map[string]any{class("buckets", "rook-ceph.ceph.rook.io/bucket", "rook-ceph")}, false, ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cluster := deadClusterWithPool()
				cluster.objects["ObjectBucketClaim"] = []map[string]any{claim("buckets")}
				cluster.objects["StorageClass"] = tc.classes
				if tc.live {
					healthy(cluster)
				}
				result := HandleRetireFinalizer(context.Background(), "cmd", cluster, req, removal)
				if tc.want == "" {
					require.Empty(t, result.GetUpdateResourceResponse().GetError())
					require.Len(t, cluster.patches, 1)
					return
				}
				require.Contains(t, result.GetUpdateResourceResponse().GetError(), tc.want)
				require.True(t, result.GetMutationNotStarted())
				require.Empty(t, cluster.patches)
			})
		}
	})
}

// The patch the agent sends is pinned to the object it just read and removes
// only the named index (criterion 13).
func TestRetireFinalizerRemovesOnlyTheNamedFinalizerOfThePinnedObject(t *testing.T) {
	freezeRetireClock(t)
	cluster := deadClusterWithPool()
	req, removal := poolRemoval()
	result := HandleRetireFinalizer(context.Background(), "cmd", cluster, req, removal)
	require.Empty(t, result.GetUpdateResourceResponse().GetError())
	require.False(t, result.GetMutationNotStarted())
	require.Equal(t, []retirePatch{{
		gvk:       schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephBlockPool"},
		namespace: "rook-ceph", name: "replicapool", patchType: types.JSONPatchType,
		ops: []map[string]any{
			{"op": "test", "path": "/metadata/uid", "value": "pool-uid"},
			{"op": "test", "path": "/metadata/resourceVersion", "value": "41"},
			{"op": "test", "path": "/metadata/finalizers/1", "value": "cephblockpool.ceph.rook.io"},
			{"op": "remove", "path": "/metadata/finalizers/1"},
		},
	}}, cluster.patches)
	// The monitors are read in the cluster's namespace, by Rook's label.
	require.Contains(t, cluster.lists, "Pod rook-ceph app=rook-ceph-mon")

	// The CephCluster itself is retired by the same gate, as the one cluster of its namespace.
	cluster = deadClusterWithPool()
	cluster.objects["CephCluster"][0]["metadata"].(map[string]any)["deletionTimestamp"] = retireStart.Add(-time.Minute).Format(time.RFC3339)
	clusterRemoval := resourcepolicy.RetirementFinalizerRemoval{UID: "cluster-uid", Index: 0, Finalizer: "cephcluster.ceph.rook.io"}
	clusterReq := &pb.UpdateResourceRequest{Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephCluster", Namespace: "rook-ceph", Name: "rook-ceph",
		PatchType: "json", PatchData: resourcepolicy.RetirementFinalizerPatch(clusterRemoval)}
	result = HandleRetireFinalizer(context.Background(), "cmd", cluster, clusterReq, clusterRemoval)
	require.Empty(t, result.GetUpdateResourceResponse().GetError())
	require.Len(t, cluster.patches, 1)
	require.Equal(t, "CephCluster", cluster.patches[0].gvk.Kind)
}

// Rook keeps writing the status of a Terminating object, so the patch's test
// of the resourceVersion can fail for the object that was proven. The agent
// then reads it again, proves everything again and sends the patch with the
// new resourceVersion, three times at most; a proof that no longer holds
// refuses, and a refusal that is no race is answered as it is (criterion 13).
func TestRetireFinalizerProvesAgainAfterAPatchTheObjectsChangeRefused(t *testing.T) {
	freezeRetireClock(t)
	pools := schema.GroupResource{Group: "ceph.rook.io", Resource: "cephblockpools"}
	conflict := k8serrors.NewConflict(pools, "replicapool", errors.New("the object has been modified"))
	failedTest := k8serrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "patch", pools, "replicapool", "testing value /metadata/resourceVersion failed", 0, false)
	// touched is a cluster whose pool gets a new resourceVersion at each patch, as Rook's status write gives it.
	touched := func(errs ...error) *retireCluster {
		cluster := deadClusterWithPool()
		cluster.patchErrs = errs
		cluster.onPatch = func() {
			metadata := cluster.objects["CephBlockPool"][0]["metadata"].(map[string]any)
			metadata["resourceVersion"] = strconv.Itoa(41 + len(cluster.patches))
		}
		return cluster
	}
	tested := func(c *retireCluster) []any {
		versions := make([]any, 0, len(c.patches))
		for _, patch := range c.patches {
			versions = append(versions, patch.ops[1]["value"])
		}
		return versions
	}
	clusterReads := func(c *retireCluster) int {
		reads := 0
		for _, list := range c.lists {
			if strings.HasPrefix(list, "CephCluster ") {
				reads++
			}
		}
		return reads
	}
	req, removal := poolRemoval()

	for name, refusal := range map[string]error{"a conflict": conflict, "a failed test": failedTest} {
		t.Run(name+" is tried again with what the new read found", func(t *testing.T) {
			cluster := touched(refusal)
			result := HandleRetireFinalizer(context.Background(), "cmd", cluster, req, removal)
			require.Empty(t, result.GetUpdateResourceResponse().GetError())
			require.False(t, result.GetMutationNotStarted())
			require.Equal(t, []any{"41", "42"}, tested(cluster))
			require.Equal(t, 2, clusterReads(cluster), "the cluster is proven dead again before the second patch")
			for _, patch := range cluster.patches {
				require.Len(t, patch.ops, 4)
				require.Equal(t, "/metadata/finalizers/1", patch.ops[3]["path"])
			}
		})
	}

	t.Run("a proof that no longer holds refuses", func(t *testing.T) {
		cluster := touched(conflict)
		bump := cluster.onPatch
		cluster.onPatch = func() {
			bump()
			cluster.objects["Pod"] = append(cluster.objects["Pod"], monPod("rook-ceph", "rook-ceph-mon-b", "Running"))
		}
		result := HandleRetireFinalizer(context.Background(), "cmd", cluster, req, removal)
		require.Contains(t, result.GetUpdateResourceResponse().GetError(), "mon_running")
		require.True(t, result.GetMutationNotStarted())
		require.Len(t, cluster.patches, 1)
	})

	t.Run("an object that left meanwhile is gone", func(t *testing.T) {
		cluster := touched(failedTest)
		cluster.onPatch = func() { cluster.objects["CephBlockPool"] = nil }
		result := HandleRetireFinalizer(context.Background(), "cmd", cluster, req, removal)
		require.Contains(t, result.GetUpdateResourceResponse().GetError(), "object_gone")
		require.Len(t, cluster.patches, 1)
	})

	t.Run("the third refused patch is answered", func(t *testing.T) {
		cluster := touched(conflict, conflict, conflict, nil)
		result := HandleRetireFinalizer(context.Background(), "cmd", cluster, req, removal)
		require.Contains(t, result.GetUpdateResourceResponse().GetError(), "the object has been modified")
		require.True(t, result.GetMutationNotStarted(), "a conflict wrote nothing")
		require.Equal(t, []any{"41", "42", "43"}, tested(cluster))
	})

	t.Run("a refusal of an object that did not change is no race", func(t *testing.T) {
		cluster := deadClusterWithPool()
		cluster.patchErrs = []error{failedTest}
		result := HandleRetireFinalizer(context.Background(), "cmd", cluster, req, removal)
		require.Contains(t, result.GetUpdateResourceResponse().GetError(), "the server rejected our request")
		require.True(t, result.GetMutationNotStarted())
		require.Len(t, cluster.patches, 1)
	})

	t.Run("a refusal of another kind is answered at once", func(t *testing.T) {
		cluster := touched(k8serrors.NewForbidden(pools, "replicapool", errors.New("no patch on cephblockpools")))
		result := HandleRetireFinalizer(context.Background(), "cmd", cluster, req, removal)
		require.Contains(t, result.GetUpdateResourceResponse().GetError(), "forbidden")
		require.True(t, result.GetMutationNotStarted())
		require.Len(t, cluster.patches, 1)
		require.Equal(t, 1, clusterReads(cluster), "nothing is read again")
	})
}

func bucketClassObject(name, provisioner, namespace string) map[string]any {
	return map[string]any{"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass", "metadata": map[string]any{"name": name},
		"provisioner": provisioner, "parameters": map[string]any{"objectStoreNamespace": namespace}}
}

// objectBucket is the cluster-scoped ObjectBucket of a claim: it has no namespace.
func objectBucket(name, uid, class string, terminatingFor time.Duration) map[string]any {
	object := retireObject("ObjectBucket", "", name, uid, terminatingFor, "objectbucket.io/finalizer")
	delete(object["metadata"].(map[string]any), "namespace")
	object["apiVersion"] = "objectbucket.io/v1alpha1"
	object["spec"] = map[string]any{"storageClassName": class}
	return object
}

// The three kinds only a retirement deletes are deleted behind the same live
// gate as a finalizer removal: the object is the one the plan listed and its
// cluster is proven dead, or nothing is deleted
// (docs/specs/cluster-retirement.md, criterion 12).
func TestRetireDeleteRunsOnlyBehindTheLiveGate(t *testing.T) {
	mirrorGVK := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephRBDMirror"}
	bucketGVK := schema.GroupVersionKind{Group: "objectbucket.io", Version: "v1alpha1", Kind: "ObjectBucket"}
	clientGVK := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephClient"}
	deadCluster := func() *retireCluster {
		cluster := deadClusterWithPool()
		cluster.objects["CephClient"] = []map[string]any{retireObject("CephClient", "rook-ceph", "csi-client", "client-uid", 0, "cephclient.ceph.rook.io")}
		cluster.objects["CephRBDMirror"] = []map[string]any{retireObject("CephRBDMirror", "rook-ceph", "my-rbd-mirror", "mirror-uid", 0, "cephrbdmirror.ceph.rook.io")}
		cluster.objects["ObjectBucket"] = []map[string]any{objectBucket("obc-apps-bucket", "bucket-uid", "buckets", 0)}
		cluster.objects["StorageClass"] = []map[string]any{bucketClassObject("buckets", "rook-ceph.ceph.rook.io/bucket", "rook-ceph")}
		return cluster
	}
	mirror := func() *pb.GuardedDeleteResourceRequest {
		return &pb.GuardedDeleteResourceRequest{ExpectedUid: "mirror-uid", Resource: &pb.DeleteResourceRequest{
			Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephRBDMirror", Namespace: "rook-ceph", Name: "my-rbd-mirror"}}
	}
	bucket := func() *pb.GuardedDeleteResourceRequest {
		return &pb.GuardedDeleteResourceRequest{ExpectedUid: "bucket-uid", Resource: &pb.DeleteResourceRequest{
			Group: "objectbucket.io", ApiVersion: "v1alpha1", Kind: "ObjectBucket", Name: "obc-apps-bucket"}}
	}
	// Deleting a CephClient of a living cluster would make Rook remove its
	// cephx user: the gate is the only way to one.
	client := func() *pb.GuardedDeleteResourceRequest {
		return &pb.GuardedDeleteResourceRequest{ExpectedUid: "client-uid", Resource: &pb.DeleteResourceRequest{
			Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephClient", Namespace: "rook-ceph", Name: "csi-client"}}
	}

	cluster := deadCluster()
	result := HandleRetireDelete(context.Background(), "cmd", cluster, mirror())
	require.Empty(t, result.GetDeleteResourceResponse().GetError())
	require.False(t, result.GetMutationNotStarted())
	require.True(t, result.GetDeleteResourceResponse().GetStillExists(), "the answer is the guarded delete's own")
	result = HandleRetireDelete(context.Background(), "cmd", cluster, bucket())
	require.Empty(t, result.GetDeleteResourceResponse().GetError())
	result = HandleRetireDelete(context.Background(), "cmd", cluster, client())
	require.Empty(t, result.GetDeleteResourceResponse().GetError())
	require.False(t, result.GetMutationNotStarted())
	require.Equal(t, []retireDelete{
		{gvk: mirrorGVK, namespace: "rook-ceph", name: "my-rbd-mirror", uid: "mirror-uid"},
		{gvk: bucketGVK, name: "obc-apps-bucket", uid: "bucket-uid"},
		{gvk: clientGVK, namespace: "rook-ceph", name: "csi-client", uid: "client-uid"},
	}, cluster.deletes)
	require.Contains(t, cluster.lists, "Pod rook-ceph app=rook-ceph-mon")

	for _, tc := range []struct {
		name   string
		req    func() *pb.GuardedDeleteResourceRequest
		change func(c *retireCluster, req *pb.GuardedDeleteResourceRequest)
		want   string
	}{
		{"Rook reports a healthy cluster", mirror, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["CephCluster"][0]["status"] = map[string]any{"ceph": map[string]any{"health": "HEALTH_OK"}}
		}, "rook_reaches_ceph"},
		{"a monitor Pod is Running", mirror, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["Pod"] = append(c.objects["Pod"], monPod("rook-ceph", "rook-ceph-mon-b", "Running"))
		}, "mon_running"},
		{"the cluster is external", mirror, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["CephCluster"][0]["spec"] = map[string]any{"external": map[string]any{"enable": true}}
		}, "external_cluster"},
		{"the namespace holds no CephCluster", mirror, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["CephCluster"] = nil
		}, "namespace_shared"},
		{"another object holds the name", mirror, func(_ *retireCluster, req *pb.GuardedDeleteResourceRequest) {
			req.ExpectedUid = "older-uid"
		}, "object_replaced"},
		{"the object is gone", mirror, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["CephRBDMirror"] = nil
		}, "object_gone"},
		{"a client of a cluster Rook reports healthy", client, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["CephCluster"][0]["status"] = map[string]any{"ceph": map[string]any{"health": "HEALTH_OK"}}
		}, "rook_reaches_ceph"},
		{"a client of a cluster with a monitor Running", client, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["Pod"] = append(c.objects["Pod"], monPod("rook-ceph", "rook-ceph-mon-b", "Running"))
		}, "mon_running"},
		{"a client of an external cluster", client, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["CephCluster"][0]["spec"] = map[string]any{"external": map[string]any{"enable": true}}
		}, "external_cluster"},
		{"a client that was recreated", client, func(_ *retireCluster, req *pb.GuardedDeleteResourceRequest) { req.ExpectedUid = "older-uid" }, "object_replaced"},
		{"a forced delete of a client", client, func(_ *retireCluster, req *pb.GuardedDeleteResourceRequest) { req.Resource.Force = true }, "never forces"},
		{"no UID", mirror, func(_ *retireCluster, req *pb.GuardedDeleteResourceRequest) { req.ExpectedUid = "" }, "names no object or no UID"},
		{"a forced delete", mirror, func(_ *retireCluster, req *pb.GuardedDeleteResourceRequest) { req.Resource.Force = true }, "never forces"},
		{"a mirror without a namespace", mirror, func(_ *retireCluster, req *pb.GuardedDeleteResourceRequest) { req.Resource.Namespace = "" }, "names no object"},
		{"a bucket with a namespace", bucket, func(_ *retireCluster, req *pb.GuardedDeleteResourceRequest) { req.Resource.Namespace = "apps" }, "names no object"},
		{"a bucket of a living cluster", bucket, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["CephCluster"][0]["status"] = map[string]any{"ceph": map[string]any{"health": "HEALTH_WARN"}}
		}, "rook_reaches_ceph"},
		{"a bucket whose class is gone", bucket, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["StorageClass"] = nil
		}, "claim_unattributed"},
		{"a bucket whose class names another namespace", bucket, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["StorageClass"] = []map[string]any{bucketClassObject("buckets", "rook-ceph.ceph.rook.io/bucket", "elsewhere")}
		}, "namespace_shared"},
		{"a bucket of another provisioner", bucket, func(c *retireCluster, _ *pb.GuardedDeleteResourceRequest) {
			c.objects["StorageClass"] = []map[string]any{bucketClassObject("buckets", "noobaa.io/obc", "rook-ceph")}
		}, "claim_unattributed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := deadCluster()
			req := tc.req()
			tc.change(cluster, req)
			result := HandleRetireDelete(context.Background(), "cmd", cluster, req)
			require.Contains(t, result.GetDeleteResourceResponse().GetError(), tc.want)
			require.True(t, result.GetMutationNotStarted())
			require.Empty(t, cluster.deletes, "nothing is deleted")
		})
	}

	// The ObjectBucket's finalizer is removed by the same gate: it has no
	// namespace, and its cluster is the one its bucket class names.
	freezeRetireClock(t)
	cluster = deadCluster()
	cluster.objects["ObjectBucket"] = []map[string]any{objectBucket("obc-apps-bucket", "bucket-uid", "buckets", time.Minute)}
	removal := resourcepolicy.RetirementFinalizerRemoval{UID: "bucket-uid", Index: 0, Finalizer: "objectbucket.io/finalizer"}
	patch := &pb.UpdateResourceRequest{Group: "objectbucket.io", ApiVersion: "v1alpha1", Kind: "ObjectBucket", Name: "obc-apps-bucket",
		PatchType: "json", PatchData: resourcepolicy.RetirementFinalizerPatch(removal)}
	patched := HandleRetireFinalizer(context.Background(), "cmd", cluster, patch, removal)
	require.Empty(t, patched.GetUpdateResourceResponse().GetError())
	require.Len(t, cluster.patches, 1)
	require.Equal(t, bucketGVK, cluster.patches[0].gvk)
	require.Empty(t, cluster.patches[0].namespace)
	patch.Namespace = "apps"
	refused := HandleRetireFinalizer(context.Background(), "cmd", cluster, patch, removal)
	require.Contains(t, refused.GetUpdateResourceResponse().GetError(), "names no object")
	require.Len(t, cluster.patches, 1)
}

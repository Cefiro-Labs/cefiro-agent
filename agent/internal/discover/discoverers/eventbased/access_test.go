package eventbased

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// readCall is one read the discoverer sent to the API server.
type readCall struct {
	verb          string
	gvk           schema.GroupVersionKind
	fieldSelector string
}

var crdGVK = schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"}

// accessRecordingRM records every list, watch and CRD read, and serves enough
// objects for every scan source to run: a CephCluster (so the Rook namespace,
// its workloads and its events are read), the kube-system Namespace (the
// census) and a CSI connection and profile (so the mon-endpoints ConfigMaps
// are listed). One CRD kind is missing, so its absence is confirmed.
type accessRecordingRM struct {
	mu    sync.Mutex
	calls []readCall
}

func (r *accessRecordingRM) note(verb string, gvk schema.GroupVersionKind, fieldSelector string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, readCall{verb, gvk, fieldSelector})
}

func (r *accessRecordingRM) recorded() []readCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]readCall(nil), r.calls...)
}

func (r *accessRecordingRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	r.note("list", gvk, opts.FieldSelector)
	item := func(namespace, name string) []unstructured.Unstructured {
		return []unstructured.Unstructured{{Object: map[string]interface{}{
			"apiVersion": gvk.GroupVersion().String(), "kind": gvk.Kind,
			"metadata": map[string]interface{}{"name": name, "namespace": namespace, "uid": "uid-" + name, "resourceVersion": "1"},
		}}}
	}
	switch gvk.Kind {
	case "Namespace":
		return &unstructured.UnstructuredList{Items: item("", "kube-system")}, nil
	case "CephCluster":
		return &unstructured.UnstructuredList{Items: item("rook-ceph", "prod")}, nil
	case "CephConnection", "ClientProfile":
		return &unstructured.UnstructuredList{Items: item("rook-ceph", "csi")}, nil
	case "VolumeGroupSnapshotContent":
		return nil, &kube.CRDNotFoundError{GVK: gvk}
	}
	return &unstructured.UnstructuredList{}, nil
}

func (r *accessRecordingRM) WatchResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (watch.Interface, error) {
	r.note("watch", gvk, opts.FieldSelector)
	return watch.NewFake(), nil
}

func (r *accessRecordingRM) ConfirmKindAbsent(context.Context, schema.GroupVersionKind) error {
	r.note("get", crdGVK, "")
	return nil
}

// covers reports whether one declared access authorizes the read: same verb
// and resource, and either any object or the one the read selects by name.
func covers(declared []kube.Access, c readCall) bool {
	want := kube.ReadAccess(c.gvk, c.fieldSelector, false, c.verb)[0]
	for _, a := range declared {
		if a.Verb == want.Verb && a.Group == want.Group && a.Resource == want.Resource && (a.Name == "" || a.Name == want.Name) {
			return true
		}
	}
	return false
}

// Spec: docs/specs/agent-connection.md, criterion 29. The pre-flight reviews
// what discovery declares, so the declaration must cover every read
// discovery makes: a kind it lists or watches without a matching review
// passes pre-flight on a trimmed ClusterRole and then leaves every full scan
// partial (a Forbidden list suppresses the trailer, so stale cleanup never
// runs). This drives the real full scan, census, event scan and watchers and
// checks each read against RequiredAccess.
func TestPreflightAccessCoversEveryScannedAndWatchedKind(t *testing.T) {
	rm := &accessRecordingRM{}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Minute, WatchInitialDelay: 10 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		d.wg.Wait()
	}()

	scanOnce(t, ctx, d, func(*core.ChangeSet) error { return nil })
	require.Equal(t, []string{"rook-ceph"}, d.getRookNamespaces())
	d.scanEvents(ctx)
	d.startWatchers(ctx)
	d.ensureWorkloadWatchers(ctx)
	watches := len(watchTargets()) + len(workloadWatchGVKs)
	require.Eventually(t, func() bool {
		n := 0
		for _, c := range rm.recorded() {
			if c.verb == "watch" {
				n++
			}
		}
		return n >= watches
	}, 5*time.Second, 10*time.Millisecond, "every watcher connects")

	declared := RequiredAccess()
	seen := map[schema.GroupVersionKind]map[string]bool{}
	for _, c := range rm.recorded() {
		require.True(t, covers(declared, c), "%s %s (%q) is not in RequiredAccess", c.verb, c.gvk, c.fieldSelector)
		if seen[c.gvk] == nil {
			seen[c.gvk] = map[string]bool{}
		}
		seen[c.gvk][c.verb] = true
	}
	// The run exercised every table RequiredAccess derives from.
	for _, gvk := range scannedKinds {
		require.True(t, seen[gvk]["list"] && seen[gvk]["watch"], "%s listed and watched", gvk)
	}
	for _, w := range watchTargets() {
		require.True(t, seen[w.gvk]["watch"], "%s watched", w.gvk)
	}
	for _, gvk := range workloadWatchGVKs {
		require.True(t, seen[gvk]["list"] && seen[gvk]["watch"], "%s listed and watched", gvk)
	}
	require.True(t, seen[eventGVK]["list"])
	require.True(t, seen[crdGVK]["get"], "a missing CRD kind is confirmed absent")
}

// The resources are the real plurals (a wrong guess reviews a resource no
// role names), and exactly the snapshot, group snapshot and csi.ceph.io
// kinds are optional (OD-H5: their absence warns, it does not stop the agent).
func TestRequiredAccessResourcesAndOptionality(t *testing.T) {
	required := map[[2]string]bool{}
	optional := map[[2]string]bool{}
	for _, a := range RequiredAccess() {
		key := [2]string{a.Group, a.Resource}
		if a.Optional {
			optional[key] = true
		} else {
			required[key] = true
		}
	}
	require.Equal(t, map[[2]string]bool{
		{"ceph.rook.io", "cephclusters"}: true, {"ceph.rook.io", "cephblockpools"}: true, {"ceph.rook.io", "cephfilesystems"}: true,
		{"ceph.rook.io", "cephobjectstores"}: true, {"objectbucket.io", "objectbucketclaims"}: true, {"objectbucket.io", "objectbuckets"}: true,
		{"storage.k8s.io", "storageclasses"}: true, {"", "persistentvolumeclaims"}: true, {"", "configmaps"}: true,
		{"apps", "deployments"}: true, {"apps", "daemonsets"}: true, {"", "pods"}: true, {"", "events"}: true,
		{"", "namespaces"}: true, {"apiextensions.k8s.io", "customresourcedefinitions"}: true,
		// Every Node, reduced to its maintenance fields (node-maintenance criterion 42).
		{"", "nodes"}: true,
		// Object storage wave 2a (object-storage criterion 137): required, and
		// objectstorage.k8s.io is not an optional group.
		{"ceph.rook.io", "cephobjectstoreusers"}: true, {"ceph.rook.io", "cephbuckettopics"}: true, {"ceph.rook.io", "cephbucketnotifications"}: true,
		{"ceph.rook.io", "cephobjectrealms"}: true, {"ceph.rook.io", "cephobjectzonegroups"}: true, {"ceph.rook.io", "cephobjectzones"}: true,
		{"ceph.rook.io", "cephobjectstoreaccounts"}: true, {"ceph.rook.io", "cephcosidrivers"}: true,
		// Partitions (rados-namespaces-and-subvolume-groups criterion 16).
		{"ceph.rook.io", "cephblockpoolradosnamespaces"}: true, {"ceph.rook.io", "cephfilesystemsubvolumegroups"}: true, {"ceph.rook.io", "cephclients"}: true,
		// The mirror daemons (mirroring criterion 1).
		{"ceph.rook.io", "cephrbdmirrors"}: true, {"ceph.rook.io", "cephfilesystemmirrors"}: true,
		{"objectstorage.k8s.io", "bucketclaims"}: true, {"objectstorage.k8s.io", "buckets"}: true, {"objectstorage.k8s.io", "bucketaccesses"}: true,
		{"objectstorage.k8s.io", "bucketclasses"}: true, {"objectstorage.k8s.io", "bucketaccessclasses"}: true,
	}, required)
	require.Equal(t, map[[2]string]bool{
		{snapshotAPIGroup, "volumesnapshotclasses"}: true, {snapshotAPIGroup, "volumesnapshots"}: true, {snapshotAPIGroup, "volumesnapshotcontents"}: true,
		{groupSnapshotAPIGroup, "volumegroupsnapshotclasses"}: true, {groupSnapshotAPIGroup, "volumegroupsnapshots"}: true,
		{groupSnapshotAPIGroup, "volumegroupsnapshotcontents"}: true,
		{cephCSIAPIGroup, "cephconnections"}:                   true, {cephCSIAPIGroup, "clientprofiles"}: true, {cephCSIAPIGroup, "drivers"}: true,
		{cephCSIAPIGroup, "operatorconfigs"}: true,
		// Mirroring failover (mirroring-failover criterion 1): optional groups, read-only in every install.
		{cephCSIAPIGroup, "clientprofilemappings"}: true, {replicationAPIGroup, "volumereplications"}: true, {replicationAPIGroup, "volumereplicationclasses"}: true,
		{csiAddonsAPIGroup, "networkfences"}: true, {csiAddonsAPIGroup, "networkfenceclasses"}: true, {csiAddonsAPIGroup, "csiaddonsnodes"}: true,
	}, optional)
	// ConfigMaps are reviewed by the names discovery selects, never all of them.
	for _, a := range RequiredAccess() {
		if a.Resource == "configmaps" {
			require.Contains(t, []string{"rook-ceph-operator-config", "rook-ceph-mon-endpoints"}, a.Name)
		}
	}
}

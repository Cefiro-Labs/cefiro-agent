package eventbased

import (
	"context"
	"io"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
)

// scopedEventRM serves the events named per namespace as "Kind:objectName"
// entries, so a scan's output reveals which namespaces were listed and exactly
// which involved objects survived the allowlist. stamped gives each event a
// timestamp, so ordering-sensitive behaviour is observable.
func scopedEventRM(byNamespace map[string][]string, stamped bool) *fakeObserver {
	var items []unstructured.Unstructured
	for ns, specs := range byNamespace {
		for i, spec := range specs {
			kind, name, _ := strings.Cut(spec, ":")
			// A recorder always fills the apiVersion of the reference it is given.
			apiVersion := "v1"
			if group := storageEventGroup(kind); group != "" {
				apiVersion = group + "/v1"
			}
			obj := map[string]interface{}{
				"metadata":       map[string]interface{}{"name": ns + "-" + kind + "-" + name + "-" + strconv.Itoa(i), "namespace": ns},
				"involvedObject": map[string]interface{}{"kind": kind, "name": name, "apiVersion": apiVersion},
			}
			if stamped {
				// Deliberately DESCENDING in list order: etcd key order has nothing to do
				// with time, and the scan must not depend on the list arriving sorted.
				ts := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(len(specs)-i) * time.Minute)
				obj["lastTimestamp"] = ts.Format(time.RFC3339)
			}
			items = append(items, unstructured.Unstructured{Object: obj})
		}
	}
	return &fakeObserver{items: map[string][]unstructured.Unstructured{"Event": items}}
}

// allow builds the namespace -> object-name allowlist the full scan publishes.
func allow(names ...string) map[string]string {
	out := map[string]string{}
	for _, n := range names {
		out[n] = ""
	}
	return out
}

// drain collects every ChangeSet scanEvents queued, without blocking.
func drain(d *EventBasedCephDiscoverer) []*core.ChangeSet {
	var out []*core.ChangeSet
	for {
		select {
		case cs := <-d.GetChanges():
			out = append(out, cs)
		default:
			return out
		}
	}
}

// involved returns every shipped event's "namespace/kind/name" involved object.
func involved(sets []*core.ChangeSet) map[string]bool {
	got := map[string]bool{}
	for _, cs := range sets {
		for _, c := range cs.Added {
			data, _ := any(c.Data).(map[string]interface{})
			inv, _ := data["involvedObject"].(map[string]interface{})
			kind, _ := inv["kind"].(string)
			name, _ := inv["name"].(string)
			got[c.Identifier.Namespace+"/"+kind+"/"+name] = true
		}
	}
	return got
}

// A tenant namespace ships ONLY the Ceph-backed objects the full scan recorded
// there. A neighbouring team's PVC in the same namespace is not Cefiro's to
// upload, and neither is a Pod that happens to share a name with one of ours.
func TestScanEvents_TenantNamespaceShipsOnlyAllowlistedObjects(t *testing.T) {
	rm := scopedEventRM(map[string][]string{
		"rook-ceph": {"Pod:mon-a", "Deployment:operator"},
		"app": {
			"PersistentVolumeClaim:ours",   // ceph-backed, allowlisted
			"PersistentVolumeClaim:theirs", // another provisioner's claim
			"Pod:ours",                     // same name, wrong kind
			"VolumeSnapshot:our-snap",      // allowlisted
			"Secret:ours",                  // never a storage kind
		},
	}, false)
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{ChangeBufferSize: 16})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.setStorageNamespaces(map[string]map[string]string{"app": allow("PersistentVolumeClaim/ours", "VolumeSnapshot/our-snap")})

	d.scanEvents(context.Background())

	got := involved(drain(d))
	for _, want := range []string{
		"rook-ceph/Pod/mon-a", "rook-ceph/Deployment/operator", // Rook namespace: unfiltered
		"app/PersistentVolumeClaim/ours", "app/VolumeSnapshot/our-snap",
	} {
		if !got[want] {
			t.Errorf("expected %q to ship", want)
		}
	}
	for _, leak := range []string{
		"app/PersistentVolumeClaim/theirs", // another provisioner's claim
		"app/Pod/ours",                     // our name, not our kind
		"app/Secret/ours",
	} {
		if got[leak] {
			t.Errorf("tenant namespace leaked %q", leak)
		}
	}
}

// A namespace with no allowlisted object of ours is never listed at all.
func TestScanEvents_UnrelatedNamespaceIsNotScanned(t *testing.T) {
	rm := scopedEventRM(map[string][]string{
		"rook-ceph": {"Pod:mon-a"},
		"other":     {"PersistentVolumeClaim:theirs"},
	}, false)
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{ChangeBufferSize: 16})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.setStorageNamespaces(nil)

	d.scanEvents(context.Background())

	if involved(drain(d))["other/PersistentVolumeClaim/theirs"] {
		t.Error("a namespace holding no Ceph-backed object of ours must not be scraped")
	}
}

// Events about cluster-scoped objects (VolumeSnapshotContent) are filed in
// "default"; the full scan records those companion names there, and they must
// ship even though no PVC of ours lives in that namespace.
func TestScanEvents_DefaultNamespaceCarriesClusterScopedCompanions(t *testing.T) {
	rm := scopedEventRM(map[string][]string{
		"rook-ceph": {"Pod:mon-a"},
		"default":   {"VolumeSnapshotContent:snapcontent-1", "Pod:someone-elses"},
	}, false)
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{ChangeBufferSize: 16})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.setStorageNamespaces(map[string]map[string]string{"default": allow("VolumeSnapshotContent/snapcontent-1")})

	d.scanEvents(context.Background())

	got := involved(drain(d))
	if !got["default/VolumeSnapshotContent/snapcontent-1"] {
		t.Error("the bound content's events must ship from default")
	}
	if got["default/Pod/someone-elses"] {
		t.Error("default is allowlisted, not open")
	}
}

// The scan cap must keep the OLDEST unsent events, not an arbitrary slice of
// etcd key order: delivery history prioritizes previously deferred events,
// so newer events deferred from the first scan are selected on the next scan.
func TestScanEvents_TruncationKeepsOldestSoNothingIsSkipped(t *testing.T) {
	total := eventScanLimit + 50
	specs := make([]string, 0, total)
	for i := 0; i < total; i++ {
		specs = append(specs, "PersistentVolumeClaim:pvc-"+strconv.Itoa(i))
	}
	names := make([]string, 0, total)
	for i := 0; i < total; i++ {
		names = append(names, "PersistentVolumeClaim/pvc-"+strconv.Itoa(i))
	}

	rm := scopedEventRM(map[string][]string{"rook-ceph": {}, "app": specs}, true)
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{ChangeBufferSize: 64})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.setStorageNamespaces(map[string]map[string]string{"app": allow(names...)})

	d.scanEvents(context.Background())
	first := involved(drain(d))
	if len(first) != eventScanLimit || first["app/PersistentVolumeClaim/pvc-0"] {
		t.Fatalf("first batch must contain the oldest %d events, got %d", eventScanLimit, len(first))
	}

	// Second cycle must ship the deferred tail rather than silently skipping it.
	d.scanEvents(context.Background())
	got := involved(drain(d))
	if !got["app/PersistentVolumeClaim/pvc-0"] {
		t.Error("the newest deferred event never shipped on the following cycle")
	}
}

// Without a Rook namespace there is nothing operational to report, so a tenant
// namespace alone must not trigger a scan (the pre-existing guard).
func TestScanEvents_StorageNamespacesAloneDoNotScan(t *testing.T) {
	rm := scopedEventRM(map[string][]string{"app": {"PersistentVolumeClaim:ours"}}, false)
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{ChangeBufferSize: 16})
	d.setStorageNamespaces(map[string]map[string]string{"app": allow("ours")})

	d.scanEvents(context.Background())

	select {
	case cs := <-d.GetChanges():
		t.Fatalf("expected no scan without a Rook namespace, got %d changes", len(cs.Added))
	default:
	}
}

// One unsplit ChangeSet over 15MB is DROPPED by the reporting queue, so the scan
// flushes at namespace boundaries instead of accumulating across the whole scope.
func TestScanEvents_FlushesInBoundedBatches(t *testing.T) {
	byNS := map[string][]string{}
	for _, ns := range []string{"rook-ceph", "ns-a", "ns-b", "ns-c"} {
		specs := make([]string, 0, 400)
		for i := 0; i < 400; i++ {
			specs = append(specs, "Pod:p"+strconv.Itoa(i))
		}
		byNS[ns] = specs
	}

	rm := scopedEventRM(byNS, false)
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{ChangeBufferSize: 32})
	// All four as Rook namespaces so nothing is filtered and the volume is real.
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}, "ns-a": {}, "ns-b": {}, "ns-c": {}})

	d.scanEvents(context.Background())

	sets := drain(d)
	if len(sets) < 2 {
		t.Fatalf("expected the scan to flush in several batches, got %d", len(sets))
	}
	total := 0
	for _, cs := range sets {
		if len(cs.Added) > eventBatchSize+eventScanLimit {
			t.Errorf("batch of %d exceeds the bound %d", len(cs.Added), eventBatchSize+eventScanLimit)
		}
		total += len(cs.Added)
	}
	if total != 1600 {
		t.Errorf("expected all 1600 events across batches, got %d", total)
	}
}

// collectCephStorageObject is what keeps a non-Ceph tenant out of the scope
// entirely: a claim is ours only when its storage class is one of the Ceph CSI
// drivers. The PV behind it is not recorded: PV events never ship (OD-B28).
func TestCollectCephStorageObject_OnlyCephBackedClaims(t *testing.T) {
	classes := map[string]bool{}
	noted := map[string][]string{}
	note := func(ns, name, _ string) { noted[ns] = append(noted[ns], name) }

	sc := func(name, provisioner string) map[string]interface{} {
		return map[string]interface{}{"metadata": map[string]interface{}{"name": name}, "provisioner": provisioner}
	}
	pvc := func(name, ns, class, volume string) map[string]interface{} {
		return map[string]interface{}{
			"metadata": map[string]interface{}{"name": name, "namespace": ns},
			"spec":     map[string]interface{}{"storageClassName": class, "volumeName": volume},
		}
	}

	collectCephStorageObject("StorageClass", sc("ceph-rbd", "rbd.csi.ceph.com"), classes, note)
	collectCephStorageObject("StorageClass", sc("local", "rancher.io/local-path"), classes, note)
	collectCephStorageObject("PersistentVolumeClaim", pvc("ours", "app", "ceph-rbd", "pvc-111"), classes, note)
	collectCephStorageObject("PersistentVolumeClaim", pvc("theirs", "app", "local", "pv-222"), classes, note)

	if len(noted["app"]) != 1 || noted["app"][0] != "PersistentVolumeClaim/ours" {
		t.Errorf("app allowlist = %v, want only the Ceph-backed claim", noted["app"])
	}
	if len(noted["default"]) != 0 {
		t.Errorf("default allowlist = %v, want nothing: a claim's PV is not allowlisted", noted["default"])
	}
}

// The on-demand log scope adds namespaces holding a Ceph-backed PVC, never a
// namespace that only holds events of cluster-scoped kinds.
func TestStorageNamespacesListsOnlyNamespacesWithCephClaims(t *testing.T) {
	d := &EventBasedCephDiscoverer{}
	if got := d.TrackedScope().Claims; len(got) != 0 {
		t.Fatalf("no scan yet: got %v", got)
	}
	d.setStorageNamespaces(map[string]map[string]string{
		"app":     allow("PersistentVolumeClaim/data", "PersistentVolumeClaim/cache", "VolumeSnapshot/s0"),
		"snaps":   allow("VolumeSnapshot/s1"),
		"default": allow("VolumeSnapshotContent/snapcontent-1"),
	})
	if got := d.TrackedScope().Claims; !reflect.DeepEqual(got, map[string][]string{"app": {"cache", "data"}}) {
		t.Fatalf("want app's two claims only, got %v", got)
	}
}

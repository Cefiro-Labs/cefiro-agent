package eventbased

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// Watch-event scan policy (scan-cycle spec, criterion 24).

var cephCRKinds = []string{"CephCluster", "CephBlockPool", "CephFilesystem"}

func rookGVK(kind string) schema.GroupVersionKind {
	return schema.GroupVersionKind{Group: rookCephAPIGroup, Version: "v1", Kind: kind}
}

// rookCR is a Ceph CR as Rook keeps it: metadata.generation moves with the
// spec, status.phase with the lifecycle, and status.ceph.lastChecked on every
// status heartbeat (about every 60 s).
func rookCR(kind string, generation int64, phase, lastChecked string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ceph.rook.io/v1", "kind": kind,
		"metadata": map[string]interface{}{
			"name": "ceph", "namespace": "rook-ceph", "uid": "uid-" + kind,
			"generation": generation, "resourceVersion": "1",
		},
		"status": map[string]interface{}{"phase": phase, "ceph": map[string]interface{}{"lastChecked": lastChecked}},
	}}
}

// queuedScans drains the (size-1, coalescing) trigger channel: 1 when the
// steps since the last call queued a full scan, else 0.
func queuedScans(d *EventBasedCephDiscoverer) int {
	n := 0
	for {
		select {
		case <-d.fullScanTrigger:
			n++
		default:
			return n
		}
	}
}

// eventStep delivers one watch event and checks the policy outcome: a
// scan-worthy change queues a scan and emits no row (the scan reports the
// CR); anything else emits exactly its own row and queues no scan.
func eventStep(t *testing.T, d *EventBasedCephDiscoverer, gvk schema.GroupVersionKind, obj *unstructured.Unstructured, ev watch.EventType, wantScan bool, what string) {
	t.Helper()
	d.processResourceEvent(context.Background(), gvk, obj, ev)
	scans, rows := queuedScans(d), len(drainChanges(d))
	if wantScan {
		require.Equal(t, 1, scans, "%s must queue a full scan", what)
		require.Zero(t, rows, "%s is reported by the scan it queues, not as its own row", what)
		return
	}
	require.Zero(t, scans, "%s must not queue a full scan", what)
	require.Equal(t, 1, rows, "%s must upsert its own row", what)
}

// A Ceph CR queues a scan when it is added, when its generation or phase
// changes, and when it first carries a deletionTimestamp. A UID the agent has
// not seen counts as a change; a deletion forgets the UID.
func TestGenerationChangeQueuesFullScan(t *testing.T) {
	for _, kind := range cephCRKinds {
		t.Run(kind, func(t *testing.T) {
			d := newDeletionTestDiscoverer(t)
			gvk := rookGVK(kind)
			step := func(obj *unstructured.Unstructured, ev watch.EventType, wantScan bool, what string) {
				t.Helper()
				eventStep(t, d, gvk, obj, ev, wantScan, what)
			}

			step(rookCR(kind, 1, "Ready", "t1"), watch.Modified, true, "a CR the agent has never seen")
			step(rookCR(kind, 1, "Ready", "t2"), watch.Modified, false, "a status heartbeat")
			step(rookCR(kind, 1, "Ready", "t2"), watch.Added, true, "an Added event")
			step(rookCR(kind, 2, "Ready", "t3"), watch.Modified, true, "a spec change (generation bump)")
			step(rookCR(kind, 2, "Ready", "t4"), watch.Modified, false, "a heartbeat after the bump")
			step(rookCR(kind, 2, "Progressing", "t5"), watch.Modified, true, "a phase change")

			terminating := func(lastChecked string) *unstructured.Unstructured {
				obj := rookCR(kind, 2, "Progressing", lastChecked)
				obj.SetDeletionTimestamp(&metav1.Time{Time: time.Date(2026, 10, 6, 0, 0, 0, 0, time.UTC)})
				return obj
			}
			step(terminating("t6"), watch.Modified, true, "the first deletionTimestamp")
			step(terminating("t7"), watch.Modified, false, "a heartbeat while terminating")

			d.handleResourceDeletion(context.Background(), gvk, terminating("t8"))
			require.Equal(t, 1, queuedScans(d), "a Ceph CR deletion still queues a scan")
			drainChanges(d)
			// The deletion forgot the UID (the map stays bounded by the live CRs):
			// the same state seen again is a CR the agent does not know.
			step(rookCR(kind, 2, "Progressing", "t9"), watch.Modified, true, "a CR seen after its deletion")
		})
	}

	// The scan's listing is the baseline: after a scan, the CR's next heartbeat
	// is not mistaken for a change, and its next generation is.
	t.Run("a scan listing seeds the baseline", func(t *testing.T) {
		// One object per Ceph CR kind and nothing else.
		rm := &fakeObserver{}
		for _, kind := range cephCRKinds {
			rm.set(kind, *rookCR(kind, 4, "Ready", "t0"))
		}
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
		scanOnce(t, context.Background(), d, func(*core.ChangeSet) error { return nil })
		for _, kind := range cephCRKinds {
			eventStep(t, d, rookGVK(kind), rookCR(kind, 4, "Ready", "t1"), watch.Modified, false, kind+" heartbeat after a scan")
			eventStep(t, d, rookGVK(kind), rookCR(kind, 5, "Ready", "t2"), watch.Modified, true, kind+" generation bump after a scan")
		}
	})
}

// A status-only Modified upserts the CR's own row, exactly as the full scan
// stores it, and nothing else.
func TestStatusOnlyModifiedEmitsSingleRowUpsert(t *testing.T) {
	for _, kind := range cephCRKinds {
		t.Run(kind, func(t *testing.T) {
			d := newDeletionTestDiscoverer(t)
			gvk := rookGVK(kind)
			d.processResourceEvent(context.Background(), gvk, rookCR(kind, 1, "Ready", "t0"), watch.Added)
			require.Equal(t, 1, queuedScans(d))
			drainChanges(d)

			for _, lastChecked := range []string{"t1", "t2"} {
				obj := rookCR(kind, 1, "Ready", lastChecked)
				d.processResourceEvent(context.Background(), gvk, obj, watch.Modified)
				require.Zero(t, queuedScans(d), "a status heartbeat must not queue a full scan")
				sets := drainChanges(d)
				require.Len(t, sets, 1)
				cs := sets[0]
				require.Equal(t, "event", cs.Metadata.ScanType)
				require.Equal(t, 1, cs.Metadata.TotalChanges)
				require.Empty(t, cs.Deleted)
				require.Len(t, cs.Updated, 1)
				row := cs.Updated[0]
				require.Equal(t, core.ResourceIdentifier{Kind: kind, Name: "ceph", Namespace: "rook-ceph"}, row.Identifier)
				require.Equal(t, core.ChangeTypeUpdated, row.ChangeType)
				require.Equal(t, d.enrichData(obj.Object, nil), row.Data, "the row must be the document a full scan stores")
				data, _ := row.Data.(map[string]interface{})
				got, _, _ := unstructured.NestedString(data, "status", "ceph", "lastChecked")
				require.Equal(t, lastChecked, got)
			}
		})
	}
}

// heartbeatRM serves one CephCluster; full scans are counted by its paged
// CephCluster listing (runFullScan lists that kind once per scan). Every list
// carries a resourceVersion, so the workload watchers the scan starts resume
// from it and queue no scans of their own.
func heartbeatRM() *fakeObserver {
	return &fakeObserver{
		items:           map[string][]unstructured.Unstructured{"CephCluster": {*rookCR("CephCluster", 7, "Ready", "t0")}},
		resourceVersion: "100",
	}
}

// Rook rewrites a CephCluster's .status about every 60 s. Over ten minutes of
// those heartbeats the agent runs only its scheduled scans (every 5 min here),
// not one scan per heartbeat, and each heartbeat still refreshes the row.
func TestRookStatusHeartbeatDoesNotQueueFullScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := heartbeatRM()
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: 5 * time.Minute})
		d.fullScanTicker = time.NewTicker(5 * time.Minute)
		defer d.fullScanTicker.Stop()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var heartbeatRows atomic.Int32
		drained := make(chan struct{})
		go func() {
			defer close(drained)
			for {
				select {
				case <-ctx.Done():
					return
				case cs := <-d.changeChannel:
					if cs.Metadata.ScanType == "event" && len(cs.Updated) == 1 && cs.Updated[0].Identifier.Kind == "CephCluster" {
						heartbeatRows.Add(1)
					}
				}
			}
		}()
		done := make(chan struct{})
		go func() { defer close(done); d.runPeriodicFullScans(ctx) }()

		// The initial scan lists the CephCluster.
		d.TriggerFullScan()
		synctest.Wait()
		require.EqualValues(t, 1, rm.listCount("CephCluster"), "the initial scan")

		// Heartbeats at 0:30, 1:30 ... 9:30; scheduled scans at 5:00 and 10:00.
		time.Sleep(30 * time.Second)
		for range 10 {
			d.processResourceEvent(context.Background(), rookGVK("CephCluster"), rookCR("CephCluster", 7, "Ready", time.Now().String()), watch.Modified)
			time.Sleep(time.Minute)
		}
		synctest.Wait()
		require.EqualValues(t, 3, rm.listCount("CephCluster"), "status heartbeats must not add scans: initial + 2 scheduled")
		require.EqualValues(t, 10, heartbeatRows.Load(), "every heartbeat refreshes the CR's row")

		stopPeriodic(d, cancel, done)
		<-drained
	})
}

// storageClassRM serves a Ceph and a non-Ceph StorageClass and
// VolumeSnapshotClass, so a complete scan publishes both kinds of class.
func storageClassRM() *fakeObserver {
	class := func(kind, name, field, driver string) unstructured.Unstructured {
		return unstructured.Unstructured{Object: map[string]interface{}{
			"kind": kind, "metadata": map[string]interface{}{"name": name}, field: driver,
		}}
	}
	return &fakeObserver{items: map[string][]unstructured.Unstructured{
		"StorageClass": {
			class("StorageClass", "ceph-rbd", "provisioner", "rook-ceph.rbd.csi.ceph.com"),
			class("StorageClass", "local", "provisioner", "rancher.io/local-path"),
		},
		"VolumeSnapshotClass": {
			class("VolumeSnapshotClass", "ceph-snap", "driver", "rook-ceph.rbd.csi.ceph.com"),
			class("VolumeSnapshotClass", "ebs-snap", "driver", "ebs.csi.aws.com"),
		},
	}}
}

func claimOf(kind, class string) *unstructured.Unstructured {
	field := "storageClassName"
	if kind == "VolumeSnapshot" {
		field = "volumeSnapshotClassName"
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"kind":     kind,
		"metadata": map[string]interface{}{"name": "data-" + class, "namespace": "ci", "resourceVersion": "3"},
		"spec":     map[string]interface{}{field: class},
	}}
}

// A CI cluster that creates and deletes non-Ceph PVCs and snapshots all day
// must not scan for each one: only a claim whose class the last scan saw as
// Ceph-backed, or whose class it has not seen, queues a scan. Only the Ceph-backed
// claim's own row is emitted (agent-data-scope criterion 8), and a deletion that
// could not be delivered still scans.
func TestNonCephPVCAddedDoesNotQueueScan(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError}))
	d := NewEventBasedCephDiscoverer(storageClassRM(), logger, config.DiscoveryConfig{EventSendTimeout: 10 * time.Millisecond})
	complete := false
	scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		complete = cs.Metadata.IsFinalBatch
		return nil
	})
	require.True(t, complete, "the fixture must yield a complete scan")

	for _, tc := range []struct {
		gvk                 schema.GroupVersionKind
		kind, ceph, foreign string
	}{
		{schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"}, "PersistentVolumeClaim", "ceph-rbd", "local"},
		{schema.GroupVersionKind{Group: snapshotAPIGroup, Version: "v1", Kind: "VolumeSnapshot"}, "VolumeSnapshot", "ceph-snap", "ebs-snap"},
	} {
		gvk := tc.gvk
		d.processResourceEvent(context.Background(), gvk, claimOf(tc.kind, tc.foreign), watch.Added)
		require.Zero(t, queuedScans(d), "a non-Ceph %s Added must not queue a scan", tc.kind)
		require.Empty(t, drainChanges(d), "and its row is not reported")

		d.processResourceEvent(context.Background(), gvk, claimOf(tc.kind, tc.ceph), watch.Added)
		require.Equal(t, 1, queuedScans(d), "a Ceph-backed %s Added must queue a scan", tc.kind)
		require.Len(t, drainChanges(d), 1, "its row is emitted")

		d.processResourceEvent(context.Background(), gvk, claimOf(tc.kind, "created-after-the-scan"), watch.Added)
		require.Equal(t, 1, queuedScans(d), "a %s of a class the last scan did not see must queue a scan", tc.kind)
		require.Empty(t, drainChanges(d), "and is not reported until a scan decides it")

		d.handleResourceDeletion(context.Background(), gvk, claimOf(tc.kind, tc.foreign))
		require.Zero(t, queuedScans(d), "a non-Ceph %s deletion must not queue a scan", tc.kind)
		require.Empty(t, drainChanges(d), "and ships nothing: it was never reported")

		d.handleResourceDeletion(context.Background(), gvk, claimOf(tc.kind, "created-after-the-scan"))
		require.Equal(t, 1, queuedScans(d), "a %s deletion of a class not seen queues the scan that sweeps its row", tc.kind)
		require.Empty(t, drainChanges(d))

		d.handleResourceDeletion(context.Background(), gvk, claimOf(tc.kind, tc.ceph))
		require.Equal(t, 1, queuedScans(d), "a Ceph-backed %s deletion must queue a scan", tc.kind)
		drainChanges(d)

		// A deletion the agent could not deliver is never silent.
		for len(d.changeChannel) < cap(d.changeChannel) {
			d.changeChannel <- &core.ChangeSet{}
		}
		d.handleResourceDeletion(context.Background(), gvk, claimOf(tc.kind, tc.ceph))
		require.Equal(t, 1, queuedScans(d), "a dropped Ceph-backed %s deletion must queue a scan", tc.kind)
		drainChanges(d)
	}
}

// Operator Deployments are re-detected by the scan (their rows are virtual
// kinds), so their events queue a scan and emit no row. A plain workload
// Deployment only upserts its row.
func TestOperatorDeploymentEventQueuesFullScanOnly(t *testing.T) {
	d := newDeletionTestDiscoverer(t)
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	deployGVK := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
	for _, ev := range []watch.EventType{watch.Added, watch.Modified} {
		eventStep(t, d, deployGVK, deployment("rook-ceph-operator", "rook-ceph", map[string]interface{}{"app": "rook-ceph-operator"}), ev, true, "a Rook operator Deployment event")
		eventStep(t, d, deployGVK, deployment("ceph-csi-controller-manager", "rook-ceph", nil), ev, true, "a ceph-csi controller-manager event")
		eventStep(t, d, deployGVK, deployment("rook-ceph-mgr-a", "rook-ceph", nil), ev, false, "a workload Deployment event")
	}
}

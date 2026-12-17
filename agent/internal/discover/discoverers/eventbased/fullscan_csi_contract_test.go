package eventbased

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func csiContractObject(name string, spec, status map[string]any) unstructured.Unstructured {
	return unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": name, "namespace": "storage", "resourceVersion": "7"}, "spec": spec, "status": status}}
}

func TestFullScanCSIReportsDriversAndWorkloadsFromConsistentSnapshot(t *testing.T) {
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"CephCluster":    {csiContractObject("ceph", nil, nil)},
		"Driver":         {csiContractObject("rbd.csi.ceph.com", nil, nil), csiContractObject("cephfs.csi.ceph.com", nil, nil), csiContractObject("nfs.csi.ceph.com", nil, nil), csiContractObject("nvmeof.csi.ceph.com", nil, nil)},
		"OperatorConfig": {csiContractObject("defaults", nil, nil)},
		"Deployment":     {csiContractObject("rbd.csi.ceph.com-ctrlplugin", map[string]any{"replicas": int64(2)}, map[string]any{"readyReplicas": int64(2)})},
		"DaemonSet":      {csiContractObject("rbd.csi.ceph.com-nodeplugin", nil, map[string]any{"numberReady": int64(3), "desiredNumberScheduled": int64(3)})},
		"Pod":            {csiContractObject("rbd.csi.ceph.com-nodeplugin-x7k2p", nil, nil)},
	}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	var batches []*core.ChangeSet
	scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error { batches = append(batches, cs); return nil })
	require.GreaterOrEqual(t, len(batches), 2)
	require.True(t, batches[len(batches)-1].Metadata.IsFinalBatch)
	require.Equal(t, len(batches), batches[len(batches)-1].Metadata.TotalBatches)
	found := map[string]core.ResourceChange{}
	for _, batch := range batches {
		for _, change := range batch.Updated {
			found[change.Identifier.Kind+"/"+change.Identifier.Name] = change
		}
	}
	require.Contains(t, found, "Pod/rbd.csi.ceph.com-nodeplugin-x7k2p")
	require.Contains(t, found, "Deployment/rbd.csi.ceph.com-ctrlplugin")
	require.Contains(t, found, "DaemonSet/rbd.csi.ceph.com-nodeplugin")
	require.Contains(t, found, "CSIOperatorConfig/defaults")
	require.Contains(t, found, "CSIDriver/rbd.csi.ceph.com")
	require.Contains(t, found, "CSIDriver/cephfs.csi.ceph.com")
	require.NotContains(t, found, "CSIDriver/nfs.csi.ceph.com")
	require.NotContains(t, found, "CSIDriver/nvmeof.csi.ceph.com", "an NVMe-oF driver is out of scope, not reported at all")
	rbdHealth, _, err := unstructured.NestedString(changeData(t, found["CSIDriver/rbd.csi.ceph.com"]), "_cefiro", "health")
	require.NoError(t, err)
	require.Equal(t, "Healthy", rbdHealth)
	unknown, present, err := unstructured.NestedString(changeData(t, found["CSIDriver/cephfs.csi.ceph.com"]), "_cefiro", "health")
	require.NoError(t, err)
	require.True(t, present, "explicit unknown must replace previously healthy state")
	require.Empty(t, unknown)
}

func TestFullScanCSIReadFailuresSuppressCleanup(t *testing.T) {
	for _, kind := range []string{"Driver", "OperatorConfig", "Deployment", "DaemonSet", "Pod"} {
		t.Run(kind, func(t *testing.T) {
			rm := &fakeObserver{listErr: map[string]error{kind: errors.New("listing unavailable")}, items: map[string][]unstructured.Unstructured{
				"CephCluster": {csiContractObject("ceph", nil, nil)},
				"Driver":      {csiContractObject("rbd.csi.ceph.com", nil, nil)},
			}}
			d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
			require.True(t, scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
				require.False(t, cs.Metadata.IsFinalBatch, "failed %s read cannot authorize stale cleanup", kind)
				return nil
			}))
		})
	}
	missing := &fakeObserver{noCRD: map[string]bool{"Driver": true, "OperatorConfig": true}}
	d := NewEventBasedCephDiscoverer(missing, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	complete := false
	scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error { complete = cs.Metadata.IsFinalBatch; return nil })
	require.True(t, complete, "uninstalled CRDs are authoritative absence")
}

func TestSnapshotEventAllowlistIncludesOnlyCephClassesAndTheirContents(t *testing.T) {
	classes := map[string]bool{}
	var noted []string
	note := func(ns, name, _ string) { noted = append(noted, ns+"/"+name) }
	for _, kind := range []string{"VolumeSnapshot", "VolumeGroupSnapshot"} {
		classKind, specKey, contentKey := kind+"Class", "volumeSnapshotClassName", "boundVolumeSnapshotContentName"
		if kind == "VolumeGroupSnapshot" {
			specKey, contentKey = "volumeGroupSnapshotClassName", "boundVolumeGroupSnapshotContentName"
		}
		class := map[string]any{"metadata": map[string]any{"name": "ceph"}, "driver": "rbd.csi.ceph.com"}
		collectCephStorageObject(classKind, class, classes, note)
		for _, className := range []string{"foreign", "ceph"} {
			obj := csiContractObject("snapshot", map[string]any{specKey: className}, map[string]any{contentKey: "content"})
			collectCephStorageObject(kind, obj.Object, classes, note)
		}
	}
	collectCephStorageObject("VolumeSnapshot", map[string]any{}, classes, note)
	require.Equal(t, []string{"storage/VolumeSnapshot/snapshot", "default/VolumeSnapshotContent/content", "storage/VolumeGroupSnapshot/snapshot", "default/VolumeGroupSnapshotContent/content"}, noted)
}

func TestFullScanWorkloadTransportFailuresPropagate(t *testing.T) {
	// The ceph-csi-operator's connections and profiles are 5 MiB each, so the
	// batcher flushes while the scan reads them; their flush failure ends the scan.
	for _, kind := range []string{"CephConnection", "ClientProfile"} {
		t.Run(kind, func(t *testing.T) {
			d := NewEventBasedCephDiscoverer(hugeCSIProfileRM(), slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
			failure := errors.New("report stream disconnected")
			batcher := &fullScanBatcher{scanTime: time.Now(), emit: func(cs *core.ChangeSet) error {
				for _, ch := range cs.Updated {
					if ch.Identifier.Kind == kind {
						return failure
					}
				}
				return nil
			}}
			require.ErrorIs(t, d.scanCSIProfiles(context.Background(), nil, batcher), failure)
			require.ErrorIs(t, batcher.emitErr, failure)
		})
	}
	for _, kind := range []string{"Pod", "Deployment", "DaemonSet", "Driver", "ConfigMap"} {
		t.Run(kind, func(t *testing.T) {
			name := "rook-ceph-mon-a" // a workload of the Ceph stack, which the scan reports
			switch kind {
			case "Driver":
				name = "rbd.csi.ceph.com"
			case "ConfigMap":
				name = "rook-ceph-operator-config"
			}
			rm := &fakeObserver{items: map[string][]unstructured.Unstructured{kind: {csiContractObject(name, nil, nil)}}}
			d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
			failure := errors.New("report stream disconnected")
			batcher := &fullScanBatcher{bytes: maxFullScanBatchBytes, emit: func(cs *core.ChangeSet) error {
				require.Len(t, cs.Updated, 1)
				require.False(t, cs.Metadata.IsFinalBatch)
				return failure
			}}
			ctx := context.Background()
			idx := newWorkloadIndex(ctx, d, nil)
			var err error
			switch kind {
			case "Driver":
				err = d.scanCSIDrivers(ctx, nil, batcher, idx, newOperatorEvidence())
			case "ConfigMap":
				err = d.scanRookConfigMaps(ctx, nil, batcher)
			default:
				err = d.scanWorkloads(ctx, nil, batcher, map[string]struct{}{"storage": {}}, idx)
			}
			require.ErrorIs(t, err, failure)
			require.ErrorIs(t, batcher.emitErr, failure)
			require.Zero(t, batcher.emitted)
		})
	}
}

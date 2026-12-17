package eventbased

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var updateFullScanGolden = flag.Bool("update-full-scan-golden", false, "rewrite testdata/full_scan_golden.json")

// goldenObject is one listed object: its kind, namespace ("" for a
// cluster-scoped one), name and resourceVersion, with fields merged on top
// of its metadata.
func goldenObject(kind, namespace, name, rv string, fields map[string]interface{}) unstructured.Unstructured {
	meta := map[string]interface{}{"name": name, "uid": "uid-" + name, "resourceVersion": rv}
	if namespace != "" {
		meta["namespace"] = namespace
	}
	obj := map[string]interface{}{"kind": kind, "metadata": meta}
	for k, v := range fields {
		if k == "metadata" {
			maps.Copy(meta, v.(map[string]interface{}))
			continue
		}
		obj[k] = v
	}
	return unstructured.Unstructured{Object: obj}
}

func goldenWorkload(kind, namespace, name string, labels map[string]interface{}, desired, ready int64) unstructured.Unstructured {
	fields := map[string]interface{}{"metadata": map[string]interface{}{"generation": int64(1)}}
	if labels != nil {
		fields["metadata"].(map[string]interface{})["labels"] = labels
	}
	if kind == "DaemonSet" {
		fields["status"] = map[string]interface{}{"observedGeneration": int64(1), "desiredNumberScheduled": desired, "numberReady": ready}
	} else {
		fields["spec"] = map[string]interface{}{"replicas": desired}
		fields["status"] = map[string]interface{}{"observedGeneration": int64(1), "readyReplicas": ready}
	}
	return goldenObject(kind, namespace, name, "21", fields)
}

// goldenClusterItems is a cluster that reaches every source of the full scan:
// the census's Namespace, a Rook cluster in rook-ceph with its operator, a
// ceph-csi operator in ceph-csi with one healthy and one unreconciled driver,
// its CephConnection and ClientProfiles, Ceph-backed and foreign storage
// classes, claims and snapshots in the app namespace, and workloads inside
// and outside the tracked namespaces, of the Ceph stack and others. Its
// objects carry managedFields, the last-applied annotation and a Helm
// release, which the scan strips or reports.
func goldenClusterItems() map[string][]unstructured.Unstructured {
	rbd := "rook-ceph.rbd.csi.ceph.com"
	return map[string][]unstructured.Unstructured{
		"Namespace": {goldenObject("Namespace", "", "kube-system", "1", map[string]interface{}{"metadata": map[string]interface{}{"uid": "installation-1"}})},
		"CephCluster": {goldenObject("CephCluster", "rook-ceph", "prod", "11", map[string]interface{}{
			"metadata": map[string]interface{}{
				"uid":        "cluster-1",
				"generation": int64(3),
				"annotations": map[string]interface{}{
					"meta.helm.sh/release-name":                        "rook-ceph-cluster",
					"kubectl.kubernetes.io/last-applied-configuration": `{"kind":"CephCluster"}`,
				},
				"managedFields": []interface{}{map[string]interface{}{"manager": "helm", "operation": "Update"}},
			},
			"spec":   map[string]interface{}{"cephVersion": map[string]interface{}{"image": "quay.io/ceph/ceph:v19.2.3"}},
			"status": map[string]interface{}{"phase": "Ready"},
		})},
		"CephBlockPool": {goldenObject("CephBlockPool", "rook-ceph", "replicapool", "12", map[string]interface{}{
			"spec": map[string]interface{}{"replicated": map[string]interface{}{"size": int64(3)}}, "status": map[string]interface{}{"phase": "Ready"},
		})},
		"CephFilesystem": {goldenObject("CephFilesystem", "rook-ceph", "myfs", "13", nil)},
		"StorageClass": {
			goldenObject("StorageClass", "", "ceph-rbd", "14", map[string]interface{}{"provisioner": rbd, "parameters": map[string]interface{}{"clusterID": "rook-ceph"}}),
			goldenObject("StorageClass", "", "local-path", "14", map[string]interface{}{"provisioner": "rancher.io/local-path"}),
			goldenObject("StorageClass", "", "ceph-bucket", "14", map[string]interface{}{"provisioner": "rook-ceph.ceph.rook.io/bucket"}),
		},
		"CephObjectStore": {goldenObject("CephObjectStore", "rook-ceph", "my-store", "13", map[string]interface{}{
			"spec": map[string]interface{}{"gateway": map[string]interface{}{"instances": int64(1), "port": int64(80)}}, "status": map[string]interface{}{"phase": "Ready"},
		})},
		// Claims and buckets are reported whole whatever their provisioner
		// (agent-data-scope criterion 8); a bucket leaves without its
		// spec.authentication (criterion 24).
		"ObjectBucketClaim": {
			goldenObject("ObjectBucketClaim", "app", "photos", "19", map[string]interface{}{"spec": map[string]interface{}{"storageClassName": "ceph-bucket"}}),
			goldenObject("ObjectBucketClaim", "app", "backups", "19", map[string]interface{}{"spec": map[string]interface{}{"storageClassName": "minio-bucket"}}),
		},
		"ObjectBucket": {
			goldenObject("ObjectBucket", "", "obc-app-photos", "19", map[string]interface{}{
				"apiVersion": "objectbucket.io/v1alpha1",
				"spec": map[string]interface{}{
					"storageClassName": "ceph-bucket",
					"authentication":   map[string]interface{}{"accessKeys": map[string]interface{}{"accessKeyId": "AKIA-NOT-SHIPPED", "secretAccessKey": "NOT-SHIPPED"}},
					"endpoint":         map[string]interface{}{"bucketHost": "rook-ceph-rgw-my-store.rook-ceph.svc", "bucketName": "photos"},
				},
			}),
			goldenObject("ObjectBucket", "", "obc-app-backups", "19", map[string]interface{}{
				"apiVersion": "objectbucket.io/v1alpha1",
				"spec":       map[string]interface{}{"storageClassName": "minio-bucket", "endpoint": map[string]interface{}{"bucketHost": "minio.apps.svc", "bucketName": "backups"}},
			}),
		},
		// Object storage wave 2a (object-storage criteria 134 to 136): a user, a
		// topic whose three endpoint URIs carry a credential (they leave without
		// it) and a notification in the app namespace, and a cluster-scoped COSI
		// Bucket.
		"CephObjectStoreUser": {goldenObject("CephObjectStoreUser", "app", "u1", "20", map[string]interface{}{
			"spec":   map[string]interface{}{"store": "my-store", "clusterNamespace": "rook-ceph"},
			"status": map[string]interface{}{"phase": "Ready", "info": map[string]interface{}{"secretName": "rook-ceph-object-user-my-store-u1"}},
		})},
		"CephBucketTopic": {goldenObject("CephBucketTopic", "app", "t1", "20", map[string]interface{}{
			"spec": map[string]interface{}{
				"objectStoreName": "my-store", "objectStoreNamespace": "rook-ceph",
				"endpoint": map[string]interface{}{
					"http":  map[string]interface{}{"uri": "http://user:http-secret@webhook.app.svc:8080/events", "sendCloudEvents": false},
					"amqp":  map[string]interface{}{"uri": "amqp://guest:amqp-secret@broker.app.svc:5672/vhost", "ackLevel": "broker"},
					"kafka": map[string]interface{}{"uri": "kafka://kafka-user@kafka.app.svc:9092", "userSecretRef": map[string]interface{}{"name": "kafka-user", "key": "user"}},
				},
			},
		})},
		"CephBucketNotification": {goldenObject("CephBucketNotification", "app", "n1", "20", map[string]interface{}{
			"spec": map[string]interface{}{"topic": "t1", "events": []interface{}{"s3:ObjectCreated:*"}},
		})},
		"Bucket": {goldenObject("Bucket", "", "bucket-1", "20", map[string]interface{}{
			"spec": map[string]interface{}{"bucketClaim": map[string]interface{}{"name": "claim-1", "namespace": "app"}, "bucketClassName": "ceph"},
		})},
		"VolumeSnapshotClass": {
			goldenObject("VolumeSnapshotClass", "", "ceph-snap", "15", map[string]interface{}{"driver": rbd}),
			goldenObject("VolumeSnapshotClass", "", "ebs-snap", "15", map[string]interface{}{"driver": "ebs.csi.aws.com"}),
		},
		"VolumeSnapshot": {
			goldenObject("VolumeSnapshot", "app", "snap-1", "16", map[string]interface{}{
				"spec":   map[string]interface{}{"volumeSnapshotClassName": "ceph-snap"},
				"status": map[string]interface{}{"boundVolumeSnapshotContentName": "snapcontent-1"},
			}),
			goldenObject("VolumeSnapshot", "app", "snap-2", "16", map[string]interface{}{"spec": map[string]interface{}{"volumeSnapshotClassName": "ebs-snap"}}),
		},
		"VolumeSnapshotContent":    {goldenObject("VolumeSnapshotContent", "", "snapcontent-1", "17", map[string]interface{}{"status": map[string]interface{}{"snapshotHandle": "0001-rook-ceph-csi-snap-1"}})},
		"VolumeGroupSnapshotClass": {goldenObject("VolumeGroupSnapshotClass", "", "ceph-group", "18", map[string]interface{}{"driver": rbd})},
		"VolumeGroupSnapshot": {goldenObject("VolumeGroupSnapshot", "app", "group-1", "18", map[string]interface{}{
			"spec":   map[string]interface{}{"volumeGroupSnapshotClassName": "ceph-group"},
			"status": map[string]interface{}{"boundVolumeGroupSnapshotContentName": "groupcontent-1"},
		})},
		"VolumeGroupSnapshotContent": {goldenObject("VolumeGroupSnapshotContent", "", "groupcontent-1", "18", nil)},
		"PersistentVolumeClaim": {
			goldenObject("PersistentVolumeClaim", "app", "data", "19", map[string]interface{}{"spec": map[string]interface{}{"storageClassName": "ceph-rbd"}}),
			goldenObject("PersistentVolumeClaim", "app", "scratch", "19", map[string]interface{}{"spec": map[string]interface{}{"storageClassName": "local-path"}}),
			goldenObject("PersistentVolumeClaim", "tenant", "static", "19", nil),
		},
		"Deployment": {
			goldenWorkload("Deployment", "rook-ceph", "rook-ceph-operator", map[string]interface{}{"operator": "rook"}, 1, 1),
			goldenWorkload("Deployment", "rook-ceph", "rook-ceph-mgr-a", nil, 1, 1),
			goldenWorkload("Deployment", "ceph-csi", "ceph-csi-controller-manager", map[string]interface{}{"app.kubernetes.io/name": "ceph-csi-operator"}, 1, 1),
			goldenWorkload("Deployment", "ceph-csi", rbd+"-ctrlplugin", nil, 2, 2),
			goldenWorkload("Deployment", "app", "web", nil, 2, 1),
			// Another team's workloads in tracked namespaces: not the Ceph
			// stack, so never reported (agent-data-scope).
			goldenWorkload("Deployment", "rook-ceph", "grafana", map[string]interface{}{"app": "grafana"}, 1, 1),
		},
		"DaemonSet": {
			goldenWorkload("DaemonSet", "ceph-csi", rbd+"-nodeplugin", nil, 3, 3),
			goldenWorkload("DaemonSet", "rook-ceph", "csi-rbdplugin", nil, 3, 2),
			goldenWorkload("DaemonSet", "app", "log-agent", nil, 3, 3),
			goldenWorkload("DaemonSet", "ceph-csi", "node-exporter", map[string]interface{}{"app": "node-exporter"}, 3, 3),
		},
		"Pod": {
			goldenObject("Pod", "rook-ceph", "rook-ceph-mon-a", "22", map[string]interface{}{"status": map[string]interface{}{"phase": "Running"}}),
			goldenObject("Pod", "ceph-csi", "csi-node-x", "22", map[string]interface{}{"status": map[string]interface{}{"phase": "Running"}}),
			goldenObject("Pod", "app", "web-1", "22", nil),
			goldenObject("Pod", "rook-ceph", "grafana-0", "22", map[string]interface{}{"metadata": map[string]interface{}{"labels": map[string]interface{}{"app": "grafana"}}}),
		},
		"ConfigMap": {
			goldenObject("ConfigMap", "rook-ceph", "rook-ceph-operator-config", "23", map[string]interface{}{"data": map[string]interface{}{"ROOK_CSI_ENABLE_RBD": "true"}}),
			goldenObject("ConfigMap", "rook-ceph", "rook-ceph-mon-endpoints", "23", map[string]interface{}{"data": map[string]interface{}{"data": "a=10.0.0.1:6789,b=10.0.0.2:6789"}}),
			goldenObject("ConfigMap", "app", "settings", "23", nil),
		},
		"CephConnection": {goldenObject("CephConnection", "ceph-csi", "rook-conn", "24", map[string]interface{}{"spec": map[string]interface{}{"monitors": []interface{}{"10.0.0.1:3300"}}})},
		"ClientProfile": {
			goldenObject("ClientProfile", "ceph-csi", "profile-a", "24", map[string]interface{}{"spec": map[string]interface{}{"cephConnectionRef": map[string]interface{}{"name": "rook-conn"}}}),
			goldenObject("ClientProfile", "ceph-csi", "profile-orphan", "24", map[string]interface{}{"spec": map[string]interface{}{"cephConnectionRef": map[string]interface{}{"name": "gone"}}}),
		},
		"Driver": {
			goldenObject("Driver", "ceph-csi", rbd, "25", nil),
			goldenObject("Driver", "ceph-csi", "rook-ceph.cephfs.csi.ceph.com", "25", nil),
			goldenObject("Driver", "ceph-csi", "rook-ceph.nfs.csi.ceph.com", "25", nil),
		},
		"OperatorConfig": {goldenObject("OperatorConfig", "ceph-csi", "ceph-csi-operator-config", "25", nil)},
	}
}

// goldenScenarios are the scans the golden records: the whole cluster, and
// the same cluster with group snapshots not installed, VolumeSnapshot and the
// Driver CRs forbidden, and the CephConnection listing failing.
func goldenScenarios() map[string]*fakeObserver {
	forbidden := func(resource string) error {
		return apierrors.NewForbidden(schema.GroupResource{Resource: resource}, "", errors.New("RBAC: access denied"))
	}
	return map[string]*fakeObserver{
		"complete": {items: goldenClusterItems(), resourceVersion: "42"},
		"partial": {
			items:           goldenClusterItems(),
			resourceVersion: "42",
			noCRD:           map[string]bool{"VolumeGroupSnapshotClass": true, "VolumeGroupSnapshot": true, "VolumeGroupSnapshotContent": true},
			listErr: map[string]error{
				"VolumeSnapshot": forbidden("volumesnapshots"),
				"Driver":         forbidden("drivers"),
				"CephConnection": errors.New("apiserver timeout"),
			},
		},
	}
}

type goldenChange struct {
	Kind            string          `json:"kind"`
	Namespace       string          `json:"namespace,omitempty"`
	Name            string          `json:"name"`
	ResourceVersion string          `json:"resource_version,omitempty"`
	ChangeType      string          `json:"change_type,omitempty"`
	RawJSON         string          `json:"raw_json,omitempty"`
	Data            json.RawMessage `json:"data,omitempty"`
}

type goldenSet struct {
	ScanType     string         `json:"scan_type"`
	ScanTime     string         `json:"scan_time"`
	TotalChanges int            `json:"total_changes"`
	IsFinalBatch bool           `json:"is_final_batch,omitempty"`
	TotalBatches int            `json:"total_batches,omitempty"`
	Changes      []goldenChange `json:"changes,omitempty"`
}

type goldenScan struct {
	Partial          bool                `json:"partial"`
	Error            string              `json:"error,omitempty"`
	Sets             []goldenSet         `json:"sets"`
	RookNamespaces   []string            `json:"rook_namespaces"`
	StorageAllowlist map[string][]string `json:"storage_allowlist"`
	StorageClasses   map[string]bool     `json:"storage_classes"`
	Listings         map[string]string   `json:"listings"`
	SourceFailures   map[string]float64  `json:"source_failures"`
}

// goldenRecord is what one scan of rm produced: every set it emitted, its
// changes sorted by kind, namespace and name (the scan visits the tracked
// namespaces in map order), with each change's exact raw_json; the scope it
// published; and the source failures it counted. The census's collection time
// and every scan time are replaced by what they stand for.
func goldenRecord(t *testing.T, rm *fakeObserver) goldenScan {
	t.Helper()
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	before := sourceFailureSnapshot(t)
	var sets []*core.ChangeSet
	partial, err := d.runFullScan(context.Background(), func(cs *core.ChangeSet) error {
		sets = append(sets, cs)
		return nil
	})
	out := goldenScan{
		Partial:          partial,
		StorageAllowlist: map[string][]string{},
		StorageClasses:   d.getStorageClasses(),
		Listings:         map[string]string{},
		SourceFailures:   map[string]float64{},
	}
	if err != nil {
		out.Error = err.Error()
	}
	var scanStart *core.ChangeSet
	for _, cs := range sets {
		set := goldenSet{ScanType: cs.Metadata.ScanType, TotalChanges: cs.Metadata.TotalChanges, IsFinalBatch: cs.Metadata.IsFinalBatch, TotalBatches: cs.Metadata.TotalBatches}
		switch {
		case cs.Metadata.ScanType != "full":
			set.ScanTime = "census collection time"
		case scanStart == nil:
			scanStart, set.ScanTime = cs, "scan start"
		case cs.Metadata.ScanTime.Equal(scanStart.Metadata.ScanTime):
			set.ScanTime = "scan start"
		default:
			set.ScanTime = "another time: " + cs.Metadata.ScanTime.Sub(scanStart.Metadata.ScanTime).String()
		}
		for _, changes := range [][]core.ResourceChange{cs.Added, cs.Updated, cs.Deleted} {
			for _, c := range changes {
				gc := goldenChange{Kind: c.Identifier.Kind, Namespace: c.Identifier.Namespace, Name: c.Identifier.Name, ResourceVersion: c.ResourceVersion, ChangeType: c.ChangeType, RawJSON: string(c.RawJSON)}
				if c.RawJSON == nil {
					data, _ := c.Data.(map[string]interface{})
					if _, ok := data["collected_at"]; ok {
						data = maps.Clone(data)
						data["collected_at"] = "census collection time"
					}
					raw, err := json.Marshal(data)
					require.NoError(t, err)
					gc.Data = raw
				}
				set.Changes = append(set.Changes, gc)
			}
		}
		slices.SortFunc(set.Changes, func(a, b goldenChange) int {
			return strings.Compare(a.Kind+"/"+a.Namespace+"/"+a.Name, b.Kind+"/"+b.Namespace+"/"+b.Name)
		})
		out.Sets = append(out.Sets, set)
	}
	out.RookNamespaces = slices.Sorted(slices.Values(d.getRookNamespaces()))
	for ns, names := range d.getStorageNamespaces() {
		out.StorageAllowlist[ns] = slices.Sorted(maps.Keys(names))
	}
	d.listingMu.Lock()
	for k, v := range d.listingVersions {
		out.Listings[fmt.Sprintf("%s/%s ns=%s label=%s field=%s", k.group, k.kind, k.namespace, k.label, k.field)] = v
	}
	d.listingMu.Unlock()
	for source, n := range before {
		if delta := sourceFailures(t, source) - n; delta != 0 {
			out.SourceFailures[source] = delta
		}
	}
	return out
}

// TestFullScanGolden pins what a full scan sends and publishes, byte for
// byte, so a refactor of the scan cannot change its wire output or its
// scope unnoticed. Regenerate with -update-full-scan-golden only for a
// change meant to alter them, and review the diff.
func TestFullScanGolden(t *testing.T) {
	got := map[string]goldenScan{}
	for name, rm := range goldenScenarios() {
		got[name] = goldenRecord(t, rm)
	}
	raw, err := json.MarshalIndent(got, "", "  ")
	require.NoError(t, err)
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "full_scan_golden.json")
	if *updateFullScanGolden {
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, raw, 0o600))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, string(want), string(raw), "the full scan's output changed; rerun with -update-full-scan-golden if that was meant")
}

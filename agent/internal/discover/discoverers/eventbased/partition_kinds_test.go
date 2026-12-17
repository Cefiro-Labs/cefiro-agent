package eventbased

import (
	"errors"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Spec: rados-namespaces-and-subvolume-groups criteria 16 to 20.

var partitionKinds = []string{"CephBlockPoolRadosNamespace", "CephFilesystemSubVolumeGroup", "CephClient"}

func partitionObject(kind, name string, spec, status map[string]interface{}) unstructured.Unstructured {
	obj := map[string]interface{}{
		"apiVersion": "ceph.rook.io/v1", "kind": kind,
		"metadata": map[string]interface{}{"name": name, "namespace": "rook-ceph", "uid": "uid-" + name, "resourceVersion": "1"},
	}
	if spec != nil {
		obj["spec"] = spec
	}
	if status != nil {
		obj["status"] = status
	}
	return unstructured.Unstructured{Object: obj}
}

func partitionItems() map[string][]unstructured.Unstructured {
	return map[string][]unstructured.Unstructured{
		"CephBlockPoolRadosNamespace":  {partitionObject("CephBlockPoolRadosNamespace", "ns1", map[string]interface{}{"blockPoolName": "replicapool"}, map[string]interface{}{"phase": "Ready", "info": map[string]interface{}{"clusterID": "abc"}})},
		"CephFilesystemSubVolumeGroup": {partitionObject("CephFilesystemSubVolumeGroup", "grp1", map[string]interface{}{"filesystemName": "myfs"}, map[string]interface{}{"phase": "Ready"})},
		"CephClient": {partitionObject("CephClient", "client1", map[string]interface{}{
			"caps": map[string]interface{}{"mon": "allow r"}, "name": "client1", "secretName": "rook-ceph-client-client1", "removeSecret": false,
		}, map[string]interface{}{"phase": "Ready", "info": map[string]interface{}{"secretName": "rook-ceph-client-client1"}, "observedGeneration": int64(2)})},
	}
}

// Criteria 16 and 19: the full scan lists the three kinds, reports each object
// under its kind with its spec and status whole, and never lists a Secret.
func TestFullScanReportsThePartitionKindsAndNeverReadsASecret(t *testing.T) {
	rm := &fakeObserver{items: partitionItems()}
	_, sets, partial := runScanCollect(t, rm)
	require.False(t, partial)
	require.True(t, hasTrailer(sets))

	seen := map[string]core.ResourceChange{}
	for _, cs := range sets {
		for _, group := range [][]core.ResourceChange{cs.Added, cs.Updated} {
			for _, c := range group {
				seen[c.Identifier.Kind] = c
			}
		}
	}
	for _, kind := range partitionKinds {
		require.Contains(t, seen, kind)
		require.Equal(t, 1, rm.listCount(kind), kind)
	}
	client := changeData(t, seen["CephClient"])
	spec, _ := client["spec"].(map[string]interface{})
	assert.Equal(t, "rook-ceph-client-client1", spec["secretName"])
	assert.Contains(t, spec, "caps")
	assert.Contains(t, spec, "removeSecret")
	status, _ := client["status"].(map[string]interface{})
	assert.Equal(t, "Ready", status["phase"])
	assert.Contains(t, status, "info")
	assert.Zero(t, rm.listCount("Secret"), "a CephClient row names its Secret and never reads it")
}

// Criterion 16: a scan that cannot list one of the kinds is partial, so it
// sends no trailer and no stored row of any kind is removed.
func TestFullScanThatCannotListAPartitionKindIsPartial(t *testing.T) {
	for _, kind := range partitionKinds {
		t.Run(kind, func(t *testing.T) {
			rm := &fakeObserver{items: partitionItems(), listErr: map[string]error{kind: errors.New("boom")}}
			_, sets, partial := runScanCollect(t, rm)
			assert.True(t, partial)
			assert.False(t, hasTrailer(sets))
		})
	}
}

// Criterion 17: a confirmed-absent CRD skips the kind, the scan stays complete
// and the trailer's kind availability records it.
func TestFullScanRecordsAbsentPartitionCRDsInKindAvailability(t *testing.T) {
	rm := &fakeObserver{noCRD: map[string]bool{}}
	for _, kind := range partitionKinds {
		rm.noCRD[kind] = true
	}
	_, sets, partial := runScanCollect(t, rm)
	require.False(t, partial)
	ka := trailerOf(t, sets).Metadata.KindAvailability
	require.NotNil(t, ka)
	for _, kind := range partitionKinds {
		assert.Contains(t, ka.ConfirmedAbsent, core.GroupKind{Group: rookCephAPIGroup, Kind: kind})
	}
}

// Criterion 20: the three kinds join no storage allowlist, so their Events
// ship with the CephCluster namespace's, never from another namespace.
func TestPartitionKindEventsAreNotStorageAllowlisted(t *testing.T) {
	for _, kind := range partitionKinds {
		_, listed := storageEventKinds[kind]
		assert.False(t, listed, kind)
		event := map[string]interface{}{"involvedObject": map[string]interface{}{"kind": kind, "name": "x", "apiVersion": "ceph.rook.io/v1"}}
		assert.False(t, isStorageEvent(event, allow(kind+"/x")), kind)
	}
}

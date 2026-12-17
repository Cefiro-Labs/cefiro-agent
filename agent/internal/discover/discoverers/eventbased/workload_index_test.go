package eventbased

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// One full scan reads each listing ONCE, however many consumers ask for it: the
// cluster-wide Deployment stream for the operator candidates, and one
// Deployment + one DaemonSet listing per tracked namespace. Six call sites used
// to re-list: four label-selected cluster-wide reads for the Rook operator, one
// unselected read for the CSI operator, and per-namespace reads for the CSI
// rollups and the workload read model.
func TestWorkloadIndex_ListsEachListingOnce(t *testing.T) {
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"Deployment": {
			rookDeployment("rook-ceph-operator", "rook-ceph", "uid-1", "1", map[string]string{"operator": "rook"}),
			csiDeployment("rbd-provisioner", 1, 1, 1, ""),
		},
		"DaemonSet": {csiDaemonSet("csi-rbdplugin", 1, 1)},
	}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Minute})
	idx := newWorkloadIndex(context.Background(), d, nil)

	for i := 0; i < 5; i++ {
		ops, err := idx.operatorDeployments()
		require.NoError(t, err)
		require.Len(t, ops, 1, "only the operator candidate is retained")
		deps, err := idx.deploymentsIn("rook-ceph")
		require.NoError(t, err)
		require.Len(t, deps, 2)
		_, err = idx.daemonSetsIn("rook-ceph")
		require.NoError(t, err)
	}

	assert.EqualValues(t, 3, rm.totalListCount(), "one operator stream, one Deployment and one DaemonSet listing for the namespace")
}

// A failed listing must be reported to every consumer, not swallowed and cached
// as an empty result — an empty operator set on a "complete" scan would let the
// API's stale-cleanup delete a live operator's row.
func TestWorkloadIndex_ListErrorIsStickyAndReported(t *testing.T) {
	rm := &fakeObserver{listErr: map[string]error{"Deployment": context.DeadlineExceeded}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	idx := newWorkloadIndex(context.Background(), d, nil)

	for i := 0; i < 2; i++ {
		_, err := idx.operatorDeployments()
		require.Error(t, err, "the operator stream error must propagate")
		_, err = idx.deploymentsIn("rook-ceph")
		require.Error(t, err, "the namespace listing error must propagate")
	}
	assert.EqualValues(t, 2, rm.totalListCount(), "a failed listing must not be retried within one scan")
}

// An empty namespace would turn a per-namespace read back into the cluster-wide
// listing the index exists to avoid.
func TestWorkloadIndex_RefusesEmptyNamespace(t *testing.T) {
	rm := &fakeObserver{}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	idx := newWorkloadIndex(context.Background(), d, nil)

	_, err := idx.deploymentsIn("")
	require.Error(t, err)
	_, err = idx.daemonSetsIn("")
	require.Error(t, err)
	assert.Zero(t, rm.totalListCount())
}

func TestWorkloadIndex_CompleteLargeListingIsAccepted(t *testing.T) {
	items := func(n int) []unstructured.Unstructured {
		out := make([]unstructured.Unstructured, n)
		for i := range out {
			out[i] = unstructured.Unstructured{Object: map[string]interface{}{
				"metadata": map[string]interface{}{"name": fmt.Sprintf("d-%d", i), "namespace": "ns"},
			}}
		}
		return out
	}
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{"Deployment": items(10001)}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	idx := newWorkloadIndex(context.Background(), d, nil)

	ops, err := idx.operatorDeployments()
	require.NoError(t, err)
	assert.Empty(t, ops)
	assert.Equal(t, 10001, idx.deploymentsScanned)
	got, err := idx.deploymentsIn("ns")
	require.NoError(t, err)
	assert.Len(t, got, 10001)
}

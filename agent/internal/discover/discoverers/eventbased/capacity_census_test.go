package eventbased

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/capacitywire"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Spec: docs/specs/capacity-census.md.

// requireClusterCensus checks that cs is the cluster census of
// censusClusterRM's installation (capacity-census criteria 1 and 2).
func requireClusterCensus(t *testing.T, cs *core.ChangeSet) {
	t.Helper()
	require.Equal(t, "capacity", cs.Metadata.ScanType)
	require.Equal(t, 1, cs.Metadata.TotalChanges)
	require.Empty(t, cs.Added)
	require.Empty(t, cs.Deleted)
	require.Len(t, cs.Updated, 1)
	change := cs.Updated[0]
	require.Equal(t, core.ResourceIdentifier{Kind: capacitywire.ClusterKind, Name: "capacity"}, change.Identifier)
	data := changeData(t, change)
	require.Equal(t, "installation-1", data["installation_uid"])
	require.Equal(t, []interface{}{map[string]interface{}{"namespace": "rook-ceph", "name": "prod", "uid": "cluster-1"}}, data["clusters"])
	collected, err := time.Parse(time.RFC3339Nano, data["collected_at"].(string))
	require.NoError(t, err)
	require.True(t, collected.Equal(cs.Metadata.ScanTime), "the set's ScanTime is the census's collected_at")
}

// Criteria 1 and 2: every full scan, whatever started it, sends the cluster
// census first, before its first data batch, and the census names the
// installation and its CephClusters. The scans here are the initial one
// (Start), one a trigger queued (a reconnection, a watch event, a dropped
// change) and a periodic one; any scan a watcher queued on its own is held
// to the same rule.
func TestCensusRunsAtStartOfEveryFullScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := censusClusterRM()
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{
			ChangeBufferSize: 64,
			FullScanInterval: 10 * time.Minute,
			FullScanTimeout:  time.Minute,
		})
		// The buffer holds the initial scan's sets until the drain below
		// starts; Stop, deferred, ends the drain however the test ends.
		require.NoError(t, d.Start(context.Background()))
		defer d.Stop()
		var mu sync.Mutex
		var sets []*core.ChangeSet
		drained := make(chan struct{})
		go func() {
			defer close(drained)
			for cs := range d.changeChannel {
				mu.Lock()
				sets = append(sets, cs)
				mu.Unlock()
			}
		}()
		censuses := func() int {
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			n := 0
			for _, cs := range sets {
				if cs.Metadata.ScanType == "capacity" {
					n++
				}
			}
			return n
		}

		afterStart := censuses()
		require.GreaterOrEqual(t, afterStart, 1, "the initial scan")

		time.Sleep(time.Minute) // past the event-scan gap of any scan a watcher queued
		before := censuses()
		d.TriggerFullScan()
		afterTrigger := censuses()
		require.Greater(t, afterTrigger, before, "the triggered scan")

		time.Sleep(10 * time.Minute)
		require.Greater(t, censuses(), afterTrigger, "the periodic scan")

		d.Stop()
		<-drained

		// Each scan: its census, then its data batches, the last one the
		// trailer. Event sets (Kubernetes Events) may come between scans.
		scans, open := 0, false
		for i, cs := range sets {
			switch cs.Metadata.ScanType {
			case "capacity":
				require.Falsef(t, open, "set %d: a census inside a scan that sent no trailer", i)
				requireClusterCensus(t, cs)
				scans++
				open = true
			case "full":
				require.Truef(t, open, "set %d: a scan batch before its scan's census", i)
				open = !cs.Metadata.IsFinalBatch
			}
		}
		require.False(t, open, "the last scan sent its trailer")
		require.Equal(t, rm.listCount("Namespace"), scans, "every census read was sent, one per scan")
	})
}

// Criterion 4: a cluster census the agent cannot build is not sent, is
// logged and counted as a discover/census_unavailable drop, and does not make
// the scan partial: the scan still sends its trailer.
func TestCensusFailureIsSkippedAndCounted(t *testing.T) {
	for _, tc := range []struct {
		name        string
		breakCensus func(rm *fakeObserver)
	}{
		{"the kube-system listing fails", func(rm *fakeObserver) {
			rm.listErr = map[string]error{"Namespace": errors.New("namespaces is forbidden")}
		}},
		{"no kube-system Namespace", func(rm *fakeObserver) { rm.set("Namespace") }},
		{"two CephClusters in one namespace", func(rm *fakeObserver) {
			rm.set("CephCluster",
				unstructured.Unstructured{Object: map[string]interface{}{"metadata": map[string]interface{}{"name": "a", "namespace": "rook-ceph", "uid": "cluster-a", "resourceVersion": "1"}}},
				unstructured.Unstructured{Object: map[string]interface{}{"metadata": map[string]interface{}{"name": "b", "namespace": "rook-ceph", "uid": "cluster-b", "resourceVersion": "1"}}},
			)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rm := censusClusterRM()
			tc.breakCensus(rm)
			d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
			counter := metrics.DropCounter(metrics.DropDiscover, "census_unavailable")
			before := testutil.ToFloat64(counter)

			var sets []*core.ChangeSet
			partial := scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
				sets = append(sets, cs)
				return nil
			})

			require.Equal(t, before+1, testutil.ToFloat64(counter), "one census_unavailable drop")
			require.NotEmpty(t, sets)
			for _, cs := range sets {
				require.NotEqual(t, "capacity", cs.Metadata.ScanType, "no census is sent")
			}
			require.True(t, sets[len(sets)-1].Metadata.IsFinalBatch, "the scan still sends its trailer")
			require.False(t, partial, "the census does not make the scan partial")
		})
	}
}

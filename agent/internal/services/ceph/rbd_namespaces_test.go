package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

const twoRBDPools = `[{"pool_name":"rbd","application_metadata":{"rbd":{}}},{"pool_name":"fsdata","application_metadata":{"cephfs":{}}},{"pool_name":"ec","application_metadata":{"rbd":{}}}]`

func namespacesCollector() *CephStateCollector {
	return collectorFor(nil, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute)
}

func collectNamespaces(t *testing.T, client *mockCephClient, pools string) map[string]any {
	t.Helper()
	raw := namespacesCollector().collectRBDNamespaces(context.Background(), client, json.RawMessage(pools))
	require.NotNil(t, raw)
	var doc map[string]any
	require.NoError(t, json.Unmarshal(raw, &doc))
	return doc
}

// Criteria 21 and 22 of rados-namespaces-and-subvolume-groups: every pool with
// the rbd application lists its namespaces, the default one "" included, and
// each is reported with the stats read inside it.
func TestRBDNamespacesAreReportedPerRBDPoolWithTheirStats(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns"))
	client.rbdNamespacesByPool = map[string][]string{"rbd": {"", "team-a"}}
	client.rbdNamespaceStats = map[string]cephcontract.RBDNamespaceStats{
		"rbd/":       {Images: 3, Snapshots: 1, ProvisionedBytes: 1 << 30},
		"rbd/team-a": {Images: 0, TrashImages: 2},
	}

	raw := namespacesCollector().collectRBDNamespaces(context.Background(), client, json.RawMessage(twoRBDPools))

	require.JSONEq(t, `{"pools":[
	  {"pool":"rbd","listing_complete":true,"namespaces":[
	    {"namespace":"","images":3,"snapshots":1,"provisioned_bytes":1073741824,"trash_images":0,"complete":true},
	    {"namespace":"team-a","images":0,"snapshots":0,"provisioned_bytes":0,"trash_images":2,"complete":true}]},
	  {"pool":"ec","listing_complete":true,"namespaces":[
	    {"namespace":"","images":0,"snapshots":0,"provisioned_bytes":0,"trash_images":0,"complete":true}]}
	]}`, string(raw))
}

// A collect reports the document with its snapshot (the rbd_namespaces
// resource) and nothing of it when the pool listing was not read.
func TestCollectReportsRBDNamespacesWithTheSnapshot(t *testing.T) {
	deps := newTestDependencies()
	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	mock.rbdNamespacesByPool = map[string][]string{"rbd": {"", "team-a"}}
	mock.rbdNamespaceStats = map[string]cephcontract.RBDNamespaceStats{"rbd/team-a": {Images: 4}}
	deps.clientFactory = func(CephConnInfo) CephClient { return mock }
	c := collectorFor(mgrWithConnInfoDeps(deps, info), slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute)

	snap, err := c.Collect(context.Background(), "rook-ceph")
	require.NoError(t, err)
	require.JSONEq(t, `{"pools":[{"pool":"rbd","listing_complete":true,"namespaces":[
	  {"namespace":"","images":0,"snapshots":0,"provisioned_bytes":0,"trash_images":0,"complete":true},
	  {"namespace":"team-a","images":4,"snapshots":0,"provisioned_bytes":0,"trash_images":0,"complete":true}]}]}`, string(*snap.Field("rbd_namespaces")))

	mock.monErrByPrefix["osd pool ls"] = errors.New("boom")
	snap, err = c.Collect(context.Background(), "rook-ceph")
	require.NoError(t, err)
	require.Nil(t, *snap.Field("rbd_namespaces"), "an unread pool listing reports no namespaces")
}

// Criterion 23: what could not be read is incomplete, never zero, and counted
// under the collection failure counter.
func TestRBDNamespacesIncompleteIsNeverZeroAndIsCounted(t *testing.T) {
	counter := metrics.DropCounter(metrics.DropCeph, "rbd_namespaces_incomplete")
	before := testutil.ToFloat64(counter)
	client := newMockCephClient(readyConnInfo("ns"))
	client.rbdNamespacesByPool = map[string][]string{"rbd": {"", "team-a"}}
	client.rbdNamespacesErr = map[string]error{"ec": errors.New("rbd_namespace_list: permission denied")}
	client.rbdNamespaceStats = map[string]cephcontract.RBDNamespaceStats{"rbd/": {Images: 3}}
	client.rbdNamespaceStatsErr = map[string]error{"rbd/team-a": errors.New("pool stats: timed out")}

	doc := collectNamespaces(t, client, twoRBDPools)

	require.Equal(t, map[string]any{"pools": []any{
		map[string]any{"pool": "rbd", "listing_complete": true, "namespaces": []any{
			map[string]any{"namespace": "", "images": float64(3), "snapshots": float64(0), "provisioned_bytes": float64(0), "trash_images": float64(0), "complete": true},
			map[string]any{"namespace": "team-a", "complete": false},
		}},
		map[string]any{"pool": "ec", "listing_complete": false, "namespaces": []any{}},
	}}, doc)
	require.Equal(t, before+2, testutil.ToFloat64(counter), "one drop for the failed listing, one for the failed stats")
}

// Criterion 23: a pool that no longer exists (ENOENT) has no entries, and
// neither has a namespace removed after the listing.
func TestRBDNamespacesOfAnENOENTPoolOrNamespaceAreDropped(t *testing.T) {
	counter := metrics.DropCounter(metrics.DropCeph, "rbd_namespaces_incomplete")
	before := testutil.ToFloat64(counter)
	client := newMockCephClient(readyConnInfo("ns"))
	client.rbdNamespacesByPool = map[string][]string{"rbd": {"", "gone"}}
	client.rbdNamespacesErr = map[string]error{"ec": errENOENT}
	client.rbdNamespaceStatsErr = map[string]error{"rbd/gone": errENOENT}

	doc := collectNamespaces(t, client, twoRBDPools)

	pools := doc["pools"].([]any)
	require.Len(t, pools, 1)
	pool := pools[0].(map[string]any)
	require.Equal(t, "rbd", pool["pool"])
	require.Len(t, pool["namespaces"], 1)
	require.Equal(t, "", pool["namespaces"].([]any)[0].(map[string]any)["namespace"])

	// The default namespace answering ENOENT means the pool itself is gone.
	client = newMockCephClient(readyConnInfo("ns"))
	client.rbdNamespaceStatsErr = map[string]error{"rbd/": errENOENT, "ec/": errENOENT}
	require.Equal(t, map[string]any{"pools": []any{}}, collectNamespaces(t, client, twoRBDPools))
	require.Equal(t, before, testutil.ToFloat64(counter), "a removed pool or namespace is not a failure")
}

// A collect whose budget ends mid-way reports what it did not reach as
// incomplete, not as absent.
func TestRBDNamespacesBudgetEndReportsTheRestIncomplete(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	raw := namespacesCollector().collectRBDNamespaces(ctx, client, json.RawMessage(twoRBDPools))

	require.JSONEq(t, `{"pools":[{"pool":"rbd","listing_complete":false,"namespaces":[]},{"pool":"ec","listing_complete":false,"namespaces":[]}]}`, string(raw))
}

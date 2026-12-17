package ceph

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// downMgrClient answers like a cluster whose manager is down: the monitor
// proxies `df` and `pg stat` to a manager that never answers, so `df` fails
// after its own op timeout and `pg stat` waits out the collect budget. Every
// monitor read answers.
type downMgrClient struct {
	*mockCephClient
	dfTimeout time.Duration
	connects  *atomic.Int32
	closes    *atomic.Int32
}

func (c *downMgrClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req map[string]any
	_ = json.Unmarshal(args, &req)
	switch req["prefix"] {
	case "df":
		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-time.After(c.dfTimeout):
			return nil, "", context.DeadlineExceeded
		}
	case "pg stat":
		<-ctx.Done()
		return nil, "", ctx.Err()
	}
	return c.mockCephClient.MonCommand(ctx, args)
}

func (c *downMgrClient) Connect(ctx context.Context) error {
	c.connects.Add(1)
	return c.mockCephClient.Connect(ctx)
}

func (c *downMgrClient) Close(ctx context.Context) error {
	c.closes.Add(1)
	return c.mockCephClient.Close(ctx)
}

func newDownMgrCollector(t *testing.T, budget time.Duration) (*CephStateCollector, *CephConnManager, *downMgrClient) {
	t.Helper()
	info := readyConnInfo("rook-ceph")
	client := &downMgrClient{mockCephClient: newMockCephClient(info).withDefaultCollectResponses(), dfTimeout: 50 * time.Millisecond, connects: &atomic.Int32{}, closes: &atomic.Int32{}}
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	mgr := mgrWithConnInfoDeps(deps, info)
	collector := collectorFor(mgr, quietLogger(), budget)
	t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })
	return collector, mgr, client
}

// Criteria 10 and 15 (ceph-connection-and-collection): when the collect budget runs out
// on a live caller (a down manager makes the mgr-proxied reads wait), the
// reads that completed are still published. The unread required resources are
// failed reads, so the full scan is partial. Its changes all queued, so it
// spends the window and settles the forced resync; the unread resources are
// retried on their own (criterion 16).
func TestBudgetExpiryPublishesPartialSnapshot(t *testing.T) {
	collector, mgr, _ := newDownMgrCollector(t, time.Second)
	auto := NewCephAutoCollector(mgr, collector, quietLogger(), time.Minute, 200)
	auto.ForceFullRescan()

	auto.collectNamespace(context.Background(), "rook-ceph")

	published := map[string]bool{}
	for _, ch := range drainChanges(auto) {
		published[ch.Resource] = true
	}
	for _, read := range []string{"cluster_status", "mon_dump", "mgr_dump", "osd_dump", "health_detail"} {
		require.True(t, published[read], "%s was read before the budget ran out and is published", read)
	}
	for _, unread := range []string{"df_detail", "pg_stat", "osd_pools", "osd_df"} {
		require.False(t, published[unread], "%s was not read; no body is published for it", unread)
	}
	require.False(t, auto.resyncOwed("rook-ceph"), "a partial scan whose changes all queued settles the forced resync")
	require.NotZero(t, auto.state("rook-ceph").lastFullScan, "and spends the full-scan window")
}

// Criterion 10 (ceph-connection-and-collection): budget expiry is a failed read, not a
// sick connection. A cycle in which some reads answered keeps the cached
// connection; only a cycle in which nothing answered drops it.
func TestBudgetExpiryKeepsConnection(t *testing.T) {
	collector, _, client := newDownMgrCollector(t, time.Second)

	snap, err := collector.Collect(context.Background(), "rook-ceph")
	require.NoError(t, err, "an expired budget on a live caller returns what was read")
	require.Contains(t, snap.MissingRequired, "df_detail")
	require.Contains(t, snap.MissingRequired, "pg_stat")
	require.NotNil(t, snap.HealthDetail)
	require.Nil(t, snap.PgStat)
	require.Zero(t, client.closes.Load(), "the reads that answered prove the connection is alive")

	_, err = collector.Collect(context.Background(), "rook-ceph")
	require.NoError(t, err)
	require.EqualValues(t, 1, client.connects.Load(), "the next cycle reuses the cached connection")

	// Nothing answering at all is still a dead handle: dropped and reported.
	client.monErr = context.DeadlineExceeded
	_, err = collector.Collect(context.Background(), "rook-ceph")
	require.Error(t, err)
	require.EqualValues(t, 1, client.closes.Load())
}

// osdDumpSequence answers `osd dump` from a list, one entry per read (the
// last repeats): the table read, then the census verification read when there
// is one. `osd stat` answers, as a monitor does, with the epoch of the current
// map (the one the next `osd dump` returns); statJSON or statErr override it.
type osdDumpSequence struct {
	*mockCephClient
	mu        sync.Mutex
	dumps     []string
	reads     int
	statReads int
	statJSON  string
	statErr   error
}

func (c *osdDumpSequence) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req map[string]any
	_ = json.Unmarshal(args, &req)
	c.mu.Lock()
	defer c.mu.Unlock()
	current := c.dumps[min(c.reads, len(c.dumps)-1)]
	switch req["prefix"] {
	case "osd dump":
		c.reads++
		return []byte(current), "", nil
	case "osd stat":
		c.statReads++
		if c.statErr != nil {
			return nil, "", c.statErr
		}
		if c.statJSON != "" {
			return []byte(c.statJSON), "", nil
		}
		var m struct {
			Epoch int `json:"epoch"`
		}
		_ = json.Unmarshal([]byte(current), &m)
		return []byte(fmt.Sprintf(`{"epoch":%d,"num_osds":2,"num_up_osds":2,"num_in_osds":2,"num_remapped_pgs":0}`, m.Epoch)), "", nil
	}
	return c.mockCephClient.MonCommand(ctx, args)
}

// reset answers the next collect from dumps, with a plain `osd stat` and the
// read counters at zero.
func (c *osdDumpSequence) reset(dumps ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dumps, c.reads, c.statReads, c.statJSON, c.statErr = dumps, 0, 0, "", nil
}

// counts returns the `osd dump` and `osd stat` reads since the last reset.
func (c *osdDumpSequence) counts() (dumps, stats int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads, c.statReads
}

func censusCollector(t *testing.T, dumps ...string) *CephStateCollector {
	t.Helper()
	collector, _ := censusHarness(t, dumps...)
	return collector
}

// censusHarness is a collector for namespace ns-a whose cluster answers `osd
// dump` from dumps, with the client so a test can change the cluster between
// collects.
func censusHarness(t *testing.T, dumps ...string) (*CephStateCollector, *osdDumpSequence) {
	t.Helper()
	return censusHarnessWith(t, &censusRM{}, dumps...)
}

// censusHarnessWith is censusHarness with the census's Kubernetes reads served
// by rm.
func censusHarnessWith(t *testing.T, rm kube.ResourceObserver, dumps ...string) (*CephStateCollector, *osdDumpSequence) {
	t.Helper()
	mock := newMockCephClient(readyConnInfo("ns-a")).withDefaultCollectResponses()
	mock.monByPrefix["osd metadata"] = []byte(`[]`)
	client := &osdDumpSequence{mockCephClient: mock, dumps: dumps}
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	manager := newTestConnManager(deps, rm, nil)
	info := readyConnInfo("ns-a")
	manager.conns["ns-a"] = &info
	collector := collectorFor(manager, quietLogger(), time.Minute)
	t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })
	return collector, client
}

func osdDumpJSON(epoch int, fsid string, osds map[int]string) string {
	type osd struct {
		ID   int    `json:"osd"`
		UUID string `json:"uuid"`
		Up   int    `json:"up"`
	}
	dump := struct {
		Epoch int    `json:"epoch"`
		FSID  string `json:"fsid"`
		OSDs  []osd  `json:"osds"`
	}{Epoch: epoch, FSID: fsid, OSDs: []osd{}}
	for id := range 8 {
		if u, ok := osds[id]; ok {
			dump.OSDs = append(dump.OSDs, osd{ID: id, UUID: u, Up: 1})
		}
	}
	raw, _ := json.Marshal(dump)
	return string(raw)
}

// Criterion 21 (ceph-health-signals): the census depends on the FSID and on
// which OSDs exist, not on the OSD map epoch, which backfill (pg_temp),
// the balancer (upmap) and the autoscaler (pgp_num) move every few seconds.
// A later epoch with the same OSD identities publishes the census.
func TestCensusSurvivesEpochChurn(t *testing.T) {
	fsid := uuid.NewString()
	osds := map[int]string{0: uuid.NewString(), 1: uuid.NewString()}
	collector := censusCollector(t, osdDumpJSON(100, fsid, osds), osdDumpJSON(103, fsid, osds))

	snap, err := collector.Collect(context.Background(), "ns-a")
	require.NoError(t, err)
	require.NotNil(t, snap.CapacityInventory, "an epoch moved by PG remapping does not withhold the census")
	var census struct {
		FSID string `json:"fsid"`
	}
	require.NoError(t, json.Unmarshal(snap.CapacityInventory, &census))
	require.Equal(t, fsid, census.FSID)
}

// Criterion 21 (ceph-health-signals): when the FSID changes, or an OSD is
// added, removed or recreated (a new uuid for its id) between the OSD map the
// census was built from and the verification read, the census is withheld,
// logged and counted as a ceph/census_osd_set_changed drop.
func TestCensusWithheldOnOSDSetChangeIsCounted(t *testing.T) {
	fsid := uuid.NewString()
	osds := map[int]string{0: uuid.NewString(), 1: uuid.NewString()}
	added := map[int]string{0: osds[0], 1: osds[1], 2: uuid.NewString()}
	removed := map[int]string{0: osds[0]}
	recreated := map[int]string{0: osds[0], 1: uuid.NewString()}
	counter := metrics.DropCounter(metrics.DropCeph, "census_osd_set_changed")
	for name, verify := range map[string]string{
		"osd added":     osdDumpJSON(101, fsid, added),
		"osd removed":   osdDumpJSON(101, fsid, removed),
		"osd recreated": osdDumpJSON(101, fsid, recreated),
		// One connection never sees another cluster's map; a reconnect
		// would, and that map has its own epoch.
		"fsid changed": osdDumpJSON(101, uuid.NewString(), osds),
	} {
		t.Run(name, func(t *testing.T) {
			collector := censusCollector(t, osdDumpJSON(100, fsid, osds), verify)
			before := testutil.ToFloat64(counter)
			snap, err := collector.Collect(context.Background(), "ns-a")
			require.NoError(t, err)
			require.Nil(t, snap.CapacityInventory)
			require.Equal(t, before+1, testutil.ToFloat64(counter))
		})
	}
}

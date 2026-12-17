package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// Tests inspect the last stored observation even while a collect cannot prove
// which cluster is responding.
func (c *CephStateCollector) reportedSnapshotInventory(namespace string) json.RawMessage {
	c.inventoryMu.Lock()
	defer c.inventoryMu.Unlock()
	if st := c.inventories[namespace]; st != nil {
		return st.payload
	}
	return nil
}

func (c *CephStateCollector) reportedSubvolumeGroups(namespace string) json.RawMessage {
	c.inventoryMu.Lock()
	defer c.inventoryMu.Unlock()
	if st := c.inventories[namespace]; st != nil {
		return st.groups
	}
	return nil
}

// slowImageClient reads every RBD snapshot image in delay (or until ctx
// ends), and counts the listings and the reads that completed.
type slowImageClient struct {
	*mockCephClient
	delay time.Duration

	mu       sync.Mutex
	listings int
	read     map[string]int
}

func (c *slowImageClient) RBDSnapshotImages(ctx context.Context, pool, namespace string) ([]string, error) {
	c.mu.Lock()
	c.listings++
	c.mu.Unlock()
	return c.mockCephClient.RBDSnapshotImages(ctx, pool, namespace)
}

func (c *slowImageClient) RBDSnapshotImage(ctx context.Context, pool, namespace, image string) (RBDSnapEntry, error) {
	select {
	case <-time.After(c.delay):
	case <-ctx.Done():
		return RBDSnapEntry{}, ctx.Err()
	}
	c.mu.Lock()
	c.read[image]++
	c.mu.Unlock()
	return c.mockCephClient.RBDSnapshotImage(ctx, pool, namespace, image)
}

func snapshotImages(n int) []RBDSnapEntry {
	entries := make([]RBDSnapEntry, 0, n)
	for i := range n {
		size := uint64(i + 1)
		entries = append(entries, RBDSnapEntry{Name: fmt.Sprintf("csi-snap-%d", i), Kind: cephcontract.RBDSnapKindClone, SourceVolume: "csi-vol-src", SizeBytes: &size})
	}
	return entries
}

func inventoryNames(t *testing.T, raw json.RawMessage) []string {
	t.Helper()
	rows := decodeInventoryRows(t, raw)
	names := make([]string, 0, len(rows))
	for _, row := range rows {
		names = append(names, row["ceph_name"].(string))
	}
	return names
}

// Criterion 21 (ceph-admin-operations): a pool whose snapshot images take
// longer than one round's budget is still inventoried: each round resumes
// after the last image it read, nothing already read is read again, and the
// inventory is published once the walk completes. Runs on synctest's clock.
func TestWalkResumesAcrossBudgets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := newTestDependencies()
		info := readyConnInfo("rook-ceph")
		mock := newMockCephClient(info).withDefaultCollectResponses()
		mock.rbdSnaps = snapshotImages(6)
		client := &slowImageClient{mockCephClient: mock, delay: 100 * time.Millisecond, read: map[string]int{}}
		deps.clientFactory = func(CephConnInfo) CephClient { return client }
		c := collectorFor(mgrWithConnInfoDeps(deps, info), slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute)
		c.snapshotBudget = 250 * time.Millisecond // two reads and part of a third
		defer c.CloseConnections(context.Background())

		rounds := 0
		for !c.walkSnapshots(context.Background(), info.Namespace) {
			rounds++
			require.Less(t, rounds, 3, "the walk must progress every round")
			require.Nil(t, c.reportedSnapshotInventory(info.Namespace), "a walk is published only once complete")
		}
		require.Equal(t, 2, rounds, "two rounds ran out of budget before the third completed")
		names := inventoryNames(t, c.reportedSnapshotInventory(info.Namespace))
		require.Len(t, names, 6)
		for _, e := range mock.rbdSnaps {
			require.Equal(t, 1, client.read[e.Name], "%s is read once, never again after a resume", e.Name)
		}
		require.Equal(t, 1, client.listings, "a resumed walk does not list the pool again")
		require.Equal(t, 1, countWalks(mock), "a resumed walk does not list the filesystems again")
		require.False(t, c.walkSnapshots(context.Background(), info.Namespace), "no walk is due before the interval")
	})
}

func countWalks(mock *mockCephClient) int {
	n := 0
	for _, cmd := range mock.sentCommands() {
		if cmd["prefix"] == "fs volume ls" {
			n++
		}
	}
	return n
}

// Criterion 21 (ceph-admin-operations): a collect never walks. The diagnostic
// Collect, on its short deadline, neither starts a due walk nor spends the
// removal epoch; it reports the last published inventory. The automatic walk
// still finds the walk due and runs it.
func TestDiagnosticCollectNeverClaimsWalk(t *testing.T) {
	const ns = "rook-ceph"
	collector, manager, _, _, current := newConnCacheHarness(t, ns)
	t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })

	diagnostic := func() CephStateSnapshot {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		snap, err := collector.Collect(ctx, ns)
		require.NoError(t, err)
		return snap
	}
	require.Nil(t, diagnostic().SnapshotInventory)
	mock := *current
	mock.rbdSnaps = snapshotImages(1)
	require.Zero(t, countWalks(mock), "the diagnostic collect walked")

	require.True(t, collector.walkSnapshots(context.Background(), ns), "the walk is still due")
	require.Equal(t, 1, countWalks(mock))
	published := collector.reportedSnapshotInventory(ns)
	require.JSONEq(t, string(published), string(diagnostic().SnapshotInventory), "a collect reports the published inventory")

	epochsOf(manager).Changed(ns)
	diagnostic()
	require.Equal(t, 1, countWalks(mock), "the diagnostic collect claimed the removal's walk")
	require.True(t, collector.walkSnapshots(context.Background(), ns), "the removal's walk is still owed")
	require.Equal(t, 2, countWalks(mock))
}

// Criterion 21 (ceph-admin-operations): a walk that cannot finish leaves the
// removal epoch it started at unclaimed and is retried after
// SnapshotInventoryRetry, not after the interval; the round is counted. Once
// it completes, the epoch is claimed and no walk is due.
func TestIncompleteWalkKeepsRemovalEpochPending(t *testing.T) {
	const ns = "rook-ceph"
	collector, manager, _, _, current := newConnCacheHarness(t, ns)
	t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })
	counter := metrics.DropCounter(metrics.DropCeph, "snapshot_walk_incomplete")

	require.True(t, collector.walkSnapshots(context.Background(), ns))
	mock := *current
	mock.rbdSnaps = snapshotImages(2)
	epochsOf(manager).Changed(ns)
	require.True(t, collector.walkSnapshots(context.Background(), ns), "a removal makes the walk due at once")
	before := collector.reportedSnapshotInventory(ns)
	require.Equal(t, []string{"csi-snap-0", "csi-snap-1"}, inventoryNames(t, before))

	// The removal of csi-snap-0 ran; the walk it triggers cannot read the pool.
	epochsOf(manager).Changed(ns)
	mock.rbdSnaps = mock.rbdSnaps[1:]
	mock.rbdSnapsErr = errors.New("librbd unavailable")
	dropped := testutil.ToFloat64(counter)
	require.False(t, collector.walkSnapshots(context.Background(), ns))
	require.Equal(t, dropped+1, testutil.ToFloat64(counter), "an incomplete walk round is counted")
	require.JSONEq(t, string(before), string(collector.reportedSnapshotInventory(ns)), "the last complete inventory is kept")
	collector.inventoryMu.Lock()
	claimed := collector.inventories[ns].epoch
	collector.inventoryMu.Unlock()
	require.Less(t, claimed, epochsOf(manager).Epoch(ns), "the incomplete walk claimed the removal epoch")

	// The next round is held back for SnapshotInventoryRetry, not for the
	// interval; once that passed, it retries.
	collector.inventoryMu.Lock()
	wait := time.Until(collector.inventories[ns].retryAt)
	collector.inventoryMu.Unlock()
	require.Greater(t, wait, time.Duration(0))
	require.LessOrEqual(t, wait, SnapshotInventoryRetry)
	require.False(t, collector.walkSnapshots(context.Background(), ns), "the round after a failed one waits for the backoff")
	collector.inventoryMu.Lock()
	collector.inventories[ns].retryAt = time.Now()
	collector.inventoryMu.Unlock()
	mock.rbdSnapsErr = nil
	require.True(t, collector.walkSnapshots(context.Background(), ns))
	require.Equal(t, []string{"csi-snap-1"}, inventoryNames(t, collector.reportedSnapshotInventory(ns)))
	collector.inventoryMu.Lock()
	claimed = collector.inventories[ns].epoch
	collector.inventoryMu.Unlock()
	require.Equal(t, epochsOf(manager).Epoch(ns), claimed)
	require.False(t, collector.walkSnapshots(context.Background(), ns), "nothing is owed once the walk completed")
}

// blockingImageClient blocks every RBD snapshot image read until release is
// closed, and says when the first one started.
type blockingImageClient struct {
	*mockCephClient
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingImageClient) RBDSnapshotImage(ctx context.Context, pool, namespace, image string) (RBDSnapEntry, error) {
	c.once.Do(func() { close(c.entered) })
	select {
	case <-c.release:
	case <-ctx.Done():
		return RBDSnapEntry{}, ctx.Err()
	}
	return c.mockCephClient.RBDSnapshotImage(ctx, pool, namespace, image)
}

// Criterion 21 (ceph-admin-operations): the walk runs in the automatic
// collector's own loop. While a walk is stuck on a slow image, a collect of
// the same namespace still runs and emits its changes; once the walk
// completes, its inventory ships with the next collect.
func TestCollectorNotBlockedByWalk(t *testing.T) {
	deps := newTestDependencies()
	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	mock.rbdSnaps = snapshotImages(1)
	client := &blockingImageClient{mockCephClient: mock, entered: make(chan struct{}), release: make(chan struct{})}
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	mgr := mgrWithConnInfoDeps(deps, info)
	collector := collectorFor(mgr, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute)
	ac := NewCephAutoCollector(mgr, collector, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Hour, 64)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, ac.Start(ctx))
	defer func() { require.NoError(t, ac.Stop(context.Background())) }()

	select {
	case <-client.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the walk loop did not start a walk")
	}
	mgr.notifyUpdate(info.Namespace)
	waitForChange := func(resource string) {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case change := <-ac.Changes():
				if resource == "" || change.Resource == resource {
					return
				}
			case <-deadline:
				t.Fatalf("no %q change within 5s", resource)
			}
		}
	}
	waitForChange("") // the collect ran while the walk is blocked

	close(client.release)
	waitForChange("snapshot_inventory")
}

// Criterion 27 (ceph-admin-operations): an RBD snapshot image deleted between
// the listing and its read (ENOENT) is omitted, not listed without metadata;
// one whose read fails otherwise is still listed, its size unknown.
func TestCloneDeletedAfterListingIsOmitted(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.rbdSnaps = snapshotImages(3)
	client.rbdSnapReadErr = map[string]error{"csi-snap-0": errENOENT, "csi-snap-1": errors.New("librbd: open timed out")}
	raw := snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool))
	require.Equal(t, []string{"csi-snap-1", "csi-snap-2"}, inventoryNames(t, raw))
	rows := decodeInventoryRows(t, raw)
	require.Nil(t, rows[0]["size_bytes"], "an unread image's size is unknown, not 0 bytes")
	require.Equal(t, "clone", rows[0]["kind"])
	require.NotNil(t, rows[1]["size_bytes"])
}

// Criterion 21 (ceph-admin-operations): a cluster replaced under the same
// namespace does not inherit the previous cluster's walk or inventory. A
// collect that sees the new FSID stops reporting the old rows, and the next
// walk starts from scratch.
func TestSnapshotWalkRestartsOnClusterIdentityChange(t *testing.T) {
	const ns = "rook-ceph"
	oldID, newID := uuid.NewString(), uuid.NewString()
	collector, manager, _, _, current := newConnCacheHarness(t, ns)
	t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })

	// Dial once so the harness's mock exists, then script it.
	_, err := collector.Collect(context.Background(), ns)
	require.NoError(t, err)
	mock := *current
	mock.monByPrefix["fsid"] = fsidReply(oldID)
	mock.monByPrefix["status"] = []byte(fmt.Sprintf(`{"fsid":%q}`, oldID))
	mock.rbdSnaps = snapshotImages(2)
	require.True(t, collector.walkSnapshots(context.Background(), ns))
	require.Len(t, inventoryNames(t, collector.reportedSnapshotInventory(ns)), 2)

	mock.monByPrefix["status"] = []byte(`{}`)
	partial, err := collector.Collect(t.Context(), ns)
	require.NoError(t, err)
	require.Nil(t, partial.SnapshotInventory)
	require.Nil(t, partial.FSSubvolumeGroups)
	require.Len(t, inventoryNames(t, collector.reportedSnapshotInventory(ns)), 2, "retain the last identified inventory internally")

	epochsOf(manager).Changed(ns)
	mock.monErrByPrefix["fsid"] = errors.New("identity unavailable")
	mock.rbdSnaps = snapshotImages(5)
	require.False(t, collector.walkSnapshots(t.Context(), ns))
	require.Len(t, inventoryNames(t, collector.reportedSnapshotInventory(ns)), 2)
	delete(mock.monErrByPrefix, "fsid")

	// The cluster is replaced; its pools carry the same names.
	mock.monByPrefix["fsid"] = fsidReply(newID)
	mock.monByPrefix["status"] = []byte(fmt.Sprintf(`{"fsid":%q}`, newID))
	mock.rbdSnaps = snapshotImages(1)
	snap, err := collector.Collect(context.Background(), ns)
	require.NoError(t, err)
	require.Nil(t, snap.SnapshotInventory, "the old cluster's rows are not reported for the new one")

	require.True(t, collector.walkSnapshots(context.Background(), ns), "a fresh walk is due at once")
	require.Equal(t, []string{"csi-snap-0"}, inventoryNames(t, collector.reportedSnapshotInventory(ns)))
}

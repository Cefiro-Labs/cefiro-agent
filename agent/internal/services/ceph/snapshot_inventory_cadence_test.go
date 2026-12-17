package ceph

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/stretchr/testify/require"
)

// Criterion 21 (ceph-admin-operations): the snapshot walk runs on its own
// cadence; between walks every collect reports the last complete inventory
// with the time that walk started.
func TestSnapshotInventoryRunsOnItsOwnCadence(t *testing.T) {
	const ns = "rook-ceph"
	collector, _, _, _, current := newConnCacheHarness(t, ns)
	t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })

	require.True(t, collector.walkSnapshots(context.Background(), ns), "the first walk is due at once")
	mock := *current
	mock.rbdSnaps = []RBDSnapEntry{{Name: "csi-snap-1", Kind: cephcontract.RBDSnapKindClone}}
	require.Equal(t, 1, countWalks(mock))
	first, err := collector.Collect(context.Background(), ns)
	require.NoError(t, err)
	var doc struct {
		Snapshots   []map[string]any `json:"snapshots"`
		CollectedAt string           `json:"collected_at"`
	}
	require.NoError(t, json.Unmarshal(first.SnapshotInventory, &doc))
	require.NotNil(t, doc.Snapshots)
	walkedAt, err := time.Parse(time.RFC3339, doc.CollectedAt)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now(), walkedAt, time.Minute)

	require.False(t, collector.walkSnapshots(context.Background(), ns))
	second, err := collector.Collect(context.Background(), ns)
	require.NoError(t, err)
	require.Equal(t, 1, countWalks(mock), "no walk before the interval")
	require.JSONEq(t, string(first.SnapshotInventory), string(second.SnapshotInventory), "the cached inventory is reported")

	// The interval elapsed: walk again, and publish the new list.
	collector.inventoryMu.Lock()
	collector.inventories[ns].lastStart = time.Now().Add(-SnapshotInventoryInterval)
	collector.inventoryMu.Unlock()
	require.True(t, collector.walkSnapshots(context.Background(), ns))
	require.Equal(t, 2, countWalks(mock))
	third, err := collector.Collect(context.Background(), ns)
	require.NoError(t, err)
	require.Contains(t, string(third.SnapshotInventory), "csi-snap-1")
	require.Equal(t, SnapshotInventoryInterval, collector.snapshotInterval)
}

// Criterion 21 (ceph-admin-operations): a snapshot removal that may have
// reached Ceph makes the walk due and wakes the walk loop; a removal refused
// before it was sent does neither.
func TestSnapshotRemovalTriggersInventoryWalk(t *testing.T) {
	for _, op := range []string{"rbd_snap_rm", "cephfs_snap_rm"} {
		t.Run(op, func(t *testing.T) {
			mock := safeCluster()
			manager := managerFor(mock)
			wake := epochsOf(manager).Requests()
			_, _, err := adminFor(manager).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, validAdminArgs[op], "")
			require.Error(t, err, "no reviewed FSID: refused before anything was sent")
			require.Zero(t, epochsOf(manager).Epoch("rook-ceph"))
			require.Empty(t, wake)

			_, _, err = adminFor(manager).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, validAdminArgs[op], testFSID)
			require.NoError(t, err)
			require.EqualValues(t, 1, epochsOf(manager).Epoch("rook-ceph"))
			require.Len(t, wake, 1, "the removal wakes the walk loop")

			mock.snapRmErr = context.DeadlineExceeded
			mock.monErrByPrefix["fs subvolume snapshot rm"] = context.DeadlineExceeded
			_, _, err = adminFor(manager).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, validAdminArgs[op], testFSID)
			require.Error(t, err)
			require.EqualValues(t, 2, epochsOf(manager).Epoch("rook-ceph"), "an uncertain outcome re-walks too")
		})
	}
}

// Criterion 21 (ceph-admin-operations): a round whose pool listing is not
// authoritative (Ceph ignored an argument and answered without pool detail)
// starts no walk and claims nothing. It spends neither the interval nor a
// removal's pending re-walk: the first round after its backoff walks, and the
// next collect ships what that walk read.
func TestNonAuthoritativePoolListingKeepsCadence(t *testing.T) {
	const ns = "rook-ceph"
	ctx := context.Background()
	collector, manager, _, _, current := newConnCacheHarness(t, ns)
	t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })
	require.True(t, collector.walkSnapshots(ctx, ns))
	mock := *current
	goodListing := mock.monByPrefix["osd pool ls"]
	mock.rbdSnaps = snapshotImages(2)
	epochsOf(manager).Changed(ns)
	require.True(t, collector.walkSnapshots(ctx, ns))
	shipped := func() []string {
		t.Helper()
		snap, err := collector.Collect(ctx, ns)
		require.NoError(t, err)
		return inventoryNames(t, snap.SnapshotInventory)
	}
	require.Equal(t, []string{"csi-snap-0", "csi-snap-1"}, shipped())
	state := func() (lastStart time.Time, epoch uint64, walking bool) {
		collector.inventoryMu.Lock()
		defer collector.inventoryMu.Unlock()
		st := collector.inventories[ns]
		return st.lastStart, st.epoch, st.walk != nil
	}
	afterBackoff := func() {
		collector.inventoryMu.Lock()
		collector.inventories[ns].retryAt = time.Now()
		collector.inventoryMu.Unlock()
	}
	nonAuthoritativeRound := func(phase string) {
		t.Helper()
		lastStart, epoch, _ := state()
		walks := countWalks(mock)
		mock.monByPrefix["osd pool ls"] = []byte(`{"epoch":42}`)
		require.False(t, collector.walkSnapshots(ctx, ns), phase)
		require.Equal(t, walks, countWalks(mock), "%s: no walk starts on a non-authoritative pool listing", phase)
		gotStart, gotEpoch, walking := state()
		require.Equal(t, lastStart, gotStart, "%s: the round spent the interval", phase)
		require.Equal(t, epoch, gotEpoch, "%s: the round claimed the removal epoch", phase)
		require.False(t, walking)
		mock.monByPrefix["osd pool ls"] = goodListing
		afterBackoff()
	}

	// The interval elapsed; the round that owes the walk reads a bad listing.
	collector.inventoryMu.Lock()
	collector.inventories[ns].lastStart = time.Now().Add(-SnapshotInventoryInterval)
	collector.inventoryMu.Unlock()
	nonAuthoritativeRound("interval")
	require.True(t, collector.walkSnapshots(ctx, ns), "the walk the interval owes is still due")

	// csi-snap-0 was removed; the round its removal owes reads a bad listing.
	epochsOf(manager).Changed(ns)
	mock.rbdSnaps = mock.rbdSnaps[1:]
	nonAuthoritativeRound("removal")
	require.Equal(t, []string{"csi-snap-0", "csi-snap-1"}, shipped(), "the last complete inventory is kept")
	require.True(t, collector.walkSnapshots(ctx, ns), "the removal's re-walk is still owed")
	require.Equal(t, []string{"csi-snap-1"}, shipped())
	_, claimed, _ := state()
	require.Equal(t, epochsOf(manager).Epoch(ns), claimed)
}

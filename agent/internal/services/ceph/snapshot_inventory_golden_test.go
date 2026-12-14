package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

var updateSnapshotInventoryGolden = flag.Bool("update-snapshot-inventory-golden", false, "rewrite testdata/snapshot_inventory_golden.json")

// snapshotInventoryGoldenCases are the walks the golden publishes: a complete
// empty one, and one with RBD rows in two pools (an image read in full, one
// whose source has characters JSON escapes, one whose read failed, one out of
// the removal scope) and CephFS rows (a CSI subvolume's CSI snapshots; a
// subvolume and a snapshot that are not CSI).
var snapshotInventoryGoldenCases = map[string]func(*walkClient){
	"empty": func(*walkClient) {},
	"rbd and cephfs": func(c *walkClient) {
		size := uint64(1 << 30)
		zero := uint64(0)
		c.monByPrefix["osd pool ls"] = rbdPools("replicapool", "rbd.ec")
		c.rbdSnaps = []RBDSnapEntry{
			{Name: "csi-snap-0001", SourceImage: "csi-vol-0001", SourceVolume: "csi-vol-0001", SizeBytes: &size,
				CreatedAt: time.Date(2026, 9, 1, 14, 30, 5, 999, time.FixedZone("CEST", 2*3600))},
			{Name: "csi-snap-0002", SourceImage: `parent<&>"\`, SizeBytes: &zero},
			{Name: "csi-snap-0003", SourceImage: "csi-vol-0003", SourceVolume: "csi-vol-0003"},
			{Name: "csi-snap-0004", SourceImage: "custom-vol", SourceVolume: "custom-vol", SizeBytes: &size},
		}
		c.rbdSnapReadErr = map[string]error{"csi-snap-0003": errors.New("open failed")}
		c.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
		c.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-aaaa"},{"name":"manual"}]`)
		c.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"csi-snap-bbbb"},{"name":"nightly"},{"name":"csi-snap-cccc"}]`)
	},
}

// TestSnapshotInventoryBytesUnchanged pins the exact bytes a complete walk
// publishes as snapshot_inventory: the keys and their order (collected_at,
// then snapshots; each row's fields in the wire order), the escaping, null for
// an unread size, collected_at in UTC from the walk's start. It runs on
// synctest's clock, so collected_at is fixed. Recorded before the walk
// stopped decoding and re-encoding its blob to stamp collected_at.
func TestSnapshotInventoryBytesUnchanged(t *testing.T) {
	const ns = "rook-ceph"
	got := map[string]string{}
	for name, setup := range snapshotInventoryGoldenCases {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := newWalkClient(readyConnInfo(ns))
				setup(client)
				c, _ := walkCollector(t, readyConnInfo(ns), client, nil)
				defer c.CloseConnections(context.Background())
				require.True(t, c.walkSnapshots(context.Background(), ns), "the walk completes in one round")
				got[name] = string(c.reportedSnapshotInventory(ns))
			})
		})
	}
	require.Len(t, got, len(snapshotInventoryGoldenCases))
	path := filepath.Join("testdata", "snapshot_inventory_golden.json")
	if *updateSnapshotInventoryGolden {
		raw, err := json.MarshalIndent(got, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, append(raw, '\n'), 0o644))
	}
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var want map[string]string
	require.NoError(t, json.Unmarshal(raw, &want))
	require.Equal(t, want, got)

	// A size the walk did not read is null on the wire, never 0: every CephFS
	// row, and the RBD row whose image could not be read. A size read as zero
	// stays 0.
	var rows struct {
		Snapshots []map[string]any `json:"snapshots"`
	}
	require.NoError(t, json.Unmarshal([]byte(got["rbd and cephfs"]), &rows))
	for _, row := range rows.Snapshots {
		size, present := row["size_bytes"]
		require.True(t, present, "%v: the key keeps its place", row["ceph_name"])
		switch {
		case row["backend"] == "cephfs", row["ceph_name"] == "csi-snap-0003":
			require.Nil(t, size, "%v: an unread size is null", row["ceph_name"])
		case row["ceph_name"] == "csi-snap-0002":
			require.EqualValues(t, 0, size, "a size read as zero is 0")
		}
	}
}

// The walk's byte count is the serialized size of the rows it holds, each
// row counted once with its separator: rows added as the units are read, and
// the rows of a unit found deleted taken off again.
func TestSnapshotWalkCountsTheRowsItHolds(t *testing.T) {
	const ns = "rook-ceph"
	synctest.Test(t, func(t *testing.T) {
		client := newWalkClient(readyConnInfo(ns))
		snapshotInventoryGoldenCases["rbd and cephfs"](client)
		c, _ := walkCollector(t, readyConnInfo(ns), client, nil)
		defer c.CloseConnections(context.Background())
		poolsRaw, err := c.readSnapshotPools(context.Background(), client)
		require.NoError(t, err)
		w := c.startSnapshotWalk(context.Background(), client, poolsRaw, 0, time.Now())
		require.NotNil(t, w)
		complete, failed := c.advanceSnapshotWalk(context.Background(), client, w)
		require.True(t, complete)
		require.False(t, failed)
		require.Equal(t, rowBytes(t, walkRows(w)), w.used)
		require.Len(t, walkRows(w), 8, "three RBD rows in each of two pools, two CephFS rows")

		// The first pool and the filesystem are gone from the next listings.
		client.monByPrefix["osd pool ls"] = rbdPools("rbd.ec")
		client.monByPrefix["fs volume ls"] = []byte(`[]`)
		c.relistSnapshotUnits(context.Background(), client, ns, w)
		require.Len(t, walkRows(w), 3)
		require.Equal(t, rowBytes(t, walkRows(w)), w.used)
	})
}

// walkRows is every row a walk holds, in publishing order.
func walkRows(w *snapshotWalk) []snapshotInventoryEntry {
	var rows []snapshotInventoryEntry
	for _, p := range w.pools {
		rows = append(rows, p.rows...)
	}
	for _, f := range w.filesystems {
		rows = append(rows, f.rows...)
	}
	return rows
}

// rowBytes is the serialized size of rows, each with one separator.
func rowBytes(t *testing.T, rows []snapshotInventoryEntry) int {
	t.Helper()
	n := 0
	for _, row := range rows {
		raw, err := json.Marshal(row)
		require.NoError(t, err)
		n += len(raw) + 1
	}
	return n
}

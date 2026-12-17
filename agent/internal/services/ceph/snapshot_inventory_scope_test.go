package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/stretchr/testify/require"
)

// errEAGAIN is the code Ceph's volumes module answers for an operation on a
// subvolume that is not ready for it, a clone still being copied among them.
var errEAGAIN = codedErr{code: -11}

// cloneInProgressCephFS is groupedCephFS whose csi-vol-b, in group csi, is a
// clone target: its snapshot listing answers EAGAIN, and `fs clone status`
// answers status.
func cloneInProgressCephFS(status []byte) *groupRoutedClient {
	client := groupedCephFS()
	client.errByGroup["fs subvolume snapshot ls|csi"] = errEAGAIN
	if status != nil {
		client.byGroup["fs clone status|csi"] = status
	}
	return client
}

func cloneStatus(state string) []byte {
	return fmt.Appendf(nil, `{"status":{"state":%q,"source":{"volume":"myfs","subvolume":"csi-vol-src","snapshot":"csi-snap-src"}}}`, state)
}

// Criterion 21 (ceph-admin-operations): a CephFS clone that is not complete
// answers EAGAIN to `fs subvolume snapshot ls` and cannot hold snapshots yet.
// `fs clone status` saying so makes it a complete read with no snapshots, so
// the inventory (RBD included) is still published.
func TestCloneInProgressCountsAsNoSnapshots(t *testing.T) {
	for _, state := range []string{"pending", "in-progress", "failed", "canceled"} {
		t.Run(state, func(t *testing.T) {
			client := cloneInProgressCephFS(cloneStatus(state))
			client.rbdSnaps = []RBDSnapEntry{{Name: "csi-snap-r", Kind: cephcontract.RBDSnapKindClone, SourceVolume: "csi-vol-r"}}
			raw := snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool))
			rows := decodeInventoryRows(t, raw)
			names := make([]string, 0, len(rows))
			for _, row := range rows {
				names = append(names, row["ceph_name"].(string))
			}
			require.ElementsMatch(t, []string{"csi-snap-r", "csi-snap-1"}, names)

			var asked []map[string]any
			for _, cmd := range client.sentCommands() {
				if cmd["prefix"] == "fs clone status" {
					asked = append(asked, cmd)
				}
			}
			require.Len(t, asked, 1)
			require.Equal(t, map[string]any{"prefix": "fs clone status", "vol_name": "myfs", "clone_name": "csi-vol-b", "group_name": "csi", "format": "json"}, asked[0])
		})
	}
}

// A failed snapshot listing that `fs clone status` does not explain as a clone
// still being made keeps the walk incomplete (fail-closed), EAGAIN included,
// and says at Warn which subvolume did it.
func TestUnknownSnapshotLsErrorKeepsWalkIncomplete(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(*groupRoutedClient)
	}{
		{"clone complete", func(c *groupRoutedClient) { c.byGroup["fs clone status|csi"] = cloneStatus("complete") }},
		{"snapshots retained", func(c *groupRoutedClient) { c.byGroup["fs clone status|csi"] = cloneStatus("snapshot-retained") }},
		{"unknown state", func(c *groupRoutedClient) { c.byGroup["fs clone status|csi"] = cloneStatus("") }},
		{"no status", func(c *groupRoutedClient) { c.byGroup["fs clone status|csi"] = []byte(`{}`) }},
		{"malformed status", func(c *groupRoutedClient) { c.byGroup["fs clone status|csi"] = []byte(`[]`) }},
		{"not a clone", func(c *groupRoutedClient) { c.errByGroup["fs clone status|csi"] = codedErr{code: -95} }},
		{"clone status fails", func(c *groupRoutedClient) { c.errByGroup["fs clone status|csi"] = errEAGAIN }},
		{"another error, no clone state", func(c *groupRoutedClient) {
			c.errByGroup["fs subvolume snapshot ls|csi"] = errors.New("mgr connection reset")
			c.byGroup["fs clone status|csi"] = []byte(`{}`)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := cloneInProgressCephFS(nil)
			tc.prepare(client)
			var logs bytes.Buffer
			c := collectorFor(nil, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})), 0)
			require.Nil(t, c.collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`)))
			require.Contains(t, logs.String(), "fs=myfs group=csi subvolume=csi-vol-b")
		})
	}

	// Clone status, not the listing's error code, decides: a clone still being
	// made holds no snapshots whatever its listing failed with.
	client := cloneInProgressCephFS(cloneStatus("in-progress"))
	client.errByGroup["fs subvolume snapshot ls|csi"] = errors.New("EIO")
	require.NotNil(t, snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`)))
}

// snapshotRemovalFor converts an inventory row into the removal the API's
// orphaned-snapshot endpoint dispatches for it: the row's fields, unchanged
// (api/internal/handlers/http/ceph/agent_handlers_cephsnapshot.go).
func snapshotRemovalFor(row snapshotInventoryEntry) (string, map[string]string) {
	switch row.Backend {
	case "rbd":
		return "rbd_snap_rm", map[string]string{"pool": row.Pool, "name": row.CephName, "kind": row.Kind, "source": row.SourceVolume}
	case "cephfs":
		return "cephfs_snap_rm", map[string]string{"filesystem": row.Filesystem, "subvolume": row.Subvolume, "name": row.CephName}
	}
	return "", nil
}

// Criterion 31 (ceph-admin-operations), property: the inventory and the
// removal share one scope. Over random clusters mixing Ceph-CSI objects with
// custom-prefixed volumes (a StorageClass volumeNamePrefix), foreign snapshots
// and names outside the builders' charset, every published row converts to a
// removal its builder accepts, and no subvolume outside the scope costs a
// snapshot listing.
func TestEveryInventoryRowConvertsToRemovalArgsTheBuildersAccept(t *testing.T) {
	rng := rand.New(rand.NewPCG(23, 1))
	pick := func(options ...string) string { return options[rng.IntN(len(options))] }
	uuid := func() string { return fmt.Sprintf("%08x", rng.Uint32()) }
	volume := func() string {
		return pick("csi-vol-"+uuid(), "csi-vol-"+uuid()+"-temp", "app-vol-"+uuid(), "vol-"+uuid(), "csi-vol-a b", "")
	}
	snapshot := func() string { return pick("csi-snap-"+uuid(), "csi-snap-"+uuid(), "app-snap-"+uuid(), "csi-snap-a/b") }

	rows := map[string]int{}
	for range 300 {
		client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
		pools := []map[string]any{}
		for _, pool := range []string{pick("rbd", "replicapool", "ec.pool_1"), pick("rbd-2", "bad pool", "pool\\x")} {
			pools = append(pools, map[string]any{"pool_name": pool, "application_metadata": map[string]any{"rbd": map[string]any{}}})
		}
		poolsRaw, _ := json.Marshal(pools)
		for range rng.IntN(4) {
			// The native reader returns every csi-snap- image as a clone whose
			// source is its parent image, or none once flattened.
			source := volume()
			client.rbdSnaps = append(client.rbdSnaps, RBDSnapEntry{Name: snapshot(), Kind: cephcontract.RBDSnapKindClone, SourceImage: source, SourceVolume: source})
		}
		fs, _ := json.Marshal([]map[string]string{{"name": pick("myfs", "ceph-filesystem", "my fs")}})
		client.monByPrefix["fs volume ls"] = fs
		subvolumes := []map[string]string{}
		for range rng.IntN(4) {
			if name := volume(); name != "" {
				subvolumes = append(subvolumes, map[string]string{"name": name})
			}
		}
		client.monByPrefix["fs subvolume ls"], _ = json.Marshal(subvolumes)
		snaps := []map[string]string{}
		for range rng.IntN(3) {
			snaps = append(snaps, map[string]string{"name": snapshot()})
		}
		client.monByPrefix["fs subvolume snapshot ls"], _ = json.Marshal(snaps)

		raw := snapTestCollector().collectSnapshotInventory(context.Background(), client, poolsRaw)
		require.NotNil(t, raw, "out-of-scope objects are skipped, not unread: the walk stays complete")
		var payload struct {
			Snapshots []snapshotInventoryEntry `json:"snapshots"`
		}
		require.NoError(t, json.Unmarshal(raw, &payload))
		for _, row := range payload.Snapshots {
			op, args := snapshotRemovalFor(row)
			_, err := adminOps[op].build(args)
			require.NoError(t, err, "inventory row %+v offers a removal its builder refuses", row)
			rows[row.Backend+"/"+row.Kind]++
		}
		for _, cmd := range client.sentCommands() {
			if cmd["prefix"] == "fs subvolume snapshot ls" {
				sub, _ := cmd["sub_name"].(string)
				require.True(t, strings.HasPrefix(sub, cephcontract.CSIVolPrefix) && cephNamePattern.MatchString(sub),
					"listed the snapshots of %q, which no removal can target", sub)
			}
		}
	}
	// Not vacuous: every kind of row the walk lists was published and checked.
	for _, kind := range []string{"rbd/clone", "cephfs/cephfs"} {
		require.Positive(t, rows[kind], "no %s row was generated", kind)
	}
}

// Criterion 31 (ceph-admin-operations): the RBD scope is rbd_snap_rm's. The
// walk only reads clones; a direct snapshot (a row older agents sent) is in
// scope only with a csi-vol- source, which rbd_snap_rm requires of it, and
// every row in scope converts to removal arguments the builder accepts.
func TestInRBDRemovalScope(t *testing.T) {
	for _, tc := range []struct {
		entry RBDSnapEntry
		in    bool
	}{
		{RBDSnapEntry{Name: "csi-snap-1", Kind: cephcontract.RBDSnapKindClone, SourceVolume: "csi-vol-1"}, true},
		{RBDSnapEntry{Name: "csi-snap-1", Kind: cephcontract.RBDSnapKindClone}, true},
		{RBDSnapEntry{Name: "csi-snap-1", Kind: cephcontract.RBDSnapKindClone, SourceVolume: "app-vol-1"}, false},
		{RBDSnapEntry{Name: "csi-snap-1", Kind: cephcontract.RBDSnapKindDirect, SourceVolume: "csi-vol-1"}, true},
		{RBDSnapEntry{Name: "csi-snap-1", Kind: cephcontract.RBDSnapKindDirect}, false},
		{RBDSnapEntry{Name: "csi-snap-1", Kind: cephcontract.RBDSnapKindDirect, SourceVolume: "app-vol-1"}, false},
		{RBDSnapEntry{Name: "csi-snap-1", Kind: "other", SourceVolume: "csi-vol-1"}, false},
		{RBDSnapEntry{Name: "app-snap-1", Kind: cephcontract.RBDSnapKindClone, SourceVolume: "csi-vol-1"}, false},
		{RBDSnapEntry{Name: "csi-snap-a/b", Kind: cephcontract.RBDSnapKindDirect, SourceVolume: "csi-vol-1"}, false},
	} {
		t.Run(fmt.Sprintf("%s %s %q", tc.entry.Name, tc.entry.Kind, tc.entry.SourceVolume), func(t *testing.T) {
			require.Equal(t, tc.in, inRBDRemovalScope(tc.entry))
			_, args := snapshotRemovalFor(rbdSnapshotRow("rbd", "", tc.entry))
			_, err := adminOps["rbd_snap_rm"].build(args)
			if tc.in {
				require.NoError(t, err, "a row in scope must convert to a removal the builder accepts")
			} else {
				require.Error(t, err, "a row out of scope is one the builder refuses")
			}
		})
	}
}

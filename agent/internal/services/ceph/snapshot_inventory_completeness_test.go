package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

func snapTestCollector() *CephStateCollector {
	return collectorFor(nil, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Second)
}

const oneRBDPool = `[{"pool_name":"rbd","application_metadata":{"rbd":{}}}]`

// The blob is an authoritative full overwrite on the API side, so it may only be
// published when both backends were actually read. Publishing a partial list
// retracts live snapshots the walk never reached — they vanish from the SaaS and
// read as unbacked.
func TestCollectSnapshotInventory_PartialReadIsNotPublished(t *testing.T) {
	t.Run("rbd pool read failed", func(t *testing.T) {
		c := snapTestCollector()
		client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
		client.rbdSnapsErr = errors.New("librbd: connection reset")

		if got := c.collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool)); got != nil {
			t.Fatalf("a failed RBD pool read must drop the payload, got %s", got)
		}
	})

	t.Run("mgr unreachable", func(t *testing.T) {
		c := snapTestCollector()
		client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
		client.monErrByPrefix["fs volume ls"] = errors.New("mgr not available")

		if got := c.collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool)); got != nil {
			t.Fatalf("an unreadable mgr must drop the payload, got %s", got)
		}
	})

	// The CephFS walk used to `continue` past ANY per-filesystem/per-subvolume
	// error and still report itself complete, so a mgr that answered 'fs volume
	// ls' and then died mid-walk published a list missing every snapshot below
	// the failure point — and the overwrite retracted them.
	t.Run("cephfs walk dies partway", func(t *testing.T) {
		for _, prefix := range []string{"fs subvolume ls", "fs subvolume snapshot ls"} {
			t.Run(prefix, func(t *testing.T) {
				c := snapTestCollector()
				client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
				client.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
				client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"}]`)
				client.monErrByPrefix[prefix] = errors.New("mgr connection reset")

				if got := c.collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool)); got != nil {
					t.Fatalf("a walk cut short by %q must drop the payload, got %s", prefix, got)
				}
			})
		}
	})

	t.Run("collect deadline reached", func(t *testing.T) {
		c := snapTestCollector()
		client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if got := c.collectSnapshotInventory(ctx, client, json.RawMessage(oneRBDPool)); got != nil {
			t.Fatalf("an aborted walk must drop the payload, got %s", got)
		}
	})
}

// The walk's pool listing used to come from Collect, whose "couldn't inspect
// it; emit as-is" branch left the gate at true. Ceph ignores an argument it
// does not know and still returns rc 0, so a non-array payload lands there:
// rbdPoolNames then yields zero pools, the RBD walk reports COMPLETE over
// nothing, and the API's `data = EXCLUDED.data` overwrite wipes every live
// snapshot. An array is the only shape that may be trusted — a legitimately
// empty "[]" still must be, or deleted snapshots could never be retracted.
func TestCollect_PoolListingShapeGatesSnapshotInventory(t *testing.T) {
	deps := newTestDependencies()

	for _, tc := range []struct {
		name    string
		pools   string
		publish bool
	}{
		{"non-array payload", `{"epoch":42}`, false},
		{"json scalar", `"nope"`, false},
		{"null", `null`, false},
		{"empty object", `{}`, false},
		{"names only", `["rbd"]`, false},
		{"a pool without a name", `[{"pool_name":"rbd"},{}]`, false},
		{"a duplicate pool", `[{"pool_name":"rbd"},{"pool_name":"rbd"}]`, false},
		{"unreadable applications", `[{"pool_name":"rbd","application_metadata":"rbd"}]`, false},
		{"null applications", `[{"pool_name":"rbd","application_metadata":null}]`, false},
		{"missing applications", `[{"pool_name":"rbd"}]`, false},
		{"confirmed no applications", `[{"pool_name":"unused","application_metadata":{}}]`, true},
		{"legitimately empty cluster", `[]`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := readyConnInfo("rook-ceph")
			mock := newMockCephClient(info).withDefaultCollectResponses()
			mock.monByPrefix["osd pool ls"] = []byte(tc.pools)
			deps.clientFactory = func(CephConnInfo) CephClient { return mock }

			c := collectorFor(mgrWithConnInfoDeps(deps, info), slog.New(slog.NewTextHandler(io.Discard, nil)), CephCollectionBudget)
			defer c.CloseConnections(context.Background())
			walked := c.walkSnapshots(context.Background(), "rook-ceph")
			snap, err := c.Collect(context.Background(), "rook-ceph")
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			if !tc.publish && (walked || len(snap.Pools) != 0) {
				t.Fatalf("an invalid pool listing starts no walk and reports no pools (walked=%v, pools=%s)", walked, snap.Pools)
			}
			if published := snap.SnapshotInventory != nil; published != tc.publish {
				t.Fatalf("snapshot inventory published=%v, want %v for pool payload %s", published, tc.publish, tc.pools)
			}
		})
	}
}

// The CephFS walk must cost 1 + Σ subvolumes mgr commands, never one more PER
// SNAPSHOT. `fs subvolume snapshot info` (best-effort created_at) ran inside the
// 60s collect budget after ~23 mon reads and the whole RBD walk, so a few
// hundred snapshots hit the deadline mid-walk — which makes the walk incomplete
// and drops the ENTIRE inventory, RBD included, every single cycle.
func TestCollectCephFSSnapshots_NoPerSnapshotCommand(t *testing.T) {
	c := snapTestCollector()
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.monByPrefix["fs volume ls"] = []byte(`[{"name":"myfs"}]`)
	client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"}]`)
	client.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"csi-snap-1"},{"name":"csi-snap-2"},{"name":"csi-snap-3"}]`)

	var snaps []snapshotInventoryEntry
	if !c.collectCephFSSnapshots(context.Background(), client, &snaps) {
		t.Fatal("the walk should have completed")
	}
	if len(snaps) != 3 {
		t.Fatalf("expected 3 snapshots, got %d", len(snaps))
	}
	// fs volume ls + fs subvolumegroup ls + fs subvolumegroup info + fs subvolume ls
	// + fs subvolume snapshot ls
	if n := len(client.sentCommands()); n != 5 {
		t.Fatalf("walk issued %d mgr commands, want 5 (one per filesystem, group, group info and subvolume): a per-snapshot command is what blew the collect budget", n)
	}
}

// A complete read publishes even when empty: that is what lets the API retract
// snapshots deleted since the last cycle.
func TestCollectSnapshotInventory_CompleteEmptyReadIsPublished(t *testing.T) {
	c := snapTestCollector()
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.monByPrefix["fs volume ls"] = []byte(`[]`)

	got := c.collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool))
	if got == nil {
		t.Fatal("a complete read must publish, even with an empty list")
	}
	var payload struct {
		Snapshots []snapshotInventoryEntry `json:"snapshots"`
	}
	if err := json.Unmarshal(got, &payload); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(payload.Snapshots) != 0 {
		t.Fatalf("expected an empty snapshot list, got %d", len(payload.Snapshots))
	}
}

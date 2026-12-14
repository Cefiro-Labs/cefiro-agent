package ceph

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// A CephFS listing answered with a wrong shape, null or a row without a name
// is unreadable, not empty: the walk publishes nothing, so the last published
// inventory stands.
func TestCephFSListingsOfAWrongShapeAreUnreadableNotEmpty(t *testing.T) {
	for _, prefix := range []string{"fs volume ls", "fs subvolume ls", "fs subvolume snapshot ls"} {
		for _, bad := range []struct{ name, raw string }{
			{"object", `{"unexpected":"schema"}`},
			{"null", `null`},
			{"row without a name key", `[{}]`},
			{"row with an empty name", `[{"name":""}]`},
		} {
			t.Run(prefix+"/"+bad.name, func(t *testing.T) {
				client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
				client.monByPrefix["fs volume ls"] = []byte(`[{"name":"fs"}]`)
				client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"}]`)
				client.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"csi-snap-one"}]`)
				client.monByPrefix[prefix] = []byte(bad.raw)
				require.Nil(t, snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`)), "a %s answer to %q published an inventory", bad.name, prefix)
			})
		}
	}
}

func TestCephFSSnapshotWalkEnforcesCancellationAndByteBudget(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.monByPrefix["fs volume ls"] = []byte(`[{"name":"fs"}]`)
	client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"}]`)
	client.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"csi-snap-one"},{"name":"csi-snap-two"}]`)
	c := snapTestCollector()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w, f := &snapshotWalk{}, &cephfsPass{fs: "fs"}
	done, failed := c.advanceCephFS(ctx, client, w, f)
	require.False(t, done)
	require.False(t, failed, "a pass the budget cut short is not a failed one")
	require.Empty(t, client.sentCommands(), "nothing is read once the budget ended")
	require.Empty(t, f.rows)

	w, f = &snapshotWalk{used: maxSnapshotInventoryBytes}, &cephfsPass{fs: "fs"}
	done, failed = c.advanceCephFS(context.Background(), client, w, f)
	require.False(t, done)
	require.False(t, failed)
	require.True(t, w.overflowed())
	require.Len(t, f.rows, 1, "stop at the first oversized addition")
	var out []snapshotInventoryEntry
	require.False(t, c.collectCephFSSnapshots(ctx, client, &out))
}

// A subvolume removed after the listing took its snapshots with it: ENOENT on
// its snapshot listing is a genuine absence and can retract them.
func TestCephFSNotFoundCanRetractPreviouslyReportedSnapshots(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.monByPrefix["fs volume ls"] = []byte(`[{"name":"fs"}]`)
	client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"}]`)
	client.monErrByPrefix["fs subvolume snapshot ls"] = errENOENT
	raw := snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`))
	require.JSONEq(t, `{"snapshots":[]}`, string(raw))
}

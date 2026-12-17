package ceph

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/stretchr/testify/require"
)

// decodeInventoryRows returns the published rows as generic maps so a test can
// tell an absent/null size_bytes (unknown — the UI renders "—") from an
// observed 0 (the UI renders "0 B").
func decodeInventoryRows(t *testing.T, raw json.RawMessage) []map[string]any {
	t.Helper()
	require.NotNil(t, raw, "a complete read must publish the inventory")
	var payload struct {
		Snapshots []map[string]any `json:"snapshots"`
	}
	require.NoError(t, json.Unmarshal(raw, &payload))
	return payload.Snapshots
}

// The CephFS walk never reads a snapshot's size (it only lists names), so the
// row must publish size_bytes as unknown. Publishing 0 makes the API's *int64
// non-nil and the native inventory table render every CephFS snapshot as "0 B".
func TestCephFSSnapshotSizeIsUnknownNotZero(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.monByPrefix["fs volume ls"] = []byte(`[{"name":"fs"}]`)
	client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-a"}]`)
	client.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"csi-snap-11111111-2222-3333-4444-555555555555"}]`)

	rows := decodeInventoryRows(t, snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`)))
	require.Len(t, rows, 1)
	require.Equal(t, "cephfs", rows[0]["backend"])
	require.Nil(t, rows[0]["size_bytes"], "CephFS snapshot size was never read; it must not be published as an observed 0")
}

// A clone image whose read-only open failed keeps its row (best-effort), but
// its size was not observed and must not be published as 0 bytes. The native
// walk lists such a clone without a size
// (TestRbdSnapshotInventoryUnreadCloneHasNoSize in the native package).
func TestRBDCloneSnapshotUnreadSizeIsUnknownNotZero(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.rbdSnaps = []RBDSnapEntry{{Name: "csi-snap-unreadable", Kind: cephcontract.RBDSnapKindClone}}
	rows := decodeInventoryRows(t, snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool)))
	require.Len(t, rows, 1)
	require.Equal(t, "csi-snap-unreadable", rows[0]["ceph_name"])
	require.Nil(t, rows[0]["size_bytes"], "the clone image read failed; its size is unknown, not 0 bytes")
}

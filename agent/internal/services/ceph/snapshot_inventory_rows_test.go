package ceph

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type cancellingInventoryClient struct {
	*mockCephClient
	cancel context.CancelFunc
}

func (c *cancellingInventoryClient) RBDSnapshotImages(ctx context.Context, pool, namespace string) ([]string, error) {
	names, err := c.mockCephClient.RBDSnapshotImages(ctx, pool, namespace)
	c.cancel()
	return names, err
}
func TestSnapshotInventoryKeepsSourceIdentityAndExactSize(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	created := time.Date(2026, 9, 15, 12, 0, 0, 0, time.UTC)
	size := uint64(9007199254740993)
	client.rbdSnaps = []RBDSnapEntry{{Name: "csi-snap-id", SourceImage: "intermediate-clone", SourceVolume: "csi-vol-original", Kind: "clone", SizeBytes: &size, CreatedAt: created}}
	raw := snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(oneRBDPool))
	var payload struct {
		Snapshots []snapshotInventoryEntry `json:"snapshots"`
	}
	require.NoError(t, json.Unmarshal(raw, &payload))
	require.Len(t, payload.Snapshots, 1)
	defaultNamespace := ""
	require.Equal(t, snapshotInventoryEntry{ID: "id", CephName: "csi-snap-id", Backend: "rbd", Pool: "rbd", Namespace: &defaultNamespace, SourceImage: "intermediate-clone", SourceVolume: "csi-vol-original", Kind: "clone", SizeBytes: &size, CreatedAt: created.Format(time.RFC3339)}, payload.Snapshots[0])
}

// A caller that went away mid-walk publishes nothing.
func TestSnapshotInventoryCancelledCallerPublishesNothing(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.rbdSnaps = []RBDSnapEntry{{Name: "csi-snap-id", Kind: "clone"}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.Nil(t, snapTestCollector().collectSnapshotInventory(ctx, &cancellingInventoryClient{client, cancel}, json.RawMessage(oneRBDPool)))
}

// A manager reply of the wrong shape is a decode error, never an empty list.
func TestMgrJSONCommandRejectsWrongShape(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.monByPrefix["fs volume ls"] = []byte(`{"unexpected":"object"}`)
	var result []any
	require.ErrorIs(t, mgrJSONCommand(context.Background(), client, map[string]any{"prefix": "fs volume ls"}, &result), errMgrDecode)
}

// A snapshot that is not Ceph-CSI's is outside the inventory.
func TestSnapshotInventoryIgnoresNonCSISnapshots(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.monByPrefix["fs volume ls"] = []byte(`[{"name":"fs"}]`)
	client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-1"}]`)
	client.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"operator-backup"}]`)
	require.JSONEq(t, `{"snapshots":[]}`, string(snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`))))
}

func TestFormatSnapTime(t *testing.T) {
	assert.Equal(t, "", formatSnapTime(time.Time{}))
	assert.Equal(t, "2023-11-14T22:13:20Z", formatSnapTime(time.Unix(1700000000, 0).UTC()))
}

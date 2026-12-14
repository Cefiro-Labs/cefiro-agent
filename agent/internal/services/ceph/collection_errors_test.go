package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// failedDumpClient fails every read with a nonempty payload but one optional
// read, so the cycle is not taken for a dead connection.
type failedDumpClient struct{ *mockCephClient }

func (c failedDumpClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req map[string]any
	if json.Unmarshal(args, &req) == nil && req["prefix"] == "balancer status" {
		return c.mockCephClient.MonCommand(ctx, args)
	}
	return []byte(`[]`), "", errors.New("read failed with a nonempty payload")
}
func TestFailedDumpsNeverPublishAuthoritativeEmptyPayload(t *testing.T) {
	info := readyConnInfo("rook-ceph")
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return failedDumpClient{newMockCephClient(info)} }
	collector := collectorFor(mgrWithConnInfoDeps(deps, info), nil, time.Minute)
	snap, err := collector.Collect(context.Background(), info.Namespace)
	require.NoError(t, err)
	require.Empty(t, snap.ClusterStatus)
	require.Empty(t, snap.OSDs)
	require.Empty(t, snap.Pools)
	require.Empty(t, snap.OsdDf)
	require.Empty(t, snap.SnapshotInventory)
}

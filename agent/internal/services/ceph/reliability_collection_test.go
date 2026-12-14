package ceph

import (
	"context"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestFailedCollectionDoesNotCompleteForcedResync(t *testing.T) {
	collector, manager, _, _, current := newConnCacheHarness(t, "rook-ceph")
	_, err := collector.Collect(context.Background(), "rook-ceph")
	require.NoError(t, err)
	(*current).monErr = assert.AnError
	auto := NewCephAutoCollector(manager, collector, collector.logger, time.Minute, 100)
	auto.ForceFullRescan()
	auto.collectAll(context.Background())
	require.True(t, auto.resyncOwed("rook-ceph"), "failed reads must keep the reconnect resync pending")
	require.Zero(t, auto.state("rook-ceph").lastFullScan, "no successful observation occurred")
	require.Empty(t, auto.changes)
	auto.collectAll(context.Background())
	require.False(t, auto.resyncOwed("rook-ceph"), "a successful redial and complete report consumes the resync")
	require.NotZero(t, auto.state("rook-ceph").lastFullScan)
}

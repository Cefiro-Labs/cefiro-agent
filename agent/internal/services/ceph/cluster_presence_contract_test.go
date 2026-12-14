package ceph

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
)

func TestClusterDeletionRetainsSharedNamespaceUntilLastCluster(t *testing.T) {
	m := NewCephConnManager(nil, nil)
	first := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "first", "namespace": "ns", "uid": "one"}}}
	second := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "second", "namespace": "ns", "uid": "two"}}}
	m.nsCephClusters["ns"] = map[string]struct{}{cephClusterKey(first): {}, cephClusterKey(second): {}}
	info := readyConnInfo("ns")
	m.conns["ns"] = &info
	watchCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.nsWatchers["ns"] = &nsWatch{ctx: watchCtx, cancel: cancel}
	m.handleCephClusterEvent(context.Background(), watch.Deleted, first)
	require.NoError(t, watchCtx.Err())
	require.Contains(t, m.conns, "ns")
	require.Contains(t, m.nsCephClusters["ns"], cephClusterKey(second))
	m.handleCephClusterEvent(context.Background(), watch.Deleted, second)
	require.ErrorIs(t, watchCtx.Err(), context.Canceled)
	require.NotContains(t, m.conns, "ns")
	require.NotContains(t, m.nsCephClusters, "ns")
	require.NotContains(t, m.nsWatchers, "ns")
	m.handleCephClusterEvent(context.Background(), watch.Deleted, second)
	require.Empty(t, m.nsCephClusters, "repeated delete is idempotent")
}

// metadata.name is immutable and ADDED (replayed on every watch reconnect)
// already records it, so a Modified event (Rook rewrites status every health
// check) carries no new connection material. With two CephClusters in one
// namespace, letting Modified rewrite ClusterName flipped the fingerprint on
// every status update: an Info line, a collect notify and a librados redial.
func TestClusterModificationIsNoOp(t *testing.T) {
	var logs bytes.Buffer
	m := NewCephConnManager(nil, slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo})))
	first := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "rook-ceph", "namespace": "ns", "uid": "one"}}}
	second := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "second", "namespace": "ns", "uid": "two"}}}
	m.nsCephClusters["ns"] = map[string]struct{}{cephClusterKey(first): {}, cephClusterKey(second): {}}
	info := readyConnInfo("ns")
	m.conns["ns"] = &info
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m.handleCephClusterEvent(ctx, watch.Modified, second)
	m.handleCephClusterEvent(ctx, watch.Modified, first)

	current, ok := m.GetConnInfo("ns")
	require.True(t, ok)
	require.Equal(t, info, current, "Modified must not rewrite connection material")
	require.Empty(t, m.takeUpdates(), "Modified must not notify the collector")
	require.Empty(t, logs.String(), "Modified must not log at Info")
	require.Contains(t, m.nsCephClusters["ns"], cephClusterKey(first))
	require.Contains(t, m.nsCephClusters["ns"], cephClusterKey(second))
	cancel()
	require.NoError(t, m.Stop(context.Background()))
}

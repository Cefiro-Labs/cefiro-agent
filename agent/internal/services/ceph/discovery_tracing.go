package ceph

import (
	"context"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// This wrapper lives for one collection only. Never cache its context together
// with the native connection, which survives multiple collection cycles.
type discoveryTraceClient struct {
	CephReader
}

func (c discoveryTraceClient) MonCommand(ctx context.Context, args []byte) (out []byte, status string, err error) {
	_, finish := startCephSpan(ctx, "ceph.discovery.mon")
	defer func() { finish(err) }()
	return c.CephReader.MonCommand(ctx, args)
}
func (c discoveryTraceClient) RBDPoolInventory(ctx context.Context, pool string) (out *RBDPoolInventory, err error) {
	_, finish := startCephSpan(ctx, "ceph.discovery.rbd_inventory")
	defer func() { finish(err) }()
	return c.CephReader.RBDPoolInventory(ctx, pool)
}
func (c discoveryTraceClient) RBDSnapshotImages(ctx context.Context, pool, namespace string) (out []string, err error) {
	_, finish := startCephSpan(ctx, "ceph.discovery.rbd_snapshots")
	defer func() { finish(err) }()
	return c.CephReader.RBDSnapshotImages(ctx, pool, namespace)
}
func (c discoveryTraceClient) RBDNamespaces(ctx context.Context, pool string) (out []string, err error) {
	_, finish := startCephSpan(ctx, "ceph.discovery.rbd_namespaces")
	defer func() { finish(err) }()
	return c.CephReader.RBDNamespaces(ctx, pool)
}
func (c discoveryTraceClient) RBDNamespaceStats(ctx context.Context, pool, namespace string) (out cephcontract.RBDNamespaceStats, err error) {
	_, finish := startCephSpan(ctx, "ceph.discovery.rbd_namespace_stats")
	defer func() { finish(err) }()
	return c.CephReader.RBDNamespaceStats(ctx, pool, namespace)
}

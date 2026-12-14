package ceph

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingClient wraps the standard mock and counts Connect/Close so the cache
// contract is observable.
type countingClient struct {
	*mockCephClient
	connects *atomic.Int32
	closes   *atomic.Int32
}

func (c *countingClient) Connect(ctx context.Context) error {
	c.connects.Add(1)
	return c.mockCephClient.Connect(ctx)
}

func (c *countingClient) Close(ctx context.Context) error {
	c.closes.Add(1)
	return c.mockCephClient.Close(ctx)
}

func newConnCacheHarness(t *testing.T, ns string) (*CephStateCollector, *CephConnManager, *atomic.Int32, *atomic.Int32, **mockCephClient) {
	deps := newTestDependencies()

	t.Helper()
	var connects, closes atomic.Int32
	var current *mockCephClient
	deps.clientFactory = func(ci CephConnInfo) CephClient {
		current = newMockCephClient(ci).withDefaultCollectResponses()
		return &countingClient{mockCephClient: current, connects: &connects, closes: &closes}
	}

	mgr := mgrWithConnInfoDeps(deps, readyConnInfo(ns))
	c := collectorFor(mgr, slog.New(slog.NewTextHandler(io.Discard, nil)), 0)
	return c, mgr, &connects, &closes, &current
}

// The whole point of the cache: N Collect cycles with unchanged material must
// dial ONCE, not N times — and never close between cycles.
func TestCollect_ReusesConnectionAcrossCycles(t *testing.T) {
	c, _, connects, closes, _ := newConnCacheHarness(t, "rook-ceph")
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		_, err := c.Collect(ctx, "rook-ceph")
		require.NoError(t, err)
	}
	assert.EqualValues(t, 1, connects.Load(), "3 cycles must reuse one connection")
	assert.EqualValues(t, 0, closes.Load(), "a healthy cached connection must not be closed")
}

// Credential/endpoint rotation must close the old handle and dial fresh —
// reusing it would keep talking to the old mons with the old key.
func TestCollect_RedialsOnConnInfoChange(t *testing.T) {
	c, mgr, connects, closes, _ := newConnCacheHarness(t, "rook-ceph")
	ctx := context.Background()

	_, err := c.Collect(ctx, "rook-ceph")
	require.NoError(t, err)

	rotated := readyConnInfo("rook-ceph")
	rotated.SecretKey = "rotated-key"
	mgr.mu.Lock()
	mgr.conns["rook-ceph"] = &rotated
	mgr.mu.Unlock()

	_, err = c.Collect(ctx, "rook-ceph")
	require.NoError(t, err)
	assert.EqualValues(t, 2, connects.Load(), "rotation must force a redial")
	assert.EqualValues(t, 1, closes.Load(), "the pre-rotation handle must be closed")
}

// A cycle where every command fails is a dead handle (mons moved); the cache
// must drop it so the NEXT cycle dials fresh instead of failing identically
// forever. The failed cycle must also be reported to the caller.
func TestCollect_InvalidatesWhenAllCommandsFail(t *testing.T) {
	c, _, connects, closes, current := newConnCacheHarness(t, "rook-ceph")
	ctx := context.Background()

	_, err := c.Collect(ctx, "rook-ceph")
	require.NoError(t, err)
	require.EqualValues(t, 1, connects.Load())

	(*current).monErr = assert.AnError
	_, err = c.Collect(ctx, "rook-ceph")
	require.ErrorContains(t, err, "Ceph state commands failed")
	assert.EqualValues(t, 1, closes.Load(), "an all-commands-failed cycle must drop the handle")

	_, err = c.Collect(ctx, "rook-ceph")
	require.NoError(t, err)
	assert.EqualValues(t, 2, connects.Load(), "the cycle after invalidation must redial")
}

// ReleaseNamespace (the prune hook) and CloseConnections (loop shutdown) must
// close the cached handle; nil receivers must be no-ops.
func TestConnCache_ReleaseAndClose(t *testing.T) {
	c, mgr, _, closes, _ := newConnCacheHarness(t, "rook-ceph")
	_, err := c.Collect(context.Background(), "rook-ceph")
	require.NoError(t, err)
	info, ok := mgr.GetConnInfo("rook-ceph")
	require.True(t, ok)
	mgr.mu.Lock()
	delete(mgr.conns, "rook-ceph")
	mgr.mu.Unlock()
	released, err := c.ReleaseNamespace(context.Background(), "rook-ceph")
	require.NoError(t, err)
	require.True(t, released)
	assert.EqualValues(t, 1, closes.Load())
	_, err = c.ReleaseNamespace(context.Background(), "rook-ceph")
	require.NoError(t, err)
	assert.EqualValues(t, 1, closes.Load())
	mgr.mu.Lock()
	mgr.conns["rook-ceph"] = &info
	mgr.mu.Unlock()
	_, err = c.Collect(context.Background(), "rook-ceph")
	require.NoError(t, err)
	require.NoError(t, c.CloseConnections(context.Background()))
	assert.EqualValues(t, 2, closes.Load())
	var nilC *CephStateCollector
	_, err = nilC.ReleaseNamespace(context.Background(), "x")
	require.NoError(t, err)
	require.NoError(t, nilC.CloseConnections(context.Background()))
}

package ceph

import (
	"context"
	"errors"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

type closeFailureClient struct {
	*mockCephClient
	failure error
}

func (c *closeFailureClient) Close(context.Context) error { return c.failure }

func TestCollectorCannotUseReplacementCredentialsBeforeOldHandleCloses(t *testing.T) {
	info := readyConnInfo("ns")
	failure := errors.New("native close failed")
	deps := newTestDependencies()
	calls := 0
	deps.clientFactory = func(CephConnInfo) CephClient { calls++; return &closeFailureClient{newMockCephClient(info), failure} }
	mgr := mgrWithConnInfoDeps(deps, info)
	c := collectorFor(mgr, nil, time.Second)
	lease, err := c.acquireConn(context.Background(), "ns")
	require.NoError(t, err)
	lease.release()
	info.SecretKey = "rotated"
	mgr.mu.Lock()
	mgr.conns["ns"] = &info
	mgr.mu.Unlock()
	next, err := c.acquireConn(context.Background(), "ns")
	require.Nil(t, next)
	require.ErrorIs(t, err, failure)
	require.Equal(t, 1, calls)
	require.Empty(t, c.conns)
	require.NoError(t, c.CloseConnections(context.Background()))
}

// The collector dials only usable material (CephConnInfo.Ready), and only
// through a client the factory built: incomplete material never reaches the
// factory, and a factory without a client dials nothing.
func TestCollectorRejectsFactoryWithoutUsableClient(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(map[bool]string{true: "nil client", false: "material incomplete"}[missing], func(t *testing.T) {
			info := readyConnInfo("ns")
			if !missing {
				info.SecretKey = ""
			}
			built := 0
			deps := newTestDependencies()
			deps.clientFactory = func(CephConnInfo) CephClient {
				built++
				return nil
			}
			c := collectorFor(mgrWithConnInfoDeps(deps, info), nil, time.Second)
			lease, err := c.acquireConn(context.Background(), "ns")
			require.Nil(t, lease)
			require.ErrorContains(t, err, "no Ceph connection material")
			require.Equal(t, map[bool]int{true: 1, false: 0}[missing], built, "incomplete material builds no client")
			require.Empty(t, c.conns)
			require.NoError(t, c.CloseConnections(context.Background()))
		})
	}
}

// Waiting for admission honours the caller's context, and a closed collector
// never admits connection work again: nothing reopens it.
func TestCollectorAdmissionWaitsAreCancellableAndCloseIsFinal(t *testing.T) {
	c := collectorFor(mgrWithConnInfoDeps(newTestDependencies(), readyConnInfo("ns")), nil, time.Second)
	require.NoError(t, c.dialGate.Acquire(context.Background(), connectionAdmissionWeight))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	release, err := c.admitConnectionWork(ctx)
	cancel()
	require.Nil(t, release)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	c.dialGate.Release(connectionAdmissionWeight)

	require.NoError(t, c.CloseConnections(context.Background()))
	release, err = c.admitConnectionWork(context.Background())
	require.Nil(t, release)
	require.ErrorIs(t, err, errCollectorClosed)
	_, err = c.acquireConn(context.Background(), "ns")
	require.ErrorIs(t, err, errCollectorClosed)
}

func TestNamespaceReleaseCancellationKeepsCachedGeneration(t *testing.T) {
	c := collectorFor(mgrWithConnInfoDeps(newTestDependencies(), readyConnInfo("ns")), nil, time.Second)
	unlock, err := c.lockNamespace(context.Background(), "ns")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	removed, err := c.ReleaseNamespace(ctx, "ns")
	cancel()
	require.False(t, removed)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	unlock()
	require.Empty(t, c.namespaceGates)
	require.NoError(t, c.CloseConnections(context.Background()))
}

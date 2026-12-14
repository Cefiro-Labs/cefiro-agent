package ceph

import (
	"context"
	"errors"
	"github.com/stretchr/testify/require"
	"testing"
	"testing/synctest"
	"time"
)

type blockingCloseClient struct {
	*mockCephClient
	started  chan struct{}
	release  chan struct{}
	closeErr error
}

func (c *blockingCloseClient) Close(ctx context.Context) error {
	close(c.started)
	<-c.release
	return c.closeErr
}

func TestCollectorAdmissionHonorsCancelledContext(t *testing.T) {
	c := collectorFor(nil, nil, time.Second)
	c.conns["ns"] = &cachedCephConn{client: newMockCephClient(readyConnInfo("ns"))}
	require.NoError(t, c.dialGate.Acquire(context.Background(), connectionAdmissionWeight))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.acquireConn(ctx, "ns")
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, c.CloseConnections(ctx), context.Canceled)
	_, releaseErr := c.ReleaseNamespace(ctx, "ns")
	require.ErrorIs(t, releaseErr, context.Canceled)
	require.Len(t, c.conns, 1, "cancelled admission must leave cache for the cleanup owner")
	c.dialGate.Release(connectionAdmissionWeight)
	require.NoError(t, c.CloseConnections(context.Background()))
}

func TestCollectorShutdownReturnsCloseFailure(t *testing.T) {
	c := collectorFor(nil, nil, time.Second)
	failure := errors.New("close failed")
	mock := newMockCephClient(readyConnInfo("ns"))
	mock.closeErr = failure
	c.conns["ns"] = &cachedCephConn{client: mock}
	require.ErrorIs(t, c.CloseConnections(context.Background()), failure)
	require.Empty(t, c.conns, "native client owns any deferred handle cleanup")
}

func TestAutoCollectorStopDeadlineKeepsOwnerUntilCloseCompletes(t *testing.T) {
	failure := errors.New("physical close failed")
	client := &blockingCloseClient{mockCephClient: newMockCephClient(readyConnInfo("ns")), started: make(chan struct{}), release: make(chan struct{}), closeErr: failure}
	collector := collectorFor(nil, nil, time.Second)
	collector.conns["ns"] = &cachedCephConn{client: client}
	ac := NewCephAutoCollector(NewCephConnManager(nil, nil), collector, nil, time.Hour, 1)
	require.NoError(t, ac.Start(context.Background()))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- ac.Stop(ctx) }()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		t.Fatal("close did not start")
	}
	select {
	case err := <-stopped:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("Stop ignored deadline")
	}
	require.ErrorIs(t, ac.Start(context.Background()), errStopped, "no Start while the physical cleanup runs")
	close(client.release)
	require.ErrorIs(t, ac.Stop(context.Background()), failure)
	require.ErrorIs(t, ac.Stop(context.Background()), failure, "a repeated Stop returns the same episode's result")
	require.ErrorIs(t, ac.Start(context.Background()), errStopped, "a completed episode does not allow a restart")
}

// The collector is single-use (agent-connection criterion 39): a Start after
// Stop is refused and collects nothing, on a nudge or on a tick; the closed
// connection cache stays closed.
func TestAutoCollectorStartAfterStopFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, mgr, connects, _, _ := newConnCacheHarness(t, "ns")
		ac := NewCephAutoCollector(mgr, c, quietLogger(), time.Hour, 64)
		require.NoError(t, ac.Start(context.Background()))
		require.NoError(t, ac.Start(context.Background()), "a repeated Start while running is a no-op")
		synctest.Wait()
		dialed := connects.Load() // the first run's start-up snapshot walk
		require.NoError(t, ac.Stop(context.Background()))

		require.ErrorIs(t, ac.Start(context.Background()), errStopped)
		mgr.notifyUpdate("ns")
		time.Sleep(2 * ac.interval)
		synctest.Wait()
		require.Equal(t, dialed, connects.Load(), "a refused Start dials nothing")
		_, err := c.Collect(context.Background(), "ns")
		require.ErrorIs(t, err, errCollectorClosed)
	})
}

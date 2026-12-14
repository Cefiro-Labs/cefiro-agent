package ceph

import (
	"context"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestDiagnosticsCannotRedialAfterCollectorShutdown(t *testing.T) {
	c, mgr, connects, closes, _ := newConnCacheHarness(t, "ns")
	ctx := context.Background()
	_, err := c.Collect(ctx, "ns")
	require.NoError(t, err, "diagnostics are admitted before Start")
	ac := NewCephAutoCollector(mgr, c, nil, time.Hour, 1)
	require.NoError(t, ac.Start(ctx))
	_, err = c.Collect(ctx, "ns")
	require.NoError(t, err, "diagnostics reuse the cached connection while the collector runs")
	require.EqualValues(t, 1, connects.Load())
	require.NoError(t, ac.Stop(ctx))
	require.EqualValues(t, 1, closes.Load())
	_, err = c.Collect(ctx, "ns")
	require.ErrorIs(t, err, errCollectorClosed)
	require.ErrorIs(t, ac.Start(ctx), errStopped)
	_, err = c.Collect(ctx, "ns")
	require.ErrorIs(t, err, errCollectorClosed, "nothing reopens a closed collector")
	require.EqualValues(t, 1, connects.Load())
}

func TestCancelledCloseStillClosesDiagnosticAdmission(t *testing.T) {
	c, _, connects, _, _ := newConnCacheHarness(t, "ns")
	require.NoError(t, c.dialGate.Acquire(context.Background(), connectionAdmissionWeight))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, c.CloseConnections(ctx), context.Canceled)
	// The gate is still held: rejection must not wait for in-progress cleanup.
	done := make(chan error, 1)
	go func() { _, err := c.Collect(context.Background(), "ns"); done <- err }()
	select {
	case err := <-done:
		require.ErrorIs(t, err, errCollectorClosed)
	case <-time.After(time.Second):
		t.Fatal("closed admission waited for dial gate")
	}
	require.Zero(t, connects.Load())
	c.dialGate.Release(connectionAdmissionWeight)
	require.NoError(t, c.CloseConnections(context.Background()))
}

type delayedConnectClient struct {
	*mockCephClient
	entered chan struct{}
	release chan struct{}
}

func (c *delayedConnectClient) Connect(ctx context.Context) error {
	close(c.entered)
	<-c.release
	return c.mockCephClient.Connect(ctx)
}

func TestShutdownOwnsConnectionWhoseDialWasAlreadyAdmitted(t *testing.T) {
	deps := newTestDependencies()
	client := &delayedConnectClient{mockCephClient: newMockCephClient(readyConnInfo("ns")), entered: make(chan struct{}), release: make(chan struct{})}
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	c := collectorFor(mgrWithConnInfoDeps(deps, readyConnInfo("ns")), nil, time.Second)
	result := make(chan error, 1)
	go func() { _, err := c.acquireConn(context.Background(), "ns"); result <- err }()
	select {
	case <-client.entered:
	case <-time.After(time.Second):
		t.Fatal("dial did not begin")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, c.CloseConnections(ctx), context.Canceled)
	close(client.release)
	require.ErrorIs(t, <-result, errCollectorClosed, "late dial must not escape to a diagnostic request")
	require.Len(t, c.conns, 1, "cleanup owner retains the successfully connected handle")
	require.NoError(t, c.CloseConnections(context.Background()))
	require.Empty(t, c.conns)
}

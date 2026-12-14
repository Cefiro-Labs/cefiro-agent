package ceph

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/watch"
)

type pausedCollectorClient struct {
	*mockCephClient
	entered   chan struct{}
	resume    chan struct{}
	once      sync.Once
	failReads bool
}

func (c *pausedCollectorClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	c.once.Do(func() { close(c.entered); <-c.resume })
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if c.failReads {
		return nil, "", errors.New("old connection failed")
	}
	return c.mockCephClient.MonCommand(ctx, args)
}
func awaitCephTest(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out awaiting test synchronization")
	}
}
func awaitCephError(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("timed out awaiting test result")
		return nil
	}
}

// The pause models an old Collect descheduled after its physical native call.
// Rotation may have drained that call and installed a replacement before the
// old caller observes cancellation or its failed-read verdict.
func TestCollectInvalidationKeepsReplacementGeneration(t *testing.T) {
	for _, cancelOld := range []bool{true, false} {
		t.Run(map[bool]string{true: "cancelled", false: "all_reads_failed"}[cancelOld], func(t *testing.T) {
			info := readyConnInfo("ns")
			old := &pausedCollectorClient{mockCephClient: newMockCephClient(info).withDefaultCollectResponses(), entered: make(chan struct{}), resume: make(chan struct{}), failReads: !cancelOld}
			var connects, closes atomic.Int32
			replacement := &countingClient{mockCephClient: newMockCephClient(info).withDefaultCollectResponses(), connects: &connects, closes: &closes}
			deps := newTestDependencies()
			calls := 0
			deps.clientFactory = func(CephConnInfo) CephClient {
				calls++
				if calls == 1 {
					return old
				}
				return replacement
			}
			mgr := mgrWithConnInfoDeps(deps, info)
			c := collectorFor(mgr, nil, 2*time.Second)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var once sync.Once
			resume := func() { once.Do(func() { close(old.resume) }) }
			defer resume()
			done := make(chan error, 1)
			go func() { _, err := c.Collect(ctx, "ns"); done <- err }()
			awaitCephTest(t, old.entered)
			rotated := info
			rotated.SecretKey = "rotated-key"
			mgr.mu.Lock()
			mgr.conns["ns"] = &rotated
			mgr.mu.Unlock()
			acquireCtx, acquireCancel := context.WithTimeout(context.Background(), time.Second)
			defer acquireCancel()
			lease, err := c.acquireConn(acquireCtx, "ns")
			require.NoError(t, err)
			lease.release()
			if cancelOld {
				cancel()
			}
			resume()
			err = awaitCephError(t, done)
			if cancelOld {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.ErrorContains(t, err, "Ceph state commands failed")
			}
			require.Zero(t, closes.Load(), "old collection cannot close the replacement")
			require.Same(t, lease.entry, c.conns["ns"])
			require.NoError(t, c.CloseConnections(context.Background()))
			require.EqualValues(t, 1, closes.Load())
		})
	}
}

func TestNamespaceDialDoesNotBlockOtherCachedOrNewConnections(t *testing.T) {
	// On the synctest clock: the timeouts below pass only when every goroutine
	// of the bubble is blocked, never because a loaded runner was slow.
	synctest.Test(t, func(t *testing.T) {
		fast, slow, other := readyConnInfo("fast"), readyConnInfo("slow"), readyConnInfo("other")
		delayed := &delayedConnectClient{mockCephClient: newMockCephClient(slow), entered: make(chan struct{}), release: make(chan struct{})}
		deps := newTestDependencies()
		deps.clientFactory = func(info CephConnInfo) CephClient {
			if info.Namespace == "slow" {
				return delayed
			}
			return newMockCephClient(info)
		}
		mgr := mgrWithConnInfoDeps(deps, fast)
		mgr.mu.Lock()
		mgr.conns["slow"] = &slow
		mgr.conns["other"] = &other
		mgr.mu.Unlock()
		c := collectorFor(mgr, nil, time.Second)
		lease, err := c.acquireConn(context.Background(), "fast")
		require.NoError(t, err)
		lease.release()
		var once sync.Once
		releaseSlow := func() { once.Do(func() { close(delayed.release) }) }
		defer releaseSlow()
		done := make(chan error, 1)
		slowCtx, cancelSlow := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelSlow()
		go func() {
			lease, err := c.acquireConn(slowCtx, "slow")
			if lease != nil {
				lease.release()
			}
			done <- err
		}()
		awaitCephTest(t, delayed.entered)
		for _, ns := range []string{"fast", "other"} {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			lease, err := c.acquireConn(ctx, ns)
			cancel()
			require.NoError(t, err, "namespace %s must remain independent", ns)
			lease.release()
		}
		// A same-namespace waiter must honor cancellation and retain the current gate.
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		_, err = c.acquireConn(ctx, "slow")
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded)
		c.connMu.Lock()
		activeGates := len(c.namespaceGates)
		c.connMu.Unlock()
		require.Equal(t, 1, activeGates)
		releaseSlow()
		require.NoError(t, awaitCephError(t, done))
		c.connMu.Lock()
		remainingGates := len(c.namespaceGates)
		c.connMu.Unlock()
		require.Zero(t, remainingGates)
		require.NoError(t, c.CloseConnections(context.Background()))
	})
}

func TestNamespaceReleaseDoesNotBlockOtherCachedConnection(t *testing.T) {
	// On the synctest clock: the timeouts below pass only when every goroutine
	// of the bubble is blocked, never because a loaded runner was slow.
	synctest.Test(t, func(t *testing.T) {
		fast, slow := readyConnInfo("fast"), readyConnInfo("slow")
		blocked := &blockingCloseClient{mockCephClient: newMockCephClient(slow), started: make(chan struct{}), release: make(chan struct{})}
		deps := newTestDependencies()
		deps.clientFactory = func(info CephConnInfo) CephClient {
			if info.Namespace == "slow" {
				return blocked
			}
			return newMockCephClient(info)
		}
		mgr := mgrWithConnInfoDeps(deps, fast)
		mgr.mu.Lock()
		mgr.conns["slow"] = &slow
		mgr.mu.Unlock()
		c := collectorFor(mgr, nil, time.Second)
		for _, ns := range []string{"fast", "slow"} {
			lease, err := c.acquireConn(context.Background(), ns)
			require.NoError(t, err)
			lease.release()
		}
		var once sync.Once
		release := func() { once.Do(func() { close(blocked.release) }) }
		defer release()
		done := make(chan error, 1)
		mgr.mu.Lock()
		delete(mgr.conns, "slow")
		mgr.mu.Unlock()
		go func() { _, err := c.ReleaseNamespace(context.Background(), "slow"); done <- err }()
		awaitCephTest(t, blocked.started)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		lease, err := c.acquireConn(ctx, "fast")
		cancel()
		require.NoError(t, err)
		lease.release()
		// The global close still waits for the admitted namespace release.
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		require.ErrorIs(t, c.CloseConnections(closeCtx), context.DeadlineExceeded)
		closeCancel()
		release()
		require.NoError(t, awaitCephError(t, done))
		require.NoError(t, c.CloseConnections(context.Background()))
	})
}

func TestCloseWaitsForAdmittedCollectionAndKeepsLateReadsFenced(t *testing.T) {
	info := readyConnInfo("ns")
	old := &pausedCollectorClient{mockCephClient: newMockCephClient(info).withDefaultCollectResponses(), entered: make(chan struct{}), resume: make(chan struct{})}
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return old }
	c := collectorFor(mgrWithConnInfoDeps(deps, info), nil, 2*time.Second)
	var once sync.Once
	resume := func() { once.Do(func() { close(old.resume) }) }
	defer resume()
	done := make(chan error, 1)
	go func() { _, err := c.Collect(context.Background(), "ns"); done <- err }()
	awaitCephTest(t, old.entered)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	require.ErrorIs(t, c.CloseConnections(ctx), context.DeadlineExceeded)
	cancel()
	_, err := c.acquireConn(context.Background(), "ns")
	require.ErrorIs(t, err, errCollectorClosed)
	require.Len(t, c.conns, 1, "timed out close keeps ownership of the cache")
	resume()
	require.NoError(t, awaitCephError(t, done))
	require.NoError(t, c.CloseConnections(context.Background()))
	require.Empty(t, c.conns)
}

func TestPruneStaleListKeepsReappearedNamespace(t *testing.T) {
	c, mgr, _, closes, _ := newConnCacheHarness(t, "ns")
	_, err := c.Collect(context.Background(), "ns")
	require.NoError(t, err)
	ac := NewCephAutoCollector(mgr, c, nil, time.Hour, 1)
	ac.state("ns").digests["status"] = "digest"
	ac.pruneStaleNamespaces(context.Background(), nil)
	require.Contains(t, c.conns, "ns")
	require.Contains(t, ac.namespaces, "ns")
	require.Zero(t, closes.Load())
	mgr.mu.Lock()
	delete(mgr.conns, "ns")
	mgr.mu.Unlock()
	ac.pruneStaleNamespaces(context.Background(), nil)
	require.NotContains(t, c.conns, "ns")
	require.NotContains(t, ac.namespaces, "ns")
	require.EqualValues(t, 1, closes.Load())
}

func TestClusterNameRotationInvalidatesCachedNativeClient(t *testing.T) {
	c, mgr, connects, closes, _ := newConnCacheHarness(t, "ns")
	_, err := c.Collect(context.Background(), "ns")
	require.NoError(t, err)
	info, ok := mgr.GetConnInfo("ns")
	require.True(t, ok)
	info.ClusterName = "replacement-cluster"
	mgr.mu.Lock()
	mgr.conns["ns"] = &info
	mgr.mu.Unlock()
	_, err = c.Collect(context.Background(), "ns")
	require.NoError(t, err)
	require.EqualValues(t, 2, connects.Load())
	require.EqualValues(t, 1, closes.Load())
	require.NoError(t, c.CloseConnections(context.Background()))
}

func TestConnectionInfoOwnsMonitorHostSnapshot(t *testing.T) {
	info := readyConnInfo("ns")
	mgr := mgrWithConnInfoDeps(newTestDependencies(), info)
	snapshot, ok := mgr.GetConnInfo("ns")
	require.True(t, ok)
	snapshot.MonHosts[0] = "caller-change"
	again, ok := mgr.GetConnInfo("ns")
	require.True(t, ok)
	require.Equal(t, info.MonHosts, again.MonHosts)
}

type openChannelWatcher struct{ events chan watch.Event }

func (w *openChannelWatcher) ResultChan() <-chan watch.Event { return w.events }
func (*openChannelWatcher) Stop()                            {}

func TestNamespaceEventReadersExitWhenWatchDoesNotClose(t *testing.T) {
	m := NewCephConnManager(nil, nil)
	loops := map[string]func(context.Context, watch.Interface){
		"secret":    func(ctx context.Context, w watch.Interface) { m.runSecretEvents(ctx, "ns", w) },
		"configmap": func(ctx context.Context, w watch.Interface) { m.runConfigMapEvents(ctx, "ns", w) },
		"pod":       func(ctx context.Context, w watch.Interface) { m.runPodEvents(ctx, "ns", w) },
	}
	for name, run := range loops {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			w := &openChannelWatcher{events: make(chan watch.Event)}
			defer close(w.events)
			done := make(chan struct{})
			go func() { run(ctx, w); close(done) }()
			cancel()
			awaitCephTest(t, done)
		})
	}
}

func TestCancelledCredentialWriterCannotOverwriteNewMaterial(t *testing.T) {
	info := readyConnInfo("ns")
	m := mgrWithConnInfoDeps(newTestDependencies(), info)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	m.updateCreds(ctx, "ns", "old-user", "old-key")
	m.updateMonHosts(ctx, "ns", []string{"old-host"})
	m.updateClusterName(ctx, "ns", "old-cluster")
	current, ok := m.GetConnInfo("ns")
	require.True(t, ok)
	require.Equal(t, info, current)
}

func TestRetiredPodNudgeCannotSuppressNextGeneration(t *testing.T) {
	m := NewCephConnManager(nil, nil)
	m.podNudgeDelay = time.Hour
	oldCtx, cancelOld := context.WithCancel(context.Background())
	m.nudgeCollect(oldCtx, "ns")
	previous := m.podNudges["ns"]
	cancelOld()
	m.nudgeCollect(context.Background(), "ns")
	current := m.podNudges["ns"]
	require.NotSame(t, previous, current)
	m.stopNamespaceWatchers("ns")
	require.Empty(t, m.podNudges)
}

func TestDelayedAdminNudgesAreOwnedByNamespaceAndManager(t *testing.T) {
	m := NewCephConnManager(nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	m.runCtx = ctx
	nsCtx, nsCancel := context.WithCancel(ctx)
	m.nsWatchers["ns"] = &nsWatch{ctx: nsCtx, cancel: nsCancel}
	owner := m.NotificationContext("ns")
	m.scheduleNamespaceUpdate(owner, "ns", time.Hour)
	require.Len(t, m.pendingNotifications, 1)
	m.stopNamespaceWatchers("ns")
	require.Empty(t, m.pendingNotifications)
	m.NotifyForContext(owner, "ns")
	require.Empty(t, m.takeUpdates(), "retired namespace notified its replacement")
	require.NoError(t, m.Stop(context.Background()))
	require.Empty(t, m.pendingNotifications)
	cancel()
}

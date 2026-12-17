package ceph

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// recordedWaits returns deps whose sleep records each wait and cancels the
// loop's context after n waits, and the recorded waits. The jitter halves
// each step, so a test sees both that a wait is jittered and that the step
// itself grows from its unjittered value.
func recordedWaits(n int, cancel func()) (*testDependencies, func() []time.Duration) {
	deps := newTestDependencies()
	deps.initialBackoff = 10 * time.Millisecond
	deps.maxBackoff = 80 * time.Millisecond
	deps.jitter = func(d time.Duration) time.Duration { return d / 2 }
	var mu sync.Mutex
	var waits []time.Duration
	deps.sleep = func(_ context.Context, d time.Duration) bool {
		mu.Lock()
		defer mu.Unlock()
		waits = append(waits, d)
		if len(waits) == n {
			cancel()
		}
		return true
	}
	return deps, func() []time.Duration {
		mu.Lock()
		defer mu.Unlock()
		return append([]time.Duration(nil), waits...)
	}
}

// Every Ceph reconnect loop waits initialBackoff, doubling to maxBackoff,
// each wait jittered (retry.Backoff and the manager's jitter).
func TestCephReconnectLoopsUseJitteredBackoff(t *testing.T) {
	want := []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 40 * time.Millisecond}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("CRD wait", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		deps, waits := recordedWaits(len(want), cancel)
		rm := newClusterEventRM(func(r *clusterEventRM) { r.listErr = errors.New("apiserver blip") })
		mgr := newTestConnManager(deps, rm, logger)
		err := mgr.waitForCephCRD(ctx, schema.GroupVersionKind{Group: rookCephAPIGroup, Version: "v1", Kind: "CephCluster"})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, want, waits())
	})
	t.Run("CephCluster watch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		deps, waits := recordedWaits(len(want), cancel)
		mgr := newTestConnManager(deps, newClusterEventRM(func(r *clusterEventRM) { r.failAllWatches = true }), logger)
		mgr.wg.Add(1)
		mgr.watchCephClusters(ctx)
		require.Equal(t, want, waits())
	})
	t.Run("namespace watch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		deps, waits := recordedWaits(len(want), cancel)
		// Only the Secret watch fails: the namespace's other watches open
		// and wait for the end, so every wait is the Secret watch's.
		mgr := newTestConnManager(deps, newClusterEventRM(func(r *clusterEventRM) { r.failSecretWatch = true }), logger)
		mgr.wg.Add(1)
		mgr.runNamespaceWatchers(ctx, "rook-ceph")
		require.Equal(t, want, waits())
	})
}

// The production policy is unchanged by the move to retry.Backoff: 2 s
// doubling to 60 s, and each wait lands in the final quarter of its step.
func TestCephReconnectBackoffProductionPolicy(t *testing.T) {
	mgr := newTestConnManager(newTestDependencies(), newFakeRM(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	policy := mgr.reconnectBackoff()
	var steps []time.Duration
	for d := policy.First(); len(steps) < 7; d = policy.Next(d) {
		steps = append(steps, d)
	}
	require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, 60 * time.Second, 60 * time.Second}, steps)
	for range 100 {
		wait := mgr.dependencies.jitter(60 * time.Second)
		require.LessOrEqual(t, wait, 60*time.Second)
		require.Greater(t, wait, 45*time.Second)
	}
	require.Equal(t, retry.JitterDelay(0), mgr.dependencies.jitter(0))
}

package ceph

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The periodic tick collects every namespace without a nudge: nothing is
// queued before the first tick and the tick queues the namespace's state.
// Start and Stop are idempotent.
func TestCephAutoCollector_StartIdempotentAndRunTicker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := newTestDependencies()
		info := readyConnInfo("rook-ceph")
		deps.clientFactory = func(ci CephConnInfo) CephClient { return newMockCephClient(info).withDefaultCollectResponses() }
		mgr := mgrWithConnInfoDeps(deps, info)
		collector := collectorFor(mgr, quietLogger(), time.Minute)
		ac := NewCephAutoCollector(mgr, collector, quietLogger(), time.Minute, 64)
		// Every tick is due a full scan, so it re-emits even unchanged state.
		ac.fullScanInterval = time.Nanosecond
		queued := func() int {
			n := 0
			for len(ac.changes) > 0 {
				<-ac.changes
				n++
			}
			return n
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.NoError(t, ac.Start(ctx))
		require.NoError(t, ac.Start(ctx), "a second Start is a no-op")
		synctest.Wait()
		// The start-up snapshot walk publishes its first inventory and nudges
		// one collect; only the tick is under test.
		queued()

		time.Sleep(ac.interval - time.Nanosecond)
		synctest.Wait()
		require.Zero(t, queued(), "nothing is collected before the first tick")

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.NotZero(t, queued(), "the tick collects the namespace and queues its state")

		require.NoError(t, ac.Stop(context.Background()))
		require.NoError(t, ac.Stop(context.Background()), "a second Stop is a no-op")
	})
}

func TestCephAutoCollector_CollectNamespaceBranches(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	deps.clientFactory = func(ci CephConnInfo) CephClient { return newMockCephClient(info).withDefaultCollectResponses() }
	mgr := mgrWithConnInfoDeps(deps, info)
	stateCol := collectorFor(mgr, nil, time.Minute)
	ac := NewCephAutoCollector(mgr, stateCol, nil, time.Minute, 8)
	stopDrain := drainAutoCollectorChanges(ac)
	defer stopDrain()

	// Buffer of 8 WITH a drainer: every change lands, so the first (full) scan
	// completed.
	assert.True(t, ac.collectNamespace(context.Background(), "rook-ceph"))
	assert.False(t, ac.collectNamespace(context.Background(), "rook-ceph")) // incremental unchanged
}

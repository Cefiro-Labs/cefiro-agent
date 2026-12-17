package ceph

import (
	"context"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-metrics.md criterion 5: a RADOS change that finds the
// collector buffer full is counted as dropped, once per change.
func TestFullBufferDropIsCounted(t *testing.T) {
	ac := NewCephAutoCollector(nil, nil, quietLogger(), time.Minute, 1)
	ac.changeSendTimeout = time.Millisecond
	changes := []CephResourceChange{
		{Namespace: "rook-ceph", Resource: "a", Digest: "d"},
		{Namespace: "rook-ceph", Resource: "b", Digest: "d"},
		{Namespace: "rook-ceph", Resource: "c", Digest: "d"},
	}
	counter := metrics.DropCounter(metrics.DropCeph, "buffer_full")
	before := testutil.ToFloat64(counter)

	dropped, _ := ac.emitResourceChanges(context.Background(), "rook-ceph", changes, map[string]string{}, "incremental")

	require.True(t, dropped)
	require.Equal(t, before+2, testutil.ToFloat64(counter), "the first change fits, the other two are dropped")
}

// Spec: docs/specs/agent-metrics.md criterion 5: a re-collect nudge for a
// namespace already pending is coalesced and counted.
func TestCoalescedNudgeIsCounted(t *testing.T) {
	mgr := newTestConnManager(newTestDependencies(), nil, nil)
	coalesced := coalescedNudges(mgr)
	mgr.notifyUpdate("rook")
	counter := metrics.DropCounter(metrics.DropCeph, "update_coalesced")
	before := testutil.ToFloat64(counter)

	mgr.notifyUpdate("rook")
	require.Equal(t, 1, coalesced())
	require.GreaterOrEqual(t, testutil.ToFloat64(counter), before+1, "counted")
	mgr.notifyUpdate("other")
	require.Equal(t, 1, coalesced(), "a nudge for another namespace is not coalesced")
	require.Equal(t, []string{"other", "rook"}, mgr.takeUpdates())
}

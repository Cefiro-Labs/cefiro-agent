package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func requireDropCounted(t *testing.T, reason string, drop func()) {
	t.Helper()
	counter := metrics.DropCounter(metrics.DropDiscover, reason)
	before := testutil.ToFloat64(counter)
	drop()
	if got := testutil.ToFloat64(counter); got != before+1 {
		t.Fatalf("discover/%s: counter went %v -> %v, want one drop", reason, before, got)
	}
}

// Spec: docs/specs/agent-metrics.md criterion 5: a watch change set that never
// reaches the change channel is counted, by timeout or by stop.
func TestSendEventCountsDrops(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{
		EventSendTimeout: time.Millisecond,
		ChangeBufferSize: 1,
	})
	cs := &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "event"}}
	d.changeChannel <- &core.ChangeSet{} // full: the send times out

	ctx, stop := context.WithCancel(context.Background())
	requireDropCounted(t, "timeout", func() { d.sendEvent(ctx, cs, core.ChangeTypeUpdated, "change", core.EventSourceWatch) })
	stop()
	requireDropCounted(t, "stopping", func() { d.sendEvent(ctx, cs, core.ChangeTypeDeleted, "deletion", core.EventSourceWatch) })
}

// Spec: docs/specs/agent-metrics.md criterion 5: a full-scan set that never
// reaches the change channel is counted under why. The scan's context ends
// in two ways: its budget runs out (timeout), or the discoverer's run, which
// the scan's context derives from, is cancelled by Stop (stopping).
func TestScanSetDropReasonFollowsItsContext(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{ChangeBufferSize: 1})
	d.changeChannel <- &core.ChangeSet{} // full: the set waits until its context ends
	cs := func() *core.ChangeSet {
		return &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "full"}, Updated: rows(1)}
	}

	budget, cancelBudget := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancelBudget()
	requireDropCounted(t, "timeout", func() {
		require.ErrorIs(t, d.emitScanChangeSet(budget, cs()), errScanDeadline)
	})

	run, stop := context.WithCancel(context.Background())
	scan, cancelScan := context.WithTimeout(run, time.Hour)
	defer cancelScan()
	stop()
	requireDropCounted(t, "stopping", func() {
		require.ErrorIs(t, d.emitScanChangeSet(scan, cs()), context.Canceled)
	})
}

// Spec: docs/specs/agent-metrics.md criterion 5: an Events batch that times
// out on a full change channel is counted as dropped.
func TestEventsFlushTimeoutIsCounted(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rm := &fakeObserver{}
	d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{ChangeBufferSize: 1, EventSendTimeout: 10 * time.Millisecond})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	rm.set("Event", k8sEvent("lost", "2026-07-17T10:00:00Z"))
	d.changeChannel <- EventChangeSet(nil) // full: the flush times out

	requireDropCounted(t, "events_timeout", func() { d.scanEvents(context.Background()) })
}

// Spec: docs/specs/agent-metrics.md criterion 5: the echo of a write the
// agent made that never reaches the change channel is counted like a watch
// change, and queues the reconciling scan.
func TestCommandEchoDropIsCountedAndQueuesAScan(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{
		EventSendTimeout: time.Millisecond,
		ChangeBufferSize: 1,
	})
	stop := markRunning(d)
	d.changeChannel <- &core.ChangeSet{} // full: the echo times out
	obj := &unstructured.Unstructured{Object: map[string]interface{}{"metadata": map[string]interface{}{"name": "patched", "namespace": "rook-ceph"}}}

	requireDropCounted(t, "timeout", func() {
		if d.NotifyResourcePatched(schema.GroupVersionKind{Kind: "CephBlockPool"}, obj) {
			t.Error("a dropped echo reported delivered")
		}
	})
	if len(d.fullScanTrigger) != 1 {
		t.Fatal("a dropped echo queued no reconciling scan")
	}
	stop()
	requireDropCounted(t, "stopping", func() { d.NotifyResourcePatched(schema.GroupVersionKind{Kind: "CephBlockPool"}, obj) })
}

// Spec: docs/specs/agent-metrics.md criteria 5 and 7: an Events batch the
// discoverer could not deliver because it stops is counted (at Debug: its
// events are not stamped delivered, so the next scan sends them again).
func TestEventsFlushAtStopIsCounted(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{ChangeBufferSize: 1, EventSendTimeout: time.Hour})
	d.changeChannel <- EventChangeSet(nil) // full
	stopped, stop := context.WithCancel(context.Background())
	stop()
	batch := newEventBatch()
	batch.changes = append(batch.changes, EventResourceChange(k8sEvent("lost", "2026-07-17T10:00:00Z")))

	requireDropCounted(t, "stopping", func() {
		if d.flushEventChanges(stopped, batch) {
			t.Error("an Events batch discarded at stop reported delivered")
		}
	})
}

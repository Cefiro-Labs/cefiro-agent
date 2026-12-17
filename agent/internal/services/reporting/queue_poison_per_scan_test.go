package reporting

import (
	"context"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func scanBatchAt(at time.Time) *v1.ChangeSet {
	cs := dataBatch()
	cs.Metadata.ScanTime = timestamppb.New(at)
	return cs
}

func scanTrailerAt(at time.Time) *v1.ChangeSet {
	cs := completionSignal()
	cs.Metadata.ScanTime = timestamppb.New(at)
	return cs
}

type sentRecorder struct{ sent []*v1.ChangeSet }

func (r *sentRecorder) Send(_ context.Context, cs *v1.ChangeSet) error {
	r.sent = append(r.sent, cs)
	return nil
}

// The poison belongs to the scan whose batch was lost, keyed by ScanTime. A
// batch of scan B dropped while scan A's trailer is still queued must not
// make the worker drop A's (complete) trailer and then let B's trailer
// through: the API would run stale cleanup over B's missing data.
func TestPoisonBelongsToTheScanThatBroke(t *testing.T) {
	qp := testQueueProcessor(4)
	scanA, scanB := time.Now().Add(-time.Minute), time.Now()
	qp.markCycleBroken(scanBatchAt(scanB))
	sender := &sentRecorder{}
	require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scanA), acked(qp, sender)))
	require.Len(t, sender.sent, 1, "scan A is complete: its trailer ships")
	require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scanB), acked(qp, sender)))
	require.Len(t, sender.sent, 1, "scan B lost a batch: its trailer is dropped")
	require.False(t, qp.poisoned.Load())
	// The next scan is unaffected.
	require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scanB.Add(time.Minute)), acked(qp, sender)))
	require.Len(t, sender.sent, 2)
}

// A trailer of scan A dropped at enqueue does not clear a later scan's
// poison.
func TestDroppedTrailerAtEnqueueKeepsNewerScanPoisoned(t *testing.T) {
	qp := testQueueProcessor(1)
	scanA, scanB := time.Now().Add(-time.Minute), time.Now()
	qp.markCycleBroken(scanBatchAt(scanA))
	qp.markCycleBroken(scanBatchAt(scanB))
	qp.changesQueue <- dataBatch()
	require.Error(t, qp.EnqueueChangeSet(context.Background(), scanTrailerAt(scanA), 5*time.Millisecond))
	<-qp.changesQueue
	sender := &sentRecorder{}
	require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scanB), acked(qp, sender)))
	require.Empty(t, sender.sent, "scan B's poison survived scan A's dropped trailer")
}

// Scan A shipped a partly converted batch (poisoned) and its trailer is still
// queued when scan B's trailer is dropped at enqueue. A's trailer must still
// be discarded: the API would otherwise sweep A's unconverted resources.
func TestDroppedTrailerAtEnqueueKeepsOlderQueuedScanPoisoned(t *testing.T) {
	qp := testQueueProcessor(2)
	scanA, scanB := time.Now().Add(-time.Minute), time.Now()
	qp.markCycleBroken(scanBatchAt(scanA))
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), scanBatchAt(scanA), time.Second))
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), scanTrailerAt(scanA), time.Second))
	full, cancel := context.WithCancel(context.Background())
	cancel()
	require.Error(t, qp.EnqueueChangeSet(full, scanTrailerAt(scanB), 0), "queue full: B's trailer is dropped")
	sender := &sentRecorder{}
	for len(qp.changesQueue) > 0 {
		require.True(t, qp.processQueuedChangeSet(context.Background(), <-qp.changesQueue, acked(qp, sender)))
	}
	require.Len(t, sender.sent, 1, "A's data batch ships")
	require.False(t, isScanCompletionSignal(sender.sent[0]), "A's trailer never ships")
}

// ScanTime order is not emission order: after the clock steps back, a later
// scan has a smaller ScanTime. An earlier scan's trailer with a larger
// ScanTime must not clear the later scan's poison.
func TestPoisonSurvivesClockStepBack(t *testing.T) {
	qp := testQueueProcessor(4)
	scanB := time.Now()
	scanC := scanB.Add(-time.Hour) // emitted after B, clock stepped back
	qp.markCycleBroken(scanBatchAt(scanC))
	sender := &sentRecorder{}
	require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scanB), acked(qp, sender)))
	require.Len(t, sender.sent, 1, "scan B is complete")
	require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scanC), acked(qp, sender)))
	require.Len(t, sender.sent, 1, "scan C lost a batch: its trailer is discarded")
}

// Past maxPoisonedScans the earliest-inserted scan is forgotten, whatever its
// ScanTime.
func TestPoisonEvictsTheEarliestInsertedScan(t *testing.T) {
	var p cyclePoison
	base := time.Now()
	md := func(i int) *v1.ChangeMetadata {
		// Descending ScanTimes: the earliest inserted has the largest key.
		return scanBatchAt(base.Add(-time.Duration(i) * time.Minute)).Metadata
	}
	for i := 0; i <= maxPoisonedScans; i++ {
		require.True(t, p.mark(md(i)))
	}
	require.False(t, p.settle(scanTrailerAt(base).Metadata), "scan 0 was evicted first")
	for i := 1; i <= maxPoisonedScans; i++ {
		require.True(t, p.settle(md(i)), "scan %d is still poisoned", i)
	}
	require.False(t, p.Load())
}

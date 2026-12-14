package reporting

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The poison only belongs to the full-scan cycle that broke. markCycleBroken
// refuses to poison on event/command/RADOS sets precisely because they carry no
// cleanup trailer — so the flush must not discard them either. RADOS is the
// expensive case: the collector records its digest when it enqueues, so a set
// dropped here is not re-emitted until its own 10-minute full scan.
func TestSendWorker_PoisonedCycleStillShipsUnrelatedSets(t *testing.T) {
	qp := testQueueProcessor(4)
	qp.markCycleBroken(dataBatch()) // an unattributed lost batch poisons the next trailer
	stream := &mockReportChangesStream{}
	sm := openedStreamMgr(t, stream, time.Second)

	ctx, cancel := runSendWorker(t, qp, sm)
	defer cancel()

	require.NoError(t, qp.EnqueueChangeSet(ctx, radosSet(), 0))

	require.Eventually(t, func() bool { return len(stream.sentSets()) == 1 }, 2*time.Second, 10*time.Millisecond)
	assert.True(t, qp.poisoned.Load(), "an unrelated set must not clear the poison either")
}

// ...and the broken cycle's remaining DATA batches ship too: they are upserts,
// they cannot delete anything, and nothing re-sends them until the next scan.
// Only the trailer is dropped — it is the sole set that can make the API run
// stale-cleanup over the data we know is missing.
//
// (This test previously asserted the opposite — that the cycle's data batches
// were discarded as well. That was strictly lossy: with the trailer gone the
// API's batch counts can never match, so the API already refuses cleanup
// for the cycle and the batches could only have upserted.)
func TestSendWorker_PoisonedCycleShipsDataAndDropsOnlyTheTrailer(t *testing.T) {
	qp := testQueueProcessor(4)
	qp.markCycleBroken(dataBatch()) // an unattributed lost batch poisons the next trailer
	stream := &mockReportChangesStream{}
	sm := openedStreamMgr(t, stream, time.Second)

	ctx, cancel := runSendWorker(t, qp, sm)
	defer cancel()

	require.NoError(t, qp.EnqueueChangeSet(ctx, dataBatch(), 0))
	require.NoError(t, qp.EnqueueChangeSet(ctx, completionSignal(), 0))

	require.Eventually(t, func() bool { return !qp.poisoned.Load() }, 2*time.Second, 10*time.Millisecond)
	sent := stream.sentSets()
	require.Len(t, sent, 1, "the cycle's data batch must still reach the API")
	assert.False(t, isScanCompletionSignal(sent[0]), "the completion trailer must NOT reach the API")
}

package reporting

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

func testQueueProcessor(buf int) *QueueProcessor {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewQueueProcessor(buf, logger, nil, nil)
}

func dataBatch() *v1.ChangeSet {
	return &v1.ChangeSet{
		Updated:  []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: "Pod", Name: "x"}}},
		Metadata: &v1.ChangeMetadata{ScanType: "full", TotalChanges: 1},
	}
}

func completionSignal() *v1.ChangeSet {
	return &v1.ChangeSet{Metadata: &v1.ChangeMetadata{ScanType: "full", IsFinalBatch: true, TotalChanges: 0}}
}

func radosSet() *v1.ChangeSet {
	return &v1.ChangeSet{
		Updated:  []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: "ceph_osd_dump"}}},
		Metadata: &v1.ChangeMetadata{ScanType: "rados:full", TotalChanges: 1},
	}
}

// largeFullScanSet is a full-scan set whose one resource carries a blob of
// payloadBytes.
func largeFullScanSet(payloadBytes int) *v1.ChangeSet {
	blob := &structpb.Struct{Fields: map[string]*structpb.Value{
		"payload": structpb.NewStringValue(strings.Repeat("x", payloadBytes)),
	}}
	return &v1.ChangeSet{
		Updated:  []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: "Pod", Name: "big"}, Data: blob}},
		Metadata: &v1.ChangeMetadata{ScanType: "full", TotalChanges: 1},
	}
}

func setWithScanType(scanType string) *v1.ChangeSet {
	return &v1.ChangeSet{
		Updated:  []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: "Pod", Name: "x"}}},
		Metadata: &v1.ChangeMetadata{ScanType: scanType, TotalChanges: 1},
	}
}

// TestMarkCycleBroken pins which drops poison the scan cycle: a dropped K8s
// data batch must (its completion signal would otherwise trigger an
// inventory-wiping stale cleanup at the API), while a dropped completion
// signal or RADOS set must not (both are safe to lose).
func TestMarkCycleBroken(t *testing.T) {
	cases := []struct {
		name   string
		cs     *v1.ChangeSet
		poison bool
	}{
		{"k8s data batch", dataBatch(), true},
		{"completion signal", completionSignal(), false},
		{"rados set", radosSet(), false},
		{"event set", setWithScanType("event"), false},
		{"command set", setWithScanType("command"), false},
		{"nil changeset", nil, false},
	}
	for _, tc := range cases {
		qp := testQueueProcessor(1)
		qp.markCycleBroken(tc.cs)
		if got := qp.poisoned.Load(); got != tc.poison {
			t.Errorf("%s: poisoned = %v, want %v", tc.name, got, tc.poison)
		}
	}
}

// TestEnqueueQueueFullPoisonsCycle pins that a data batch lost to backpressure
// (full queue) breaks the cycle, exactly like a failed send.
func TestEnqueueQueueFullPoisonsCycle(t *testing.T) {
	qp := testQueueProcessor(1)
	ctx, cancel := context.WithCancel(context.Background())
	if err := qp.EnqueueChangeSet(ctx, dataBatch(), 0); err != nil {
		t.Fatalf("first enqueue should fit the buffer: %v", err)
	}
	cancel() // second enqueue hits the full queue and the cancelled ctx
	if err := qp.EnqueueChangeSet(ctx, dataBatch(), 0); err == nil {
		t.Fatal("expected enqueue failure on full queue")
	}
	if !qp.poisoned.Load() {
		t.Error("dropped data batch on full queue must poison the cycle")
	}
}

// TestIsScanCompletionSignal pins the exact signature the API keys stale
// cleanup on (empty IsFinalBatch trailer), and that data batches — including
// RADOS sets with IsFinalBatch propagated from the collector — never match.
func TestIsScanCompletionSignal(t *testing.T) {
	if !isScanCompletionSignal(completionSignal()) {
		t.Error("empty IsFinalBatch trailer must be a completion signal")
	}
	if isScanCompletionSignal(dataBatch()) {
		t.Error("data batch must not be a completion signal")
	}
	final := radosSet()
	final.Metadata.IsFinalBatch = true
	if isScanCompletionSignal(final) {
		t.Error("RADOS set with data and IsFinalBatch must not be a completion signal")
	}
	if isScanCompletionSignal(&v1.ChangeSet{}) {
		t.Error("changeset with nil metadata must not be a completion signal")
	}
}

// Spec: scan-cycle-stale-cleanup criterion 15. A completion signal dropped
// at enqueue clears no poison: neither its own scan's, nor an older scan's
// whose trailer may still be queued, nor the unattributed one. Only the send
// worker discarding a scan's trailer settles that scan.
func TestDroppedTrailerAtEnqueueKeepsEveryPoison(t *testing.T) {
	qp := testQueueProcessor(1)
	scanA := time.Now().Add(-time.Minute)
	qp.markCycleBroken(scanBatchAt(scanA))
	qp.markCycleBroken(dataBatch()) // an unattributed lost batch poisons the next trailer
	// Fill the queue so the trailers' enqueue times out.
	qp.changesQueue <- dataBatch()
	require.Error(t, qp.EnqueueChangeSet(context.Background(), scanTrailerAt(scanA), 5*time.Millisecond))
	require.Error(t, qp.EnqueueChangeSet(context.Background(), completionSignal(), 5*time.Millisecond))
	require.True(t, qp.poisoned.Load(), "a dropped trailer must not clear any poison")
	<-qp.changesQueue

	sender := &sentRecorder{}
	scanB := time.Now()
	require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scanB), acked(qp, sender)))
	require.Empty(t, sender.sent, "the unattributed poison discards the next trailer the worker handles")
	require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scanA), acked(qp, sender)))
	require.Empty(t, sender.sent, "scan A lost a batch: a copy of its trailer still never ships")
	require.False(t, qp.poisoned.Load())
	require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scanB.Add(time.Minute)), acked(qp, sender)))
	require.Len(t, sender.sent, 1, "the next complete scan ships its trailer")
}

package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// pvcRM serves count Ceph-backed PersistentVolumeClaims in namespace ns (the
// scan reports no other: agent-data-scope criterion 8).
func pvcRM(count int) *fakeObserver {
	pvcs := make([]unstructured.Unstructured, 0, count)
	for i := range count {
		pvcs = append(pvcs, unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "v1",
			"kind":       "PersistentVolumeClaim",
			"metadata": map[string]interface{}{
				"name":            fmt.Sprintf("pvc-%d", i),
				"namespace":       "ns",
				"resourceVersion": fmt.Sprintf("%d", i+1),
			},
			"spec": map[string]interface{}{"storageClassName": "ceph-rbd"},
		}})
	}
	class := unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion":  "storage.k8s.io/v1",
		"kind":        "StorageClass",
		"metadata":    map[string]interface{}{"name": "ceph-rbd"},
		"provisioner": "rook-ceph.rbd.csi.ceph.com",
	}}
	if count == 0 {
		return &fakeObserver{}
	}
	return &fakeObserver{items: map[string][]unstructured.Unstructured{
		"PersistentVolumeClaim": pvcs,
		"StorageClass":          {class},
	}}
}

// TestStreamingFullScan_EmitsSingleChangeSet tests that full scan emits a single complete ChangeSet
func TestStreamingFullScan_EmitsSingleChangeSet(t *testing.T) { // NOSONAR -- cohesive protocol/orchestration contract keeps its invariants aligned.
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo}))
	rm := pvcRM(150)
	cfg := config.DiscoveryConfig{
		FullScanInterval:  time.Minute,
		WatchInitialDelay: 5 * time.Millisecond,
		WatchMaxDelay:     50 * time.Millisecond,
		EventSendTimeout:  time.Second,
		ChangeBufferSize:  16,
	}
	d := NewEventBasedCephDiscoverer(rm, logger, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	received := make([]*core.ChangeSet, 0, 2)
	done := make(chan struct{})
	go func() {
		for {
			select {
			case cs := <-d.changeChannel:
				received = append(received, cs)
				if len(received) >= 2 {
					close(done)
					return
				}
			case <-ctx.Done():
				close(done)
				return
			}
		}
	}()

	if err := d.streamingFullScan(ctx, false); err != nil {
		t.Fatalf("streamingFullScan returned error: %v", err)
	}

	select {
	case <-done:
		// proceed
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for change sets")
	}

	if got := len(received); got != 2 {
		t.Fatalf("expected 2 change sets (1 full scan + 1 empty final), got %d", got)
	}

	total := 0
	for i, cs := range received {
		if cs == nil {
			t.Fatalf("received nil change set at index %d", i)
		}
		if cs.Metadata.ScanType != "full" {
			t.Errorf("expected ScanType=full at index %d, got %q", i, cs.Metadata.ScanType)
		}
		if i == 0 {
			// For full sync, all resources are emitted as Updated (state changes)
			total += len(cs.Updated)
			if len(cs.Added) != 0 || len(cs.Deleted) != 0 {
				t.Errorf("expected only Updated changes in first change set, got Added=%d Deleted=%d", len(cs.Added), len(cs.Deleted))
			}
			if cs.Metadata.TotalChanges != len(cs.Updated) {
				t.Errorf("metadata total %d != updated %d", cs.Metadata.TotalChanges, len(cs.Updated))
			}
			if cs.Metadata.IsFinalBatch {
				t.Error("expected data change set to not be the final batch; completion is signalled by the trailing empty batch")
			}
		} else {
			// Final empty change set with IsFinalBatch=true
			if cs.Metadata.TotalChanges != 0 {
				t.Errorf("expected empty final change set to have TotalChanges=0, got %d", cs.Metadata.TotalChanges)
			}
			if !cs.Metadata.IsFinalBatch {
				t.Error("expected last change set to be final batch")
			}
			// 150 PVCs fit in one data batch, so the cycle is 1 data batch + this
			// trailer = 2. The API gates stale-cleanup on receiving exactly this many.
			if cs.Metadata.TotalBatches != 2 {
				t.Errorf("expected trailer TotalBatches=2 (1 data batch + trailer), got %d", cs.Metadata.TotalBatches)
			}
			// The trailer carries the scan's start time, like its data batches:
			// that is what binds it to them on the API side.
			if !cs.Metadata.ScanTime.Equal(received[0].Metadata.ScanTime) {
				t.Errorf("trailer ScanTime %v must equal the data batches' scan start %v", cs.Metadata.ScanTime, received[0].Metadata.ScanTime)
			}
		}
	}
	if total != 151 { // 150 claims and their StorageClass
		t.Fatalf("expected total updated 151, got %d", total)
	}
}

// TestStreamingFullScan_EmptyClusterDeclaresOneBatch verifies that a cluster
// with zero resources still emits the trailer and declares TotalBatches=1 (just
// the trailer). This is what lets the API clean up stale inventory on a
// genuinely empty cluster instead of skipping cleanup forever.
func TestStreamingFullScan_EmptyClusterDeclaresOneBatch(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelInfo}))
	rm := pvcRM(0)
	cfg := config.DiscoveryConfig{
		FullScanInterval:  time.Minute,
		WatchInitialDelay: 5 * time.Millisecond,
		WatchMaxDelay:     50 * time.Millisecond,
		EventSendTimeout:  time.Second,
		ChangeBufferSize:  16,
	}
	d := NewEventBasedCephDiscoverer(rm, logger, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := d.streamingFullScan(ctx, false); err != nil {
		t.Fatalf("streamingFullScan returned error: %v", err)
	}

	// The trailer is buffered on the change channel (buffer size 16); read it
	// directly rather than racing a consumer goroutine against ctx cancellation.
	var trailer *core.ChangeSet
	select {
	case trailer = <-d.changeChannel:
	case <-time.After(time.Second):
		t.Fatal("expected the empty-cluster trailer on the change channel, got none")
	}
	select {
	case extra := <-d.changeChannel:
		t.Fatalf("expected only the trailer for an empty cluster, got an extra change set: %+v", extra.Metadata)
	default:
	}

	if !trailer.Metadata.IsFinalBatch {
		t.Error("expected the sole change set to be the final trailer")
	}
	if trailer.Metadata.TotalBatches != 1 {
		t.Errorf("expected empty-cluster trailer TotalBatches=1, got %d", trailer.Metadata.TotalBatches)
	}
}

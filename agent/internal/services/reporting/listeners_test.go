package reporting

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

type listenerStubRM struct{}

func (listenerStubRM) ListResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (*unstructured.UnstructuredList, error) {
	return &unstructured.UnstructuredList{}, nil
}
func (listenerStubRM) ApplyManifest(context.Context, []byte) ([]kube.AppliedResource, error) {
	return nil, nil
}
func (listenerStubRM) DeleteResource(context.Context, schema.GroupVersionKind, string, string) error {
	return nil
}
func (listenerStubRM) PatchResource(context.Context, schema.GroupVersionKind, string, string, []byte, types.PatchType) (*unstructured.Unstructured, error) {
	return &unstructured.Unstructured{}, nil
}
func (listenerStubRM) WatchResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (watch.Interface, error) {
	return watch.NewFake(), nil
}

func TestListenAndReportChanges_EnqueuesConvertedChange(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eh := agenterrors.NewErrorHandler(logger)

	d := eventbased.NewEventBasedCephDiscoverer(&listenerStubRM{}, logger, config.DiscoveryConfig{
		ChangeBufferSize: 4,
		FullScanInterval: time.Hour,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, d.Start(ctx))
	defer d.Stop()

	qp := NewQueueProcessor(4, logger, eh, nil)
	runListener(t, ctx, d, logger, eh, qp)

	gvk := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephBlockPool"}
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ceph.rook.io/v1",
		"kind":       "CephBlockPool",
		"metadata": map[string]interface{}{
			"name": "pool-a", "namespace": "rook-ceph", "resourceVersion": "1",
		},
		"spec": map[string]interface{}{"replicated": map[string]interface{}{"size": int64(3)}},
	}}
	before := len(qp.changesQueue)
	require.True(t, d.NotifyResourcePatched(gvk, obj))

	require.Eventually(t, func() bool { return len(qp.changesQueue) > before }, 3*time.Second, 20*time.Millisecond)
}

func TestListenAndReportChanges_ChannelClosed(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eh := agenterrors.NewErrorHandler(logger)

	d := eventbased.NewEventBasedCephDiscoverer(&listenerStubRM{}, logger, config.DiscoveryConfig{
		ChangeBufferSize: 4,
		FullScanInterval: time.Hour,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, d.Start(ctx))

	done := make(chan struct{})
	go func() {
		NewListeners(logger, eh).ListenAndReportChanges(ctx, d, NewConverters(logger), NewQueueProcessor(4, logger, eh, nil))
		close(done)
	}()

	d.Stop()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("listener did not exit after discoverer channel closed")
	}
}

func TestListenerContinuesAfterPanickedBatchAndSuppressesCleanup(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eh := agenterrors.NewErrorHandler(logger)
	listener := NewListeners(logger, eh)
	qp := NewQueueProcessor(4, logger, eh, nil)
	broken := &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "full"}}
	listener.reportChange(context.Background(), broken, convertFunc(func(*core.ChangeSet) (*v1.ChangeSet, error) { panic("bad batch") }), qp, nil)
	require.True(t, qp.poisoned.Load())
	next := &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "event"}}
	listener.reportChange(context.Background(), next, NewConverters(logger), qp, nil)
	require.Len(t, qp.changesQueue, 1)
	require.Equal(t, "event", (<-qp.changesQueue).Metadata.ScanType)
}

// ConfirmKindAbsent: this fake has no CRD read, so it never confirms an absence.
func (listenerStubRM) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	return fmt.Errorf("fake reader cannot confirm %s is absent", gvk.Kind)
}

// A batch whose handling panics poisons the scan the converter itself would
// have named (one protoMetadata for both): that scan's trailer is discarded,
// another scan's still ships.
func TestListenerPanicPoisonsTheScanTheConverterNames(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	eh := agenterrors.NewErrorHandler(logger)
	listener := NewListeners(logger, eh)
	qp := NewQueueProcessor(4, logger, eh, nil)
	scan := time.Date(2026, 11, 2, 9, 0, 0, 0, time.UTC)
	batch := &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "full", TotalChanges: 1, ScanTime: scan}}
	listener.reportChange(context.Background(), batch, convertFunc(func(*core.ChangeSet) (*v1.ChangeSet, error) { panic("bad batch") }), qp, nil)

	trailer, err := NewConverters(logger).ConvertToProtoChangeSet(&core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "full", IsFinalBatch: true, TotalBatches: 2, ScanTime: scan}})
	require.NoError(t, err)
	sender := &sentRecorder{}
	require.True(t, qp.processQueuedChangeSet(context.Background(), trailer, acked(qp, sender)))
	require.Empty(t, sender.sent, "the trailer of the scan whose batch panicked is discarded")
	require.False(t, qp.poisoned.Load())
	require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scan.Add(time.Minute)), acked(qp, sender)))
	require.Len(t, sender.sent, 1, "another scan's trailer ships")
}

// A full-scan batch that loses resources to conversion breaks its scan (its
// trailer is discarded); an event batch with the same loss breaks nothing. A
// batch that loses some ships the rest, one that loses all is not queued.
func TestListenerConversionLossBreaksOnlyTheFullScan(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	scan := time.Date(2026, 11, 2, 10, 0, 0, 0, time.UTC)
	good := core.ResourceChange{Identifier: core.ResourceIdentifier{Kind: "Pod", Name: "good", Namespace: "d"}, Data: map[string]interface{}{"metadata": map[string]interface{}{"name": "good"}}, ChangeType: core.ChangeTypeUpdated}
	bad := core.ResourceChange{Identifier: core.ResourceIdentifier{Kind: "Pod", Name: "bad", Namespace: "d"}, Data: "not-a-map", ChangeType: core.ChangeTypeUpdated}
	for _, tc := range []struct {
		name     string
		scanType string
		updated  []core.ResourceChange
		queued   int
		poisoned bool
	}{
		{"full, some lost", "full", []core.ResourceChange{good, bad}, 1, true},
		{"full, all lost", "full", []core.ResourceChange{bad}, 0, true},
		{"event, some lost", "event", []core.ResourceChange{good, bad}, 1, false},
		{"event, all lost", "event", []core.ResourceChange{bad}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qp := testQueueProcessor(4)
			batch := &core.ChangeSet{Updated: tc.updated, Metadata: core.ChangeMetadata{ScanType: tc.scanType, TotalChanges: len(tc.updated), ScanTime: scan}}
			NewListeners(logger, nil).reportChange(context.Background(), batch, NewConverters(logger), qp, nil)
			require.Len(t, qp.changesQueue, tc.queued)
			require.Equal(t, tc.poisoned, qp.poisoned.Load())
			if tc.poisoned {
				sender := &sentRecorder{}
				require.True(t, qp.processQueuedChangeSet(context.Background(), scanTrailerAt(scan), acked(qp, sender)))
				require.Empty(t, sender.sent, "the broken scan's trailer is discarded")
			}
		})
	}
}

package reporting

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/capacitywire"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// slowSender takes perSend for every set, like a send worker waiting for the
// persistence receipt of a busy API.
type slowSender struct {
	perSend time.Duration
	mu      sync.Mutex
	sent    []*v1.ChangeSet
}

func (s *slowSender) Send(_ context.Context, cs *v1.ChangeSet) error {
	time.Sleep(s.perSend)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, cs)
	return nil
}

func (s *slowSender) sentSets() []*v1.ChangeSet {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*v1.ChangeSet(nil), s.sent...)
}

func discoverScanBatch(scan time.Time, name string) *core.ChangeSet {
	return &core.ChangeSet{
		Metadata: core.ChangeMetadata{ScanTime: scan, ScanType: "full", TotalChanges: 1},
		Updated: []core.ResourceChange{{
			Identifier: core.ResourceIdentifier{Kind: "Pod", Name: name, Namespace: "rook-ceph"},
			Data:       map[string]interface{}{"metadata": map[string]interface{}{"name": name}},
		}},
	}
}

func discoverEventSet(scanType string) *core.ChangeSet {
	return &core.ChangeSet{
		Metadata: core.ChangeMetadata{ScanTime: time.Now(), ScanType: scanType, TotalChanges: 1},
		Deleted: []core.ResourceChange{{
			Identifier: core.ResourceIdentifier{Kind: "Pod", Name: "gone", Namespace: "rook-ceph"},
			ChangeType: "DELETED",
		}},
	}
}

func discoverKubernetesEventSet() *core.ChangeSet {
	return &core.ChangeSet{
		Metadata: core.ChangeMetadata{ScanTime: time.Now(), ScanType: "event", TotalChanges: 1},
		Added: []core.ResourceChange{{
			Identifier: core.ResourceIdentifier{Kind: agentwire.KubernetesEventKind, Name: "osd-0.17f", Namespace: "rook-ceph"},
			Data:       map[string]interface{}{"metadata": map[string]interface{}{"name": "osd-0.17f"}, "reason": "BackOff"},
			ChangeType: "ADDED",
		}},
	}
}

// Spec: scan-cycle-stale-cleanup criterion 21. A send worker slower than the
// 5 s enqueue timeout (10 s per set) must delay the scan at the reporting
// queue, not drop a batch there: a dropped batch poisons the scan and its
// trailer never reaches the API, so no scan ever authorizes the stale sweep.
func TestFullScanBatchWaitsForReportingQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		qp := NewQueueProcessor(2, logger, nil, nil)
		sender := &slowSender{perSend: 10 * time.Second}
		ctx, cancel := context.WithCancel(context.Background())
		workerDone := make(chan struct{})
		go func() { defer close(workerDone); qp.SendWorker(ctx, acked(qp, sender)) }()
		defer func() { cancel(); <-workerDone }()

		scan := time.Now()
		var sets []*core.ChangeSet
		for _, name := range []string{"a", "b", "c", "d", "e"} {
			sets = append(sets, discoverScanBatch(scan, name))
		}
		trailer := &core.ChangeSet{Metadata: core.ChangeMetadata{
			ScanTime: scan, ScanType: "full", IsFinalBatch: true, TotalBatches: len(sets) + 1,
		}}
		sets = append(sets, trailer)

		rescans := 0
		listener := NewListeners(logger, nil)
		start := time.Now()
		for _, cs := range sets {
			listener.reportChange(ctx, cs, NewConverters(logger), qp, func() { rescans++ })
		}
		assert.Greater(t, time.Since(start), enqueueTimeout, "the listener waited for the slow worker instead of giving up")

		time.Sleep(time.Duration(len(sets)+1) * sender.perSend)
		synctest.Wait()
		sent := sender.sentSets()
		require.Len(t, sent, len(sets), "every batch and the trailer reach the sender")
		assert.True(t, isScanCompletionSignal(sent[len(sent)-1]), "the trailer ships last")
		assert.False(t, qp.poisoned.Load(), "no batch was dropped, so the scan is not poisoned")
		assert.Zero(t, rescans, "full-scan sets are repaired by their own scan, never by a queued one")
	})
}

// Spec: scan-cycle-stale-cleanup criterion 22, watch-events invariant
// "never silent". A watch event or a write echo that the change buffer
// accepted but the reporting listener dropped queues a full scan: with
// resumed watches nothing else re-lists the object before the periodic scan.
func TestDroppedEventSetAtReportingQueueQueuesFullScan(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	failing := convertFunc(func(*core.ChangeSet) (*v1.ChangeSet, error) { return nil, assert.AnError })
	panicking := convertFunc(func(*core.ChangeSet) (*v1.ChangeSet, error) { panic("bad set") })
	for _, scanType := range []string{"event", "command"} {
		t.Run(scanType+" set dropped at a full queue after 5 s", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				qp := NewQueueProcessor(1, logger, nil, nil)
				require.NoError(t, qp.EnqueueChangeSet(context.Background(), dataBatch(), 0))
				rescans := 0
				start := time.Now()
				NewListeners(logger, nil).reportChange(context.Background(), discoverEventSet(scanType), NewConverters(logger), qp, func() { rescans++ })
				assert.Equal(t, enqueueTimeout, time.Since(start), "a non-full set keeps the 5 s reporting-queue timeout")
				assert.Equal(t, 1, rescans)
				assert.Len(t, qp.changesQueue, 1, "the set was dropped")
			})
		})
		t.Run(scanType+" set over the queue byte budget", func(t *testing.T) {
			qp := testQueueProcessor(4)
			qp.queuedBytes.Store(int64(queueByteBudget))
			rescans := 0
			NewListeners(logger, nil).reportChange(context.Background(), discoverEventSet(scanType), NewConverters(logger), qp, func() { rescans++ })
			assert.Equal(t, 1, rescans)
		})
		t.Run(scanType+" set that fails conversion", func(t *testing.T) {
			qp := testQueueProcessor(4)
			rescans := 0
			NewListeners(logger, nil).reportChange(context.Background(), discoverEventSet(scanType), failing, qp, func() { rescans++ })
			assert.Equal(t, 1, rescans)
			assert.Empty(t, qp.changesQueue)
		})
		t.Run(scanType+" set whose conversion panics", func(t *testing.T) {
			qp := testQueueProcessor(4)
			rescans := 0
			NewListeners(logger, nil).reportChange(context.Background(), discoverEventSet(scanType), panicking, qp, func() { rescans++ })
			assert.Equal(t, 1, rescans)
		})
	}
	t.Run("a dropped Kubernetes Events batch queues no scan", func(t *testing.T) {
		// No scan re-emits an Events timeline batch, so a rescan cannot
		// repair it: the batch is lost.
		qp := testQueueProcessor(4)
		qp.queuedBytes.Store(int64(queueByteBudget))
		rescans := 0
		NewListeners(logger, nil).reportChange(context.Background(), discoverKubernetesEventSet(), NewConverters(logger), qp, func() { rescans++ })
		assert.Zero(t, rescans)
		NewListeners(logger, nil).reportChange(context.Background(), discoverKubernetesEventSet(), failing, qp, func() { rescans++ })
		assert.Zero(t, rescans)
	})
	t.Run("a delivered event set queues no scan", func(t *testing.T) {
		qp := testQueueProcessor(4)
		rescans := 0
		NewListeners(logger, nil).reportChange(context.Background(), discoverEventSet("event"), NewConverters(logger), qp, func() { rescans++ })
		assert.Zero(t, rescans)
		assert.Len(t, qp.changesQueue, 1)
	})
	t.Run("a dropped full-scan batch poisons its scan instead", func(t *testing.T) {
		qp := testQueueProcessor(4)
		qp.queuedBytes.Store(int64(queueByteBudget))
		rescans := 0
		NewListeners(logger, nil).reportChange(context.Background(), discoverScanBatch(time.Now(), "a"), NewConverters(logger), qp, func() { rescans++ })
		assert.Zero(t, rescans)
		assert.True(t, qp.poisoned.Load())
	})
}

// Spec: scan-cycle-stale-cleanup criterion 21. RADOS sets keep the 5 s
// reporting-queue timeout: the collector's resync, not a wait, repairs them.
func TestRadosSetKeepsFiveSecondTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := testReportingService(t)
		svc.running = true
		defer func() { svc.running = false; _ = svc.StopContext(context.Background()) }()
		qp := svc.queueProcessor
		for len(qp.changesQueue) < cap(qp.changesQueue) {
			require.NoError(t, qp.EnqueueChangeSet(context.Background(), dataBatch(), 0))
		}
		resyncs := 0
		svc.radosResync = func() { resyncs++ }
		start := time.Now()
		svc.ReportRadosChange(clusterStatusChange())
		assert.Equal(t, enqueueTimeout, time.Since(start))
		assert.Equal(t, 1, resyncs, "the dropped RADOS set asks the collector for a resync")
		assert.Len(t, qp.changesQueue, cap(qp.changesQueue))
	})
}

// Spec: scan-cycle-stale-cleanup criterion 21. The capacity census is the
// first set of every scan, and the scan's emission waits for it like for its
// batches. Dropping it at 5 s dropped it on every scan while the worker stayed
// slow, though nothing else refreshes it.
func TestCapacityCensusWaitsForReportingQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		qp := NewQueueProcessor(1, logger, nil, nil)
		sender := &slowSender{perSend: 10 * time.Second}
		ctx, cancel := context.WithCancel(context.Background())
		workerDone := make(chan struct{})
		go func() { defer close(workerDone); qp.SendWorker(ctx, acked(qp, sender)) }()
		defer func() { cancel(); <-workerDone }()

		require.NoError(t, qp.EnqueueChangeSet(ctx, dataBatch(), 0))
		synctest.Wait() // the worker holds that set for 10 s
		require.NoError(t, qp.EnqueueChangeSet(ctx, dataBatch(), 0))

		census := &core.ChangeSet{
			Metadata: core.ChangeMetadata{ScanType: "capacity", ScanTime: time.Now(), TotalChanges: 1},
			Updated: []core.ResourceChange{{
				Identifier: core.ResourceIdentifier{Kind: capacitywire.ClusterKind, Name: "capacity"},
				Data:       map[string]interface{}{"installation_uid": "installation-1"},
			}},
		}
		rescans := 0
		start := time.Now()
		NewListeners(logger, nil).reportChange(ctx, census, NewConverters(logger), qp, func() { rescans++ })
		assert.Equal(t, 10*time.Second, time.Since(start), "the census waited for room instead of giving up at 5 s")

		time.Sleep(3 * sender.perSend)
		synctest.Wait()
		sent := sender.sentSets()
		require.Len(t, sent, 3, "the census reaches the sender")
		assert.Equal(t, "capacity", sent[2].GetMetadata().GetScanType())
		assert.Zero(t, rescans)
	})
}

// scanCountingRM counts full scans by their StorageClass listing, which every
// scan makes exactly once.
type scanCountingRM struct {
	listenerStubRM
	scans *atomic.Int32
}

func (r scanCountingRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == "StorageClass" {
		r.scans.Add(1)
	}
	return r.listenerStubRM.ListResources(ctx, gvk, opts)
}

// Spec: scan-cycle-stale-cleanup criterion 22, through the production wiring:
// ListenAndReportChanges must hand the listener the real discoverer's
// TriggerFullScan, so a write echo the reporting queue drops makes the
// running discoverer scan again.
func TestDroppedWriteEchoMakesTheDiscovererScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		scans := &atomic.Int32{}
		d := eventbased.NewEventBasedCephDiscoverer(scanCountingRM{scans: scans}, logger, config.DiscoveryConfig{
			ChangeBufferSize: 4, FullScanInterval: time.Hour,
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.NoError(t, d.Start(ctx))
		defer d.Stop()
		qp := NewQueueProcessor(4, logger, nil, nil)
		runListener(t, ctx, d, logger, nil, qp)

		// Let start-up settle, scans the watchers queued and their min gap
		// included, then make the queue refuse every set.
		time.Sleep(time.Minute)
		synctest.Wait()
		before := scans.Load()
		qp.queuedBytes.Store(int64(queueByteBudget))

		gvk := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephBlockPool"}
		require.True(t, d.NotifyResourcePatched(gvk, &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "ceph.rook.io/v1", "kind": "CephBlockPool",
			"metadata": map[string]interface{}{"name": "pool-a", "namespace": "rook-ceph", "resourceVersion": "3"},
		}}))
		synctest.Wait()
		assert.Equal(t, before+1, scans.Load(), "the dropped echo made the discoverer run one full scan")
	})
}

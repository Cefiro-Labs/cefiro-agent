package reporting

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// bigPoolRM lists n CephBlockPools of about 1 MiB each, so a full scan is
// about n/4 batches of 4 MiB.
type bigPoolRM struct {
	listenerStubRM
	n int
}

func (r bigPoolRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
	list := &unstructured.UnstructuredList{}
	if gvk.Kind != "CephBlockPool" {
		return list, nil
	}
	big := strings.Repeat("x", 1<<20)
	for i := 0; i < r.n; i++ {
		list.Items = append(list.Items, unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "ceph.rook.io/v1", "kind": "CephBlockPool",
			"metadata": map[string]interface{}{
				"name": fmt.Sprintf("pool-%d", i), "namespace": "rook-ceph", "resourceVersion": "1",
				"annotations": map[string]interface{}{"big": big},
			},
		}})
	}
	return list, nil
}

// Spec: scan-cycle-stale-cleanup criterion 23. The production path of the
// initial scan: the listener, queue and send worker run in front of the
// discoverer, as reporting Start launches them, and the API takes 30 s per
// set. Full-scan sets wait at the reporting queue, so the scan's emission
// stalls behind the worker and reaches its one-minute budget. The discoverer
// must still start (the reporting service runs, watchers and periodic scans
// with it), and the incomplete scan sends no trailer.
func TestInitialScanSlowerThanItsBudgetStillStartsTheDiscoverer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		d := eventbased.NewEventBasedCephDiscoverer(bigPoolRM{n: 40}, logger, config.DiscoveryConfig{
			ChangeBufferSize: 2, FullScanInterval: time.Hour, FullScanTimeout: time.Minute,
		})
		qp := NewQueueProcessor(2, logger, nil, nil)
		sender := &slowSender{perSend: 30 * time.Second}
		ctx, cancel := context.WithCancel(context.Background())
		workerDone, listenerDone := make(chan struct{}), make(chan struct{})
		go func() { defer close(workerDone); qp.SendWorker(ctx, acked(qp, sender)) }()
		go func() {
			defer close(listenerDone)
			NewListeners(logger, nil).ListenAndReportChanges(ctx, d, NewConverters(logger), qp)
		}()
		defer func() { cancel(); <-workerDone; <-listenerDone }()

		start := time.Now()
		require.NoError(t, d.Start(ctx), "a scan slower than its budget is partial, not a failed start")
		defer d.Stop()
		assert.Equal(t, time.Minute, time.Since(start), "the scan gave up at its budget")
		assert.True(t, d.TriggerRequestedFullScan(), "the discoverer runs")
		for _, cs := range sender.sentSets() {
			assert.False(t, isScanCompletionSignal(cs), "the incomplete scan sends no trailer")
		}
	})
}

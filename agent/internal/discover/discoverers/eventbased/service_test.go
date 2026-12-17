package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// A full-scan interval too small to matter is still started, and stopped.
func TestStart_TinyScanIntervalStartsAndStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))

		d := NewEventBasedCephDiscoverer(&fakeObserver{}, logger, config.DiscoveryConfig{FullScanInterval: 1})
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		if err := d.Start(ctx); err != nil {
			t.Fatalf("Start with tiny interval: %v", err)
		}
		d.Stop()
	})
}

// A list failure during the initial scan is a partial scan, not a fatal Start
// error (scan-cycle criterion 17): Start succeeds so the agent keeps running
// (never crash-loops on a single unreadable resource kind), the initial scan
// sent no trailer, and the periodic workers and the watchers run.
func TestStart_InitialScanListFailureIsPartialAndWorkersRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := pvcRM(3)
		rm.listErr = map[string]error{"CephCluster": errors.New("list boom")}
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{
			FullScanInterval: time.Minute,
			EventSendTimeout: 50 * time.Millisecond,
			ChangeBufferSize: 64,
		})
		if err := d.Start(context.Background()); err != nil {
			t.Fatalf("initial-scan list failure must not fail Start: %v", err)
		}
		synctest.Wait()
		initial := 0
		for len(d.changeChannel) > 0 {
			cs := <-d.changeChannel
			if cs != nil && cs.Metadata.IsFinalBatch {
				t.Fatal("the initial scan of a failed source must send no trailer")
			}
			if cs != nil && cs.Metadata.ScanType == "full" {
				initial++
			}
		}
		if initial == 0 {
			t.Fatal("the initial scan must still send what it read")
		}
		if !d.running.Load() {
			t.Fatal("Start must leave the discoverer running")
		}
		d.TriggerFullScan() // only the periodic worker answers a trigger, after the min gap
		time.Sleep(defaultEventScanMinGap + time.Second)
		scans := 0
		for len(d.changeChannel) > 0 {
			if cs := <-d.changeChannel; cs != nil && cs.Metadata.ScanType == "full" {
				scans++
			}
		}
		if scans == 0 {
			t.Fatal("the periodic worker did not answer a trigger with a scan")
		}
		d.Stop()
	})
}

// discoverQueueDepth is cefiro_storage_agent_discover_queue_depth as a scrape of the
// agent's registry reads it.
func discoverQueueDepth(t *testing.T) float64 {
	t.Helper()
	mfs, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() == "cefiro_storage_agent_discover_queue_depth" {
			require.Len(t, mf.GetMetric(), 1)
			return mf.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatal("cefiro_storage_agent_discover_queue_depth is not registered")
	return 0
}

// The queue depth gauge reads the running discoverer's change channel when it
// is scraped, and reads 0 once that discoverer stopped.
func TestQueueDepthGaugeReadsTheChangeChannel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
			config.DiscoveryConfig{FullScanInterval: time.Hour, ChangeBufferSize: 8})
		require.NoError(t, d.Start(t.Context()))
		synctest.Wait() // the scans Start queued have run; every worker is idle
		drainChanges(d)
		require.Zero(t, discoverQueueDepth(t))
		for range 3 {
			d.changeChannel <- &core.ChangeSet{}
		}
		require.Equal(t, float64(3), discoverQueueDepth(t))
		d.Stop()
		require.Zero(t, discoverQueueDepth(t), "a stopped discoverer reports no queue")
	})
}

func TestNotifyResourcePatched_TimeoutAndClosed(t *testing.T) {
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{EventSendTimeout: time.Millisecond, ChangeBufferSize: 1})

	markRunning(d)
	d.changeChannel <- &core.ChangeSet{}

	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "x", "namespace": "ns"},
	}}
	// A full buffer drops the echo after the send timeout, counts it like a
	// dropped watch change and queues the scan that repairs the row.
	requireDropCounted(t, "timeout", func() {
		if d.NotifyResourcePatched(schema.GroupVersionKind{Kind: "CephBlockPool"}, obj) {
			t.Fatal("expected timeout drop")
		}
	})
	if got := queuedScans(d); got != 1 {
		t.Fatalf("a dropped echo queues %d scans, want 1", got)
	}

	// After the channel closed nothing is sent, counted or queued.
	d.changeMu.Lock()
	d.changeClosed = true
	d.changeMu.Unlock()
	if d.NotifyResourcePatched(schema.GroupVersionKind{Kind: "CephBlockPool"}, obj) {
		t.Fatal("expected false when channel closed")
	}
	if got := queuedScans(d); got != 0 {
		t.Fatalf("an echo after close queues %d scans, want 0", got)
	}
}

type crdRetryRM struct {
	fakeObserver
	n atomic.Int32
}

func (c *crdRetryRM) WatchResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (watch.Interface, error) {
	if c.n.Add(1) == 1 {
		return nil, &kube.CRDNotFoundError{GVK: schema.GroupVersionKind{Kind: "CephCluster"}}
	}
	fw := watch.NewRaceFreeFake()
	fw.Stop()
	return fw, nil
}

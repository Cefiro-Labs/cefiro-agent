package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

func TestRunFullScan_BatcherAddError(t *testing.T) {
	d := NewEventBasedCephDiscoverer(hugeClusterRM(), slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	_, err := d.runFullScan(context.Background(), func(*core.ChangeSet) error { return fmt.Errorf("emit failed") })
	if err == nil {
		t.Fatal("expected batcher add error")
	}
}

func TestScanCSIProfiles_ClientProfileListError(t *testing.T) {
	d := NewEventBasedCephDiscoverer(csiConnectionRM("ClientProfile", errors.New("client profile list failed")), slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	err := d.scanCSIProfiles(context.Background(), nil, &fullScanBatcher{emit: func(*core.ChangeSet) error { return nil }, scanTime: time.Now()})
	if err == nil {
		t.Fatal("expected client profile list error")
	}
}

func TestScanCSIProfiles_MonEndpointsListError(t *testing.T) {
	d := NewEventBasedCephDiscoverer(csiConnectionRM("ConfigMap", errors.New("mon endpoints list failed")), slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	err := d.scanCSIProfiles(context.Background(), nil, &fullScanBatcher{emit: func(*core.ChangeSet) error { return nil }, scanTime: time.Now()})
	if err == nil {
		t.Fatal("expected mon endpoints list error")
	}
}

// Every tick runs a scheduled full scan. One whose CephCluster listing fails
// is observed as partial and the loop goes on scanning; the loop ends with
// its context.
func TestRunPeriodicFullScans_ScheduledAndErrorPaths(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewEventBasedCephDiscoverer(failListRM(), slog.New(slog.NewTextHandler(io.Discard, nil)),
			config.DiscoveryConfig{FullScanInterval: 5 * time.Millisecond, EventSendTimeout: time.Millisecond})
		d.fullScanTicker = time.NewTicker(5 * time.Millisecond)
		defer d.fullScanTicker.Stop()
		before := fullScans(t, "partial")

		ctx, stop := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			d.runPeriodicFullScans(ctx)
			close(done)
		}()
		time.Sleep(30 * time.Millisecond)
		stop()
		synctest.Wait()
		select {
		case <-done:
		default:
			require.Fail(t, "the full scan loop did not end with its context")
		}
		require.GreaterOrEqual(t, fullScans(t, "partial")-before, 5.0,
			"a scan on every 5 ms tick within 30 ms, each partial, none ending the loop")
	})
}

// A periodic scan whose sets cannot be delivered fails with errScanDeadline
// when its caller's time ends, and a stopped one fails as stopped, which is
// no deadline. Both are observed as errors.
func TestStreamingFullScan_StopAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewEventBasedCephDiscoverer(&fakeObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
			config.DiscoveryConfig{EventSendTimeout: time.Millisecond, ChangeBufferSize: 1})
		d.changeChannel <- &core.ChangeSet{} // full: the scan's sets wait until its context ends
		before := fullScans(t, "error")

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, d.streamingFullScan(ctx, false), errScanDeadline)

		stopped, stop := context.WithCancel(context.Background())
		stop()
		err := d.streamingFullScan(stopped, false)
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, errScanDeadline, "a stop is no deadline")
		require.Equal(t, before+2, fullScans(t, "error"))
	})
}

// hugeClusterRM serves one CephCluster with a 5 MiB payload.
func hugeClusterRM() *fakeObserver {
	return &fakeObserver{items: map[string][]unstructured.Unstructured{"CephCluster": {{
		Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "c", "namespace": "rook-ceph", "resourceVersion": "1"},
			"payload":  strings.Repeat("x", 5<<20),
		},
	}}}}
}

// csiConnectionRM serves one CephConnection and fails the listing of kind.
func csiConnectionRM(kind string, err error) *fakeObserver {
	return &fakeObserver{
		items: map[string][]unstructured.Unstructured{"CephConnection": {{
			Object: map[string]interface{}{
				"metadata": map[string]interface{}{"name": "conn", "namespace": "ns", "resourceVersion": "1"},
				"spec":     map[string]interface{}{"monitors": []interface{}{"10.0.0.1:6789"}},
			},
		}}},
		listErr: map[string]error{kind: err},
	}
}

type watchScriptRM struct {
	fakeObserver
	mu       sync.Mutex
	attempts atomic.Int32
	script   []func() (watch.Interface, error)
	events   []watch.Event
	// times and options record every attempt, in order (under mu).
	times   []time.Time
	options []kube.ListOptions
}

func (w *watchScriptRM) WatchResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (watch.Interface, error) {
	w.attempts.Add(1)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.times = append(w.times, time.Now())
	w.options = append(w.options, opts)
	if len(w.script) > 0 {
		fn := w.script[0]
		w.script = w.script[1:]
		return fn()
	}
	fw := watch.NewFakeWithChanSize(8, false)
	if len(w.events) > 0 {
		events := w.events
		w.events = nil
		go func() {
			time.Sleep(5 * time.Millisecond)
			for _, ev := range events {
				fw.Action(ev.Type, ev.Object)
			}
		}()
	}
	return fw, nil
}

// hugeCSIProfileRM serves a CSI connection, its profile and the
// mon-endpoints ConfigMap that attributes them, each with a 5 MiB payload.
func hugeCSIProfileRM() *fakeObserver {
	huge := func(obj map[string]interface{}) unstructured.Unstructured {
		obj["payload"] = strings.Repeat("p", 5<<20)
		return unstructured.Unstructured{Object: obj}
	}
	return &fakeObserver{items: map[string][]unstructured.Unstructured{
		"CephConnection": {huge(map[string]interface{}{
			"apiVersion": "csi.ceph.io/v1",
			"kind":       "CephConnection",
			"metadata":   map[string]interface{}{"name": "conn", "namespace": "rook-ceph", "resourceVersion": "1"},
			"spec":       map[string]interface{}{"monitors": []interface{}{"10.0.0.1:6789"}},
		})},
		"ClientProfile": {huge(map[string]interface{}{
			"apiVersion": "csi.ceph.io/v1",
			"kind":       "ClientProfile",
			"metadata":   map[string]interface{}{"name": "prof", "namespace": "rook-ceph", "resourceVersion": "2"},
			"spec":       map[string]interface{}{"cephConnectionRef": map[string]interface{}{"name": "conn"}},
		})},
		"ConfigMap": {huge(map[string]interface{}{
			"apiVersion": "v1",
			"kind":       "ConfigMap",
			"metadata":   map[string]interface{}{"name": "rook-ceph-mon-endpoints", "namespace": "rook-ceph"},
			"data":       map[string]interface{}{"data": "a=10.0.0.1:6789"},
		})},
	}}
}

// Ensure watchScriptRM satisfies the interface.
var _ kube.ResourceObserver = (*watchScriptRM)(nil)

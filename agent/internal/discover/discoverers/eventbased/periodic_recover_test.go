package eventbased

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// panickingRM counts ListResources calls and panics on every one, simulating a
// scan iteration that blows up.
type panickingRM struct {
	fakeObserver
	calls atomic.Int32
}

func (p *panickingRM) ListResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (*unstructured.UnstructuredList, error) {
	p.calls.Add(1)
	panic("boom")
}

// TestPeriodicFullScanSurvivesPanic verifies the per-iteration recovery: a panic
// inside one full scan must not kill runPeriodicFullScans, it is logged once
// per panic as "Panic recovered" with the stack of the panicking frames
// (agent-metrics criterion 12), and a later trigger must still execute a scan.
// (The panics counter is OTel, read by the metrics stack's own tests.)
func TestPeriodicFullScanSurvivesPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &panickingRM{}
		var logs syncBuffer
		logger := slog.New(slog.NewTextHandler(&logs, nil))
		d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: time.Hour})
		d.fullScanTicker = time.NewTicker(time.Hour)
		defer d.fullScanTicker.Stop()
		// Both triggers must scan promptly; the production min gap would defer #2.
		d.eventScanMinGap = time.Millisecond

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); d.runPeriodicFullScans(ctx) }()

		for i := 1; i <= 2; i++ {
			d.TriggerFullScan()
			time.Sleep(10 * time.Millisecond)
			if got := rm.calls.Load(); got < int32(i) {
				t.Fatalf("scan %d never ran: loop died after a panic (calls=%d)", i, got)
			}
			if got := strings.Count(logs.String(), "Panic recovered"); got != i {
				t.Fatalf("after %d panics the log holds %d \"Panic recovered\" lines, want %d:\n%s", i, got, i, logs.String())
			}
		}
		if !strings.Contains(logs.String(), "stack_trace=") || !strings.Contains(logs.String(), "ListResources") {
			t.Fatalf("the recovered panic is logged without the stack of its frames:\n%s", logs.String())
		}

		cancel()
		<-done
	})
}

// syncBuffer is a log sink the scan goroutine writes and the test reads.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestStartDefaultsZeroFullScanInterval verifies Start does not panic when
// full_scan_interval is 0 (time.NewTicker panics on <=0 without the guard).
func TestStartDefaultsZeroFullScanInterval(t *testing.T) {
	rm := &fakeObserver{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: 0})

	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("Start with zero full_scan_interval: %v", err)
	}
	d.Stop()
}

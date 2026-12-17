package eventbased

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// waitForScans lets the bubble run for up to within (fake time) and fails if
// fewer than want scans happened by then. Full scans are counted by rm's
// CephCluster listings: runFullScan lists that kind exactly once per scan.
func waitForScans(t *testing.T, rm *fakeObserver, want int, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for synctest.Wait(); rm.listCount("CephCluster") < want; synctest.Wait() {
		if !time.Now().Before(deadline) {
			t.Fatalf("expected %d scans within %s, got %d", want, within, rm.listCount("CephCluster"))
		}
		time.Sleep(time.Millisecond)
	}
}

// stopPeriodic cancels the periodic loop and waits, inside the bubble, for it
// and for any watcher a scan started to exit. A loop that ignored the cancel
// would deadlock the bubble, which synctest reports as a failure.
func stopPeriodic(d *EventBasedCephDiscoverer, cancel context.CancelFunc, done <-chan struct{}) {
	cancel()
	<-done
	d.wg.Wait()
}

// TestEventScanMinGap_DefersButNeverDrops verifies the trailing-edge minimum
// gap between event-triggered full scans: a trigger inside the gap must not
// scan immediately, must not be dropped, and a burst of triggers must coalesce
// into exactly one deferred scan at gap expiry.
func TestEventScanMinGap_DefersButNeverDrops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &fakeObserver{} // counts full scans by its CephCluster listings
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: time.Hour})
		d.fullScanTicker = time.NewTicker(time.Hour)
		defer d.fullScanTicker.Stop()
		const gap = 400 * time.Millisecond
		d.eventScanMinGap = gap

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() { defer close(done); d.runPeriodicFullScans(ctx) }()

		// First trigger: no prior scan, must run immediately (no fake time passes).
		start := time.Now()
		d.TriggerFullScan()
		waitForScans(t, rm, 1, 0)

		// A burst inside the gap: no immediate scan...
		d.TriggerFullScan()
		time.Sleep(50 * time.Millisecond)
		d.TriggerFullScan()
		time.Sleep(gap / 4)
		synctest.Wait()
		if got := rm.listCount("CephCluster"); got != 1 {
			t.Fatalf("trigger inside the min gap ran immediately: %d scans", got)
		}
		// ...nor at any point before the gap (counted from the scan) expires...
		time.Sleep(time.Until(start.Add(gap)) - time.Nanosecond)
		synctest.Wait()
		if got := rm.listCount("CephCluster"); got != 1 {
			t.Fatalf("deferred scan ran before the min gap expired: %d scans", got)
		}
		// ...but exactly one deferred scan at gap expiry (never dropped).
		waitForScans(t, rm, 2, time.Nanosecond)
		time.Sleep(gap + gap/2)
		synctest.Wait()
		if got := rm.listCount("CephCluster"); got != 2 {
			t.Fatalf("burst must coalesce into one deferred scan, got %d total scans", got)
		}

		stopPeriodic(d, cancel, done)
	})
}

// slowScanRM makes each full scan take scanDur and records when each started.
type slowScanRM struct {
	fakeObserver
	scanDur time.Duration
	mu      sync.Mutex
	starts  []time.Time
}

func (s *slowScanRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == "CephCluster" { // listed exactly once per scan
		s.mu.Lock()
		s.starts = append(s.starts, time.Now())
		s.mu.Unlock()
		time.Sleep(s.scanDur)
	}
	return &unstructured.UnstructuredList{}, nil
}

func (s *slowScanRM) startedAt() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.starts...)
}

// The min gap is measured from when a scan ENDS. Stamping it at the start meant a
// scan longer than the gap left the gap already expired on completion, so a
// trigger that arrived during the scan re-scanned back-to-back — exactly the
// treadmill the gap exists to prevent (Rook rewrites .status every ~60s).
func TestEventScanMinGap_MeasuredFromScanEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const gap, scanDur = 150 * time.Millisecond, 300 * time.Millisecond
		rm := &slowScanRM{scanDur: scanDur}
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Hour})
		d.fullScanTicker = time.NewTicker(time.Hour)
		defer d.fullScanTicker.Stop()
		d.eventScanMinGap = gap

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() { defer close(done); d.runPeriodicFullScans(ctx) }()

		d.TriggerFullScan()     // scan 1 starts immediately, runs scanDur
		time.Sleep(scanDur / 4) // ...and a trigger lands while it is running
		d.TriggerFullScan()

		deadline := time.Now().Add(2 * time.Second)
		for synctest.Wait(); len(rm.startedAt()) < 2; synctest.Wait() {
			if !time.Now().Before(deadline) {
				t.Fatalf("the deferred scan never ran (%d scans)", len(rm.startedAt()))
			}
			time.Sleep(time.Millisecond)
		}
		starts := rm.startedAt()
		// Fake time is exact: scan 1 ends at scanDur, so the deferred scan must
		// start a full gap after that, never sooner.
		if d := starts[1].Sub(starts[0]); d < scanDur+gap {
			t.Fatalf("second scan started %s after the first; the gap must be counted from the end of scan 1 (>= %s)", d, scanDur+gap)
		}

		stopPeriodic(d, cancel, done)
	})
}

// slowConsumerDiscoverer has a one-slot change buffer, a 50 ms watch-event
// send timeout and a one-minute scan budget. Its cluster holds one CephCluster,
// so the scan emits more than one set and the later ones must wait for the
// consumer.
func slowConsumerDiscoverer() *EventBasedCephDiscoverer {
	return NewEventBasedCephDiscoverer(&fakeObserver{items: prodClusterItems()}, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{
		ChangeBufferSize: 1,
		EventSendTimeout: 50 * time.Millisecond,
		FullScanTimeout:  time.Minute,
	})
}

// A consumer slower than the per-event send timeout must delay the scan, not
// make it partial: full-scan sends wait until the scan's deadline.
func TestFullScan_SendWaitsForSlowConsumerUntilScanDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := slowConsumerDiscoverer()
		trailer := make(chan bool, 1)
		go func() {
			time.Sleep(10 * time.Second) // far beyond the 50 ms event timeout
			for cs := range d.changeChannel {
				if cs.Metadata.IsFinalBatch {
					trailer <- true
					return
				}
			}
		}()

		ctx, cancel := context.WithCancel(context.Background())
		defer func() { cancel(); d.wg.Wait() }() // the scan starts the workload watchers
		start := time.Now()
		before := fullScans(t, "ok")
		if err := d.streamingFullScan(ctx, false); err != nil {
			t.Fatalf("a slow consumer must not fail the scan: %v", err)
		}
		if waited := time.Since(start); waited < 10*time.Second {
			t.Fatalf("the scan returned after %s, before the consumer drained", waited)
		}
		if !<-trailer {
			t.Fatal("the scan's trailer must be delivered")
		}
		if fullScans(t, "ok") != before+1 {
			t.Fatal("the scan must be observed complete, not partial")
		}
	})
}

// A consumer that never drains still ends the scan at its deadline, with an
// error and no trailer.
func TestFullScan_SendFailsAtScanDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := slowConsumerDiscoverer()
		start := time.Now()
		err := d.streamingFullScan(context.Background(), false)
		if err == nil {
			t.Fatal("a scan whose batches cannot be delivered must fail")
		}
		if waited := time.Since(start); waited < time.Minute {
			t.Fatalf("the send gave up after %s, before the one-minute scan budget", waited)
		}
		if len(d.changeChannel) != 1 {
			t.Fatalf("only the census should be buffered, got %d sets", len(d.changeChannel))
		}
		if cs := <-d.changeChannel; cs.Metadata.IsFinalBatch {
			t.Fatal("no trailer may be delivered")
		}
	})
}

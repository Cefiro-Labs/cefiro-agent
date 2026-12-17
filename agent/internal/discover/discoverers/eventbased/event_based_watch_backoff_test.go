package eventbased

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// fakeRMHotLoop returns a watcher whose channel is already closed, so every watch
// ends instantly (lifetime well under WatchInitialDelay). It reuses fakeRMReconnect
// for the rest of the ResourceManager surface and its atomic creation counter.
type fakeRMHotLoop struct {
	fakeRMReconnect
}

func (f *fakeRMHotLoop) WatchResources(_ context.Context, _ schema.GroupVersionKind, _ kube.ListOptions) (watch.Interface, error) {
	f.count.Add(1)
	fw := watch.NewRaceFreeFake()
	fw.Stop() // close immediately → ResultChan yields !ok at once → ~0 lifetime
	return fw, nil
}

// TestWatcherBacksOffOnImmediateClose verifies that a watch which connects and
// then closes instantly does NOT hot-loop: the reconnection-pacing block must
// back off (≈10,20,40,80ms…) instead of re-establishing as fast as the CPU
// allows. Without backoff this loop would create thousands of watches in 200ms.
func TestWatcherBacksOffOnImmediateClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &fakeRMHotLoop{}
		logger := slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError}))
		cfg := config.DiscoveryConfig{
			FullScanInterval:  time.Second,
			WatchInitialDelay: 10 * time.Millisecond,
			WatchMaxDelay:     80 * time.Millisecond,
			EventSendTimeout:  20 * time.Millisecond,
		}
		d := NewEventBasedCephDiscoverer(rm, logger, cfg)

		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()

		gvk := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"}
		d.wg.Add(1)
		go d.startResourceWatcher(ctx, gvk, "rook-ceph", "", "")

		<-ctx.Done()
		d.wg.Wait()

		n := rm.count.Load()
		if n < 2 {
			t.Fatalf("expected the watcher to keep retrying after immediate closes, got %d creations", n)
		}
		if n > 25 {
			t.Fatalf("watcher hot-looped without backoff: %d watch creations in 200ms", n)
		}
	})
}

// fakeRMPanicWatch panics on every watch attempt, the shape of a watcher whose
// panic reproduces deterministically (poisoned watch, nil dependency). It
// records when each attempt ran.
type fakeRMPanicWatch struct {
	fakeRMReconnect
	mu       sync.Mutex
	attempts []time.Time
}

func (f *fakeRMPanicWatch) WatchResources(_ context.Context, _ schema.GroupVersionKind, _ kube.ListOptions) (watch.Interface, error) {
	f.count.Add(1)
	f.mu.Lock()
	f.attempts = append(f.attempts, time.Now())
	f.mu.Unlock()
	panic("watch exploded")
}

// The panic-recovery path restarts the goroutine. It first did so with zero
// delay (86k restarts in 200ms measured, one logged error each), then at the
// initial delay forever: each restart also queues a full scan, so a
// deterministic panic ran a scan every min gap for the life of the process.
// Consecutive panic restarts back off like reconnects: the delay doubles up to
// watch_max_delay.
func TestWatcherPanicRestartBacksOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &fakeRMPanicWatch{}
		logger := slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError + 1}))
		cfg := config.DiscoveryConfig{
			FullScanInterval:  time.Second,
			WatchInitialDelay: 10 * time.Millisecond,
			WatchMaxDelay:     80 * time.Millisecond,
			EventSendTimeout:  20 * time.Millisecond,
		}
		d := NewEventBasedCephDiscoverer(rm, logger, cfg)

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		gvk := schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"}
		d.wg.Add(1)
		go d.startResourceWatcher(ctx, gvk, "rook-ceph", "", "")

		<-ctx.Done()
		d.wg.Wait()

		rm.mu.Lock()
		defer rm.mu.Unlock()
		n := len(rm.attempts)
		// At a fixed 10ms (jittered down to 7.5ms) a second holds 100+ restarts;
		// doubling to 80ms holds about 16, and at most 19 with every wait
		// jittered down by a quarter.
		if n < 5 {
			t.Fatalf("expected the watcher to keep restarting after panics, got %d attempts", n)
		}
		if n > 25 {
			t.Fatalf("panic restarts did not back off: %d attempts in 1s", n)
		}
		// Jitter shortens a wait by at most a quarter: the last gaps sit at the
		// 80ms cap, eight times the first.
		if last := rm.attempts[n-1].Sub(rm.attempts[n-2]); last < 60*time.Millisecond {
			t.Fatalf("the restart delay did not grow to watch_max_delay: last gap %v", last)
		}
	})
}

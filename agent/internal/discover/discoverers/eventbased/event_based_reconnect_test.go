package eventbased

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) { w.t.Log(string(p)); return len(p), nil }

type fakeRMReconnect struct {
	fakeObserver
	count atomic.Int32
	drops sync.WaitGroup // the per-watch drop goroutines, awaited before the bubble ends
}

func (f *fakeRMReconnect) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (watch.Interface, error) {
	f.count.Add(1)
	// RaceFreeFakeWatcher tolerates Stop() being called by both this goroutine
	// (simulating the watch dropping) and the discoverer's own teardown without
	// double-closing the channel.
	fw := watch.NewRaceFreeFake()
	f.drops.Go(func() { time.Sleep(25 * time.Millisecond); fw.Stop() })
	return fw, nil
}

func TestWatcherReconnects(t *testing.T) {
	// The fake watches, their drop timers, the backoff timers and the
	// discoverer's goroutines all live in the bubble, so the 150 ms below is
	// fake time and the reconnect count does not depend on scheduler speed.
	synctest.Test(t, func(t *testing.T) {
		rm := &fakeRMReconnect{}
		logger := slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError}))
		cfg := config.DiscoveryConfig{FullScanInterval: time.Second, WatchInitialDelay: 10 * time.Millisecond, WatchMaxDelay: 40 * time.Millisecond, EventSendTimeout: 20 * time.Millisecond}
		d := NewEventBasedCephDiscoverer(rm, logger, cfg)
		ctx, cancel := context.WithTimeout(t.Context(), 180*time.Millisecond)
		defer cancel()
		if err := d.Start(ctx); err != nil {
			t.Fatalf("start failed: %v", err)
		}
		synctest.Wait()
		initial := rm.count.Load()
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()
		d.Stop()
		if rm.count.Load() < 2 {
			t.Fatalf("expected at least 2 watcher creations, got %d", rm.count.Load())
		}
		// Every watch drops after 25 ms, so within 150 ms each must have been
		// re-established at least once.
		if got := rm.count.Load(); got < 2*initial {
			t.Fatalf("expected each of the %d watches to reconnect, got %d creations in total", initial, got)
		}
		rm.drops.Wait()
	})
}

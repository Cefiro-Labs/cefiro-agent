package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"context"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

type fakeRMLifecycle struct {
	fakeObserver
	mu     sync.Mutex
	fw     watch.Interface
	events sync.WaitGroup // the simulated-event goroutine, awaited before the bubble ends
}

func (f *fakeRMLifecycle) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (watch.Interface, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fw == nil {
		// RaceFreeFakeWatcher guards Add/Stop with a mutex and no-ops on a
		// stopped watcher, so the simulated-event goroutine below can't data-race
		// (or panic) against the discoverer's Stop() closing the channel — which
		// a plain FakeWatcher does, since its Add() is unlocked.
		f.fw = watch.NewRaceFreeFake()
		fw := f.fw.(*watch.RaceFreeFakeWatcher)
		f.events.Go(func() {
			time.Sleep(10 * time.Millisecond)
			obj := &unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": gvk.GroupVersion().String(), "kind": gvk.Kind, "metadata": map[string]interface{}{"name": "x", "namespace": "", "resourceVersion": "1"}}}
			fw.Add(obj)
		})
	}
	return f.fw, nil
}

// TestDoubleStartError ensures Start returns error if called twice without Stop.
func TestDoubleStartError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &fakeRMLifecycle{}
		logger := slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError}))
		cfg := config.DiscoveryConfig{FullScanInterval: time.Minute, WatchInitialDelay: 5 * time.Millisecond, WatchMaxDelay: 50 * time.Millisecond, EventSendTimeout: 100 * time.Millisecond}
		d := NewEventBasedCephDiscoverer(rm, logger, cfg)
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		if err := d.Start(ctx); err != nil {
			t.Fatalf("first Start failed: %v", err)
		}
		if err := d.Start(ctx); err == nil {
			t.Fatalf("expected error on second Start, got nil")
		}
		d.Stop()
		d.Stop() // idempotent
		rm.events.Wait()
	})
}

// Stop does not wait without bound: a goroutine that ignores the run context
// (a future watcher or listing) delays it by the stop timeout, not forever,
// and Stop then leaves the change channel open, because that goroutine could
// still send on it and a send on a closed channel panics. Once the goroutines
// ended, Stop closes it.
func TestStopIsBoundedAndLeavesTheChannelOpenForALeakedGoroutine(t *testing.T) {
	for _, leak := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			rm := &fakeRMLifecycle{}
			logger := slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelError + 1}))
			cfg := config.DiscoveryConfig{FullScanInterval: time.Minute, WatchInitialDelay: 5 * time.Millisecond, WatchMaxDelay: 50 * time.Millisecond, EventSendTimeout: 100 * time.Millisecond}
			d := NewEventBasedCephDiscoverer(rm, logger, cfg)
			d.stopTimeout = 5 * time.Second
			if err := d.Start(context.Background()); err != nil {
				t.Fatalf("Start failed: %v", err)
			}
			if leak {
				d.wg.Add(1) // a goroutine that never ends
			}
			began := time.Now()
			d.Stop()
			elapsed := time.Since(began)
			closed := false
		drain:
			for { // queued sets first: a closed channel reports so only once drained
				select {
				case _, open := <-d.GetChanges():
					if !open {
						closed = true
						break drain
					}
				default:
					break drain
				}
			}
			if leak {
				if elapsed != 5*time.Second || closed {
					t.Fatalf("leaked goroutine: Stop took %v and closed=%v, want the 5s bound and an open channel", elapsed, closed)
				}
				d.wg.Done()
			} else if !closed {
				t.Fatal("no leaked goroutine: Stop must close the change channel")
			}
			if d.running.Load() {
				t.Fatal("Stop must leave the discoverer stopped")
			}
			rm.events.Wait()
		})
	}
}

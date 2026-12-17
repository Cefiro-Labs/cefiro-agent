package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// censusClusterRM answers like a small cluster: the kube-system Namespace, so
// every scan sends its capacity census first, and one CephCluster, so the scan
// has a data batch after it. Scans are counted by their census reads (its
// Namespace listings).
func censusClusterRM() *fakeObserver {
	return &fakeObserver{items: map[string][]unstructured.Unstructured{
		"Namespace": {{Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "kube-system", "uid": "installation-1"},
		}}},
		"CephCluster": {{Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "prod", "namespace": "rook-ceph", "uid": "cluster-1", "resourceVersion": "1"},
		}}},
	}}
}

// A one-slot change buffer nobody drains: the census fills it and the scan's
// data batch waits for the whole one-minute budget.
func undrainedDiscoverer(rm kube.ResourceObserver) *EventBasedCephDiscoverer {
	return NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{
		ChangeBufferSize: 1,
		FullScanInterval: time.Hour,
		FullScanTimeout:  time.Minute,
	})
}

// Spec: scan-cycle-stale-cleanup criterion 23. An initial scan whose consumer
// stays slower than the scan budget is partial, not a failed Start. A failed
// Start kept the reporting service from ever running (every RADOS set dropped,
// no watchers, no periodic scans), and each runner retry re-sent the whole
// scan into the same backpressure.
func TestInitialScanAtDeadlineIsPartialNotAFailedStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := censusClusterRM()
		d := undrainedDiscoverer(rm)
		start := time.Now()
		if err := d.Start(context.Background()); err != nil {
			t.Fatalf("an initial scan that ran out of budget delivering its batches must not fail Start: %v", err)
		}
		defer d.Stop()
		if waited := time.Since(start); waited != time.Minute {
			t.Fatalf("Start returned after %s, want the one-minute scan budget", waited)
		}
		if !d.running.Load() {
			t.Fatal("the discoverer must run after a partial initial scan")
		}
		d.listingMu.Lock()
		published := len(d.listingVersions)
		d.listingMu.Unlock()
		if published != 0 {
			t.Fatalf("a scan whose batches did not all leave published %d watch resume points", published)
		}

		// The watchers started from "now" with no covering listing, so they
		// queued a full scan, which the periodic worker runs at once.
		synctest.Wait()
		if got := rm.listCount("Namespace"); got != 2 {
			t.Fatalf("scans = %d, want the initial one and the one the watchers queued", got)
		}
		if cs := <-d.changeChannel; cs.Metadata.ScanType != "capacity" {
			t.Fatalf("the buffer held %q, want only the initial census (no data batch, no trailer)", cs.Metadata.ScanType)
		}
	})
}

// Only a stop still fails the initial scan: the discoverer's context ending
// while the scan waits for the consumer is not a partial scan.
func TestInitialScanStoppedWhileWaitingFailsStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := undrainedDiscoverer(censusClusterRM())
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(10*time.Second, cancel)
		if err := d.Start(ctx); err == nil {
			d.Stop()
			t.Fatal("an initial scan stopped while it waited must fail Start")
		}
		if d.running.Load() {
			t.Fatal("a failed Start must not leave the discoverer running")
		}
	})
}

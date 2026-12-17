package eventbased

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/chanutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
)

// runRecovered runs one loop iteration or one watch event, recovering a panic
// so a single bad iteration cannot kill a long-lived goroutine for the process
// lifetime (the agent would look healthy but never scan again). The panic is
// counted in cefiro_storage_agent_panics_total{component="discover",operation=name};
// name is a code literal or a watched kind. It reports whether fn panicked, so
// a caller whose work the panic lost can queue the repair.
func (d *EventBasedCephDiscoverer) runRecovered(name string, fn func()) (panicked bool) {
	return background.Recover(d.logger, "discover", name, fn)
}

// defaultEventScanMinGap is the minimum spacing between consecutive full scans
// (trailing-edge). Watch events queue scans (scan-cycle criterion 24); without
// a floor a burst of them ran the ~20-LIST scans essentially back-to-back. A
// trigger arriving within the gap is never dropped: it schedules exactly one
// deferred scan at gap expiry, so the final state is always scanned within the
// gap window.
const defaultEventScanMinGap = 20 * time.Second

// scanMinGap returns the configured event-scan minimum gap, defaulting when
// unset (tests shorten it via the field).
func (d *EventBasedCephDiscoverer) scanMinGap() time.Duration {
	if d.eventScanMinGap > 0 {
		return d.eventScanMinGap
	}
	return defaultEventScanMinGap
}

func (d *EventBasedCephDiscoverer) runPeriodicFullScans(ctx context.Context) {
	// Last-resort recovery only; per-iteration panics are handled by
	// runRecovered so the loop survives them. A panic here ends full scans for
	// the life of the process, so it is counted (an alert can see it) as well
	// as logged.
	background.Recover(d.logger, "discover", "full_scan_loop", func() { d.fullScanLoop(ctx) })
}

// fullScanLoop runs the scheduled and triggered full scans until ctx ends.
func (d *EventBasedCephDiscoverer) fullScanLoop(ctx context.Context) {
	d.logger.Info("Starting periodic full scans")

	// lastScan tracks when ANY full scan last ran (zero until the first, so the
	// first event trigger is never deferred). deferred is the trailing-edge timer
	// for a trigger that arrived inside the min gap; any scan that runs before it
	// fires covers its state, so scan cancels it.
	var lastScan time.Time
	var deferred *time.Timer
	var deferredC <-chan time.Time
	defer func() {
		if deferred != nil {
			deferred.Stop()
		}
	}()

	scan := func(trigger string) {
		if deferred != nil {
			deferred.Stop()
			deferred, deferredC = nil, nil
		}
		d.runRecovered("full_scan", func() {
			d.logger.Info("Executing full scan", "trigger", trigger)
			if err := d.streamingFullScan(ctx, false); err != nil {
				d.logger.Error("Error in full scan", "error", err, "trigger", trigger)
			}
		})
		// Stamped when the scan ENDS, not when it starts: a scan that takes longer
		// than the gap would otherwise leave the gap already expired on completion,
		// so a trigger that arrived during it re-scanned back-to-back — the exact
		// treadmill the min gap exists to prevent (runRecovered swallows panics, so
		// this always runs).
		lastScan = time.Now()
	}

	for {
		select {
		case <-ctx.Done():
			d.logger.Info("Context cancelled, stopping periodic scans")
			return
		case <-d.fullScanTicker.C:
			scan("scheduled")
		case <-d.fullScanTrigger:
			if gap := d.scanMinGap(); time.Since(lastScan) < gap {
				if deferredC == nil {
					deferred = time.NewTimer(gap - time.Since(lastScan))
					deferredC = deferred.C
					d.logger.Debug("Event-triggered scan within min gap; deferred to gap expiry")
				}
				// A deferred scan is already pending; this trigger coalesces into it.
				continue
			}
			scan("event")
		case <-deferredC:
			deferred, deferredC = nil, nil
			scan("event")
		}
	}
}

// observeFullScan records one full scan, the initial one included, in
// cefiro_storage_agent_discover_full_scan_seconds: error when it failed, partial when
// it ended without its trailer, ok otherwise.
func observeFullScan(started time.Time, partial bool, err error) {
	result := "ok"
	switch {
	case err != nil:
		result = "error"
	case partial:
		result = "partial"
	}
	core.ObserveFullScan(result, time.Since(started).Seconds())
}

// scanBudget returns one full scan's read budget.
func (d *EventBasedCephDiscoverer) scanBudget() time.Duration {
	return d.fullScanTimeout
}

// errScanDeadline marks a scan whose budget ended while it waited to deliver
// a set: its consumer stayed slower than the scan. It is neither a source the
// scan could not read nor a discoverer that is stopping.
var errScanDeadline = errors.New("scan deadline reached")

// emitScanChangeSet delivers one full-scan ChangeSet, waiting for room in the
// change buffer, a slot and its bytes, until ctx ends: the scan's deadline
// (dropped as a timeout), or the discoverer's run, which Stop cancels
// (dropped as stopping). It first holds cs's bytes of the scan's byte budget
// (scanBytes), which the consumer releases; a set that never enters the
// buffer gives them back here. The per-event send timeout is for watch
// events, which a later scan repairs; a full-scan batch that gives up poisons
// its whole scan, so a consumer slower than 5 s made every scan on a large
// cluster partial.
func (d *EventBasedCephDiscoverer) emitScanChangeSet(ctx context.Context, cs *core.ChangeSet) error {
	err := d.scanBytes.Hold(ctx, cs, retainedBytes(cs))
	if err == nil {
		if err = chanutil.SendWithin(ctx, d.changeChannel, cs, 0); err != nil {
			cs.Release()
		}
	}
	switch {
	case err == nil:
		core.CountDelivered(core.EventSourceScan, cs)
		return nil
	case errors.Is(err, context.Canceled):
		core.IncDropped("stopping")
		return err
	default:
		core.IncDropped("timeout")
		return fmt.Errorf("sending full-scan change set: %w: %w", errScanDeadline, ctx.Err())
	}
}

// streamingFullScan runs one full scan within its budget, the deadline its
// reads and its sends share, and records it (observeFullScan). A scan that
// reached the budget while delivering its sets (errScanDeadline) fails when
// it is periodic. The initial scan, run inside Start (initial), is partial
// instead (scan-cycle criterion 23): the consumer (a slow API behind the
// reporting queue) stayed slower than the scan's budget, and failing Start
// for it kept the reporting service from ever running while each retry
// re-sent the whole scan into the same backpressure. Like a periodic scan
// that ran out of budget, it sent no trailer and published no watch resume
// point unless every data batch left; a watcher left without a covering
// listing queues the next scan (criteria 18 and 23). Only a stop still fails
// it. After a scan that did not fail, the workload watchers follow the
// namespaces it published.
func (d *EventBasedCephDiscoverer) streamingFullScan(ctx context.Context, initial bool) error {
	started := time.Now()
	scanCtx, cancel := context.WithTimeout(ctx, d.scanBudget())
	defer cancel()
	partial, err := d.runFullScan(scanCtx, func(cs *core.ChangeSet) error { return d.emitScanChangeSet(scanCtx, cs) })
	if err == nil {
		err = ctx.Err()
	}
	if initial && errors.Is(err, errScanDeadline) && ctx.Err() == nil {
		d.logger.Warn("Initial scan ran out of budget delivering its batches; starting with a partial scan (no trailer, no stale cleanup)", "error", err)
		partial, err = true, nil
	}
	observeFullScan(started, partial, err)
	if err != nil {
		return err
	}
	// The scan owns only its read budget. Watches belong to the calling service
	// and must survive that budget's cancellation when runFullScan returns.
	d.ensureWorkloadWatchers(ctx)
	return nil
}

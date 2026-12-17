package main

import (
	"context"
	"log/slog"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"
)

// newCephStack is the Ceph stack as one component group, in start order: the
// connection manager, the auto-collector and the change listener, which
// forwards the collector's changes with listen. The collects are also the
// Ceph connectivity readings, so no checker dials the monitors. Run
// starts it before the other groups and before the API dial: nothing in it
// needs the API, and a Ceph command that arrives on the command stream finds
// its connection material. The shutdown's ceph phase stops it in reverse:
// the listener before the collector it reads from, the connection manager
// after every user.
func newCephStack(logger *slog.Logger, mgr *ceph.CephConnManager, collector *ceph.CephAutoCollector,
	listen func(context.Context, <-chan ceph.CephResourceChange)) *lifecycle.Orchestrator {
	stack := lifecycle.NewOrchestrator(logger)
	stack.Register(mgr)
	stack.Register(collector)
	stack.Register(lifecycle.NewLoopComponent("ceph_change_listener", func(ctx context.Context) error {
		listen(ctx, collector.Changes())
		return nil
	}, nil))
	return stack
}

// runCephChangeListener forwards Ceph state-change events from changes, the
// single agent-owned collector's channel, to the reporting service. It runs
// until listenerCtx is cancelled or changes is closed.
//
// It used to ALSO parse mon_dump/mgr_dump/osd_dump here and push synthetic
// CephMon/CephMgr/CephOsd objects straight at the discoverer — a second,
// independent implementation of the daemon rows the API's dump processors
// build from the very same dumps, sent on the ReportRadosChange path below.
// Every dump therefore upserted each daemon row twice, from two documents that
// had already drifted apart: this copy hardcoded a standby mgr's "available" to
// true while the dump carries the real flag. One producer, one shape.
func (a *Agent) runCephChangeListener(listenerCtx context.Context, changes <-chan ceph.CephResourceChange) {
	// Long-lived goroutine: an unrecovered panic (a malformed event, a nil
	// service) would kill the process with no ordered shutdown. Same primitive
	// the reporting goroutines use — and it must be `defer eh.RecoverPanic(...)`
	// directly: wrapping it in `defer func(){ ... }()` makes recover() inert.
	defer a.errorHandler.RecoverPanic(listenerCtx, "agent", "ceph_change_listener")

	a.logger.Info("Ceph resource change listener started")
	for {
		select {
		case <-listenerCtx.Done():
			a.logger.Info("Ceph resource change listener stopping")
			return
		case ev, open := <-changes:
			if !open || listenerCtx.Err() != nil {
				return
			}
			// Short digest prefix for log readability
			prefix := ev.Digest
			if len(prefix) > 12 {
				prefix = prefix[:12]
			}
			a.logger.Info("Ceph resource change detected",
				"namespace", ev.Namespace,
				"resource", ev.Resource,
				"bytes", len(ev.Payload),
				"digest_prefix", prefix,
				"collected_at", ev.CollectedAt)

			// When JSON debug mode is enabled, dump the payload
			if a.config.DebugCephJSON {
				a.logger.Info("Ceph change payload",
					"namespace", ev.Namespace,
					"resource", ev.Resource,
					"json", string(ev.Payload))
			}

			// The reporting service turns the dump into its RADOS ChangeSet,
			// from which the API derives the daemon rows. This is what makes
			// post-admin re-scan nudges reach the persisted view the UI reads.
			// The stack runs before the API dial: until the report stream
			// was first up, reporting keeps nothing of the change (no drop:
			// the first up asks the collector for a full re-emit).
			a.eventReportingService.ReportRadosChange(ev)
		}
	}
}

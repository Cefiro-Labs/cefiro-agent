package reporting

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// Listeners handles listening to various change sources and reporting them
type Listeners struct {
	logger       *slog.Logger
	errorHandler *agenterrors.ErrorHandler
}

// NewListeners creates a new listeners component
func NewListeners(logger *slog.Logger, errorHandler *agenterrors.ErrorHandler) *Listeners {
	return &Listeners{
		logger:       logger,
		errorHandler: errorHandler,
	}
}

// changeSetConverter is the listener's conversion dependency. Production uses
// Converters; tests can exercise error handling without process-global overrides.
type changeSetConverter interface {
	ConvertToProtoChangeSet(*core.ChangeSet) (*v1.ChangeSet, error)
}

// ListenAndReportChanges listens to Kubernetes resource changes and enqueues them
func (l *Listeners) ListenAndReportChanges(
	ctx context.Context,
	discoverer *eventbased.EventBasedCephDiscoverer,
	converter changeSetConverter,
	queueProcessor *QueueProcessor,
) {
	l.logger.Info("Starting to listen for Kubernetes resource changes")

	// The listener is the only consumer of the discoverer's channel, and
	// nothing restarts it: a stream error replaces the send worker and the
	// response handler, not the listener. So a panic that escapes a set's own
	// recovery (one raised by that recovery, after it poisoned the set's
	// scan) is reported and the listener resumes with the next set. Ending
	// here left discovery filling its buffer behind a connected stream.
	changes := discoverer.GetChanges()
	for {
		if !l.listenRecovering(ctx, changes, discoverer, converter, queueProcessor) {
			return
		}
	}
}

// listenRecovering consumes changes. It returns false when ctx ends or the
// channel closes, and true after reporting a panic that escaped a set's
// recovery, for the caller to resume.
func (l *Listeners) listenRecovering(
	ctx context.Context,
	changes <-chan *core.ChangeSet,
	discoverer *eventbased.EventBasedCephDiscoverer,
	converter changeSetConverter,
	queueProcessor *QueueProcessor,
) (resume bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			// Logged with its stack and counted in
			// cefiro_storage_agent_panics_total{component="reporting",operation="listenAndReportChanges"}
			// (a nil handler too).
			l.errorHandler.HandlePanic(ctx, recovered, "reporting", "listenAndReportChanges")
			resume = ctx.Err() == nil
		}
	}()
	for {
		select {
		case <-ctx.Done():
			l.logger.Debug("Context cancelled, stopping K8s resource reporting")
			return false
		case changeSet, ok := <-changes:
			if !ok {
				l.logger.Info("Discoverer changes channel closed")
				return false
			}

			l.reportChange(ctx, changeSet, converter, queueProcessor, discoverer.TriggerFullScan)
		}
	}
}

// reportingQueueTimeout is how long the listener waits for room in the
// reporting queue. A set the full scan emits (a data batch, the trailer, or
// the capacity census each scan sends first) has no timeout of its own: while
// the listener waits, the discoverer cannot emit the scan's next set, so the
// scan's budget (discovery.full_scan_timeout) bounds the scan, and giving up
// here would lose the set the discovery hop just waited for (scan-cycle
// criterion 21). The wait for a set the listener already holds is bounded by
// the send worker's progress, the queue byte budget and the reporting run,
// not by that scan's budget. Every other set keeps enqueueTimeout.
func reportingQueueTimeout(scanType string) time.Duration {
	if scanType == agentwire.ScanFull || scanType == agentwire.ScanCapacity {
		return 0
	}
	return enqueueTimeout
}

// repairedByRescan reports whether a set lost at the listener needs a full
// scan to repair it: a watch event or the echo of an agent write, of a kind a
// full scan or a watch produces. Resumed watches never re-list, so nothing
// else would correct the row before the next periodic scan (scan-cycle
// criterion 22). A Kubernetes Events timeline batch (ScanType "event", kind
// KubernetesEvent) is not: no scan re-emits it, so a dropped one is lost. A
// lost full-scan batch poisons its own scan instead, and RADOS sets do not
// come through the listener.
func repairedByRescan(changeSet *core.ChangeSet) bool {
	if scanType := changeSet.Metadata.ScanType; scanType != agentwire.ScanEvent && scanType != agentwire.ScanCommand {
		return false
	}
	for _, changes := range [][]core.ResourceChange{changeSet.Added, changeSet.Updated, changeSet.Deleted} {
		for _, change := range changes {
			spec, ok := agentwire.LookupKind(change.Identifier.Kind)
			if ok && spec.Sources&(agentwire.SourceFullScan|agentwire.SourceWatch) != 0 {
				return true
			}
		}
	}
	return false
}

func (l *Listeners) reportChange(ctx context.Context, changeSet *core.ChangeSet, converter changeSetConverter, queueProcessor *QueueProcessor, rescan func()) {
	if changeSet == nil {
		return
	}
	// A full-scan batch holds its bytes of the discoverer's budget until the
	// listener no longer keeps it: queued (its proto is then the reporting
	// queue's, under that queue's own byte budget), dropped, or lost to a
	// panic. While the listener waits at the reporting queue, the scan
	// cannot hand on more than the budget (scan-cycle criterion 16).
	defer changeSet.Release()
	dropped := func() {
		if rescan != nil && repairedByRescan(changeSet) {
			rescan() // coalesced and spaced by the discoverer's min gap
		}
	}
	poison := func() {
		queueProcessor.markCycleBroken(&v1.ChangeSet{Metadata: protoMetadata(changeSet.Metadata)}) // only this scan
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			// Poison first: if anything after it panics too, the listener
			// resumes (listenRecovering) and must not forward the trailer of
			// a scan whose batch this was.
			poison()
			l.errorHandler.HandlePanic(ctx, recovered, "reporting", "listenAndReportChanges")
			metrics.CountDrop(metrics.DropReporting, "conversion_panic")
			l.logger.Error("Panic handling resource batch; dropping it and keeping the listener", "scan_type", changeSet.Metadata.ScanType)
			dropped()
		}
	}()

	protoChangeSet, err := converter.ConvertToProtoChangeSet(changeSet)
	switch {
	case err == nil:
	case errors.Is(err, ErrEmptyAfterConversion):
		// Enqueueing the now-empty batch would leave this cycle's
		// TotalBatches count short (see ErrEmptyAfterConversion).
		// Drop it and break the cycle so its completion trailer is
		// discarded too and the next full scan starts clean.
		l.logger.Error("All resources in changeset were unconvertible; dropping the batch and breaking the scan cycle",
			"error", err,
			"scan_type", changeSet.Metadata.ScanType)
		metrics.CountDrop(metrics.DropReporting, "unconvertible")
		queueProcessor.markCycleBroken(protoChangeSet)
		dropped()
		return
	case errors.Is(err, ErrPartialConversion):
		// Ship what converted (safe upserts) but break the cycle: the API
		// would otherwise count this batch, match the trailer, and delete
		// the skipped resources as stale. See ErrPartialConversion.
		l.logger.Error("Some resources in changeset were unconvertible; shipping the rest and breaking the scan cycle",
			"error", err,
			"scan_type", changeSet.Metadata.ScanType)
		queueProcessor.markCycleBroken(protoChangeSet)
	default:
		l.logger.Error("Error converting changes to proto", "error", err)
		poison()
		dropped()
		return
	}

	var scanStart time.Time
	if len(protoChangeSet.GetMetadata().GetKindAvailability().GetCollectionMembershipV1()) > 0 {
		scanStart = changeSet.Metadata.ScanTime
	}
	if err := queueProcessor.EnqueueObservation(ctx, protoChangeSet, scanStart, reportingQueueTimeout(changeSet.Metadata.ScanType)); err != nil {
		l.logger.Warn("Failed to enqueue changes; dropping", "error", err, "scan_type", changeSet.Metadata.ScanType)
		dropped()
	}
}

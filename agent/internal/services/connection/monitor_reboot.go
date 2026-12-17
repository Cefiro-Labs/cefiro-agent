package connection

import (
	"context"
	"fmt"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
)

// monitorLoop is the main monitoring loop, until ctx (the run's, which Stop
// cancels) ends. Each health check gets ctx.
func (cm *ConnectionMonitor) monitorLoop(ctx context.Context) {
	ticker := time.NewTicker(cm.checkInterval)
	defer ticker.Stop()

	cm.logger.Info("Connection monitor loop started")

	for {
		select {
		case <-ctx.Done():
			cm.logger.Info("Connection monitor loop stopped")
			return
		case <-ticker.C:
			// select picks randomly among ready cases, so a tick queued while
			// the previous check ran can win over a Stop that landed meanwhile.
			// No new check may start once stopped: StopContext waits for this
			// loop to drain, and each extra check would only stretch that wait.
			if ctx.Err() != nil {
				cm.logger.Info("Connection monitor loop stopped")
				return
			}
			cm.safeHealthCheck(ctx)
		}
	}
}

// safeHealthCheck runs one check and recovers its panic, so one bad tick is
// recorded and the watchdog keeps running. Recovering around the whole loop
// ended it on the first panic while the monitor still reported running.
func (cm *ConnectionMonitor) safeHealthCheck(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			// HandlePanic logs and counts it (a nil handler too); the watchdog
			// continues.
			cm.errorHandler.HandlePanic(ctx, r, "connection_monitor", "health_check")
		}
	}()
	cm.performHealthCheck(ctx)
}

// performHealthCheck performs a health check of the connections. ctx is the
// monitor loop's: once Stop cancelled it, the check requests no reboot.
func (cm *ConnectionMonitor) performHealthCheck(ctx context.Context) {
	cm.servicesMu.RLock()
	csSvc := cm.commandStreamService
	rcSvc := cm.eventReportingService
	cm.servicesMu.RUnlock()

	cm.observeStreams(ctx, csSvc, rcSvc)

	// Snapshot the just-updated state of both connections
	cmd, report := cm.commandStream.snapshot(), cm.reportChanges.snapshot()

	// Determine whether we need an ordered reboot, and which streams decide it
	reason, needsReboot := cm.rebootDecision(cmd, report)

	// A tick already in flight when Stop() lands must not still restart the
	// pod: Stop runs during Shutdown, where a requested restart outranks the
	// signal (classifyExit), so a reboot fired here would turn a SIGTERM exit 0
	// into exit 3. The reboot callback takes no context, so nothing
	// downstream would notice the cancellation on its own.
	if needsReboot && ctx.Err() != nil {
		cm.logger.Info("Skipping ordered reboot: the connection monitor was stopped mid-check")
		return
	}

	cm.handleHealthCheckResult(ctx, reason, needsReboot, cmd, report)
}

// observeStreams is the one writer of the monitor's stream states, once per
// health check. A stream is up when its service reports it healthy and its
// reconnector has had it up for 30 s since its last reopen (DownSince is
// zero), the rule the reconnector paces its reopens by: a stream that keeps
// reopening and dropping is down at every check, so the failure count is the
// number of consecutive checks that found it down.
func (cm *ConnectionMonitor) observeStreams(ctx context.Context, commandService CommandStreamHealth, reportService ReportStreamHealth) {
	if commandService != nil {
		downSince := commandService.DownSince()
		cm.observeCommandStream(ctx, commandService.IsHealthy() && downSince.IsZero(), downSince)
	}
	if reportService != nil {
		downSince := reportService.DownSince()
		cm.observeReportChanges(ctx, reportService.IsTransportHealthy() && downSince.IsZero(), downSince)
	}
}

func (cm *ConnectionMonitor) handleHealthCheckResult(ctx context.Context, reason rebootReason, needsReboot bool, cmd, report streamSnapshot) {
	metricResult := "passed"
	if needsReboot {
		detail := reason.detail(cmd, report)
		cm.logger.Warn("Connection health check indicates need for ordered reboot", "reason", detail, "command_stream_connected", cmd.connected, "command_stream_failures", cmd.failures, "report_changes_connected", report.connected, "report_changes_failures", report.failures)
		cm.triggerOrderedReboot(ctx, reason, detail)
		metricResult = "reboot_needed"
	} else {
		cm.logger.Debug("Connection health check passed", "command_stream_connected", cmd.connected, "report_changes_connected", report.connected)
	}
	if cm.metrics != nil {
		cm.metrics.RecordConnectionMonitorHealthCheck(ctx, metricResult)
	}
}

// streamSnapshot is one stream's state as a health check read it.
type streamSnapshot struct {
	connected   bool
	failures    int
	lastFailure time.Time
}

// rebootReason names the streams whose failure decided an ordered reboot.
type rebootReason int

const (
	bothStreamsDown rebootReason = iota + 1
	commandStreamDown
	reportChangesDown
)

var rebootLabels = [...]string{
	bothStreamsDown:   "both_streams_down",
	commandStreamDown: "command_stream_down",
	reportChangesDown: "report_changes_down",
}

// Label is the reboot-trigger metric label: three values whatever the
// failure counts, which belong in the log.
func (r rebootReason) Label() string { return rebootLabels[r] }

// detail is the reason the log and the restart carry, with the deciding
// streams' failure counts.
func (r rebootReason) detail(cmd, report streamSnapshot) string {
	switch r {
	case bothStreamsDown:
		return fmt.Sprintf("both connections failed (CommandStream: %d failures, ReportChanges: %d failures)", cmd.failures, report.failures)
	case commandStreamDown:
		return fmt.Sprintf("CommandStream connection failed (%d failures)", cmd.failures)
	default:
		return fmt.Sprintf("ReportChanges connection failed (%d failures)", report.failures)
	}
}

// rebootDecision decides whether an ordered reboot is due and, when it is,
// which streams' failure decided it; the reason means nothing otherwise.
func (cm *ConnectionMonitor) rebootDecision(cmd, report streamSnapshot) (rebootReason, bool) {
	// Exclude each external failure independently from the restart decision.
	// Health/readiness remain down; the existing retry owner keeps recovering.
	// A stream excluded here does not decide the reboot, so the reason never
	// names it either. This is the one rule for 'a restart cannot fix it', an
	// identity conflict (AlreadyExists) included: a pod restart cannot free an
	// identity another live instance holds, and each restart would erase the
	// log line that names the duplicate.
	cm.servicesMu.RLock()
	commandService, reportService := cm.commandStreamService, cm.eventReportingService
	cm.servicesMu.RUnlock()
	cmdDown := !cmd.connected && !externalRecovery(commandService)
	reportDown := !report.connected && !externalRecovery(reportService)

	// If both connections are working, no reboot is needed
	if !cmdDown && !reportDown {
		return 0, false
	}

	now := time.Now()

	// Exactly one connection is failing: gate on the FAILING connection's own
	// failure count and last-failure time, just like the both-down branch: a
	// transient outage its reconnect loop is already retrying must not trigger
	// a full reboot on every failing tick. Using the healthy connection's stale
	// LastFailure here would either block or fire the reboot on the wrong
	// signal.
	if !reportDown {
		return commandStreamDown, cmd.failures >= cm.failureThreshold && now.Sub(cmd.lastFailure) >= cm.rebootDelay
	}
	if !cmdDown {
		return reportChangesDown, report.failures >= cm.failureThreshold && now.Sub(report.lastFailure) >= cm.rebootDelay
	}

	// Both connections are failing: exceed threshold and clear the cooldown,
	// measured from the most recent of the two failures.
	timeSinceLastFailure := now.Sub(cmd.lastFailure)
	if report.lastFailure.After(cmd.lastFailure) {
		timeSinceLastFailure = now.Sub(report.lastFailure)
	}
	bothExceedThreshold := cmd.failures >= cm.failureThreshold && report.failures >= cm.failureThreshold
	return bothStreamsDown, bothExceedThreshold && timeSinceLastFailure >= cm.rebootDelay
}

// triggerOrderedReboot asks for an ordered restart: reason is the metric
// label, detail what the log and the restart say. The callback only records
// the request (see SetRebootCallback), so there is no outcome to wait for.
func (cm *ConnectionMonitor) triggerOrderedReboot(ctx context.Context, reason rebootReason, detail string) {
	cm.rebootMu.RLock()
	callback := cm.rebootCallback
	cm.rebootMu.RUnlock()

	if callback == nil {
		if cm.logger != nil {
			cm.logger.Error("No reboot callback configured, cannot perform ordered reboot", "reason", detail)
		}
		return
	}

	if cm.logger != nil {
		cm.logger.Warn("Triggering ordered reboot", "reason", detail)
	}

	if cm.metrics != nil {
		cm.metrics.RecordConnectionMonitorRebootTrigger(ctx, reason.Label())
	}
	callback(detail)
}

// externalRecovery reports whether the error that last took the stream down
// came from outside the process, which a restart cannot repair. A stream
// service not set has no such error.
func externalRecovery(service interface{ LastDownErr() error }) bool {
	return service != nil && errors.ExternalConnectionFailure(service.LastDownErr())
}

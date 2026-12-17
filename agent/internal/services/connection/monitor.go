package connection

import (
	"context"
	stderrors "errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
)

// The stream services the monitor reads, the only source of its stream
// states: each health check reads both, and nothing else writes them. Both
// report LastDownErr, the error that last took the stream down, so a failure
// from outside the process never decides a restart (agent-self-termination
// criterion 6), and DownSince, their reconnector's rule for "up" (a stream is
// down from its first drop until a reopen stayed up for 30 s). cmd/server
// passes the real services, so the compiler checks every method the monitor
// calls.
type (
	// CommandStreamHealth is the command stream as the monitor reads it:
	// IsHealthy is its live health, which IsRunning is not (that stays true
	// across reconnects).
	CommandStreamHealth interface {
		IsHealthy() bool
		LastDownErr() error
		DownSince() time.Time
	}
	// ReportStreamHealth is the report stream as the monitor reads it:
	// IsTransportHealthy counts a dead reader as down and leaves out delivery
	// failures (a stalled receipt, an oversized resource) that a restart
	// cannot repair.
	ReportStreamHealth interface {
		IsTransportHealthy() bool
		LastDownErr() error
		DownSince() time.Time
	}
)

// ConnectionState is one stream as the monitor's health checks saw it.
// FailureCount counts the consecutive checks that found it down; LastFailure
// is when it went down: its reconnector's DownSince, or the first check that
// found it down.
type ConnectionState struct {
	Name         string
	Connected    bool
	LastCheck    time.Time // when a health check last observed the stream
	FailureCount int
	LastFailure  time.Time
	// observed is set by the first update. Until then Connected=false means
	// "not seen yet", not "down": the first observation is neither a failure
	// nor a state change.
	observed bool

	mu sync.RWMutex
}

// snapshot reads the state a health check decides on.
func (s *ConnectionState) snapshot() streamSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return streamSnapshot{connected: s.Connected, failures: s.FailureCount, lastFailure: s.LastFailure}
}

// ConnectionMonitor monitors the state of the agent's connections and triggers
// an ordered reboot when either connection stays failed past the failure
// threshold and reboot delay (see rebootDecision for the per-branch gates)
type ConnectionMonitor struct {
	logger       *slog.Logger
	errorHandler *errors.ErrorHandler
	metrics      *metrics.Collector

	// Connection states
	commandStream *ConnectionState
	reportChanges *ConnectionState

	// Lifecycle control. The monitor is single-use: Start runs its loop once
	// in runner and Stop ends it for good; a restart goes through process
	// exit. A Stop whose context expires first returns early; a repeated
	// Stop joins the same loop.
	lifecycleMu sync.Mutex
	started     bool
	stopped     bool // set by Stop; a later Start returns errMonitorStopped
	runner      background.Runner

	// Monitoring configuration
	checkInterval    time.Duration
	failureThreshold int
	rebootDelay      time.Duration

	// Callback for ordered reboot
	rebootCallback func(reason string)
	rebootMu       sync.RWMutex

	// The stream services each health check reads (SetServices).
	commandStreamService  CommandStreamHealth
	eventReportingService ReportStreamHealth
	servicesMu            sync.RWMutex
}

// NewConnectionMonitor creates a new connection monitor from its validated
// configuration section (when enabled: interval >= 5s, threshold >= 1, and a
// cooldown the configuration resolved to its declared default if 0). Call
// Start(parentCtx) to start it.
func NewConnectionMonitor(
	logger *slog.Logger,
	cmConfig config.ConnectionMonitorConfig,
	errorHandler *errors.ErrorHandler,
	metrics *metrics.Collector,
) *ConnectionMonitor {
	return &ConnectionMonitor{
		logger:       logger.With("component", "connection_monitor"),
		errorHandler: errorHandler,
		metrics:      metrics,

		commandStream: &ConnectionState{
			Name: "CommandStream",
		},
		reportChanges: &ConnectionState{
			Name: "ReportChanges",
		},

		checkInterval:    cmConfig.HealthCheckInterval,
		failureThreshold: cmConfig.FailureThreshold,
		rebootDelay:      cmConfig.RebootCooldownPeriod,
	}
}

// errMonitorStopped refuses a Start after Stop.
var errMonitorStopped = stderrors.New("connection monitor stopped; it cannot be restarted")

// Start starts the connection monitor once. Its loop runs on a child of
// parentCtx; cancelling it (e.g. on SIGTERM) stops the loop. A repeated Start
// while it runs is a no-op; a Start after Stop returns an error.
func (cm *ConnectionMonitor) Start(parentCtx context.Context) error {
	cm.lifecycleMu.Lock()
	defer cm.lifecycleMu.Unlock()

	if cm.stopped {
		return errMonitorStopped
	}
	if cm.started {
		return nil
	}
	if err := cm.runner.Start(parentCtx, func(ctx context.Context) error {
		cm.monitorLoop(ctx)
		return nil
	}); err != nil {
		return err
	}
	cm.started = true
	cm.logger.Info("Starting connection monitor",
		"check_interval", cm.checkInterval,
		"failure_threshold", cm.failureThreshold,
		"reboot_delay", cm.rebootDelay)
	return nil
}

// StopContext stops the monitor and waits, within ctx, for its loop, an
// in-flight health check or callback included. A repeated Stop joins the same
// loop; a Stop before Start returns nil.
func (cm *ConnectionMonitor) StopContext(ctx context.Context) error {
	cm.lifecycleMu.Lock()
	cm.stopped = true
	cm.lifecycleMu.Unlock()
	if err := cm.runner.Stop(ctx); err != nil {
		return fmt.Errorf("drain connection monitor: %w", err)
	}
	return nil
}

// SetRebootCallback configures the callback for ordered reboot. It runs on the
// monitor goroutine, which Shutdown waits for when it stops the monitor, so it
// must not block: it records the restart request and returns.
func (cm *ConnectionMonitor) SetRebootCallback(callback func(reason string)) {
	cm.rebootMu.Lock()
	defer cm.rebootMu.Unlock()
	cm.rebootCallback = callback
}

// SetServices configures the stream services the health checks read; a nil
// one is not read. NewAgent calls it before the monitor starts.
func (cm *ConnectionMonitor) SetServices(commandStream CommandStreamHealth, eventReporting ReportStreamHealth) {
	cm.servicesMu.Lock()
	defer cm.servicesMu.Unlock()
	cm.commandStreamService = commandStream
	cm.eventReportingService = eventReporting
}

// observeCommandStream and observeReportChanges record one health check's
// view of a stream: up, or down since downSince (zero when its reconnector
// has not seen it go down). Only the health check calls them.
func (cm *ConnectionMonitor) observeCommandStream(ctx context.Context, up bool, downSince time.Time) {
	cm.observe(ctx, cm.commandStream, "command_stream", up, downSince)
}

func (cm *ConnectionMonitor) observeReportChanges(ctx context.Context, up bool, downSince time.Time) {
	cm.observe(ctx, cm.reportChanges, "report_changes", up, downSince)
}

// observe applies one check's view of a single stream, logging the
// transition and recording metrics. cs.Name (e.g. "CommandStream") drives the
// log messages and metricLabel (e.g. "command_stream") the metric series.
func (cm *ConnectionMonitor) observe(ctx context.Context, cs *ConnectionState, metricLabel string, connected bool, downSince time.Time) {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	first := !cs.observed
	cs.observed = true
	wasConnected := cs.Connected
	previousFailureCount := cs.FailureCount
	// Snapshot before overwriting so the connection-lost branch can report how long
	// it had been since the previous check (otherwise it reads back ~0s).
	prevCheck := cs.LastCheck
	cs.Connected = connected
	cs.LastCheck = time.Now()

	switch {
	case first:
		cm.recordFirstObservation(cs)
	case connected:
		cm.recordConnectedState(cs, wasConnected, previousFailureCount)
	default:
		cm.recordDisconnectedState(cs, wasConnected, prevCheck, downSince)
	}

	// The state changes counted are the ones the checks see, between a
	// stably up stream and a down one (OD-S4).
	if cm.metrics != nil {
		if !first && wasConnected != connected {
			cm.metrics.RecordConnectionStateChange(ctx)
		}
		cm.metrics.RecordConnectionMonitorServiceState(ctx, metricLabel, connected)
		cm.metrics.RecordConnectionMonitorFailureCount(ctx, metricLabel, int64(cs.FailureCount))
	}
}

// recordFirstObservation logs a stream's first state without counting it: a
// stream not up yet at start has not failed, and one up has not recovered.
func (cm *ConnectionMonitor) recordFirstObservation(state *ConnectionState) {
	if state.Connected {
		cm.logger.Info(state.Name+" connection established", "last_check", state.LastCheck.Format(time.RFC3339))
		return
	}
	cm.logger.Debug(state.Name + " not connected yet")
}

func (cm *ConnectionMonitor) recordConnectedState(state *ConnectionState, wasConnected bool, previousFailures int) {
	state.FailureCount = 0
	if wasConnected {
		cm.logger.Debug(state.Name+" connection state updated (still connected)", "last_check", state.LastCheck.Format(time.RFC3339))
		return
	}
	attrs := []any{"previous_failure_count", previousFailures, "last_check", state.LastCheck.Format(time.RFC3339)}
	// Without a recorded failure (the stream was first seen down, which
	// counts none) there is no downtime to report; time.Since(time.Time{})
	// saturates at about 292 years.
	if !state.LastFailure.IsZero() {
		attrs = append(attrs, "downtime_duration", time.Since(state.LastFailure).String())
	}
	cm.logger.Info(state.Name+" connection restored", attrs...)
}

// recordDisconnectedState counts one more check that found the stream down.
// A new down period starts at downSince, when the stream's reconnector saw it
// go down, or at this check when it did not; a stream that keeps reopening
// and dropping stays in one period, so the reboot cooldown runs from its
// first drop.
func (cm *ConnectionMonitor) recordDisconnectedState(state *ConnectionState, wasConnected bool, previousCheck, downSince time.Time) {
	state.FailureCount++
	if wasConnected || state.LastFailure.IsZero() {
		now := time.Now()
		if downSince.IsZero() || downSince.After(now) {
			downSince = now
		}
		state.LastFailure = downSince
	}
	if wasConnected {
		cm.logger.Warn(state.Name+" connection lost", "failure_count", state.FailureCount, "last_failure", state.LastFailure.Format(time.RFC3339), "time_since_last_check", time.Since(previousCheck).String())
		return
	}
	cm.logger.Warn(state.Name+" connection failure (already disconnected)", "failure_count", state.FailureCount, "last_failure", state.LastFailure.Format(time.RFC3339), "time_since_last_failure", time.Since(state.LastFailure).String())
}

package commandstream

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// HeartbeatManager sends the periodic heartbeat on the command stream.
type HeartbeatManager struct {
	logger            *slog.Logger
	errorHandler      *agenterrors.ErrorHandler
	metrics           *metrics.Collector
	run               *runContext // the service's run context (Service.Start sets it)
	heartbeatInterval time.Duration
	streamManager     heartbeatSender

	// mu guards the running loop: cancel stops it, loop identifies it so a
	// launch the lifecycle refused releases only its own claim.
	mu     sync.Mutex
	cancel context.CancelFunc
	loop   *struct{}

	// wg counts the heartbeat goroutine so Service.StopContext can wait for it
	// (bounded). nil outside a Service.
	wg *background.Group
}

// heartbeatSender is what the heartbeat loop needs from the StreamManager; a
// test supplies a fake.
type heartbeatSender interface {
	SendResult(result *v1.CommandResult) error
	// NotifySendFailure hands recovery to the stream's reconnector when the send
	// side is wedged. Nothing on the receive side can detect that case.
	NotifySendFailure(err error)
}

// NewHeartbeatManager creates a new heartbeat manager
func NewHeartbeatManager(
	logger *slog.Logger,
	errorHandler *agenterrors.ErrorHandler,
	metrics *metrics.Collector,
	run *runContext,
	heartbeatInterval time.Duration,
) *HeartbeatManager {
	return &HeartbeatManager{
		logger:            logger.With("component", "heartbeat_manager"),
		errorHandler:      errorHandler,
		metrics:           metrics,
		run:               run,
		heartbeatInterval: heartbeatInterval,
	}
}

// SetStreamManager sets the stream manager for sending heartbeats. NewService
// always sets it before Start.
func (hm *HeartbeatManager) SetStreamManager(sm heartbeatSender) {
	hm.streamManager = sm
}

// Start begins sending periodic heartbeats, once: a second Start while the
// loop runs does nothing.
func (hm *HeartbeatManager) Start() {
	hm.mu.Lock()
	if hm.cancel != nil {
		hm.mu.Unlock()
		hm.logger.Warn("Heartbeat manager already started")
		return
	}
	ctx, cancel := context.WithCancel(hm.run.get())
	loop := &struct{}{}
	hm.cancel, hm.loop = cancel, loop
	hm.mu.Unlock()

	if !goTracked(hm.wg, func() { hm.sendHeartbeats(ctx) }) {
		cancel()
		hm.mu.Lock()
		if hm.loop == loop {
			hm.cancel, hm.loop = nil, nil
		}
		hm.mu.Unlock()
	}
}

// Stop stops sending periodic heartbeats
func (hm *HeartbeatManager) Stop() {
	hm.mu.Lock()
	defer hm.mu.Unlock()

	if hm.cancel != nil {
		hm.cancel()
		hm.cancel, hm.loop = nil, nil
		hm.logger.Info("Heartbeat manager stopped")
	}
}

// sendHeartbeats sends a heartbeat every interval until ctx ends. Nothing else
// restarts this goroutine, so a tick that panics is recovered, logged and
// counted by background.Every and the next tick sends on the usual cadence:
// heartbeats do not stop for the life of the process.
func (hm *HeartbeatManager) sendHeartbeats(ctx context.Context) {
	hm.logger.Info("Started periodic heartbeat sender")
	consecutiveFailures := 0
	background.Every(ctx, hm.heartbeatInterval, false, hm.logger, "heartbeat_manager", "heartbeat_panic", func(ctx context.Context) {
		consecutiveFailures = hm.sendHeartbeat(ctx, consecutiveFailures)
	})
	hm.logger.Info("Heartbeat sender cancelled")
}

func (hm *HeartbeatManager) sendHeartbeat(ctx context.Context, consecutiveFailures int) int {
	heartbeat := &v1.CommandResult{CommandId: CommandIDHeartbeat, Payload: &v1.CommandResult_Heartbeat{Heartbeat: &v1.Heartbeat{Timestamp: time.Now().Unix()}}}
	if err := hm.streamManager.SendResult(heartbeat); err != nil {
		return hm.recordHeartbeatFailure(ctx, err, consecutiveFailures+1)
	}
	if consecutiveFailures > 0 {
		hm.logger.Info("Heartbeat successful after failures", "previous_failures", consecutiveFailures)
	}
	hm.logger.Debug("Periodic heartbeat sent successfully", "heartbeat_timestamp", heartbeat.GetHeartbeat().Timestamp)
	if hm.metrics != nil {
		hm.metrics.RecordHeartbeat(ctx)
	}
	return 0
}

func (hm *HeartbeatManager) recordHeartbeatFailure(ctx context.Context, err error, failures int) int {
	hm.errorHandler.HandleError(ctx, fmt.Errorf("periodic heartbeat (consecutive failures: %d): %w", failures, err), agenterrors.SeverityMedium, agenterrors.ErrorTypeNetwork, "heartbeat_manager", "heartbeat_send")
	if hm.metrics != nil {
		hm.metrics.RecordHeartbeatFailure(ctx)
	}
	if failures < MaxConsecutiveHeartbeatFailures {
		return failures
	}
	// The stream manager decides whether this is a wedged send (and logs the
	// forced reconnection) or an outage its reconnect loop already owns.
	hm.logger.Warn("Consecutive heartbeat send failures; reporting them to the stream manager", "consecutive_failures", failures, "max_failures", MaxConsecutiveHeartbeatFailures)
	hm.streamManager.NotifySendFailure(err)
	return 0
}

package commandstream

import (
	"context"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The transport can remain READY while the server handler stops making
// progress. This watchdog belongs to the reader generation and hands recovery
// to the existing single reconnect owner; it never restarts the process.
func (sm *StreamManager) watchReceiveProgress(ctx context.Context, generation uint64) {
	opened := time.Now()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if sm.recoverSilentGeneration(ctx, generation, opened) {
				return
			}
		}
	}
}

// receiveProgressLimit is how long an accepted command stream may go without
// receiving anything before it counts as silent, for readiness
// (IsStreamHealthy) and the receive watchdog alike: 3 × heartbeat_interval,
// floored at 90 s. Receive progress is driven by the server's fixed 30 s ping
// (lastServerMessage refreshes only on Recv), so a short heartbeat
// interval must not flag a healthy stream as dead between pings.
func (sm *StreamManager) receiveProgressLimit() time.Duration {
	return max(90*time.Second, sm.heartbeatInterval*MaxHeartbeatAgeMultiplier)
}

func (sm *StreamManager) recoverSilentGeneration(ctx context.Context, generation uint64, opened time.Time) bool {
	if !sm.generationLive(ctx, generation) || sm.mgr.Ending() {
		return true
	}
	if sm.reconnector.IsReconnecting() {
		return false
	}
	sm.serverMessageMu.RLock()
	defer sm.serverMessageMu.RUnlock()
	last, limit := opened, 45*time.Second
	reason := "command stream acceptance timed out"
	accepted := sm.lastServerMessageGeneration == generation && !sm.lastServerMessage.IsZero()
	if accepted {
		last = sm.lastServerMessage
		limit = sm.receiveProgressLimit()
		reason = "command stream receive progress timed out"
	}
	if time.Since(last) < limit {
		return false
	}
	// Expected rejections already belong to the reader/reconnector. Only an
	// installed generation with no progress reaches this timeout
	// (agent-connection.md, Error classification). An opening the API has not
	// answered waits on the API's own work (authentication, lease,
	// registration), which an agent restart cannot speed up and which every
	// agent would hit at once: it stays a remote failure, like the report
	// stream's negotiation. A stall on a stream the API already accepted is
	// the agent's own detection, so the connection monitor may restart for it.
	err := status.Error(codes.DeadlineExceeded, reason)
	if accepted {
		err = agenterrors.LocalFailure(err)
	}
	sm.logger.Warn(reason, "generation", generation, "idle_for", time.Since(last))
	sm.handleReceiveError(ctx, true, err)
	return true
}

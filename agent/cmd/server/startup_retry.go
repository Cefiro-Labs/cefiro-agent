package main

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"context"
	"log/slog"
	"time"
)

// reconnectPolicy paces the startup retry and the API redial, from one place:
// steps grow from reconnect_delay by retry_backoff_multiplier up to
// max_reconnect_delay (agent-connection criterion 10), and each wait is
// jittered into the last quarter of its step (criterion 11).
func reconnectPolicy(cfg *config.Config) retry.Policy {
	return retry.Policy{
		Backoff: retry.Backoff{Initial: cfg.ReconnectDelay, Max: cfg.MaxReconnectDelay, Multiplier: cfg.RetryBackoffMultiplier},
		Jitter:  retry.JitterDelay,
	}
}

// retryStartup runs check, once per startup attempt, until it succeeds, ctx
// ends (ctx.Err()) or it fails with an error that is not transient (returned
// as is). The process owner retains OAuth state and retries remote outages
// without a pod restart. It builds reconnectPolicy(cfg) itself, the policy of
// the API redial loop, so no caller can hand it another backoff or jitter:
// every wait is in (0, max_reconnect_delay] unless the server asks for longer
// (Retry-After). Each transient failure is logged once, here.
func retryStartup(ctx context.Context, logger *slog.Logger, cfg *config.Config, check func(context.Context) error) error {
	policy := reconnectPolicy(cfg)
	policy.Retryable = agenterrors.IsTransient
	policy.OnRetry = func(attempt int, err error, wait time.Duration) {
		logger.Warn("Startup dependency unavailable; retrying without restarting", "attempt", attempt, "error", err, "retry_in", wait)
	}
	return retry.Do(ctx, policy, check)
}

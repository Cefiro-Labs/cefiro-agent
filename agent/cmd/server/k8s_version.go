package main

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
)

const (
	// kubernetesVersionProbeTimeout bounds one GET /version; the raw discovery
	// call ignores context (see k8s.ServerVersionWithin).
	kubernetesVersionProbeTimeout = 10 * time.Second
	// kubernetesVersionRetryInterval re-probes while the version is unknown.
	kubernetesVersionRetryInterval = time.Minute
	// kubernetesVersionRefreshInterval picks up a cluster upgrade.
	kubernetesVersionRefreshInterval = 10 * time.Minute
)

// probeKubernetesVersion returns the API server's GitVersion, or "" when it
// cannot be read. The command stream reports the value at every stream open
// and the API keeps the version it stored when the report is empty, so a
// failed probe must never produce a placeholder such as "unknown".
func probeKubernetesVersion(ctx context.Context, client k8s.DiscoveryProvider, timeout time.Duration) (string, error) {
	info, err := k8s.ServerVersionWithin(ctx, client, timeout)
	if err != nil {
		return "", err
	}
	return info.GitVersion, nil
}

// kubernetesVersionRefresher keeps the Kubernetes version the command stream
// reports current: it retries every minute while the version is unknown and
// refreshes it every 10 minutes once known. A failed probe keeps the last
// known value. The new value travels at the next stream open (every
// reconnect, including the ones after an API restart).
type kubernetesVersionRefresher struct {
	logger          *slog.Logger
	client          k8s.DiscoveryProvider
	report          func(version string)
	timeout         time.Duration
	retryInterval   time.Duration
	refreshInterval time.Duration

	mu      sync.Mutex
	current string
}

func newKubernetesVersionRefresher(logger *slog.Logger, client k8s.DiscoveryProvider, initial string, report func(string)) *kubernetesVersionRefresher {
	return &kubernetesVersionRefresher{
		logger: logger, client: client, report: report, current: initial,
		timeout: kubernetesVersionProbeTimeout, retryInterval: kubernetesVersionRetryInterval, refreshInterval: kubernetesVersionRefreshInterval,
	}
}

// Current returns the last known version, "" while unknown.
func (r *kubernetesVersionRefresher) Current() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.current
}

// run is the refresh loop, until ctx ends; the agent runs it as a lifecycle
// loop component.
func (r *kubernetesVersionRefresher) run(ctx context.Context) error {
	for {
		interval := r.refreshInterval
		if r.Current() == "" {
			interval = r.retryInterval
		}
		if !retry.Sleep(ctx, interval) {
			return nil
		}
		version, err := probeKubernetesVersion(ctx, r.client, r.timeout)
		if err != nil || version == "" {
			if ctx.Err() == nil {
				r.logger.Debug("Kubernetes version probe failed; keeping the last known value", "error", err, "k8s_version", r.Current())
			}
			continue
		}
		r.mu.Lock()
		changed := version != r.current
		r.current = version
		r.mu.Unlock()
		if changed {
			r.logger.Info("Detected Kubernetes version", "k8s_version", version)
			r.report(version)
		}
	}
}

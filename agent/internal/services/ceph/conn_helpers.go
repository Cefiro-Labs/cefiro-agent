package ceph

import (
	"context"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
)

// managerDependencies are fixed when a manager is constructed. Each manager owns
// its timing policy, so independent instances and
// their tests never share mutable overrides.
type managerDependencies struct {
	sleep          func(context.Context, time.Duration) bool
	initialBackoff time.Duration
	maxBackoff     time.Duration
	// jitter spreads one reconnect wait; retry.JitterDelay in production.
	jitter       func(time.Duration) time.Duration
	notifyDelays []time.Duration
}

func newManagerDependencies() *managerDependencies {
	return &managerDependencies{
		sleep:          retry.Sleep,
		initialBackoff: 2 * time.Second,
		maxBackoff:     60 * time.Second,
		jitter:         retry.JitterDelay,
		notifyDelays:   []time.Duration{3 * time.Second, 10 * time.Second, 30 * time.Second},
	}
}

func (m *CephConnManager) sleepOrExit(ctx context.Context, d time.Duration) {
	m.dependencies.sleep(ctx, d)
}

// reconnectBackoff paces the CephCluster CRD wait and the watch loops
// (watchLoop): from initialBackoff, doubling up to maxBackoff (2 s to 60 s in
// production).
func (m *CephConnManager) reconnectBackoff() retry.Backoff {
	return retry.Backoff{Initial: m.dependencies.initialBackoff, Max: m.dependencies.maxBackoff, Multiplier: 2}
}

// backoffWait waits one reconnect step, jittered over the step's final
// quarter (retry.JitterDelay) so the agents of a fleet that lost the apiserver
// together do not reconnect in lockstep. Only the wait is jittered: the step
// itself still doubles from its unjittered value, and no wait exceeds it.
func (m *CephConnManager) backoffWait(ctx context.Context, step time.Duration) {
	if jitter := m.dependencies.jitter; jitter != nil {
		step = jitter(step)
	}
	m.sleepOrExit(ctx, step)
}

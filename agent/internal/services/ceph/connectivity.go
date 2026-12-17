package ceph

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
)

// The results of a connectivity reading: the `result` label of
// cefiro_storage_agent_ceph_connectivity_attempts_total.
const (
	connectivitySuccess  = "success"
	connectivityFailure  = "failure"
	connectivityNotReady = "not_ready"
)

// CephConnectivity holds the last connectivity reading of each monitored
// namespace (docs/specs/ceph-connection-and-collection.md, criterion 12). It
// opens no connection of its own: each collect records what it found on the
// collector's cached connection, and the automatic collector's periodic pass
// records the namespaces it cannot collect and drops the readings of those
// no longer monitored. A checker used to build, connect and close a fresh
// librados client per namespace every 30 s beside that cached connection,
// which already runs every collect's commands.
type CephConnectivity struct {
	namespaces interface{ Namespaces() []string }
	mc         *metrics.Collector

	mu sync.RWMutex
	// up is each namespace's last reading: true for success.
	up map[string]bool
}

func newCephConnectivity(namespaces interface{ Namespaces() []string }) *CephConnectivity {
	return &CephConnectivity{namespaces: namespaces, up: make(map[string]bool)}
}

// ConnectivitySnapshot summarises the latest Ceph connectivity results across
// all monitored namespaces.
type ConnectivitySnapshot struct {
	// Monitored is the number of namespaces with connection material available.
	Monitored int
	// Connected is the number of those namespaces whose last reading succeeded.
	Connected int
}

// Snapshot returns the latest connectivity summary. It is safe for concurrent
// use and is consumed by the agent's readiness health checker. Ceph
// connectivity is reported as a *degraded* (never unhealthy) signal so that an
// agent running on a cluster where Ceph is absent or still converging never
// gets stuck NotReady.
func (c *CephConnectivity) Snapshot() ConnectivitySnapshot {
	namespaces := c.namespaces.Namespaces()
	c.mu.RLock()
	defer c.mu.RUnlock()
	connected := 0
	for _, namespace := range namespaces {
		if c.up[namespace] {
			connected++
		}
	}
	return ConnectivitySnapshot{Monitored: len(namespaces), Connected: connected}
}

// record stores a reading of ns and its metrics; a success also observes
// rtt, the round trip of the collect's first command that answered. A
// reading whose caller went away is none, and a namespace that is not
// monitored gets none: a diagnostic collect of any other name adds no
// series.
func (c *CephConnectivity) record(ctx context.Context, ns, result string, rtt time.Duration) {
	if ctx.Err() != nil || !slices.Contains(c.namespaces.Namespaces(), ns) {
		return
	}
	up := result == connectivitySuccess
	c.mu.Lock()
	c.up[ns] = up
	c.mu.Unlock()
	if c.mc == nil {
		return
	}
	c.mc.RecordCephConnectivityAttempt(ctx, ns, result)
	c.mc.RecordCephConnectivityStatus(ctx, ns, up)
	if up {
		c.mc.RecordCephConnectivityLatency(ctx, ns, rtt.Seconds())
	}
}

// recordDial records the reading of a collect that got no connection:
// not_ready without usable material, none when the stopped collector refused
// it, failure for anything else (the dial failed, or its budget ran out).
func (c *CephConnectivity) recordDial(ctx context.Context, ns string, err error) {
	switch {
	case errors.Is(err, errCollectorClosed):
	case errors.Is(err, errNoConnMaterial):
		c.record(ctx, ns, connectivityNotReady, 0)
	default:
		c.record(ctx, ns, connectivityFailure, 0)
	}
}

// retain drops the readings and current-state series of every namespace not
// in namespaces, the monitored ones.
func (c *CephConnectivity) retain(namespaces []string) {
	c.mu.Lock()
	for ns := range c.up {
		if !slices.Contains(namespaces, ns) {
			delete(c.up, ns)
		}
	}
	c.mu.Unlock()
	if c.mc != nil {
		c.mc.RetainCephNamespaces(namespaces)
	}
}

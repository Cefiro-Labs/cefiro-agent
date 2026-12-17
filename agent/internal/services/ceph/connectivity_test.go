package ceph

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// connectivitySeries reads, for one namespace,
// cefiro_storage_agent_ceph_connectivity_attempts_total by result and the number of
// cefiro_storage_agent_ceph_connectivity_latency_seconds observations.
func connectivitySeries(t *testing.T, g *metricstest.Gatherer, namespace string) (attempts map[string]int64, latencies uint64) {
	t.Helper()
	attempts = map[string]int64{}
	for result, n := range g.By("cefiro_storage_agent_ceph_connectivity_attempts_total", "result", "namespace", namespace) {
		attempts[result] = int64(n)
	}
	latencies, _ = g.Histogram("cefiro_storage_agent_ceph_connectivity_latency_seconds", "namespace", namespace)
	return attempts, latencies
}

// reading returns the stored reading of ns and whether one is stored.
func reading(c *CephConnectivity, ns string) (up, recorded bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	up, recorded = c.up[ns]
	return up, recorded
}

func newReaderCollector(t *testing.T) (*metrics.Collector, *metricstest.Gatherer) {
	t.Helper()
	return metricstest.New(t)
}

// connectivityHarness is a collector over one monitored namespace whose
// factory builds a healthy client until next is set, and counts what it
// builds and connects.
type connectivityHarness struct {
	mgr       *CephConnManager
	collector *CephStateCollector
	reader    *metricstest.Gatherer
	next      atomic.Pointer[func(CephConnInfo) CephClient]
	last      *mockCephClient // the last healthy client built
	builds    atomic.Int32
	connects  atomic.Int32
}

func newConnectivityHarness(t *testing.T, ns string) *connectivityHarness {
	t.Helper()
	mc, reader := newReaderCollector(t)
	h := &connectivityHarness{reader: reader}
	deps := newTestDependencies()
	deps.clientFactory = func(ci CephConnInfo) CephClient {
		h.builds.Add(1)
		if next := h.next.Load(); next != nil {
			return (*next)(ci)
		}
		h.last = newMockCephClient(ci).withDefaultCollectResponses()
		return &countingClient{mockCephClient: h.last, connects: &h.connects, closes: new(atomic.Int32)}
	}
	h.mgr = mgrWithConnInfoDeps(deps, readyConnInfo(ns))
	h.collector = collectorFor(h.mgr, quietLogger(), time.Minute, WithConnectivityMetrics(mc))
	t.Cleanup(func() { _ = h.collector.CloseConnections(context.Background()) })
	return h
}

// rotate gives ns new material, so the next collect closes its cached
// connection and dials a client the factory builds.
func (h *connectivityHarness) rotate(ns string, mutate func(*CephConnInfo)) {
	info := readyConnInfo(ns)
	info.SecretKey = "AQrotated=="
	mutate(&info)
	h.mgr.mu.Lock()
	h.mgr.conns[ns] = &info
	h.mgr.mu.Unlock()
}

// Spec: ceph-connection-and-collection.md criteria 5 and 12. A namespace's
// connectivity is what its collects find on the collector's cached
// connection: each collect records one reading, which replaces the previous
// one (a failure overwrites an earlier success), sets
// cefiro_storage_agent_ceph_connectivity_up and counts by result; a success observes
// its first answered command's round trip. A collect whose caller went away
// or that the stopped collector refused records nothing, and neither does a
// collect of a namespace that is not monitored. The periodic pass reads a
// monitored namespace it cannot collect as not_ready. A checker used to
// dial a fresh client per namespace for this; its no_info result (no
// client) now reads not_ready.
func TestConnectivityDerivedFromCollectorOutcome(t *testing.T) {
	const ns = "rook-ceph"
	refused := func(ci CephConnInfo) CephClient {
		m := newMockCephClient(ci)
		m.connectErr = errors.New("connect refused")
		return m
	}
	noClient := func(CephConnInfo) CephClient { return nil }
	for _, tc := range []struct {
		name string
		// then runs after a collect that read ns reachable; it returns the
		// result it must record, "" for none.
		then func(t *testing.T, h *connectivityHarness) string
	}{
		{"the next collect answers", func(t *testing.T, h *connectivityHarness) string {
			_, err := h.collector.Collect(context.Background(), ns)
			require.NoError(t, err)
			return connectivitySuccess
		}},
		{"some commands fail", func(t *testing.T, h *connectivityHarness) string {
			h.last.monErrByPrefix["status"] = errors.New("timed out")
			h.last.monErrByPrefix["osd dump"] = errors.New("timed out")
			_, err := h.collector.Collect(context.Background(), ns)
			require.NoError(t, err)
			return connectivitySuccess
		}},
		{"every command fails", func(t *testing.T, h *connectivityHarness) string {
			h.last.monErr = errors.New("mons moved away")
			_, err := h.collector.Collect(context.Background(), ns)
			require.ErrorContains(t, err, "Ceph state commands failed")
			return connectivityFailure
		}},
		{"the dial fails", func(t *testing.T, h *connectivityHarness) string {
			h.next.Store(&refused)
			h.rotate(ns, func(*CephConnInfo) {})
			_, err := h.collector.Collect(context.Background(), ns)
			require.ErrorContains(t, err, "connect refused")
			return connectivityFailure
		}},
		{"material not usable", func(t *testing.T, h *connectivityHarness) string {
			h.rotate(ns, func(info *CephConnInfo) { info.SecretKey = "" })
			_, err := h.collector.Collect(context.Background(), ns)
			require.ErrorIs(t, err, errNoConnMaterial)
			return connectivityNotReady
		}},
		{"no client", func(t *testing.T, h *connectivityHarness) string {
			h.next.Store(&noClient)
			h.rotate(ns, func(*CephConnInfo) {})
			_, err := h.collector.Collect(context.Background(), ns)
			require.ErrorIs(t, err, errNoConnMaterial)
			return connectivityNotReady
		}},
		{"skipped by the periodic pass", func(t *testing.T, h *connectivityHarness) string {
			h.rotate(ns, func(info *CephConnInfo) { info.MonHosts = nil })
			NewCephAutoCollector(h.mgr, h.collector, quietLogger(), time.Hour, 64).collectAll(context.Background())
			return connectivityNotReady
		}},
		{"the caller goes away after a command answered", func(t *testing.T, h *connectivityHarness) string {
			ctx, cancel := context.WithCancel(context.Background())
			cancelInCommand := func(ci CephConnInfo) CephClient {
				return &hookedClient{CephClient: newMockCephClient(ci).withDefaultCollectResponses(), onCommand: cancel}
			}
			h.next.Store(&cancelInCommand)
			h.rotate(ns, func(*CephConnInfo) {})
			_, err := h.collector.Collect(ctx, ns)
			require.ErrorIs(t, err, context.Canceled)
			return ""
		}},
		{"the caller goes away in a failed dial", func(t *testing.T, h *connectivityHarness) string {
			ctx, cancel := context.WithCancel(context.Background())
			cancelInDial := func(ci CephConnInfo) CephClient {
				return &hookedClient{CephClient: refused(ci), onConnect: cancel}
			}
			h.next.Store(&cancelInDial)
			h.rotate(ns, func(*CephConnInfo) {})
			_, err := h.collector.Collect(ctx, ns)
			require.ErrorContains(t, err, "connect refused")
			return ""
		}},
		{"the collector stopped", func(t *testing.T, h *connectivityHarness) string {
			require.NoError(t, h.collector.CloseConnections(context.Background()))
			_, err := h.collector.Collect(context.Background(), ns)
			require.ErrorIs(t, err, errCollectorClosed)
			return ""
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newConnectivityHarness(t, ns)
			_, err := h.collector.Collect(context.Background(), ns)
			require.NoError(t, err)
			connectivity := h.collector.Connectivity()
			require.Equal(t, ConnectivitySnapshot{Monitored: 1, Connected: 1}, connectivity.Snapshot(), "a collect that answered reads reachable")
			attempts, latencies := connectivitySeries(t, h.reader, ns)
			require.Equal(t, map[string]int64{connectivitySuccess: 1}, attempts)
			require.EqualValues(t, 1, latencies, "a success observes its round trip")

			result := tc.then(t, h)

			want := map[string]int64{connectivitySuccess: 1}
			wantLatencies := uint64(1)
			if result != "" {
				want[result]++
			}
			if result == connectivitySuccess {
				wantLatencies++
			}
			attempts, latencies = connectivitySeries(t, h.reader, ns)
			assert.Equal(t, want, attempts)
			assert.Equal(t, wantLatencies, latencies, "only a success observes a latency")
			up, recorded := reading(connectivity, ns)
			assert.True(t, recorded)
			wantUp := result == "" || result == connectivitySuccess
			assert.Equal(t, wantUp, up, "the reading is the last collect's, or unchanged when it records none")
			connected := 0
			if wantUp {
				connected = 1
			}
			assert.Equal(t, ConnectivitySnapshot{Monitored: 1, Connected: connected}, connectivity.Snapshot())
		})
	}

	t.Run("a namespace that is not monitored", func(t *testing.T) {
		h := newConnectivityHarness(t, ns)
		_, err := h.collector.Collect(context.Background(), "not-monitored")
		require.ErrorIs(t, err, errNoConnMaterial)
		_, recorded := reading(h.collector.Connectivity(), "not-monitored")
		assert.False(t, recorded, "a diagnostic collect of any other name records nothing")
		attempts, latencies := connectivitySeries(t, h.reader, "not-monitored")
		assert.Empty(t, attempts, "and adds no series")
		assert.Zero(t, latencies)
		assert.Equal(t, ConnectivitySnapshot{Monitored: 1}, h.collector.Connectivity().Snapshot())
	})
}

// Spec: ceph-connection-and-collection.md criterion 12. Across collect
// intervals the agent reads each namespace's connectivity from its collects
// and opens one connection, the collector's cached one: no client is built
// and no dial is made per tick. The Ceph stack has no other dialer
// (TestShutdownPhaseOrderMatchesSpec pins its components). The connectivity
// checker it replaced built, connected and closed a fresh client per
// namespace on every 30-s tick: six dials for five ticks.
func TestNoFreshDialPerTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ns, interval, ticks = "rook-ceph", 30 * time.Second, 5
		h := newConnectivityHarness(t, ns)
		ac := NewCephAutoCollector(h.mgr, h.collector, quietLogger(), interval, 64)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.NoError(t, ac.Start(ctx))
		for range ticks {
			time.Sleep(interval)
			synctest.Wait()
			drainChanges(ac)
		}
		require.Equal(t, ConnectivitySnapshot{Monitored: 1, Connected: 1}, h.collector.Connectivity().Snapshot())
		// One reading per collect: one per tick, the one the first
		// snapshot walk nudged when it published an inventory, and up to two
		// the mirroring loop nudged for its observations (at start and after
		// mirroring.Cadence). Both nudges fall on the same virtual instant as
		// a periodic collect, and whether they coalesce with it depends on
		// goroutine order, so the count is a range; the dials below are not.
		attempts, latencies := connectivitySeries(t, h.reader, ns)
		require.Len(t, attempts, 1, "every reading is a success")
		require.GreaterOrEqual(t, attempts[connectivitySuccess], int64(ticks+1), "one reading per collect")
		require.LessOrEqual(t, attempts[connectivitySuccess], int64(ticks+3), "one reading per collect")
		require.EqualValues(t, attempts[connectivitySuccess], latencies, "one latency per reading")
		require.NoError(t, ac.Stop(context.Background()))
		require.EqualValues(t, 1, h.builds.Load(), "one client for every tick")
		require.EqualValues(t, 1, h.connects.Load(), "one dial for every tick")
	})
}

package health

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/require"
)

func quietService(interval, timeout time.Duration) *HealthService {
	return NewHealthService(slog.New(slog.NewTextHandler(io.Discard, nil)), nil, "v",
		config.HealthCheckConfig{Interval: interval, Timeout: timeout})
}

func probe(h http.HandlerFunc) int {
	w := httptest.NewRecorder()
	h(w, httptest.NewRequest(http.MethodGet, "/", nil))
	return w.Code
}

// Spec: docs/specs/agent-connection.md, readiness. A result older than three
// check cycles is not evidence of health: readiness reports it unhealthy
// instead of serving a healthy answer of any age.
func TestReadinessTreatsStaleResultsAsUnhealthy(t *testing.T) {
	hs := quietService(30*time.Second, 10*time.Second)
	hs.lastChecks["api"] = ComponentHealth{Name: "api", Status: HealthStatusHealthy, LastChecked: time.Now().Add(-time.Hour)}
	require.Equal(t, http.StatusServiceUnavailable, probe(hs.ReadinessHandler()))
	got := hs.GetOverallHealth().Components["api"]
	require.Equal(t, HealthStatusUnhealthy, got.Status)
	require.Contains(t, got.Message, "stale")

	// A result within three cycles still counts. A cycle is at least the
	// check budget (timeout + 1s), so a slow checker does not flap readiness.
	hs.lastChecks["api"] = ComponentHealth{Name: "api", Status: HealthStatusHealthy, LastChecked: time.Now().Add(-80 * time.Second)}
	require.Equal(t, http.StatusOK, probe(hs.ReadinessHandler()))
	short := quietService(time.Second, 10*time.Second)
	short.lastChecks["api"] = ComponentHealth{Name: "api", Status: HealthStatusHealthy, LastChecked: time.Now().Add(-20 * time.Second)}
	require.Equal(t, http.StatusOK, probe(short.ReadinessHandler()))
}

// Liveness fails when the health loop has stopped ticking (a panic ended it,
// or it is wedged), so the kubelet restarts a process whose readiness would
// otherwise be frozen. Before the loop starts, liveness passes.
func TestLivenessFailsWhenTheHealthLoopStalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hs := quietService(20*time.Millisecond, 10*time.Millisecond)
		var mu sync.Mutex
		now := time.Now()
		hs.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
		require.Equal(t, http.StatusOK, probe(hs.LivenessHandler()), "not started yet")

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- hs.Run(ctx) }()
		synctest.Wait() // the loop ticked once and is parked on its ticker
		require.NotEqual(t, time.Time{}, hs.lastTickTime())
		require.Equal(t, http.StatusOK, probe(hs.LivenessHandler()))

		cancel() // the loop exits: no more ticks
		require.NoError(t, <-done)
		mu.Lock()
		now = now.Add(4 * hs.cycle())
		mu.Unlock()
		require.Equal(t, http.StatusOK, probe(hs.LivenessHandler()), "within the liveness window")
		mu.Lock()
		now = now.Add(2 * hs.cycle())
		mu.Unlock()
		require.Equal(t, http.StatusServiceUnavailable, probe(hs.LivenessHandler()))
	})
}

type stuckChecker struct {
	calls   atomic.Int32
	release chan struct{}
}

func (s *stuckChecker) GetName() string { return "stuck" }
func (s *stuckChecker) CheckHealth(context.Context) ComponentHealth {
	s.calls.Add(1)
	<-s.release // ignores its context
	return ComponentHealth{Name: "stuck", Status: HealthStatusHealthy}
}

// A checker that ignores its context is not launched again while its previous
// run is still in flight; it is reported as timed out. Relaunching it leaked
// one goroutine per cycle.
func TestStuckCheckerIsNotRelaunched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hs := quietService(time.Second, 10*time.Millisecond)
		stuck := &stuckChecker{release: make(chan struct{})}
		hs.RegisterChecker(stuck)

		hs.runHealthChecks(context.Background()) // times out after the budget
		hs.runHealthChecks(context.Background())
		hs.runHealthChecks(context.Background())

		require.Equal(t, int32(1), stuck.calls.Load(), "a checker still in flight must not be relaunched")
		got := hs.GetOverallHealth().Components["stuck"]
		require.Equal(t, HealthStatusUnhealthy, got.Status)
		require.Contains(t, got.Message, "timed out")

		// Once the stuck run returns, the next cycle checks it again.
		close(stuck.release)
		synctest.Wait() // the released run has returned
		hs.mu.RLock()
		inflight := hs.inflight["stuck"]
		hs.mu.RUnlock()
		require.False(t, inflight)
		hs.runHealthChecks(context.Background())
		require.Equal(t, int32(2), stuck.calls.Load())
		require.Equal(t, HealthStatusHealthy, hs.GetOverallHealth().Components["stuck"].Status)
	})
}

// misnamedChecker is registered as registered and names its results
// reported. Its first check waits for firstCheck, ignoring its context.
type misnamedChecker struct {
	registered, reported string
	firstCheck           chan struct{}
	calls                atomic.Int32
}

func (c *misnamedChecker) GetName() string { return c.registered }
func (c *misnamedChecker) CheckHealth(context.Context) ComponentHealth {
	if c.calls.Add(1) == 1 && c.firstCheck != nil {
		<-c.firstCheck
	}
	return ComponentHealth{Name: c.reported, Status: HealthStatusHealthy}
}

// The service keys every result by the name the checker was registered
// under, whatever Name the checker put in it. It used to store a result
// under its own Name: a checker that left it empty, or named itself
// differently, split into two entries, and once it had timed out the "timed
// out" entry under its registered name was never overwritten, aged into a
// stale Unhealthy and kept readiness at 503 for good.
func TestHealthServiceKeysByRegisteredName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hs := quietService(time.Second, 10*time.Millisecond)
		unnamed := &misnamedChecker{registered: "unnamed", reported: "", firstCheck: make(chan struct{})}
		renamed := &misnamedChecker{registered: "api", reported: "api_connectivity_v2"}
		hs.RegisterChecker(unnamed)
		hs.RegisterChecker(renamed)

		hs.runHealthChecks(context.Background()) // unnamed times out
		got := hs.GetOverallHealth().Components
		require.Contains(t, got["unnamed"].Message, "timed out")
		close(unnamed.firstCheck)
		synctest.Wait() // the timed-out check has returned

		hs.runHealthChecks(context.Background())
		got = hs.GetOverallHealth().Components
		require.Len(t, got, 2, "one entry per registered checker: %v", got)
		for _, name := range []string{"unnamed", "api"} {
			require.Equal(t, name, got[name].Name)
			require.Equal(t, HealthStatusHealthy, got[name].Status, "%s: %s", name, got[name].Message)
		}
	})
}

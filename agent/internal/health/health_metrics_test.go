package health

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/require"
)

// fixedChecker always answers status under its registered name.
type fixedChecker struct {
	name   string
	status HealthStatus
}

func (f fixedChecker) GetName() string { return f.name }
func (f fixedChecker) CheckHealth(context.Context) ComponentHealth {
	return ComponentHealth{Status: f.status}
}

// healthCheckFailures reads cefiro_storage_agent_health_check_failures_total by check.
func healthCheckFailures(t *testing.T, g *metricstest.Gatherer) map[string]int64 {
	t.Helper()
	got := map[string]int64{}
	for check, n := range g.By("cefiro_storage_agent_health_check_failures_total", "check") {
		got[check] = int64(n)
	}
	return got
}

// Spec: docs/specs/agent-metrics.md criterion 8, through the health loop.
// Every result the loop stores that is not healthy adds one, whatever path
// stored it: a checker that answered unhealthy or degraded, one that
// panicked, one that exceeded the check budget, and one skipped because its
// previous run is still in flight. Only the first two used to be counted, so
// the hung and broken checks an alert most needs to see stayed flat.
func TestEveryUnhealthyOutcomeIsCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		collector, g := metricstest.New(t)
		hs := NewHealthService(slog.New(slog.NewTextHandler(io.Discard, nil)), collector, "v",
			config.HealthCheckConfig{Interval: time.Second, Timeout: 10 * time.Millisecond})
		hs.RegisterChecker(fixedChecker{name: "unhealthy", status: HealthStatusUnhealthy})
		hs.RegisterChecker(fixedChecker{name: "degraded", status: HealthStatusDegraded})
		hs.RegisterChecker(fixedChecker{name: "healthy", status: HealthStatusHealthy})
		hs.RegisterChecker(&panicChecker{})
		stuck := &stuckChecker{release: make(chan struct{})}
		hs.RegisterChecker(stuck)
		release := sync.OnceFunc(func() { close(stuck.release) })
		defer release() // a failed assertion must not leave the bubble blocked
		ctx := context.Background()

		hs.runHealthChecks(ctx) // stuck exceeds the check budget
		synctest.Wait()
		require.Equal(t, map[string]int64{"unhealthy": 1, "degraded": 1, "panic-checker": 1, "stuck": 1},
			healthCheckFailures(t, g))

		hs.runHealthChecks(ctx) // stuck is still running: skipped, reported timed out
		synctest.Wait()
		require.Contains(t, hs.GetOverallHealth().Components["stuck"].Message, "still running")
		require.Equal(t, map[string]int64{"unhealthy": 2, "degraded": 2, "panic-checker": 2, "stuck": 2},
			healthCheckFailures(t, g))

		release() // its run returns healthy; the next cycle counts nothing for it
		synctest.Wait()
		hs.runHealthChecks(ctx)
		synctest.Wait()
		require.Equal(t, map[string]int64{"unhealthy": 3, "degraded": 3, "panic-checker": 3, "stuck": 2},
			healthCheckFailures(t, g))
		require.Equal(t, HealthStatusHealthy, hs.GetOverallHealth().Components["stuck"].Status)
	})
}

// Spec: docs/specs/agent-connection.md criterion 26. Goroutine and memory
// pressure only degrade: above the critical threshold both checks report
// degraded and the agent stays Ready. The goroutine count grows with the
// nodes the embedded scraper reaches, so a fixed threshold kept a working
// agent on a large cluster NotReady for good.
func TestGoroutinePressureDegradesWithoutNotReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hs := quietService(time.Second, 10*time.Millisecond)
		hs.RegisterChecker(NewGoroutineHealthChecker(1, 1))
		hs.RegisterChecker(NewMemoryHealthChecker(0, 0))
		hs.RegisterChecker(fixedChecker{name: "api_streams", status: HealthStatusHealthy})

		hs.runHealthChecks(context.Background())

		overall := hs.GetOverallHealth()
		for _, name := range []string{"goroutine_count", "memory_usage"} {
			got := overall.Components[name]
			require.Equal(t, HealthStatusDegraded, got.Status, "%s: %s", name, got.Message)
			require.Contains(t, got.Message, "critically high", name)
		}
		require.Equal(t, HealthStatusDegraded, overall.Status)
		require.Equal(t, http.StatusOK, probe(hs.ReadinessHandler()))
	})
}

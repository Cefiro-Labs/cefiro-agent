package health

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MockHealthChecker implements HealthChecker for testing
type MockHealthChecker struct {
	name   string
	health ComponentHealth
}

func NewMockHealthChecker(name string, status HealthStatus, message string) *MockHealthChecker {
	return &MockHealthChecker{
		name: name,
		health: ComponentHealth{
			Name:        name,
			Status:      status,
			Message:     message,
			LastChecked: time.Now(),
		},
	}
}

func (m *MockHealthChecker) CheckHealth(ctx context.Context) ComponentHealth {
	m.health.LastChecked = time.Now()
	return m.health
}

func (m *MockHealthChecker) GetName() string {
	return m.name
}

func TestHealthService_RegisterChecker(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	cfg := config.HealthCheckConfig{
		Interval: 30 * time.Second,
		Timeout:  5 * time.Second,
	}
	hs := NewHealthService(logger, nil, "1.0.0", cfg)

	t.Run("should_register_health_checker", func(t *testing.T) {
		checker := NewMockHealthChecker("test-checker", HealthStatusHealthy, "All good")

		hs.RegisterChecker(checker)

		assert.Contains(t, hs.checkers, "test-checker")
		assert.Equal(t, checker, hs.checkers["test-checker"])
	})
}

func TestHealthService_NoResultYetIsUnknown(t *testing.T) {
	hs := NewHealthService(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})), nil, "1.0.0", config.HealthCheckConfig{Interval: 30 * time.Second, Timeout: 5 * time.Second})
	health := hs.GetOverallHealth()
	assert.Equal(t, HealthStatusUnknown, health.Status)
	assert.Equal(t, "1.0.0", health.Version)
	assert.Empty(t, health.Components)
	assert.True(t, health.Uptime > 0)
}

// Readiness waits for every registered checker: a first cycle in which only
// some have answered is not ready.
func TestHealthService_ReadinessWaitsForEveryRegisteredChecker(t *testing.T) {
	hs := quietService(time.Minute, time.Second)
	hs.RegisterChecker(NewMockHealthChecker("fast", HealthStatusHealthy, ""))
	hs.RegisterChecker(NewMockHealthChecker("slow", HealthStatusHealthy, ""))
	hs.store(context.Background(), ComponentHealth{Name: "fast", Status: HealthStatusHealthy, LastChecked: hs.now()})

	require.Equal(t, http.StatusServiceUnavailable, probe(hs.ReadinessHandler()), "slow has not answered")
	assert.Equal(t, HealthStatusUnknown, hs.GetOverallHealth().Components["slow"].Status)

	hs.store(context.Background(), ComponentHealth{Name: "slow", Status: HealthStatusHealthy, LastChecked: hs.now()})
	require.Equal(t, http.StatusOK, probe(hs.ReadinessHandler()))
}

func TestHealthService_CalculateOverallStatus(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	cfg := config.HealthCheckConfig{}
	hs := NewHealthService(logger, nil, "1.0.0", cfg)

	tests := []struct {
		name       string
		components map[string]ComponentHealth
		expected   HealthStatus
	}{
		{
			name:       "empty_components_should_return_unknown",
			components: map[string]ComponentHealth{},
			expected:   HealthStatusUnknown,
		},
		{
			name: "all_healthy_should_return_healthy",
			components: map[string]ComponentHealth{
				"comp1": {Status: HealthStatusHealthy},
				"comp2": {Status: HealthStatusHealthy},
			},
			expected: HealthStatusHealthy,
		},
		{
			name: "any_unhealthy_should_return_unhealthy",
			components: map[string]ComponentHealth{
				"comp1": {Status: HealthStatusHealthy},
				"comp2": {Status: HealthStatusUnhealthy},
			},
			expected: HealthStatusUnhealthy,
		},
		{
			name: "any_degraded_without_unhealthy_should_return_degraded",
			components: map[string]ComponentHealth{
				"comp1": {Status: HealthStatusHealthy},
				"comp2": {Status: HealthStatusDegraded},
			},
			expected: HealthStatusDegraded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := hs.calculateOverallStatus(tt.components)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestHealthService_HTTPHandler(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	cfg := config.HealthCheckConfig{}
	hs := NewHealthService(logger, nil, "1.0.0", cfg)

	t.Run("should_return_200_for_healthy_service", func(t *testing.T) {
		hs.lastChecks["comp1"] = ComponentHealth{
			Name:   "comp1",
			Status: HealthStatusHealthy,
		}

		req := httptest.NewRequest("GET", "/health", nil)
		w := httptest.NewRecorder()

		handler := hs.HTTPHandler()
		handler(w, req)

		assert.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

		var response OverallHealth
		err := json.Unmarshal(w.Body.Bytes(), &response)
		assert.NoError(t, err)
		assert.Equal(t, HealthStatusHealthy, response.Status)
	})

	t.Run("should_return_503_for_unhealthy_service", func(t *testing.T) {
		hs.lastChecks["comp1"] = ComponentHealth{
			Name:   "comp1",
			Status: HealthStatusUnhealthy,
		}

		req := httptest.NewRequest("GET", "/health", nil)
		w := httptest.NewRecorder()

		handler := hs.HTTPHandler()
		handler(w, req)

		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

		var response OverallHealth
		err := json.Unmarshal(w.Body.Bytes(), &response)
		assert.NoError(t, err)
		assert.Equal(t, HealthStatusUnhealthy, response.Status)
	})
}

func TestHealthService_ReadinessHandler(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	cfg := config.HealthCheckConfig{}
	hs := NewHealthService(logger, nil, "1.0.0", cfg)

	t.Run("should_return_200_for_healthy_or_degraded", func(t *testing.T) {
		testCases := []HealthStatus{HealthStatusHealthy, HealthStatusDegraded}

		for _, status := range testCases {
			hs.lastChecks["comp1"] = ComponentHealth{
				Name:   "comp1",
				Status: status,
			}

			req := httptest.NewRequest("GET", "/ready", nil)
			w := httptest.NewRecorder()

			handler := hs.ReadinessHandler()
			handler(w, req)

			assert.Equal(t, http.StatusOK, w.Code)
			assert.Equal(t, "Ready", w.Body.String())
		}
	})

	t.Run("should_return_503_before_any_result", func(t *testing.T) {
		empty := NewHealthService(logger, nil, "1.0.0", cfg)
		assert.Equal(t, http.StatusServiceUnavailable, probe(empty.ReadinessHandler()))
	})
	t.Run("should_return_503_for_unhealthy", func(t *testing.T) {
		hs.lastChecks["comp1"] = ComponentHealth{
			Name:   "comp1",
			Status: HealthStatusUnhealthy,
		}

		req := httptest.NewRequest("GET", "/ready", nil)
		w := httptest.NewRecorder()

		handler := hs.ReadinessHandler()
		handler(w, req)

		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		assert.Equal(t, "Not Ready", w.Body.String())
	})
}

func TestHealthService_RunUntilCancelled(t *testing.T) {
	t.Run("should_start_and_stop_gracefully", func(t *testing.T) {
		// Fake time: the first check has run once the 100ms sleep returns,
		// however slow the host is. The service is built inside the bubble so
		// its stop channel and ticker belong to it.
		synctest.Test(t, func(t *testing.T) {
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			cfg := config.HealthCheckConfig{
				Interval: 50 * time.Millisecond,
				Timeout:  10 * time.Millisecond,
			}
			hs := NewHealthService(logger, nil, "1.0.0", cfg)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			// Register a mock checker
			checker := NewMockHealthChecker("test", HealthStatusHealthy, "OK")
			hs.RegisterChecker(checker)

			done := make(chan error, 1)
			go func() { done <- hs.Run(ctx) }()

			// Wait a bit for at least one health check
			time.Sleep(100 * time.Millisecond)

			// Verify that health checks ran
			health := hs.GetOverallHealth()
			assert.Contains(t, health.Components, "test")

			// The loop returns once its context ends.
			cancel()
			require.NoError(t, <-done)
		})
	})
}

func TestHealthService_StoreWithoutCollector(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	cfg := config.HealthCheckConfig{}
	hs := NewHealthService(logger, nil, "1.0.0", cfg)

	t.Run("should_handle_nil_collector", func(t *testing.T) {
		ctx := context.Background()
		health := ComponentHealth{
			Name:   "test-component",
			Status: HealthStatusUnhealthy,
		}

		// Should not panic with nil collector
		assert.NotPanics(t, func() {
			hs.store(ctx, health)
		})
		assert.Equal(t, health, hs.GetOverallHealth().Components["test-component"])
	})
}

// A checker that panics is answered unhealthy in place of its previous result,
// the other checkers of the cycle still store theirs, and the panic is logged
// with its stack and counted.
func TestHealthService_PanickingCheckerIsUnhealthyAndTheCycleGoesOn(t *testing.T) {
	var logs bytes.Buffer
	panics := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
	hs := NewHealthService(slog.New(slog.NewTextHandler(&logs, nil)), nil, "v", config.HealthCheckConfig{Timeout: time.Second})
	// A stale healthy entry, as if a previous cycle succeeded: the panic must
	// overwrite it, not freeze it in the readiness aggregate.
	hs.lastChecks["panic-checker"] = ComponentHealth{Name: "panic-checker", Status: HealthStatusHealthy}
	hs.RegisterChecker(&panicChecker{})
	hs.RegisterChecker(fixedChecker{name: "fine", status: HealthStatusDegraded})

	assert.NotPanics(t, func() { hs.runHealthChecks(context.Background()) })

	got := hs.GetOverallHealth().Components
	assert.Equal(t, HealthStatusUnhealthy, got["panic-checker"].Status)
	assert.Contains(t, got["panic-checker"].Message, "panicked")
	assert.Equal(t, HealthStatusDegraded, got["fine"].Status, "the other checker still answered")
	assert.Equal(t, 1.0, panics.Added("component", "health", "operation", "checker"))
	assert.Contains(t, logs.String(), "stack_trace", "the log names the panicking frames")
	assert.Contains(t, logs.String(), "checker=panic-checker")
}

// A panic that ends the loop is recovered and counted; the loop does not
// restart, so liveness fails after livenessCycles without a tick.
func TestHealthService_LoopPanicIsCountedAndLivenessFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		panics := metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
		hs := quietService(20*time.Millisecond, 10*time.Millisecond)
		calls := 0
		panicking := true
		now := time.Now()
		hs.now = func() time.Time {
			calls++
			if panicking && calls > 1 { // the first tick passes; the next tick panics
				panic("clock failed")
			}
			return now
		}
		require.NoError(t, hs.Run(context.Background()))
		assert.Equal(t, 1.0, panics.Added("component", "health", "operation", "run"))
		panicking = false
		require.Equal(t, http.StatusOK, probe(hs.LivenessHandler()), "within the liveness window")
		now = now.Add(6 * hs.cycle())
		require.Equal(t, http.StatusServiceUnavailable, probe(hs.LivenessHandler()))
	})
}

// A loop that dies before its first cycle completes is still reported by
// liveness: the first tick is marked before anything can panic.
func TestHealthService_LoopThatDiesOnItsFirstCycleFailsLiveness(t *testing.T) {
	hs := NewHealthService(slog.New(slog.NewTextHandler(io.Discard, nil)), nil, "v", config.HealthCheckConfig{Interval: -1, Timeout: time.Second})
	require.NoError(t, hs.Run(context.Background())) // time.NewTicker panics
	require.False(t, hs.lastTickTime().IsZero())
}

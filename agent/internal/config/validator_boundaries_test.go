package config

import (
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestValidateDiscoveryFullScanTimeout(t *testing.T) {
	// 1m-30m; LoadConfig replaces a 0 with the 3m default before this check.
	for _, timeout := range []time.Duration{-time.Second, 0, 59 * time.Second, time.Minute, 3 * time.Minute, 30 * time.Minute, 30*time.Minute + time.Second} {
		cfg := validTestConfig()
		cfg.Discovery.FullScanTimeout = timeout
		err := validate(*cfg)
		if timeout < time.Minute || timeout > 30*time.Minute {
			require.ErrorContains(t, err, "AGENT_DISCOVERY_FULL_SCAN_TIMEOUT", timeout)
		} else {
			require.NoError(t, err, timeout)
		}
	}
}

func TestChangeSetByteLimitBoundaries(t *testing.T) {
	// Below 1 MiB no ordinary resource fits; LoadConfig replaces a 0 with the
	// default before this check.
	for _, size := range []int{-1, 0, 1, 1023, 1<<20 - 1, 1 << 20, 15 << 20, (15 << 20) + 1, 64 << 20} {
		cfg := validTestConfig()
		cfg.API.GRPC.MaxChangeSetBytes = size
		err := validate(*cfg)
		if size < 1<<20 || size > 15<<20 {
			require.ErrorContains(t, err, "AGENT_API_GRPC_MAX_CHANGESET_BYTES")
		} else {
			require.NoError(t, err)
		}
	}
}

func TestHealthWarningCannotExceedCriticalThreshold(t *testing.T) {
	for _, metric := range []string{"memory", "goroutine"} {
		t.Run(metric, func(t *testing.T) {
			cfg := validTestConfig()
			field := "AGENT_HEALTH_CHECKS_MEMORY_WARNING_THRESHOLD_MB"
			if metric == "memory" {
				cfg.HealthChecks.MemoryWarningThresholdMB = cfg.HealthChecks.MemoryCriticalThresholdMB + 1
			} else {
				cfg.HealthChecks.GoroutineWarningThreshold = cfg.HealthChecks.GoroutineCriticalThreshold + 1
				field = "AGENT_HEALTH_CHECKS_GOROUTINE_WARNING_THRESHOLD"
			}
			require.ErrorContains(t, validate(*cfg), field)
		})
	}
}

func TestLogLevelRejectsTyposAndAcceptsDocumentedLevels(t *testing.T) {
	for _, level := range []string{"TRACE", "INF0", "debug", "INFO", "Warn", "ERROR"} {
		cfg := validTestConfig()
		cfg.LogLevel = level
		err := validate(*cfg)
		if level == "TRACE" || level == "INF0" {
			require.ErrorContains(t, err, "AGENT_LOG_LEVEL")
		} else {
			require.NoError(t, err)
		}
	}
}

// The full scan interval is accepted from 30s to 10m inclusive; above it the
// installation's capacity census would go stale (the API keeps one fresh for
// 15 minutes).
func TestFullScanIntervalBoundsAreInclusive(t *testing.T) {
	for _, d := range []time.Duration{30 * time.Second, 10 * time.Minute} {
		cfg := validTestConfig()
		cfg.Discovery.FullScanInterval = d
		require.NoError(t, validate(*cfg), d.String())
	}
}

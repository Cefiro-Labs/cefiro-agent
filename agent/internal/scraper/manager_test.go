package scraper

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metricbatch"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/scrape"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestManager_ApplyConfig(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	manager := NewManager(logger)

	t.Run("should apply a valid configuration successfully", func(t *testing.T) {
		err := manager.ApplyConfig(context.Background(), podJob(""))
		assert.NoError(t, err)

		require.NotNil(t, manager.config)
		assert.Len(t, manager.config.ScrapeConfigs, 1)
		assert.Equal(t, "pods", manager.config.ScrapeConfigs[0].JobName)
	})

	t.Run("should return an error for invalid yaml", func(t *testing.T) {
		invalidYAML := "this is not a valid yaml string: {{{{,"
		err := manager.ApplyConfig(context.Background(), invalidYAML)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "loading")
	})

	t.Run("should return an error for valid yaml but invalid prometheus config", func(t *testing.T) {
		invalidConfigYAML := `
  scrape_configs:
    - job_name: 'bad-config-job'
      scrape_interval: 'not_a_duration'
  `
		err := manager.ApplyConfig(context.Background(), invalidConfigYAML)
		assert.Error(t, err, "Expected an error because the duration string is invalid")
	})
}

// A configuration the running scrape manager refuses is an error, and the
// stored configuration stays the one that runs.
func TestManager_ApplyConfig_ScrapeManagerApplyHookError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := defaultManagerDependencies()
		deps.scrapeManagerApplyConfigFn = func(*scrape.Manager, *promconfig.Config) error {
			return errors.New("scrape apply failed")
		}
		m := quietManager(deps)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go m.Run(ctx)
		synctest.Wait()
		require.NoError(t, m.HealthError())

		err := m.ApplyConfig(context.Background(), podJob(""))
		require.ErrorContains(t, err, "scrape apply failed")
		assert.Empty(t, m.config.ScrapeConfigs)
		assert.False(t, m.hasRawConfig)
		cancel()
		require.NoError(t, m.StopContext(context.Background()))
	})
}

// A configuration the running discovery manager refuses, after the scrape
// manager took it, stops the scraper rather than run half of it: the apply
// fails and the health check names why. It used to re-apply the previous
// configuration and, when that failed too, cancel the run without an error
// of its own.
func TestManager_ApplyConfig_DiscoveryApplyErrorStopsTheScraper(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := defaultManagerDependencies()
		deps.discoveryManagerApplyConfigFn = func(*discovery.Manager, map[string]discovery.Configs) error {
			return errors.New("discovery apply failed")
		}
		m := quietManager(deps)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan struct{})
		go func() { m.Run(ctx); close(done) }()
		synctest.Wait()
		require.NoError(t, m.HealthError())

		require.ErrorContains(t, m.ApplyConfig(context.Background(), podJob("")), "discovery apply failed")
		<-done
		require.ErrorContains(t, m.HealthError(), "discovery apply failed")
		assert.False(t, m.hasRawConfig, "a configuration that did not apply is not stored")
		require.NoError(t, m.StopContext(context.Background()))
	})
}

// Kubelet spec criterion 54. Like its scrape twin
// (TestFailedInitialScrapeConfigDoesNotStartManager): Run returns at once,
// the scraper reports why it is not running, and the failed start released
// its storage.
func TestManager_Run_InitialDiscoveryApplyError(t *testing.T) {
	deps := defaultManagerDependencies()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	deps.discoveryManagerApplyConfigFn = func(*discovery.Manager, map[string]discovery.Configs) error {
		return errors.New("initial discovery apply failed")
	}

	m := newManagerWithDependencies(logger, deps)
	require.NoError(t, m.ApplyConfig(context.Background(), podJob("")), "stored for Run to apply")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	t.Cleanup(func() { assert.NoError(t, m.StopContext(context.Background())) })
	m.Run(ctx)
	require.ErrorContains(t, m.HealthError(), "initial discovery apply failed")
	m.mtx.RLock()
	defer m.mtx.RUnlock()
	assert.Nil(t, m.storage, "failed startup stops the storage it created")
}

func testGrpcStorageRunFlusherTickerAndStop(t *testing.T) {
	// The defaults are the declared ones: a flush every 2 seconds, or at once
	// at metricbatch.MaxSeries waiting series.
	defaults := NewGrpcStorage(slog.New(slog.DiscardHandler))
	assert.Equal(t, 2*time.Second, defaults.flushInterval)
	assert.Equal(t, metricbatch.MaxSeries, defaults.maxBatchSize)

	store := startedStorage(slog.New(slog.NewTextHandler(io.Discard, nil)))

	var sent atomic.Int32
	store.SetResultSender(func(*pb.CommandResult) error { sent.Add(1); return nil })
	lbls := labels.FromStrings("__name__", "m")
	_, _ = appendSample(store, lbls, 1, 1.0)

	synctest.Wait()
	assert.Zero(t, sent.Load(), "a series below the batch size waits for the interval")
	time.Sleep(FlushInterval + time.Millisecond)
	synctest.Wait()
	assert.Equal(t, int32(1), sent.Load(), "the interval flushes it")
	store.Stop()
}

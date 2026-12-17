package scraper

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/scrape"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestManager_RunAndStop(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	m := NewManager(logger)
	// Stored before Run, for Run to apply.
	require.NoError(t, m.ApplyConfig(context.Background(), podJob("")))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		m.Run(ctx)
		close(done)
	}()

	// Run marks the scraper healthy only once its storage and scrape manager
	// exist and the configuration is applied.
	require.Eventually(t, func() bool { return m.HealthError() == nil }, 3*time.Second, time.Millisecond)
	m.mtx.RLock()
	store, sm := m.storage, m.scrapeManager
	m.mtx.RUnlock()
	require.NotNil(t, store)
	require.NotNil(t, sm)

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not exit after cancel")
	}
	require.Error(t, m.HealthError(), "a cancelled scraper is not healthy")

	require.NoError(t, m.StopContext(context.Background()))
	m.mtx.RLock()
	assert.Nil(t, m.storage, "Stop releases the storage")
	m.mtx.RUnlock()

	// The scraper runs once: a Run after the stop returns at once.
	again := make(chan struct{})
	go func() { m.Run(context.Background()); close(again) }()
	select {
	case <-again:
	case <-time.After(5 * time.Second):
		t.Fatal("a Run after the stop started the scraper again")
	}
	require.Error(t, m.HealthError())
}

// The /metrics handler takes Registry() when the agent is built, before Run
// registers the service-discovery and scrape metrics: it serves them.
func TestManager_RegistryTakenBeforeRunServesRunMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := quietManager(defaultManagerDependencies())
		g := m.Registry()
		fams, err := g.Gather()
		require.NoError(t, err)
		require.Empty(t, fams)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go m.Run(ctx)
		synctest.Wait()
		require.NoError(t, m.HealthError())

		fams, err = g.Gather()
		require.NoError(t, err)
		var names []string
		for _, f := range fams {
			names = append(names, f.GetName())
		}
		assert.Contains(t, names, "prometheus_sd_failed_configs")

		// The /metrics handler, built from the gatherer taken before Run (as
		// httpserver.NewMetricsServer does), serves them.
		rec := httptest.NewRecorder()
		promhttp.HandlerFor(prometheus.Gatherers{prometheus.DefaultGatherer, g}, promhttp.HandlerOpts{}).
			ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		assert.Contains(t, rec.Body.String(), "prometheus_sd_failed_configs")
		cancel()
		require.NoError(t, m.StopContext(context.Background()))
	})
}

func TestManager_RunTwiceIsNoop(t *testing.T) {
	synctest.Test(t, testManagerRunTwiceIsNoop)
}

func testManagerRunTwiceIsNoop(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go m.Run(ctx)
	// The first Run is up and parked.
	synctest.Wait()
	m.Run(ctx) // second call should return immediately
	require.NoError(t, m.StopContext(context.Background()))
}

// Kubelet spec criterion 51: production wires the command stream's sender
// before Run, on the storage NewManager built, so the series a scrape commits
// reach that sender.
func TestScrapedSeriesReachSenderWiredBeforeRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewManager(slog.New(slog.DiscardHandler))
		var mu sync.Mutex
		var names []string
		m.SetResultSender(func(r *pb.CommandResult) error {
			mu.Lock()
			defer mu.Unlock()
			for _, ts := range r.GetScrapedMetrics().GetTimeseries() {
				for _, l := range ts.GetLabels() {
					if l.GetName() == "__name__" {
						names = append(names, l.GetValue())
					}
				}
			}
			return nil
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go m.Run(ctx)
		synctest.Wait()
		require.NoError(t, m.HealthError())

		m.mtx.RLock()
		st := m.storage
		m.mtx.RUnlock()
		require.NotNil(t, st)
		app := st.Appender(context.Background())
		_, err := app.Append(0, labels.FromStrings("__name__", "up", "job", "test"), 1, 1)
		require.NoError(t, err)
		require.NoError(t, app.Commit())

		require.NoError(t, m.StopContext(context.Background()))
		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, []string{"up"}, names, "the committed series reached the sender wired before Run")
	})
}

// Kubelet spec criterion 42 and "Behaviour" (applying): a configuration
// pushed to a running scraper reaches Prometheus' scrape manager first and
// then discovery, so discovery never advertises a job the scrape manager does
// not know.
func TestManager_ApplyConfigWhileRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := defaultManagerDependencies()
		var applied, order []string
		deps.scrapeManagerApplyConfigFn = func(sm *scrape.Manager, c *promconfig.Config) error {
			order = append(order, "scrape")
			for _, job := range c.ScrapeConfigs {
				applied = append(applied, job.JobName)
			}
			return sm.ApplyConfig(c)
		}
		deps.discoveryManagerApplyConfigFn = func(dm *discovery.Manager, c map[string]discovery.Configs) error {
			order = append(order, "discovery")
			return dm.ApplyConfig(c)
		}
		m := quietManager(deps)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go m.Run(ctx)
		synctest.Wait()
		require.NoError(t, m.HealthError())
		order = nil

		require.NoError(t, m.ApplyConfig(context.Background(), podJob("")))
		assert.Equal(t, []string{"pods"}, applied)
		assert.Equal(t, []string{"scrape", "discovery"}, order, "the scrape manager is configured before discovery")
		assert.Len(t, m.config.ScrapeConfigs, 1)
		cancel()
		require.NoError(t, m.StopContext(context.Background()))
	})
}

// An empty document is an explicit "clear scraping": on a running scraper the
// scrape manager receives zero jobs, and nothing of the old ones is stored.
func TestManager_ApplyConfigEmptyClearsJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := defaultManagerDependencies()
		var jobs [][]string
		deps.scrapeManagerApplyConfigFn = func(sm *scrape.Manager, c *promconfig.Config) error {
			names := []string{}
			for _, job := range c.ScrapeConfigs {
				names = append(names, job.JobName)
			}
			jobs = append(jobs, names)
			return sm.ApplyConfig(c)
		}
		m := quietManager(deps)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go m.Run(ctx)
		synctest.Wait()
		require.NoError(t, m.HealthError())

		require.NoError(t, m.ApplyConfig(context.Background(), podJob("")))
		require.NoError(t, m.ApplyConfig(context.Background(), ""))
		require.NotEmpty(t, jobs)
		assert.Equal(t, []string{"pods"}, jobs[len(jobs)-2])
		assert.Empty(t, jobs[len(jobs)-1], "the scrape manager received no job")
		assert.Empty(t, m.config.ScrapeConfigs)
		cancel()
		require.NoError(t, m.StopContext(context.Background()))
	})
}

// Kubelet spec criterion 54: a start that fails is reported by the health
// check, and the scraper stays stopped: a later Run starts nothing, applies
// nothing, and the health check keeps the error. It used to clear its cancel
// so that a second Run started the scraper again.
func TestScraperRunFailureIsReportedByHealth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := defaultManagerDependencies()
		var applies atomic.Int32
		deps.scrapeManagerApplyConfigFn = func(sm *scrape.Manager, c *promconfig.Config) error {
			if applies.Add(1) == 1 {
				return errors.New("TLS configuration unavailable")
			}
			return sm.ApplyConfig(c)
		}
		m := quietManager(deps)
		require.NoError(t, m.ApplyConfig(context.Background(), podJob("")), "stored for Run to apply")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		m.Run(ctx)
		require.ErrorContains(t, m.HealthError(), "TLS configuration unavailable")

		go m.Run(ctx)
		synctest.Wait()
		require.ErrorContains(t, m.HealthError(), "TLS configuration unavailable", "the failed scraper stays stopped")
		require.ErrorContains(t, m.ApplyConfig(context.Background(), podJob("")), "TLS configuration unavailable")
		require.EqualValues(t, 1, applies.Load(), "a later Run applied nothing")
		cancel()
		require.NoError(t, m.StopContext(context.Background()))
	})
}

// Kubelet spec criterion 54: a failed start leaves nothing behind. Its
// storage, scrape and discovery managers are released and no goroutine of
// theirs runs (synctest fails on one left blocked), with no stop; a sender
// set afterwards has nothing to reach.
func TestFailStartLeavesNoStorage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deps := defaultManagerDependencies()
		deps.scrapeManagerApplyConfigFn = func(*scrape.Manager, *promconfig.Config) error {
			return errors.New("TLS configuration unavailable")
		}
		m := quietManager(deps)
		require.NoError(t, m.ApplyConfig(context.Background(), podJob("")))
		m.Run(context.Background())
		require.ErrorContains(t, m.HealthError(), "TLS configuration unavailable")

		m.mtx.RLock()
		storage, scrapeManager, discoveryManager := m.storage, m.scrapeManager, m.discoveryManager
		m.mtx.RUnlock()
		assert.Nil(t, storage)
		assert.Nil(t, scrapeManager)
		assert.Nil(t, discoveryManager)
		m.SetResultSender(func(*pb.CommandResult) error { return nil })
		synctest.Wait()
	})
}

// quietManager builds a Manager on deps with a discarding logger.
func quietManager(deps *managerDependencies) *Manager {
	return newManagerWithDependencies(slog.New(slog.DiscardHandler), deps)
}

// startedStorage is a storage whose flusher runs, as Run starts it.
func startedStorage(logger *slog.Logger, opts ...func(*GrpcStorage)) *GrpcStorage {
	s := NewGrpcStorage(logger, opts...)
	s.Start()
	return s
}

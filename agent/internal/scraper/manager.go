package scraper

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	_ "github.com/prometheus/prometheus/discovery/kubernetes" // registers kubernetes_sd_configs for promconfig.Load
	"github.com/prometheus/prometheus/scrape"
)

// Manager orchestrates the Prometheus scraping lifecycle. It runs once: the
// agent builds one per process, and a scraper that failed or stopped stays
// stopped (its health check says why) until the process restarts.
type Manager struct {
	dependencies *managerDependencies
	logger       *slog.Logger
	// storage is built with the Manager, so a result sender set before Run
	// reaches it directly; Run starts its flusher. Nil once a failed start or
	// a stop released it.
	storage *GrpcStorage
	// registry holds the scraper's SD and scrape-pool metrics, registered by
	// Run; Registry serves it.
	registry *prometheus.Registry

	scrapeManager    *scrape.Manager
	discoveryManager *discovery.Manager

	// config is what runs: always a pushed document that passed
	// loadPushedConfig, then transform. Empty until the first ApplyConfig.
	config *promconfig.Config
	// rawConfig is the last successfully applied YAML, kept so Reapply can
	// re-run transform after the kubelet access decisions change.
	rawConfig    string
	hasRawConfig bool
	// transform adapts a loaded config before it is applied (kubelet access
	// mode rewrite). Nil = apply as pushed.
	transform func(*promconfig.Config) error

	mtx    sync.RWMutex
	cancel context.CancelFunc
	wg     sync.WaitGroup
	// stopDone is closed once a stop finished; non-nil from the stop's start.
	stopDone chan struct{}
	stopErr  error
	// runCtx is the run's context; non-nil once Run started.
	runCtx     context.Context
	runErr     error
	runHealthy bool
}

// NewManager creates a Manager with no scrape jobs: it runs only what
// ApplyConfig validates.
func NewManager(logger *slog.Logger) *Manager {
	return newManagerWithDependencies(logger, defaultManagerDependencies())
}
func newManagerWithDependencies(logger *slog.Logger, deps *managerDependencies) *Manager {
	return &Manager{
		dependencies: deps,
		logger:       logger,
		config:       &promconfig.Config{},
		storage:      NewGrpcStorage(logger.With("subcomponent", "storage")),
		registry:     prometheus.NewRegistry(),
	}
}

// Registry exposes the scraper's private Prometheus registry — SD counters
// (prometheus_sd_*), scrape pool state and target failures. Without it a dead
// scraper is indistinguishable from an unconfigured one: no series reach the
// API, the pod stays Ready and /health says healthy. It is the one registry
// Run registers into, so a gatherer taken before Run serves what Run adds.
func (m *Manager) Registry() prometheus.Gatherer {
	return m.registry
}

// SetConfigTransform installs fn to adapt every loaded config before it is
// applied (e.g. kubelet.Client.RewriteScrapeConfig). Set before Run.
func (m *Manager) SetConfigTransform(fn func(*promconfig.Config) error) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.transform = fn
}

// Reapply re-applies the last applied YAML through the current transform. A
// no-op before the first ApplyConfig. The stored YAML is read and applied
// under one write lock: reading it, releasing the lock and applying it later
// could re-install a document that a concurrent ApplyConfig had replaced. It
// takes no context: Prometheus' scrape and discovery reloads cannot be
// cancelled, so no deadline could bound it.
func (m *Manager) Reapply() error {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if !m.hasRawConfig {
		return nil
	}
	return m.applyLocked(m.rawConfig)
}

// ApplyConfig validates configYAML as a pushed configuration and, if it
// passes, updates the scraping configuration and reloads the manager. A
// refused document returns a *RejectedError and changes nothing: the scraper
// itself, not its caller, holds the confinement of every job it runs
// (docs/specs/kubelet-and-node-telemetry.md, criterion 10).
// An empty configYAML is an explicit "clear scraping": promconfig.Load("")
// yields the default config with zero scrape jobs, so applying it stops any
// existing jobs (previously an empty config was silently ignored while the
// handler still reported "applied successfully"). The context is part of
// ManagerInterface and is not read: like Reapply, the apply cannot be
// cancelled.
func (m *Manager) ApplyConfig(_ context.Context, configYAML string) error {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	return m.applyLocked(configYAML)
}

// applyLocked loads, normalizes and validates configYAML, then transforms
// and applies it. The caller holds m.mtx for writing.
func (m *Manager) applyLocked(configYAML string) error {
	// Through promconfig.Load (not a bare yaml.Unmarshal): Load sets the
	// internal `loaded` flag that scrape.Manager.ApplyConfig requires, and it
	// unmarshals strictly so unknown/unregistered fields (e.g. kubernetes_sd_configs
	// without its provider imported) fail loudly instead of being dropped.
	// Validation comes before the transform: the kubelet rewrite adds the
	// kubelet-reader token file, which a pushed job may not name.
	newConfig, err := loadPushedConfig(configYAML)
	if err != nil {
		return err
	}

	if m.transform != nil {
		if err := m.transform(newConfig); err != nil {
			return fmt.Errorf("error adapting scrape config: %w", err)
		}
	}

	// A scraper that has failed or stopped would only store the document: the
	// caller must not report it as applied.
	if err := m.notRunningLocked(); err != nil {
		return fmt.Errorf("scrape config not applied: %w", err)
	}

	if m.scrapeManager != nil {
		m.logger.Info("Applying new configuration to the running scrape manager...")

		// Scrape manager MUST be configured before discovery advertises target
		// sets. Otherwise discovery pushes a target set whose job isn't yet in
		// the scrape manager's config and reload drops it with
		// "invalid config id:<job>" — the job then never gets a scrape pool.
		if err := m.dependencies.scrapeManagerApplyConfigFn(m.scrapeManager, newConfig); err != nil {
			return fmt.Errorf("failed to apply config to scrape manager: %w", err)
		}
		if err := m.dependencies.discoveryManagerApplyConfigFn(m.discoveryManager, generateDiscoveryConfigs(newConfig.ScrapeConfigs)); err != nil {
			// Prometheus' discovery ApplyConfig returns nil (v0.315.0). Should
			// it fail, the scrape manager already runs the new jobs: rather
			// than run half a configuration, the scraper stops, and its
			// health check says why.
			m.runErr = fmt.Errorf("failed to apply config to discovery manager: %w; scraper stopped", err)
			m.logger.Error("Scraper stopped", "error", m.runErr)
			m.cancel()
			return m.runErr
		}
	}

	// Store only after the live managers accepted it, so a failed apply doesn't
	// desync the stored config from what is actually running.
	m.config = newConfig
	m.rawConfig, m.hasRawConfig = configYAML, true

	m.logger.Info("Scrape configuration applied successfully.", "job_count", len(newConfig.ScrapeConfigs))
	return nil
}

func generateDiscoveryConfigs(configs []*promconfig.ScrapeConfig) map[string]discovery.Configs {
	cfgMap := make(map[string]discovery.Configs)
	for _, sc := range configs {
		cfgMap[sc.JobName] = sc.ServiceDiscoveryConfigs
	}
	return cfgMap
}

// Run starts the scraping and discovery loops and returns once ctx ends or a
// loop stopped. The Manager runs once: a second Run, or a Run after a stop
// began, returns at once and starts nothing.
func (m *Manager) Run(ctx context.Context) {
	m.mtx.Lock()
	if m.runCtx != nil || m.stopDone != nil {
		m.mtx.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	m.runCtx, m.cancel = runCtx, cancel

	discoveryLogger := m.logger.With("subcomponent", "discovery")
	// SD providers (e.g. kubernetes) need their metrics registered, otherwise
	// NewDiscoverer fails with "invalid discovery metrics type" and no targets
	// are ever discovered. Passing nil here is a silent no-discovery trap.
	sdMetrics, err := discovery.CreateAndRegisterSDMetrics(m.registry)
	if err != nil {
		m.failStartLocked(fmt.Errorf("register discovery metrics: %w", err))
		m.mtx.Unlock()
		return
	}
	m.discoveryManager = discovery.NewManager(runCtx, discoveryLogger, m.registry, sdMetrics)

	scrapeLogger := m.logger.With("subcomponent", "scrape")
	// appendableV2 is nil on purpose: NewManager requires exactly one of
	// (appendable, appendableV2) and GrpcStorage implements the v1 Appendable.
	scrapeManager, err := scrape.NewManager(&scrape.Options{}, scrapeLogger, nil, m.storage, nil, m.registry)
	if err != nil {
		m.failStartLocked(fmt.Errorf("create scrape manager: %w", err))
		m.mtx.Unlock()
		return
	}
	m.scrapeManager = scrapeManager

	// Only apply configuration if we have valid scrape configs. Scrape manager
	// first, then discovery (see ApplyConfig — avoids "invalid config id").
	if len(m.config.ScrapeConfigs) > 0 {
		if err := m.dependencies.scrapeManagerApplyConfigFn(m.scrapeManager, m.config); err != nil {
			m.failStartLocked(fmt.Errorf("initial scrape config: %w", err))
			m.mtx.Unlock()
			return
		}
		if err := m.dependencies.discoveryManagerApplyConfigFn(m.discoveryManager, generateDiscoveryConfigs(m.config.ScrapeConfigs)); err != nil {
			m.failStartLocked(fmt.Errorf("initial discovery config: %w", err))
			m.mtx.Unlock()
			return
		}
	} else {
		m.logger.Info("No initial scrape configuration provided, waiting for dynamic config...")
	}

	m.storage.Start()
	m.runHealthy = true
	m.wg.Add(2)
	m.mtx.Unlock()

	go m.runDiscoveryLoop()
	// Pass the manager by value: Stop() nils m.scrapeManager under m.mtx, and
	// this goroutine must not read the field unlocked after that.
	go m.runScrapeLoop(scrapeManager)

	m.logger.Info("Scraper manager started.")

	<-runCtx.Done()
	m.logger.Info("Context cancelled, stopping scraper manager.")
}

// HealthError reports actual loop/startup state, independently of whether
// this scrape configuration currently has targets or has produced any samples.
func (m *Manager) HealthError() error {
	m.mtx.RLock()
	defer m.mtx.RUnlock()
	if m.runCtx == nil && m.runErr == nil {
		return errNotRunning
	}
	return m.notRunningLocked()
}

// errNotRunning is the health of a scraper that never ran, or whose run ended
// without a failure of its own (cancelled).
var errNotRunning = errors.New("scraper is not running")

// notRunningLocked is HealthError for a manager that has been started: why
// it no longer runs, or nil while it runs. Before the first Run it is nil,
// while startup is still possible. The caller holds m.mtx.
func (m *Manager) notRunningLocked() error {
	if m.runErr != nil {
		return m.runErr
	}
	if m.stopDone != nil || (m.runCtx != nil && (!m.runHealthy || m.runCtx.Err() != nil)) {
		return errNotRunning
	}
	return nil
}

// failStartLocked ends a Run that could not start: it records why, for the
// health check, cancels the run and releases what the run built. The storage
// flusher has not started yet, so stopping it under the lock returns at once.
// The scraper stays stopped. The caller holds m.mtx and returns.
func (m *Manager) failStartLocked(err error) {
	m.runErr = err
	m.logger.Error("Scraper startup failed", "error", err)
	m.cancel()
	if m.scrapeManager != nil {
		m.scrapeManager.Stop()
	}
	m.storage.Stop()
	m.scrapeManager, m.discoveryManager, m.storage = nil, nil, nil
}

// recoverLoop runs fn and turns a panic in it into its error, recovered and
// counted once like every other recovered loop (the "Panic recovered" record
// carries the stack); an error fn returns passes through.
func (m *Manager) recoverLoop(component string, fn func() error) (err error) {
	if value := background.RecoverValue(m.logger, "scraper", component, func() { err = fn() }); value != nil {
		err = fmt.Errorf("%s panic: %v", component, value)
	}
	return err
}

func (m *Manager) loopStopped(component string, err error) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.runHealthy = false
	if m.runCtx == nil || m.runCtx.Err() == nil {
		if err == nil {
			err = errors.New("loop exited unexpectedly")
		}
		m.runErr = fmt.Errorf("%s: %w", component, err)
		m.logger.Error("Scraper loop stopped unexpectedly", "component", component, "error", err)
		if m.cancel != nil {
			m.cancel()
		}
	}
}

func (m *Manager) runDiscoveryLoop() {
	defer m.wg.Done()
	m.loopStopped("discovery", m.recoverLoop("discovery", func() error {
		return m.dependencies.discoveryManagerRunFn(m.discoveryManager)
	}))
}

func (m *Manager) runScrapeLoop(sm *scrape.Manager) {
	defer m.wg.Done()
	m.loopStopped("scrape", m.recoverLoop("scrape", func() error {
		return m.dependencies.scrapeManagerRunFn(sm, m.discoveryManager.SyncCh())
	}))
}

// StopContext stops the run and waits until scrape/discovery and storage
// actually finish. Cancellation bounds the caller's wait; it does not pretend
// an uncooperative telemetry sender has stopped. No Run starts after it.
func (m *Manager) StopContext(ctx context.Context) error {
	m.mtx.Lock()
	if m.stopDone == nil {
		m.beginStopLocked()
	}
	done := m.stopDone
	m.mtx.Unlock()
	if err := background.WaitDone(ctx, done); err != nil {
		return fmt.Errorf("drain scraper: %w", err)
	}
	m.mtx.RLock()
	defer m.mtx.RUnlock()
	return m.stopErr
}

func (m *Manager) beginStopLocked() {
	m.stopDone = make(chan struct{})
	if m.cancel != nil {
		m.cancel()
	}
	scrapeManager, storage := m.scrapeManager, m.storage
	m.scrapeManager, m.storage = nil, nil
	go m.stopComponents(m.stopDone, scrapeManager, storage)
}

func (m *Manager) stopComponents(done chan struct{}, scrapeManager *scrape.Manager, storage *GrpcStorage) {
	stopErr := m.recoverLoop("stop", func() error {
		if scrapeManager != nil {
			scrapeManager.Stop()
		}
		if storage != nil {
			storage.Stop()
		}
		m.wg.Wait()
		return nil
	})
	m.finishStop(done, stopErr)
}

func (m *Manager) finishStop(done chan struct{}, stopErr error) {
	m.mtx.Lock()
	m.stopErr = stopErr
	close(done)
	m.mtx.Unlock()
	if stopErr == nil {
		m.logger.Info("Scraper manager stopped gracefully.")
	} else {
		m.logger.Error("Scraper stop incomplete", "error", stopErr)
	}
}

// SetResultSender wires the serialized send callback into the storage so
// scraped batches are shipped up the command stream. The storage exists from
// NewManager, so a sender set before Run (the command stream sets it at
// construction) is the one Run's scrapes flush to. After a failed start or a
// stop there is no storage left to flush.
func (m *Manager) SetResultSender(send func(*pb.CommandResult) error) {
	m.mtx.Lock()
	defer m.mtx.Unlock()

	if m.storage == nil {
		return
	}
	m.storage.SetResultSender(send)
	if send != nil {
		m.logger.Info("Result sender set for metric forwarding.")
	} else {
		m.logger.Info("Result sender removed. Metric forwarding paused.")
	}
}

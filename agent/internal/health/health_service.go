package health

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
)

type HealthStatus string

const (
	HealthStatusHealthy   HealthStatus = "healthy"
	HealthStatusDegraded  HealthStatus = "degraded"
	HealthStatusUnhealthy HealthStatus = "unhealthy"
	HealthStatusUnknown   HealthStatus = "unknown"
)

type ComponentHealth struct {
	Name         string                 `json:"name"`
	Status       HealthStatus           `json:"status"`
	Message      string                 `json:"message,omitempty"`
	LastChecked  time.Time              `json:"last_checked"`
	ResponseTime time.Duration          `json:"response_time"`
	Details      map[string]interface{} `json:"details,omitempty"`
}

type OverallHealth struct {
	Status     HealthStatus               `json:"status"`
	Version    string                     `json:"version"`
	Timestamp  time.Time                  `json:"timestamp"`
	Uptime     time.Duration              `json:"uptime"`
	Components map[string]ComponentHealth `json:"components"`
}

// HealthChecker checks one component. The service names every result after
// GetName, the name the checker is registered under, whatever Name
// CheckHealth put in it; checkers leave it empty.
type HealthChecker interface {
	CheckHealth(ctx context.Context) ComponentHealth
	GetName() string
}

type HealthService struct {
	logger        *slog.Logger
	collector     *metrics.Collector
	version       string
	startTime     time.Time
	checkers      map[string]HealthChecker
	lastChecks    map[string]ComponentHealth
	mu            sync.RWMutex
	checkInterval time.Duration
	checkTimeout  time.Duration
	// now is the clock for staleness and liveness; a test seam.
	now func() time.Time
	// lastTick is when the health loop last started a cycle (zero before
	// Start). Guarded by mu.
	lastTick time.Time
	// inflight names the checkers whose previous run has not returned yet.
	// Guarded by mu.
	inflight map[string]bool
}

// staleCycles and livenessCycles bound, in check cycles, how old a result may
// be before readiness discounts it, and how long the loop may go without a
// tick before liveness fails.
const (
	staleCycles    = 3
	livenessCycles = 5
)

func NewHealthService(logger *slog.Logger, collector *metrics.Collector, version string, cfg config.HealthCheckConfig) *HealthService {
	serviceLogger := logging.Component(logger, "health_service")

	return &HealthService{
		logger:        serviceLogger,
		collector:     collector,
		version:       version,
		startTime:     time.Now(),
		checkers:      make(map[string]HealthChecker),
		lastChecks:    make(map[string]ComponentHealth),
		checkInterval: cfg.Interval,
		checkTimeout:  cfg.Timeout,
		now:           time.Now,
		inflight:      make(map[string]bool),
	}
}

// cycle is how long one health loop iteration can take: the check interval,
// or the drain budget when a slow checker makes a cycle longer than that.
// Zero when no interval is configured.
func (hs *HealthService) cycle() time.Duration {
	if hs.checkInterval <= 0 {
		return 0
	}
	return max(hs.checkInterval, hs.checkTimeout+time.Second)
}

func (hs *HealthService) markTick() {
	now := hs.now() // outside the lock: a panic here must not leave it held
	hs.mu.Lock()
	hs.lastTick = now
	hs.mu.Unlock()
}

func (hs *HealthService) lastTickTime() time.Time {
	hs.mu.RLock()
	defer hs.mu.RUnlock()
	return hs.lastTick
}

// CheckerNames returns the names of the registered checkers, sorted.
func (hs *HealthService) CheckerNames() []string {
	hs.mu.RLock()
	defer hs.mu.RUnlock()
	return slices.Sorted(maps.Keys(hs.checkers))
}

func (hs *HealthService) RegisterChecker(checker HealthChecker) {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	name := checker.GetName()
	hs.checkers[name] = checker
	hs.logger.Info("Health checker registered", "name", name)
}

// Run is the check loop: one cycle at once, then one per check interval,
// until ctx ends. The agent runs it as a lifecycle loop component. A panic
// is recovered and ends the loop, which the liveness probe then reports by
// its tick age: the first tick is marked before anything can panic, so a loop
// that dies on its first cycle is reported too.
func (hs *HealthService) Run(ctx context.Context) error {
	hs.markTick()
	background.Recover(hs.logger, "health", "run", func() { hs.loop(ctx) })
	return nil
}

func (hs *HealthService) loop(ctx context.Context) {
	ticker := time.NewTicker(hs.checkInterval)
	defer ticker.Stop()

	hs.logger.Info("Health service started", "interval", hs.checkInterval)
	hs.runHealthChecks(ctx)

	for {
		select {
		case <-ctx.Done():
			hs.logger.Info("Health service stopped")
			return
		case <-ticker.C:
			hs.markTick()
			hs.runHealthChecks(ctx)
		}
	}
}

// runHealthChecks is one cycle: it claims the checkers that may run, launches
// them and stores what they answer within the check budget.
func (hs *HealthService) runHealthChecks(ctx context.Context) {
	checkers := hs.claimRuns(ctx)
	results := hs.launch(ctx, checkers)
	hs.drain(ctx, checkers, results)
}

// claimRuns marks every registered checker in flight and returns them. A
// checker whose previous run has not returned (it ignores its context) is not
// launched again: that leaked one goroutine per cycle. It stays reported as
// timed out until its run returns.
func (hs *HealthService) claimRuns(ctx context.Context) map[string]HealthChecker {
	hs.mu.Lock()
	checkers := maps.Clone(hs.checkers)
	var skipped []ComponentHealth
	for name := range checkers {
		if !hs.inflight[name] {
			hs.inflight[name] = true
			continue
		}
		delete(checkers, name)
		skipped = append(skipped, ComponentHealth{
			Name:        name,
			Status:      HealthStatusUnhealthy,
			Message:     "health check timed out: the previous check is still running",
			LastChecked: hs.now(),
		})
	}
	hs.mu.Unlock()
	for _, health := range skipped {
		hs.logger.Warn("Health checker still running from a previous cycle; skipped", "checker", health.Name)
		hs.store(ctx, health)
	}
	return checkers
}

// launch starts each checker in its own goroutine and returns the channel its
// answers arrive on, closed once every goroutine returned. The channel is
// buffered to the number of checkers, so no answer ever blocks its sender.
func (hs *HealthService) launch(ctx context.Context, checkers map[string]HealthChecker) <-chan ComponentHealth {
	var wg sync.WaitGroup
	results := make(chan ComponentHealth, len(checkers))
	for name, checker := range checkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- hs.check(ctx, name, checker)
		}()
	}
	go func() {
		wg.Wait()
		close(results)
	}()
	return results
}

// check runs one checker and returns its answer under the registered name.
// The service owns the name: results, in-flight flags and the budget's
// timeouts are all keyed by it. A panic is recovered (logged with its stack,
// counted) and answered as unhealthy: swallowing it left the checker's
// previous entry, possibly healthy, frozen in lastChecks, so a checker
// panicking every cycle kept the pod Ready on stale data.
func (hs *HealthService) check(ctx context.Context, name string, c HealthChecker) ComponentHealth {
	defer func() {
		hs.mu.Lock()
		delete(hs.inflight, name)
		hs.mu.Unlock()
	}()
	var health ComponentHealth
	start := time.Now()
	panicked := background.Recover(hs.logger.With("checker", name), "health", "checker", func() {
		checkCtx, cancel := context.WithTimeout(ctx, hs.checkTimeout)
		defer cancel()
		health = c.CheckHealth(checkCtx)
	})
	if panicked {
		health = ComponentHealth{Status: HealthStatusUnhealthy, Message: "health checker panicked; the panic is in the agent log"}
	}
	health.Name = name
	health.ResponseTime = time.Since(start)
	health.LastChecked = hs.now()
	return health
}

// drain stores each answer as it arrives under a brief lock. Holding the write
// lock across the whole drain meant one checker that ignores its checkCtx
// (e.g. an internal 30s timeout vs the 10s check budget) blocked
// GetOverallHealth, and with it /health/ready, for the difference, flapping
// the pod's readiness during dependency outages.
//
// The drain has its OWN budget: checkCtx is only advice, so a checker that
// ignores it used to hang this loop forever, freezing lastChecks on its last
// (typically healthy) values while /health/ready kept answering 200. Whoever
// hasn't answered by then is recorded unhealthy; its buffered answer, if it
// ever arrives, is simply dropped and the next cycle overwrites the entry.
func (hs *HealthService) drain(ctx context.Context, pending map[string]HealthChecker, results <-chan ComponentHealth) {
	budget := time.NewTimer(hs.checkTimeout + time.Second)
	defer budget.Stop()
	for remaining := len(pending); remaining > 0; remaining-- {
		select {
		case health, ok := <-results:
			if !ok {
				return
			}
			delete(pending, health.Name) // answered
			hs.store(ctx, health)
			hs.logger.Debug("Health check completed", "component", health.Name, "status", health.Status, "response_time", health.ResponseTime)
		case <-budget.C:
			for name := range pending {
				hs.logger.Warn("Health checker exceeded the check budget", "checker", name, "budget", hs.checkTimeout+time.Second)
				hs.store(ctx, ComponentHealth{
					Name:        name,
					Status:      HealthStatusUnhealthy,
					Message:     "health check timed out",
					LastChecked: hs.now(),
				})
			}
			return
		}
	}
}

// store makes health the checker's latest result and counts it in
// cefiro_storage_agent_health_check_failures_total when it is not healthy. Every path
// that stores a result goes through it: an answer, a panic, a checker past the
// check budget and one skipped because its previous run is still in flight.
// Counting only answers missed exactly the hung and broken checks.
func (hs *HealthService) store(ctx context.Context, health ComponentHealth) {
	hs.mu.Lock()
	hs.lastChecks[health.Name] = health
	hs.mu.Unlock()
	if hs.collector != nil && health.Status != HealthStatusHealthy {
		hs.collector.RecordHealthCheckFailure(ctx, health.Name)
	}
}

func (hs *HealthService) GetOverallHealth() OverallHealth {
	hs.mu.RLock()
	defer hs.mu.RUnlock()
	components := maps.Clone(hs.lastChecks)
	// A registered checker with no result yet (the first cycle is still
	// running) is not evidence of health either: report it unknown so
	// readiness waits for every checker.
	for name := range hs.checkers {
		if _, ok := components[name]; !ok {
			components[name] = ComponentHealth{Name: name, Status: HealthStatusUnknown, Message: "no health result yet", LastChecked: hs.now()}
		}
	}
	// A result older than staleCycles cycles is not evidence of health: the
	// loop stopped refreshing it. Report it unhealthy, keeping its last
	// status in the message.
	if limit := staleCycles * hs.cycle(); limit > 0 {
		now := hs.now()
		for name, c := range components {
			if age := now.Sub(c.LastChecked); age > limit {
				c.Message = fmt.Sprintf("health result is stale: last checked %s ago (last status %s: %s)",
					age.Truncate(time.Second), c.Status, c.Message)
				c.Status = HealthStatusUnhealthy
				components[name] = c
			}
		}
	}

	return OverallHealth{
		Status:     hs.calculateOverallStatus(components),
		Version:    hs.version,
		Timestamp:  time.Now(),
		Uptime:     time.Since(hs.startTime),
		Components: components,
	}
}

func (hs *HealthService) calculateOverallStatus(components map[string]ComponentHealth) HealthStatus {

	if len(components) == 0 {
		return HealthStatusUnknown
	}
	unhealthyCount, degradedCount, unknownCount := 0, 0, 0
	for _, component := range components {
		switch component.Status {
		case HealthStatusUnknown:
			unknownCount++
		case HealthStatusUnhealthy:
			unhealthyCount++
		case HealthStatusDegraded:
			degradedCount++
		}
	}
	if unhealthyCount > 0 {
		return HealthStatusUnhealthy
	}
	if unknownCount > 0 {
		return HealthStatusUnknown
	}
	if degradedCount > 0 {
		return HealthStatusDegraded
	}
	return HealthStatusHealthy
}

// HTTPStatus is the HTTP status a health payload answers with: 503 only when
// the agent is unhealthy; degraded is 200. The full payload (HTTPHandler) and
// the diagnostic server's summary share it.
func HTTPStatus(status HealthStatus) int {
	if status == HealthStatusUnhealthy {
		return http.StatusServiceUnavailable
	}
	return http.StatusOK
}

func (hs *HealthService) HTTPHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		health := hs.GetOverallHealth()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(HTTPStatus(health.Status))
		json.NewEncoder(w).Encode(health)
	}
}

func (hs *HealthService) ReadinessHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		health := hs.GetOverallHealth()
		if health.Status == HealthStatusHealthy || health.Status == HealthStatusDegraded {
			w.WriteHeader(http.StatusOK)
			w.Write([]byte("Ready"))
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("Not Ready"))
		}
	}
}

// LivenessHandler fails once the health loop has started and then gone
// livenessCycles cycles without a tick (it panicked out or is wedged): the
// process can no longer refresh readiness, and only a restart recovers it.
// Before Start it passes.
func (hs *HealthService) LivenessHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		last := hs.lastTickTime()
		if limit := livenessCycles * hs.cycle(); limit > 0 && !last.IsZero() && hs.now().Sub(last) > limit {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("health loop stalled"))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}
}

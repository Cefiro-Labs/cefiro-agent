package connection

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/client_golang/prometheus"
)

// MockRebootCallback simulates the reboot functionality
type MockRebootCallback struct {
	mock.Mock
	rebootCalled bool
	lastReason   string
	mu           sync.RWMutex
}

func (m *MockRebootCallback) Reboot(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Called(reason)
	m.rebootCalled = true
	m.lastReason = reason
}

func (m *MockRebootCallback) WasRebootCalled() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.rebootCalled
}

func (m *MockRebootCallback) GetLastReason() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.lastReason
}

// Helper function to create a test ConnectionMonitor
// decides is rebootDecision's verdict for the two streams' states.
func (cm *ConnectionMonitor) decides(cmdUp bool, cmdFailures int, cmdLast time.Time, reportUp bool, reportFailures int, reportLast time.Time) bool {
	_, reboot := cm.rebootDecision(
		streamSnapshot{connected: cmdUp, failures: cmdFailures, lastFailure: cmdLast},
		streamSnapshot{connected: reportUp, failures: reportFailures, lastFailure: reportLast})
	return reboot
}

func createTestConnectionMonitor() *ConnectionMonitor {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))

	cfg := &config.Config{
		ConnectionMonitor: config.ConnectionMonitorConfig{
			Enabled:              true,
			HealthCheckInterval:  100 * time.Millisecond,
			FailureThreshold:     2,
			RebootCooldownPeriod: 200 * time.Millisecond,
		},
	}
	errorHandler := errors.NewErrorHandler(logger)
	metricsCollector, _ := metrics.NewCollector(prometheus.NewRegistry())

	return NewConnectionMonitor(logger, cfg.ConnectionMonitor, errorHandler, metricsCollector)
}

func TestNewConnectionMonitor(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	cfg := &config.Config{
		ConnectionMonitor: config.ConnectionMonitorConfig{
			Enabled:              true,
			HealthCheckInterval:  5 * time.Second,
			FailureThreshold:     3,
			RebootCooldownPeriod: 30 * time.Second,
		},
	}
	errorHandler := errors.NewErrorHandler(logger)
	metricsCollector, _ := metrics.NewCollector(prometheus.NewRegistry())

	monitor := NewConnectionMonitor(logger, cfg.ConnectionMonitor, errorHandler, metricsCollector)

	require.NotNil(t, monitor)
	assert.False(t, monitor.runner.Running(), "the constructor starts nothing")
	assert.Equal(t, 5*time.Second, monitor.checkInterval)
	assert.Equal(t, 3, monitor.failureThreshold)
	assert.Equal(t, 30*time.Second, monitor.rebootDelay)
}

func TestConnectionMonitor_Start_Stop(t *testing.T) {
	monitor := createTestConnectionMonitor()
	assert.False(t, monitor.runner.Running())

	require.NoError(t, monitor.Start(context.Background()))
	assert.True(t, monitor.runner.Running(), "Start runs the loop")
	require.NoError(t, monitor.Start(context.Background()), "a repeated Start while running is a no-op")

	require.NoError(t, monitor.StopContext(context.Background()))
	assert.False(t, monitor.runner.Running(), "Stop returns once the loop did")
	require.NoError(t, monitor.StopContext(context.Background()), "a repeated Stop returns the drained result")
}

func TestConnectionMonitor_RebootLogicWithCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		monitor := createTestConnectionMonitor()
		mockRebootCallback := &MockRebootCallback{}

		monitor.SetRebootCallback(mockRebootCallback.Reboot)
		mockRebootCallback.On("Reboot", mock.AnythingOfType("string")).Return()

		// Simulate multiple consecutive failures in both services
		for i := 0; i < monitor.failureThreshold+1; i++ {
			monitor.observeCommandStream(context.Background(), false, time.Time{})
			monitor.observeReportChanges(context.Background(), false, time.Time{})
			monitor.performHealthCheck(context.Background())
		}

		// Wait long enough for the cooldown period to pass (200ms default)
		time.Sleep(250 * time.Millisecond)

		// Perform a final health check so timeSinceLastFailure is >= cooldown
		monitor.performHealthCheck(context.Background())

		// Verify reboot was called
		assert.True(t, mockRebootCallback.WasRebootCalled())
		assert.NotEmpty(t, mockRebootCallback.GetLastReason())

		mockRebootCallback.AssertExpectations(t)
	})
}

func TestConnectionMonitor_ShouldTriggerReboot(t *testing.T) {
	monitor := createTestConnectionMonitor()

	tests := []struct {
		name              string
		cmdConnected      bool
		cmdFailures       int
		cmdLastFailure    time.Time
		reportConnected   bool
		reportFailures    int
		reportLastFailure time.Time
		expectedReboot    bool
	}{
		{
			name:            "both services connected",
			cmdConnected:    true,
			cmdFailures:     0,
			reportConnected: true,
			reportFailures:  0,
			expectedReboot:  false,
		},
		{
			name:            "command stream disconnected but below threshold",
			cmdConnected:    false,
			cmdFailures:     1,
			cmdLastFailure:  time.Now(),
			reportConnected: true,
			reportFailures:  0,
			expectedReboot:  false,
		},
		{
			name:              "both services disconnected and above threshold",
			cmdConnected:      false,
			cmdFailures:       monitor.failureThreshold + 1,
			cmdLastFailure:    time.Now().Add(-300 * time.Millisecond), // Before cooldown
			reportConnected:   false,
			reportFailures:    monitor.failureThreshold + 1,
			reportLastFailure: time.Now().Add(-300 * time.Millisecond), // Before cooldown
			expectedReboot:    true,
		},
		{
			name:            "only command stream above threshold",
			cmdConnected:    false,
			cmdFailures:     monitor.failureThreshold + 1,
			cmdLastFailure:  time.Now().Add(-300 * time.Millisecond),
			reportConnected: true,
			reportFailures:  0,
			expectedReboot:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := monitor.decides(
				tt.cmdConnected, tt.cmdFailures, tt.cmdLastFailure,
				tt.reportConnected, tt.reportFailures, tt.reportLastFailure,
			)
			assert.Equal(t, tt.expectedReboot, result)
		})
	}
}

func TestConnectionMonitor_RebootReasonDetail(t *testing.T) {
	tests := []struct {
		name             string
		reason           rebootReason
		cmdFailures      int
		reportFailures   int
		expectedContains []string
		absent           string
	}{
		{"both services failed", bothStreamsDown, 5, 3, []string{"CommandStream", "ReportChanges", "5", "3"}, ""},
		{"only command stream failed", commandStreamDown, 2, 7, []string{"CommandStream", "2"}, "ReportChanges"},
		{"only report stream failed", reportChangesDown, 7, 4, []string{"ReportChanges", "4"}, "CommandStream"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reason := tt.reason.detail(streamSnapshot{failures: tt.cmdFailures}, streamSnapshot{failures: tt.reportFailures})
			for _, expected := range tt.expectedContains {
				assert.Contains(t, reason, expected)
			}
			if tt.absent != "" {
				assert.NotContains(t, reason, tt.absent)
			}
		})
	}
}

func TestConnectionMonitor_PerformHealthCheckWithoutServices(t *testing.T) {
	monitor := createTestConnectionMonitor()

	// Configurar estados iniciales
	monitor.observeCommandStream(context.Background(), false, time.Time{})
	monitor.observeReportChanges(context.Background(), false, time.Time{})

	// Ejecutar health check sin servicios configurados
	monitor.performHealthCheck(context.Background())

	// Verify the states remain as they were manually configured
	monitor.commandStream.mu.RLock()
	assert.False(t, monitor.commandStream.Connected)
	monitor.commandStream.mu.RUnlock()

	monitor.reportChanges.mu.RLock()
	assert.False(t, monitor.reportChanges.Connected)
	monitor.reportChanges.mu.RUnlock()
}

// TestConnectionMonitor_FailureCount_AccumulatesAndResetsOnSuccess verifies that:
//   - consecutive disconnection events accumulate the failure counter up to the threshold, and
//   - a single success (UpdateCommandStreamState(true)) resets the counter to zero.
func TestConnectionMonitor_FailureCount_AccumulatesAndResetsOnSuccess(t *testing.T) {
	monitor := createTestConnectionMonitor()
	threshold := monitor.failureThreshold // 2 in createTestConnectionMonitor

	// The stream was up (a first observation is not a failure), then fails up
	// to the threshold.
	monitor.observeCommandStream(context.Background(), true, time.Time{})
	for i := 0; i < threshold; i++ {
		monitor.observeCommandStream(context.Background(), false, time.Time{})
	}

	monitor.commandStream.mu.RLock()
	gotFailures := monitor.commandStream.FailureCount
	monitor.commandStream.mu.RUnlock()

	require.Equal(t, threshold, gotFailures, "failure count must accumulate to threshold")

	// A single successful update must reset the counter.
	monitor.observeCommandStream(context.Background(), true, time.Time{})

	monitor.commandStream.mu.RLock()
	gotAfterSuccess := monitor.commandStream.FailureCount
	monitor.commandStream.mu.RUnlock()

	assert.Equal(t, 0, gotAfterSuccess, "failure count must reset to 0 after a successful connection update")
}

// TestConnectionMonitor_BothDown_RebootAfterSustainedOutage proves the
// both-streams-down reboot branch fires after rebootDelay of a *sustained*
// double outage, even though every health-check tick re-reports the streams as
// still failing. Regression guard: updateConnectionState previously refreshed
// LastFailure on every failing tick, pinning timeSinceLastFailure near zero so
// the both-down branch (needs timeSinceLastFailure >= rebootDelay) never fired.
func TestConnectionMonitor_BothDown_RebootAfterSustainedOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		monitor := createTestConnectionMonitor() // rebootDelay 200ms, threshold 2

		deadline := time.Now().Add(monitor.rebootDelay + 100*time.Millisecond)
		triggered := false

		// Simulate the monitor loop: every tick re-reports both streams as failing,
		// exactly as performHealthCheck does for a dead connection.
		for time.Now().Before(deadline) {
			monitor.observeCommandStream(context.Background(), false, time.Time{})
			monitor.observeReportChanges(context.Background(), false, time.Time{})

			monitor.commandStream.mu.RLock()
			cmdC, cmdF, cmdLF := monitor.commandStream.Connected, monitor.commandStream.FailureCount, monitor.commandStream.LastFailure
			monitor.commandStream.mu.RUnlock()

			monitor.reportChanges.mu.RLock()
			repC, repF, repLF := monitor.reportChanges.Connected, monitor.reportChanges.FailureCount, monitor.reportChanges.LastFailure
			monitor.reportChanges.mu.RUnlock()

			if monitor.decides(cmdC, cmdF, cmdLF, repC, repF, repLF) {
				triggered = true
				break
			}
			time.Sleep(20 * time.Millisecond)
		}

		assert.True(t, triggered,
			"both-down reboot branch must fire after rebootDelay of sustained outage despite failures being re-reported every tick")
	})
}

// TestConnectionMonitor_FailureThreshold_TriggersReboot verifies that reaching
// the failure threshold on both streams causes decides to return true
// once enough time has passed since the last failure.
func TestConnectionMonitor_FailureThreshold_TriggersReboot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		monitor := createTestConnectionMonitor()
		// rebootDelay is 200 ms in createTestConnectionMonitor, so drive failures
		// and then sleep past the cooldown.
		for i := 0; i < monitor.failureThreshold+1; i++ {
			monitor.observeCommandStream(context.Background(), false, time.Time{})
			monitor.observeReportChanges(context.Background(), false, time.Time{})
		}

		time.Sleep(monitor.rebootDelay + 50*time.Millisecond)

		monitor.commandStream.mu.RLock()
		cmdConnected := monitor.commandStream.Connected
		cmdFailures := monitor.commandStream.FailureCount
		cmdLastFailure := monitor.commandStream.LastFailure
		monitor.commandStream.mu.RUnlock()

		monitor.reportChanges.mu.RLock()
		repConnected := monitor.reportChanges.Connected
		repFailures := monitor.reportChanges.FailureCount
		repLastFailure := monitor.reportChanges.LastFailure
		monitor.reportChanges.mu.RUnlock()

		assert.True(t,
			monitor.decides(cmdConnected, cmdFailures, cmdLastFailure, repConnected, repFailures, repLastFailure),
			"decides must return true once both streams exceed the threshold and the cooldown has elapsed")
	})
}

// The health check is the only writer of the stream states; readers run
// concurrently with it: a smoke test for -race. The streams flap while
// readers read; once both stay up, the next check reports them up with no
// failure left counted.
func TestReadersRunConcurrentlyWithTheHealthCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		monitor := createTestConnectionMonitor()
		var healthy atomic.Bool
		monitor.SetServices(probe{onProbe: func() {}, healthyFn: healthy.Load}, probe{healthyFn: healthy.Load})
		require.NoError(t, monitor.Start(context.Background()))
		defer func() { _ = monitor.StopContext(context.Background()) }()

		var wg sync.WaitGroup
		wg.Go(func() {
			for j := range 20 {
				healthy.Store(j%2 == 1)
				time.Sleep(50 * time.Millisecond)
			}
		})
		for range 4 {
			wg.Go(func() {
				for range 40 {
					_ = monitor.commandStream.snapshot()
					_ = monitor.reportChanges.snapshot()
					time.Sleep(25 * time.Millisecond)
				}
			})
		}
		wg.Wait()
		healthy.Store(true)
		time.Sleep(200 * time.Millisecond) // two health checks
		synctest.Wait()

		assert.True(t, monitor.commandStream.snapshot().connected)
		assert.True(t, monitor.reportChanges.snapshot().connected)
		for _, state := range []*ConnectionState{monitor.commandStream, monitor.reportChanges} {
			state.mu.RLock()
			assert.Zero(t, state.FailureCount, state.Name)
			state.mu.RUnlock()
		}
	})
}

// probe is the package's one fake stream service, for either stream. The
// monitor reads healthy through IsHealthy (command stream) or
// IsTransportHealthy (report stream), or healthyFn when set; the stream's
// last down error through LastDownErr; and when its reconnector saw it go
// down through DownSince (down, or downFn when set). onProbe, when set, runs
// inside each health read, for the tests that panic or park a health check.
type probe struct {
	healthy   bool
	healthyFn func() bool
	err       error
	down      time.Time
	downFn    func() time.Time
	onProbe   func()
}

func (p probe) IsHealthy() bool          { p.probed(); return p.isHealthy() }
func (p probe) IsTransportHealthy() bool { p.probed(); return p.isHealthy() }
func (p probe) LastDownErr() error       { return p.err }
func (p probe) DownSince() time.Time {
	if p.downFn != nil {
		return p.downFn()
	}
	return p.down
}
func (p probe) isHealthy() bool {
	if p.healthyFn != nil {
		return p.healthyFn()
	}
	return p.healthy
}
func (p probe) probed() {
	if p.onProbe != nil {
		p.onProbe()
	}
}

// Spec: agent-connection.md criterion 91. The monitor reads a stream through
// its service and the service's reconnector. Across a planned renewal the
// service stays healthy while it reopens (Renewing) and the reconnector opens
// no down period, so no check finds the stream down: no failure, no failure
// time, no "connection lost", whether a check lands during the reopen or
// within MinStableUp after it.
func TestMonitorCountsNoFailureForAPlannedRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		monitor := createTestConnectionMonitor()
		monitor.logger = slog.New(slog.NewTextHandler(&logs, nil))
		r := &streamutil.Reconnector{
			Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
			Name:          "command_stream",
			MinStableUp:   30 * time.Second,
			InitialSpread: -1,
			Launch:        func(fn func()) bool { fn(); return true },
			Reestablish:   func(context.Context) error { return nil },
		}
		var connected atomic.Bool
		connected.Store(true)
		stream := probe{healthyFn: func() bool { return connected.Load() || r.Renewing() }, downFn: r.DownSince}
		check := func() { monitor.observeStreams(t.Context(), stream, stream) }

		check()
		time.Sleep(15 * time.Minute)
		connected.Store(false)
		r.NoteDown(agentwire.RenewalRequired())
		check() // during the reopen
		r.Trigger(t.Context(), nil)
		connected.Store(true)
		time.Sleep(r.MinStableUp - time.Second)
		check() // reopened, not yet up for MinStableUp
		time.Sleep(r.MinStableUp)
		check()

		for _, state := range []*ConnectionState{monitor.commandStream, monitor.reportChanges} {
			snap := state.snapshot()
			require.True(t, snap.connected, state.Name)
			require.Zero(t, snap.failures, state.Name)
			require.Zero(t, snap.lastFailure, state.Name)
		}
		require.NotContains(t, logs.String(), "connection lost")
		require.NotContains(t, logs.String(), "connection failure")
	})
}

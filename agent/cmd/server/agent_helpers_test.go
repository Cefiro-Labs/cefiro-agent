package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/health"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: agent-self-termination.md criteria 2 and 3. Every exit the agent
// requests ends the run through the one service context, once, also when a
// signal races them: both API streams end once, then the service context Run
// waits on is cancelled; a failure replaces a pending restart, and the first
// request of each kind decides. The run used to be cancelled through a cancel
// runMain registered (SetRunCancel), beside the lazily derived service
// context, with a detached Shutdown when none was registered.
func TestRequestedExitCancelsServiceContextOnce(t *testing.T) {
	cfg := minimalTestConfig()
	ended := &recordedLogs{}
	reportingSvc := unstartedReporting(t, cfg, ended)
	synctest.Test(t, func(t *testing.T) {
		a := &Agent{config: cfg, logger: testLogger(), eventReportingService: reportingSvc}
		services := a.serviceContext()
		signal, sendSignal := context.WithCancel(context.Background())
		run := make(chan error, 1)
		go func() { run <- runUntilEnded(a, signal) }()

		a.requestOrderedRestart(exitAPIShutdownNotification, "rolling update")
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() { a.requestFailureExit(exitCredentialsRejected, "401 invalid_client") })
			wg.Go(func() { a.requestOrderedRestart(exitConnectionMonitorReboot, "command stream down") })
		}
		wg.Wait()
		select {
		case err := <-run:
			require.ErrorIs(t, err, context.Canceled, "a requested exit ends the run")
		case <-time.After(time.Minute):
			t.Fatal("the requested exits did not end the run")
		}
		sendSignal() // a signal after them ends nothing more
		synctest.Wait()
		require.ErrorIs(t, services.Err(), context.Canceled)
		require.Same(t, services, a.serviceContext(), "one service context per run")
		require.Equal(t, 1, ended.count("Ending ReportChanges stream for shutdown"), "the streams end once")
		require.Equal(t, &exitOutcome{code: exitCodeFailure, reason: exitCredentialsRejected, detail: "401 invalid_client"}, a.requestedExit())
	})
}

// fixedSnapshot is a Ceph connectivity record whose snapshot is fixed.
type fixedSnapshot ceph.ConnectivitySnapshot

func (f fixedSnapshot) Snapshot() ceph.ConnectivitySnapshot { return ceph.ConnectivitySnapshot(f) }

// Ceph connectivity is a degraded-only readiness signal: healthy with nothing
// to monitor or with one namespace reachable, degraded (never unhealthy) when
// none is.
func TestCephHealthChecker_CheckHealth(t *testing.T) {
	for _, tc := range []struct {
		name     string
		snapshot fixedSnapshot
		status   health.HealthStatus
		message  string
	}{
		{"no namespaces monitored", fixedSnapshot{}, health.HealthStatusHealthy, "No Ceph namespaces to monitor"},
		{"some namespaces reachable", fixedSnapshot{Monitored: 2, Connected: 1}, health.HealthStatusHealthy, "1/2 Ceph namespace(s) reachable"},
		{"namespaces exist but none reachable", fixedSnapshot{Monitored: 2}, health.HealthStatusDegraded, "0/2 Ceph namespace(s) reachable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := cephHealthChecker{checker: tc.snapshot}.CheckHealth(context.Background())
			assert.Equal(t, tc.status, result.Status)
			assert.Equal(t, tc.message, result.Message)
			assert.Equal(t, map[string]interface{}{"monitored": tc.snapshot.Monitored, "connected": tc.snapshot.Connected}, result.Details)
		})
	}
}

// Spec: docs/specs/ceph-connection-and-collection.md, criterion 12. Ceph
// connectivity only degrades: for every connectivity snapshot, the
// ceph_connectivity check is healthy or degraded, never unhealthy, and the
// readiness handler of a health service that runs it answers Ready.
func TestCephConnectivityOnlyDegrades(t *testing.T) {
	for monitored := range 5 {
		for connected := range monitored + 1 {
			snapshot := fixedSnapshot{Monitored: monitored, Connected: connected}
			t.Run(fmt.Sprintf("%d of %d reachable", connected, monitored), func(t *testing.T) {
				want := health.HealthStatusHealthy
				if monitored > 0 && connected == 0 {
					want = health.HealthStatusDegraded
				}
				require.Equal(t, want, cephHealthChecker{checker: snapshot}.CheckHealth(context.Background()).Status)
				synctest.Test(t, func(t *testing.T) {
					hs := health.NewHealthService(testLogger(), nil, "test", config.HealthCheckConfig{Interval: time.Second, Timeout: time.Second})
					hs.RegisterChecker(cephHealthChecker{checker: snapshot})
					ctx, cancel := context.WithCancel(context.Background())
					done := make(chan error, 1)
					go func() { done <- hs.Run(ctx) }()
					defer func() { cancel(); <-done }()
					time.Sleep(time.Second)
					synctest.Wait()
					rec := httptest.NewRecorder()
					hs.ReadinessHandler()(rec, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
					require.Equal(t, http.StatusOK, rec.Code, "Ceph connectivity %d of %d keeps the agent Ready", connected, monitored)
					require.Equal(t, want, hs.GetOverallHealth().Components["ceph_connectivity"].Status)
				})
			})
		}
	}
}

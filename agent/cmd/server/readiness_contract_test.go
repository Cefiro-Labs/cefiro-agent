package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/health"

	"github.com/stretchr/testify/require"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

// Spec: agent-connection.md criterion 17. Readiness needs both streams: of
// the four combinations only both up is healthy. One stream up used to be the
// regression the stream checker exists for: a pod reporting 1/1 while
// ReportChanges is down shows an agent online that reports nothing.
func TestStreamReadinessNeedsBothStreams(t *testing.T) {
	for _, tc := range []struct {
		cmd, rep bool
		want     health.HealthStatus
	}{
		{false, false, health.HealthStatusUnhealthy},
		{true, false, health.HealthStatusUnhealthy},
		{false, true, health.HealthStatusUnhealthy},
		{true, true, health.HealthStatusHealthy},
	} {
		t.Run(fmt.Sprintf("command_stream=%t,report_changes=%t", tc.cmd, tc.rep), func(t *testing.T) {
			status, message := streamReadiness(tc.cmd, tc.rep)
			require.Equal(t, tc.want, status)
			if tc.want != health.HealthStatusHealthy {
				require.Contains(t, message, fmt.Sprintf("command_stream=%t, report_changes=%t", tc.cmd, tc.rep))
			}
		})
	}
}

// Spec: agent-connection.md criterion 17 and the Connected table. NewAgent
// registers exactly the readiness checkers the spec lists, and with every
// dependency failing each gives the status the table says: the API transport,
// the token, the Kubernetes API and the streams make the agent NotReady; the
// scraper, memory, goroutines and Ceph only degrade it, which keeps it Ready.
func TestReadinessCheckerSetMatchesSpec(t *testing.T) {
	want := map[string]health.HealthStatus{
		"api_connectivity":        health.HealthStatusUnhealthy,
		"token_manager":           health.HealthStatusUnhealthy,
		"kubernetes_connectivity": health.HealthStatusUnhealthy,
		"api_streams":             health.HealthStatusUnhealthy,
		"scraper":                 health.HealthStatusDegraded,
		"memory_usage":            health.HealthStatusDegraded,
		"goroutine_count":         health.HealthStatusDegraded,
		"ceph_connectivity":       health.HealthStatusDegraded,
	}
	names := make([]string, 0, len(want))
	for name := range want {
		names = append(names, name)
	}

	cfg, logger, restCfg, typed := newAgentTestInputs(t)
	agent, err := NewAgent(cfg, logger, &fakeTokenManager{}, restCfg, typed)
	require.NoError(t, err)
	require.ElementsMatch(t, names, agent.readiness.CheckerNames(), "the readiness gate changed: update agent-connection.md (Connected)")

	// The agent was never run: neither stream is up.
	failing := readinessCheckers(newTestAgent(t), nil, nil, kubefake.NewSimpleClientset(),
		scraperHealthChecker{manager: scraperHealthStub{err: errors.New("scrape loop failed")}},
		config.HealthCheckConfig{MemoryWarningThresholdMB: 1, MemoryCriticalThresholdMB: 1, GoroutineWarningThreshold: 1, GoroutineCriticalThreshold: 1},
		cephHealthChecker{checker: fixedSnapshot{Monitored: 2}})
	got := map[string]health.HealthStatus{}
	for _, checker := range failing {
		got[checker.GetName()] = checker.CheckHealth(context.Background()).Status
	}
	require.Equal(t, want, got)
}

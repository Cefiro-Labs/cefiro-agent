package main

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/health"
	"context"
	"errors"
	"github.com/stretchr/testify/require"
	"testing"
)

type scraperHealthStub struct{ err error }

func (s scraperHealthStub) HealthError() error { return s.err }

// Spec: agent-connection.md, Connected (OD-P5). A scraper loop failure is
// shown, degraded, but never makes the agent NotReady.
func TestScraperHealthCheckerExposesFailureWithoutDisconnectingStreams(t *testing.T) {
	for _, err := range []error{nil, errors.New("scrape loop failed")} {
		h := scraperHealthChecker{manager: scraperHealthStub{err: err}}.CheckHealth(context.Background())
		require.Equal(t, "scraper", scraperHealthChecker{}.GetName())
		if err == nil {
			require.Equal(t, health.HealthStatusHealthy, h.Status)
		} else {
			require.Equal(t, health.HealthStatusDegraded, h.Status)
			require.Contains(t, h.Message, err.Error())
		}
	}
}

package main

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/health"
	"context"
)

// scraperHealthChecker reports the embedded scraper's loops. Degraded-only
// (OD-P5): a scrape or discovery loop failure costs metrics, not the agent's
// job, so it keeps the agent Ready and shows on /health/details.
type scraperHealthChecker struct {
	manager interface{ HealthError() error }
}

func (s scraperHealthChecker) GetName() string { return "scraper" }
func (s scraperHealthChecker) CheckHealth(context.Context) health.ComponentHealth {
	result := health.ComponentHealth{Status: health.HealthStatusHealthy, Message: "Scrape and discovery loops are running"}
	if err := s.manager.HealthError(); err != nil {
		result.Status = health.HealthStatusDegraded
		result.Message = err.Error()
	}
	return result
}

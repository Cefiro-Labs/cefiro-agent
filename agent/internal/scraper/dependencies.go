package scraper

import (
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/discovery/targetgroup"
	"github.com/prometheus/prometheus/scrape"
)

// managerDependencies are the Prometheus calls that apply a configuration or
// run a loop, fixed when the Manager is built. Tests replace them to make a
// start, an apply or a loop fail (kubelet-and-node-telemetry.md criterion 54)
// or to count what reaches Prometheus; production uses
// defaultManagerDependencies.
type managerDependencies struct {
	discoveryManagerRunFn         func(*discovery.Manager) error
	discoveryManagerApplyConfigFn func(*discovery.Manager, map[string]discovery.Configs) error
	scrapeManagerRunFn            func(*scrape.Manager, <-chan map[string][]*targetgroup.Group) error
	scrapeManagerApplyConfigFn    func(*scrape.Manager, *promconfig.Config) error
}

func defaultManagerDependencies() *managerDependencies {
	return &managerDependencies{
		discoveryManagerRunFn:         func(m *discovery.Manager) error { return m.Run() },
		discoveryManagerApplyConfigFn: func(m *discovery.Manager, c map[string]discovery.Configs) error { return m.ApplyConfig(c) },
		scrapeManagerRunFn:            func(m *scrape.Manager, ch <-chan map[string][]*targetgroup.Group) error { return m.Run(ch) },
		scrapeManagerApplyConfigFn:    func(m *scrape.Manager, c *promconfig.Config) error { return m.ApplyConfig(c) },
	}
}

package scraper

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/scrape"
	"github.com/stretchr/testify/require"
)

// Kubelet spec criteria 10 and 13: every configuration the scraper runs has
// passed the pushed-configuration validation, whoever hands it over.
// ApplyConfig refuses a document outside the rules itself, before its
// transform runs and before anything is stored or reaches the running scrape
// and discovery managers: the previous configuration keeps running. A
// refused document's environment never reaches the scraper's log, and a
// re-apply validates what it reinstalls.
func TestManagerApplyConfigRefusesUnvalidatedYAML(t *testing.T) {
	const secret = "s3cr3t-from-the-agent-environment"
	t.Setenv("CEFIRO_TEST_PUSHED_SECRET", secret)
	sink := &syncBuffer{}
	deps := defaultManagerDependencies()
	var scrapeApplies, discoveryApplies, transforms atomic.Int32
	scrapeApply, discoveryApply := deps.scrapeManagerApplyConfigFn, deps.discoveryManagerApplyConfigFn
	deps.scrapeManagerApplyConfigFn = func(sm *scrape.Manager, c *promconfig.Config) error {
		scrapeApplies.Add(1)
		return scrapeApply(sm, c)
	}
	deps.discoveryManagerApplyConfigFn = func(dm *discovery.Manager, c map[string]discovery.Configs) error {
		discoveryApplies.Add(1)
		return discoveryApply(dm, c)
	}
	m := newManagerWithDependencies(debugLogger(sink), deps)
	m.SetConfigTransform(func(*promconfig.Config) error { transforms.Add(1); return nil })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); m.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
		require.NoError(t, m.StopContext(context.Background()))
	})
	require.Eventually(t, func() bool { return m.HealthError() == nil }, 5*time.Second, time.Millisecond)

	accepted := podJob("")
	require.NoError(t, m.ApplyConfig(ctx, accepted))
	m.mtx.RLock()
	running := m.config
	m.mtx.RUnlock()
	require.Len(t, running.ScrapeConfigs, 1)
	applied := [2]int32{scrapeApplies.Load(), discoveryApplies.Load()}
	require.Equal(t, [2]int32{1, 1}, applied)
	require.EqualValues(t, 1, transforms.Load())

	for name, y := range map[string]string{
		"arbitrary static target": pushedConfigAttacks["static target"],
		"token to every kubelet":  nodeJobRules("    metrics_path: /metrics/cadvisor\n", ""),
		"explicit redirects":      podJob("    follow_redirects: true\n"),
		"agent environment":       "global:\n  external_labels:\n    leak: $CEFIRO_TEST_PUSHED_SECRET\n" + podJob(""),
		"does not load":           "scrape_configs: {{{",
	} {
		err := m.ApplyConfig(ctx, y)
		var rejected *RejectedError
		require.ErrorAsf(t, err, &rejected, "%s: applied without validation", name)
		require.Truef(t, strings.HasPrefix(err.Error(), "scrape config rejected: "), "%s: %v", name, err)
		m.mtx.RLock()
		config, raw := m.config, m.rawConfig
		m.mtx.RUnlock()
		require.Samef(t, running, config, "%s: a refused document replaced the running configuration", name)
		require.Equalf(t, accepted, raw, "%s: a refused document was stored for re-apply", name)
		require.Equalf(t, applied, [2]int32{scrapeApplies.Load(), discoveryApplies.Load()}, "%s: a refused document reached the scrape or discovery manager", name)
		require.EqualValuesf(t, 1, transforms.Load(), "%s: the transform ran before validation", name)
	}
	require.NotContains(t, sink.String(), secret, "a refused document's expanded $VAR reached the scraper's log")

	require.NoError(t, m.Reapply())
	require.EqualValues(t, 2, transforms.Load(), "the re-apply reinstalls the accepted document")
}

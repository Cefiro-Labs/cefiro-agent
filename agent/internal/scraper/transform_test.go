package scraper

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kubelet"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/scrapeconfig"

	"github.com/prometheus/client_golang/prometheus"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/scrape"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

func TestManager_ConfigTransformAndReapply(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)))
	// Reapply before any config is a no-op.
	require.NoError(t, m.Reapply())

	suffix := "-a"
	m.SetConfigTransform(func(c *promconfig.Config) error {
		for _, sc := range c.ScrapeConfigs {
			sc.JobName += suffix
		}
		return nil
	})
	require.NoError(t, m.ApplyConfig(context.Background(), podJob("")))
	assert.Equal(t, "pods-a", m.config.ScrapeConfigs[0].JobName)

	// Reapply re-runs the transform on the raw pushed YAML, not on the
	// already-transformed config.
	suffix = "-b"
	require.NoError(t, m.Reapply())
	assert.Equal(t, "pods-b", m.config.ScrapeConfigs[0].JobName)

	m.SetConfigTransform(func(*promconfig.Config) error { return errors.New("boom") })
	require.Error(t, m.Reapply())
	assert.Equal(t, "pods-b", m.config.ScrapeConfigs[0].JobName, "a failed transform must keep the running config")
}

// A Reapply racing a newer ApplyConfig never re-installs the older document:
// once both return, the newer one runs. Reapply used to read the stored YAML,
// release the lock and apply it later, which could undo a set_scrape_config
// that landed in between.
func TestReapplyNeverUndoesAConcurrentApply(t *testing.T) {
	job := func(name string) string {
		return strings.Replace(podJob(""), "job_name: pods", "job_name: "+name, 1)
	}
	for i := range 300 {
		m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)))
		m.SetConfigTransform(func(*promconfig.Config) error { return nil })
		require.NoError(t, m.ApplyConfig(context.Background(), job("old")))

		start := make(chan struct{})
		done := make(chan error, 2)
		go func() { <-start; done <- m.Reapply() }()
		go func() { <-start; done <- m.ApplyConfig(context.Background(), job("new")) }()
		close(start)
		require.NoError(t, <-done)
		require.NoError(t, <-done)
		require.Equalf(t, "new", m.config.ScrapeConfigs[0].JobName, "iteration %d: a re-apply undid the newer configuration", i)
		require.Equal(t, job("new"), m.rawConfig)
	}
}

// The kubelet access rewrite of the pushed default config must still be
// accepted by the real scrape and discovery managers, in every mode.
func TestKubeletRewrittenDefaultConfigAppliesToManagers(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// With the kubelet reader's token file (kubelet spec criterion 36) and
	// without it (older charts, with AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true).
	reader := kubelet.TokenOptions{ServiceAccount: "cefiro-storage-agent-kubelet-reader", Namespace: "cefiro-storage-agent", File: "/var/run/cefiro/kubelet-token/token"}
	for _, tc := range []struct {
		mode  kubelet.Mode
		token kubelet.TokenOptions
	}{{kubelet.ModeDirect, reader}, {kubelet.ModeAuto, reader}, {kubelet.ModeDirect, kubelet.TokenOptions{UseAgentToken: true}}, {kubelet.ModeProxy, kubelet.TokenOptions{}}} {
		mode := tc.mode
		t.Run(string(mode)+"/reader="+tc.token.ServiceAccount, func(t *testing.T) {
			kc, err := kubelet.New(&rest.Config{Host: "https://apiserver.invalid"}, fake.NewSimpleClientset(), kubelet.Options{Mode: mode, InsecureSkipVerify: true, Token: tc.token}, logger)
			require.NoError(t, err)
			cfg, err := promconfig.Load(scrapeconfig.DefaultYAML, logger)
			require.NoError(t, err)
			require.NoError(t, kc.RewriteScrapeConfig(cfg))

			reg := prometheus.NewRegistry()
			store := startedStorage(logger)
			defer store.Stop()
			sm, err := scrape.NewManager(&scrape.Options{}, logger, nil, store, nil, reg)
			require.NoError(t, err)
			require.NoError(t, sm.ApplyConfig(cfg))
			sdMetrics, err := discovery.CreateAndRegisterSDMetrics(reg)
			require.NoError(t, err)
			dm := discovery.NewManager(context.Background(), logger, reg, sdMetrics)
			require.NoError(t, dm.ApplyConfig(generateDiscoveryConfigs(cfg.ScrapeConfigs)))
		})
	}
}

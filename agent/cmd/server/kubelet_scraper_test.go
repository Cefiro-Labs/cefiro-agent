package main

import (
	"io"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kubelet"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/scrapeconfig"

	promconfig "github.com/prometheus/prometheus/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

// recordingScraper records what the kubelet wiring installs on the scraper.
type recordingScraper struct {
	transform func(*promconfig.Config) error
	reapplied int
}

func (r *recordingScraper) SetConfigTransform(fn func(*promconfig.Config) error) { r.transform = fn }
func (r *recordingScraper) Reapply() error                                       { r.reapplied++; return nil }

// Spec: kubelet-and-node-telemetry.md criterion 36 (composition). The
// scraper the agent builds rewrites the pushed kubelet jobs through the
// kubelet access client in direct and auto mode, and re-applies the pushed
// configuration when a node switches path; in proxy mode the pushed jobs are
// scraped as pushed.
func TestKubeletScraperWiringFollowsTheAccessMode(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reader := kubelet.TokenOptions{ServiceAccount: "cefiro-storage-agent-kubelet-reader", Namespace: "cefiro-storage-agent", File: "/var/run/cefiro/kubelet-token/token"}
	for _, tc := range []struct {
		mode    kubelet.Mode
		rewrite bool
	}{{kubelet.ModeDirect, true}, {kubelet.ModeAuto, true}, {kubelet.ModeProxy, false}} {
		t.Run(string(tc.mode), func(t *testing.T) {
			client, err := kubelet.New(&rest.Config{Host: "https://apiserver.invalid"}, kubefake.NewSimpleClientset(),
				kubelet.Options{Mode: tc.mode, InsecureSkipVerify: true, Token: reader}, logger)
			require.NoError(t, err)
			cfg := minimalTestConfig()
			cfg.K8s.KubeletAccess = string(tc.mode)
			scrapers := &recordingScraper{}
			wireKubeletScraper(logger, cfg, client, scrapers)

			if !tc.rewrite {
				assert.Nil(t, scrapers.transform, "proxy mode scrapes the pushed jobs as pushed")
				return
			}
			require.NotNil(t, scrapers.transform, "the access client's rewrite is installed")
			pushed, err := promconfig.Load(scrapeconfig.DefaultYAML, logger)
			require.NoError(t, err)
			plain, err := promconfig.Load(scrapeconfig.DefaultYAML, logger)
			require.NoError(t, err)
			require.NoError(t, scrapers.transform(pushed))
			assert.NotEqual(t, plain.String(), pushed.String(), "the installed transform rewrote the kubelet jobs")
		})
	}
}

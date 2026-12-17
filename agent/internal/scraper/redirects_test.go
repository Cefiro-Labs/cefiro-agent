package scraper

// Pushed scrape jobs never follow redirects and never read an unbounded body
// (docs/specs/kubelet-and-node-telemetry.md, criteria 23 and 29): Prometheus
// would re-send the service-account token to whatever host a redirect names,
// would let a credential-free job be sent to any host, and reads a scrape body
// without limit by default.

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kubelet"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/scrapeconfig"

	promconfig "github.com/prometheus/prometheus/config"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

// The DefaultYAML of every API released before follow_redirects: false was
// added, pinned as text (preChangeAPIDefaultYAML), with its pod and endpoints
// discovery scoped to namespaces as every API since then sends it: the
// omitted follow_redirects and bounds are still filled, never refused. The
// verbatim document discovers in every namespace and is refused
// (TestPushedScrapeConfigRequiresNamespacesForDiscoveredTargets).
func oldAPIDefaultYAML(t *testing.T) string {
	t.Helper()
	doc := preChangeAPIDefaultYAML(t)
	scoped := strings.ReplaceAll(doc, "      - role: endpoints\n", "      - role: endpoints\n        namespaces: {names: [rook-ceph]}\n")
	scoped = strings.ReplaceAll(scoped, "      - role: pod\n", "      - role: pod\n        namespaces: {names: [rook-ceph]}\n")
	require.NotEqual(t, doc, scoped)
	return scoped
}

func preChangeAPIDefaultYAML(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("testdata/default-scrape-config-before-follow-redirects.yaml")
	require.NoError(t, err)
	rest := strings.SplitN(string(b), "global:", 2)[1]
	for _, field := range []string{"follow_redirects", "body_size_limit", "sample_limit", "namespaces"} {
		require.NotContains(t, rest, field, "the fixture must be the pre-change document")
	}
	return string(b)
}

// carriesCredentials is deliberately wider than what ValidatePushedConfig
// lets through: any credential at all counts.
func carriesCredentials(sc *promconfig.ScrapeConfig) bool {
	h := sc.HTTPClientConfig
	return h.Authorization != nil || h.BearerToken != "" || h.BearerTokenFile != "" || h.BasicAuth != nil || h.OAuth2 != nil
}

// requireBoundedNoRedirects: every job the scraper runs has follow_redirects
// false and the per-scrape body and sample bounds.
func requireBoundedNoRedirects(t *testing.T, cfg *promconfig.Config) {
	t.Helper()
	credentialed := 0
	require.NotEmpty(t, cfg.ScrapeConfigs)
	for _, sc := range cfg.ScrapeConfigs {
		if carriesCredentials(sc) {
			credentialed++
		}
		require.Falsef(t, sc.HTTPClientConfig.FollowRedirects, "job %q follows redirects", sc.JobName)
		require.EqualValuesf(t, specBodyLimit(sc), sc.BodySizeLimit, "job %q body_size_limit", sc.JobName)
		require.EqualValuesf(t, specMaxSamples, sc.SampleLimit, "job %q sample_limit", sc.JobName)
	}
	require.NotZero(t, credentialed, "no credentialed job: the check proves nothing")
}

// Old API -> new agent and new API -> new agent: both documents are accepted,
// and every job the scraper runs is bounded and never follows redirects, in
// every kubelet access mode, on apply and re-apply.
func TestEveryPushedJobRunsBoundedWithoutRedirectsAcrossAPIVersions(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for name, doc := range map[string]string{
		"old api (fields omitted)": oldAPIDefaultYAML(t),
		"new api (fields set)":     scrapeconfig.DefaultYAML,
	} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, validatePushedYAML(doc))
			for _, mode := range []kubelet.Mode{kubelet.ModeDirect, kubelet.ModeAuto, kubelet.ModeProxy} {
				kc, err := kubelet.New(&rest.Config{Host: "https://apiserver.invalid"}, fake.NewSimpleClientset(), kubelet.Options{Mode: mode, Token: kubelet.TokenOptions{UseAgentToken: true}}, logger)
				require.NoError(t, err)
				m := NewManager(logger)
				m.SetConfigTransform(kc.RewriteScrapeConfig)
				require.NoError(t, m.ApplyConfig(context.Background(), doc))
				requireBoundedNoRedirects(t, m.config)
				require.NoError(t, m.Reapply())
				requireBoundedNoRedirects(t, m.config)
			}
		})
	}
}

// A lower explicit bound is kept, not raised to the cap.
func TestPushedLowerScrapeBoundsAreKept(t *testing.T) {
	cfg, err := promconfig.Load(podJob("    body_size_limit: 1MB\n    sample_limit: 10\n"), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	NormalizePushedConfig(cfg)
	require.EqualValues(t, 1<<20, cfg.ScrapeConfigs[0].BodySizeLimit)
	require.EqualValues(t, 10, cfg.ScrapeConfigs[0].SampleLimit)
	require.NoError(t, ValidatePushedConfig(cfg))
}

// The parsed form, as ValidatePushedConfig receives it: an omitted field loads
// as Prometheus' default (follow, unlimited) and is refused until normalized.
func TestValidatePushedConfigRefusesUnnormalizedJobs(t *testing.T) {
	cfg, err := promconfig.Load(oldAPIDefaultYAML(t), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	err = ValidatePushedConfig(cfg)
	require.ErrorContains(t, err, "follow_redirects must be false")
	require.ErrorContains(t, err, "body_size_limit")
	require.ErrorContains(t, err, "sample_limit")
	NormalizePushedConfig(cfg)
	require.NoError(t, ValidatePushedConfig(cfg))
}

// An explicit follow_redirects: true is refused on every job, not silently
// rewritten.
func TestPushedScrapeConfigRefusesExplicitRedirects(t *testing.T) {
	explicit := strings.ReplaceAll(scrapeconfig.DefaultYAML, "follow_redirects: false", "follow_redirects: true")
	require.NotEqual(t, scrapeconfig.DefaultYAML, explicit)
	require.ErrorContains(t, validatePushedYAML(explicit), "follow_redirects: true is not allowed")
	require.ErrorContains(t, validatePushedYAML(nodeJob("    follow_redirects: true\n")), "follow_redirects: true is not allowed")
	require.ErrorContains(t, validatePushedYAML(podJob("    follow_redirects: true\n")), "follow_redirects: true is not allowed")

	require.NoError(t, validatePushedYAML(nodeJob("    follow_redirects: false\n")))
	require.NoError(t, validatePushedYAML(podJob("    follow_redirects: false\n")))
}

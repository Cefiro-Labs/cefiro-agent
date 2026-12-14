package scraper

// A pushed relabel rule must not forge a discovered label that a later,
// allowed rule copies into the target (docs/specs/kubelet-and-node-telemetry.md,
// criterion 28). Each fixture is first run through Prometheus' own target
// construction to show the bypass is real when unchecked, then must be refused.

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/scrape"
	"github.com/stretchr/testify/require"
)

// The kubelet reader's token file is attached by the agent's own rewrite,
// after validation; a pushed configuration may not name it (or any other file)
// as a credential (kubelet spec criterion 36).
func TestKubeletReaderTokenFileCannotBePushed(t *testing.T) {
	const reader = "/var/run/cefiro/kubelet-token/token"
	for name, y := range map[string]string{
		"bearer_token_file": strings.Replace(nodeJob(""), saToken, reader, 1),
		"credentials_file": `scrape_configs:
  - job_name: kubelet
    scheme: https
    kubernetes_sd_configs:
      - role: node
    authorization:
      credentials_file: ` + reader + `
    tls_config:
      ca_file: ` + saCA + `
`,
	} {
		t.Run(name, func(t *testing.T) {
			require.Contains(t, y, reader)
			require.ErrorContains(t, validatePushedYAML(y), "the only allowed credential")
		})
	}
}

func TestPushedRelabelCannotForgeDiscoveredLabels(t *testing.T) {
	pod := model.LabelSet{"__address__": "10.0.0.7:8080", "__meta_kubernetes_pod_ip": "10.0.0.7"}
	node := model.LabelSet{"__address__": "10.0.0.8:10250", "__meta_kubernetes_node_name": "n1"}
	for name, tc := range map[string]struct {
		yaml       string
		group      model.LabelSet
		label, bad string
	}{
		"pod ip into address":     {forgedPodIP, pod, model.AddressLabel, "evil.example.com:80"},
		"node name into the path": {forgedNodeName, node, model.MetricsPathLabel, "/api/v1/nodes/http:n1:9100/proxy/x/proxy/metrics"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := promconfig.Load(tc.yaml, slog.New(slog.DiscardHandler))
			require.NoError(t, err)
			res, err := scrape.PopulateLabels(labels.NewBuilder(labels.EmptyLabels()), cfg.ScrapeConfigs[0], tc.group, nil)
			require.NoError(t, err)
			require.Equal(t, tc.bad, res.Get(tc.label), "the fixture no longer forges the target, so it proves nothing")

			require.ErrorContains(t, validatePushedYAML(tc.yaml), "__meta_kubernetes_")
		})
	}
}

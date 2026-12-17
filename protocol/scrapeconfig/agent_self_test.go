package scrapeconfig

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strconv"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"
	"github.com/prometheus/prometheus/util/strutil"
	"gopkg.in/yaml.v3"
)

// Agent metrics spec (docs/specs/agent-metrics.md) criterion 9: agent-self
// keeps the five agent series and go_goroutines; for agents that predate the
// rename, their old names; and nothing else, the retired
// cefiro_storage_agent_runtime_goroutines included.
func TestAgentSelfKeepsCurrentAndPreRenameSeries(t *testing.T) {
	var cfg struct {
		ScrapeConfigs []struct {
			JobName string `yaml:"job_name"`
			Metric  []struct {
				SourceLabels []string `yaml:"source_labels"`
				Regex        string   `yaml:"regex"`
				Action       string   `yaml:"action"`
			} `yaml:"metric_relabel_configs"`
		} `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(DefaultYAML), &cfg); err != nil {
		t.Fatal(err)
	}
	var keep *regexp.Regexp
	for _, sc := range cfg.ScrapeConfigs {
		for _, rc := range sc.Metric {
			if sc.JobName == "agent-self" && rc.Action == "keep" && len(rc.SourceLabels) == 1 && rc.SourceLabels[0] == "__name__" {
				keep = regexp.MustCompile("^(?:" + rc.Regex + ")$") // Prometheus anchors relabel regexes
			}
		}
	}
	if keep == nil {
		t.Fatal("agent-self has no __name__ keep rule")
	}
	for _, name := range []string{
		"cefiro_storage_agent_data_dropped_total", "cefiro_storage_agent_reporting_queue_depth",
		"cefiro_storage_agent_connection_send_failures_total", "cefiro_storage_agent_connection_heartbeat_failures_total",
		"cefiro_storage_agent_connection_state_changes_total", "go_goroutines",
		// Agents that predate the rename.
		"agent_change_dropped_total", "agent_change_queue_length", "agent_send_failures_total",
		"agent_heartbeat_failures_total", "agent_connection_state_changes_total", "agent_goroutines",
	} {
		if !keep.MatchString(name) {
			t.Errorf("agent-self drops %s", name)
		}
	}
	for _, name := range []string{
		"go_threads", "go_memstats_heap_alloc_bytes", "cefiro_storage_agent_errors_total", "cefiro_storage_agent_runtime_memory_bytes",
		"agent_commands_total", "cefiro_storage_agent_data_dropped_total_extra", "otel_scope_info", "go_goroutines_total",
		"cefiro_storage_agent_runtime_goroutines",
	} {
		if keep.MatchString(name) {
			t.Errorf("agent-self keeps %s", name)
		}
	}
}

// Agent metrics spec criterion 9: agent-self scrapes the agent pod as the
// chart renders it (ui/public/install/agent.yaml, generated from
// deploy/helm/cefiro-storage-agent): exactly one target, on the container port named
// metrics, whatever number config.metricsPort gives it. The discovered label
// set is the one Prometheus' pod role builds: one target per container port
// at pod IP:port, the pod's labels as __meta_kubernetes_pod_label_<name>.
func TestAgentSelfKeepsChartRenderedPod(t *testing.T) {
	manifestPath := os.Getenv("CEFIRO_AGENT_MANIFEST")
	if manifestPath == "" {
		t.Skip("set CEFIRO_AGENT_MANIFEST to verify against a rendered agent manifest")
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	type container struct {
		Name  string `yaml:"name"`
		Ports []struct {
			Name          string `yaml:"name"`
			ContainerPort int    `yaml:"containerPort"`
		} `yaml:"ports"`
	}
	var podLabels map[string]string
	var containers []container
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	for {
		var doc struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
			Spec struct {
				Template struct {
					Metadata struct {
						Labels map[string]string `yaml:"labels"`
					} `yaml:"metadata"`
					Spec struct {
						Containers []container `yaml:"containers"`
					} `yaml:"spec"`
				} `yaml:"template"`
			} `yaml:"spec"`
		}
		if err := dec.Decode(&doc); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if doc.Kind == "Deployment" && doc.Metadata.Name == "cefiro-storage-agent" {
			podLabels, containers = doc.Spec.Template.Metadata.Labels, doc.Spec.Template.Spec.Containers
		}
	}
	if podLabels == nil {
		t.Fatal("no cefiro-storage-agent Deployment in the rendered manifest")
	}
	var targets []agentSelfTarget
	metricsPort := 0
	for _, c := range containers {
		for _, p := range c.Ports {
			targets = append(targets, agentSelfTarget{c.Name, p.Name, p.ContainerPort})
			if p.Name == "metrics" {
				metricsPort = p.ContainerPort
			}
		}
	}
	if metricsPort == 0 {
		t.Fatal("the rendered agent pod has no port named metrics")
	}
	kept := scrapeAgentSelf(t, podLabels, targets)
	if want := []string{fmt.Sprintf("10.42.0.7:%d", metricsPort)}; !slices.Equal(kept, want) {
		t.Errorf("agent-self keeps %v from the rendered pod, want %v", kept, want)
	}

	// The chart labels the pod with a stable component label too: a release
	// that renamed itself (nameOverride) changes app.kubernetes.io/name but is
	// still the agent.
	if podLabels["app.kubernetes.io/component"] != "cefiro-storage-agent" {
		t.Errorf("the rendered agent pod is labelled %v, want app.kubernetes.io/component=cefiro-storage-agent", podLabels)
	}
	renamed := map[string]string{"app.kubernetes.io/name": "my-agent", "app.kubernetes.io/component": podLabels["app.kubernetes.io/component"]}
	if kept := scrapeAgentSelf(t, renamed, []agentSelfTarget{{"agent", "metrics", 9191}}); !slices.Equal(kept, []string{"10.42.0.7:9191"}) {
		t.Errorf("agent-self keeps %v from a pod of a renamed release", kept)
	}
	// A metrics port moved by config.metricsPort is scraped where it is.
	if kept := scrapeAgentSelf(t, podLabels, []agentSelfTarget{{"agent", "metrics", 9191}, {"agent", "diagnostic", 8082}}); !slices.Equal(kept, []string{"10.42.0.7:9191"}) {
		t.Errorf("agent-self keeps %v with metricsPort 9191", kept)
	}
	// A hand-written manifest labelled app=cefiro-storage-agent still matches; any
	// other pod of the namespace, even with a metrics port, does not.
	legacy := map[string]string{"app": "cefiro-storage-agent"}
	if kept := scrapeAgentSelf(t, legacy, []agentSelfTarget{{"agent", "metrics", 9090}}); len(kept) != 1 {
		t.Errorf("agent-self keeps %v from a pod labelled app=cefiro-storage-agent", kept)
	}
	other := map[string]string{"app.kubernetes.io/name": "sidecar-exporter", "app": "cefiro-storage-agent-proxy"}
	if kept := scrapeAgentSelf(t, other, []agentSelfTarget{{"exporter", "metrics", 9100}}); len(kept) != 0 {
		t.Errorf("agent-self keeps %v from another pod", kept)
	}
}

type agentSelfTarget struct {
	container, portName string
	port                int
}

// scrapeAgentSelf runs the agent-self relabel rules over the targets
// Prometheus' pod role discovers for one pod with podLabels, and returns the
// addresses it keeps.
func scrapeAgentSelf(t *testing.T, podLabels map[string]string, targets []agentSelfTarget) []string {
	t.Helper()
	var cfg struct {
		ScrapeConfigs []struct {
			JobName string            `yaml:"job_name"`
			Relabel []*relabel.Config `yaml:"relabel_configs"`
		} `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(DefaultYAML), &cfg); err != nil {
		t.Fatal(err)
	}
	var rcs []*relabel.Config
	for _, sc := range cfg.ScrapeConfigs {
		if sc.JobName == "agent-self" {
			rcs = sc.Relabel
		}
	}
	if rcs == nil {
		t.Fatal("agent-self job not found")
	}
	for _, rc := range rcs {
		if err := rc.Validate(model.UTF8Validation); err != nil {
			t.Fatal(err)
		}
	}
	var kept []string
	for _, tg := range targets {
		b := labels.NewBuilder(labels.EmptyLabels())
		b.Set("__address__", fmt.Sprintf("10.42.0.7:%d", tg.port))
		b.Set("__meta_kubernetes_namespace", "cefiro-storage-agent")
		b.Set("__meta_kubernetes_pod_name", "cefiro-storage-agent-6d5f7c9b8-x2v9k")
		b.Set("__meta_kubernetes_pod_ip", "10.42.0.7")
		b.Set("__meta_kubernetes_pod_container_name", tg.container)
		b.Set("__meta_kubernetes_pod_container_port_name", tg.portName)
		b.Set("__meta_kubernetes_pod_container_port_number", strconv.Itoa(tg.port))
		b.Set("__meta_kubernetes_pod_container_port_protocol", "TCP")
		for k, v := range podLabels {
			b.Set("__meta_kubernetes_pod_label_"+strutil.SanitizeLabelName(k), v)
			b.Set("__meta_kubernetes_pod_labelpresent_"+strutil.SanitizeLabelName(k), "true")
		}
		if relabel.ProcessBuilder(b, rcs...) {
			kept = append(kept, b.Get("__address__"))
		}
	}
	return kept
}

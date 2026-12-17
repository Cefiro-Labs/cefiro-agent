package scrapeconfig

import (
	"strings"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"
	"gopkg.in/yaml.v3"
)

// The agent runs DefaultYAML through a real Prometheus scrape-config parser, so
// the least this test can do is prove it's well-formed YAML with the jobs the
// API-side metric queries depend on (cefiro_type consumers). If someone breaks
// the indentation or renames a job, this fails before an agent ever loads it.
//
// It also guards the narrow scope: exactly these jobs, so no generic
// annotation/named-port tier, and no job for components that expose no metrics
// (ceph-csi, rook-operator; validated off on a live cluster). Re-adding one is
// a deliberate act, not an accident.
func TestDefaultYAMLShape(t *testing.T) {
	var cfg struct {
		Global struct {
			ScrapeInterval string `yaml:"scrape_interval"`
		} `yaml:"global"`
		ScrapeConfigs []struct {
			JobName        string `yaml:"job_name"`
			ScrapeInterval string `yaml:"scrape_interval"`
		} `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(DefaultYAML), &cfg); err != nil {
		t.Fatalf("DefaultYAML is not valid YAML: %v", err)
	}
	if cfg.Global.ScrapeInterval == "" {
		t.Error("global.scrape_interval missing")
	}

	want := map[string]bool{
		"ceph-mgr":             false,
		"rook-ceph-exporter":   false,
		"kubelet-volume-stats": false,
		"node-resource":        false,
		// agent-self is the one job that scrapes Cefiro rather than Ceph: six
		// series off the agent's own :9090, kept by metric_relabel_configs. It
		// exists because the drop counter (now cefiro_storage_agent_data_dropped_total)
		// had no reader, so drop-oldest discarding discovered changes was
		// invisible. Widening what it keeps is the thing to push back on, not
		// the job itself.
		"agent-self": false,
	}
	for _, sc := range cfg.ScrapeConfigs {
		if sc.JobName == "rook-ceph-exporter" && sc.ScrapeInterval != "15s" {
			t.Error("CephFS gauges need exporter sampling within their default 30s idle window")
		}
		if _, ok := want[sc.JobName]; !ok {
			t.Errorf("unexpected scrape job %q", sc.JobName)
			continue
		}
		want[sc.JobName] = true
	}
	for job, found := range want {
		if !found {
			t.Errorf("expected scrape job %q missing from DefaultYAML", job)
		}
	}
}

type sdNamespaces struct {
	OwnNamespace bool     `yaml:"own_namespace"`
	Names        []string `yaml:"names"`
}

type sdJob struct {
	JobName string `yaml:"job_name"`
	SD      []struct {
		Role       string        `yaml:"role"`
		Namespaces *sdNamespaces `yaml:"namespaces"`
	} `yaml:"kubernetes_sd_configs"`
}

func parseJobs(t *testing.T, doc string) map[string]sdJob {
	t.Helper()
	var cfg struct {
		ScrapeConfigs []sdJob `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(doc), &cfg); err != nil {
		t.Fatalf("not valid YAML: %v\n%s", err, doc)
	}
	out := map[string]sdJob{}
	for _, j := range cfg.ScrapeConfigs {
		out[j.JobName] = j
	}
	return out
}

// Kubelet spec criterion 39: the Ceph jobs discover only in the CephCluster
// namespaces the API stored for the agent (deduplicated, sorted, invalid
// names dropped), agent-self only in the agent's own namespace, and with no
// namespace the Ceph jobs are left out rather than discovering everywhere.
func TestForNamespacesScopesEveryDiscoveringJob(t *testing.T) {
	jobs := parseJobs(t, ForNamespaces([]string{"storage", "rook-ceph", "storage", "Bad_NS", "x\"]\n- role: node", ""}))
	for _, name := range []string{"ceph-mgr", "rook-ceph-exporter"} {
		j, ok := jobs[name]
		if !ok || len(j.SD) != 1 || j.SD[0].Namespaces == nil {
			t.Fatalf("%s: no namespaced discovery: %+v", name, j)
		}
		if got := j.SD[0].Namespaces.Names; len(got) != 2 || got[0] != "rook-ceph" || got[1] != "storage" || j.SD[0].Namespaces.OwnNamespace {
			t.Errorf("%s: namespaces %+v", name, j.SD[0].Namespaces)
		}
	}
	if ns := jobs["agent-self"].SD[0].Namespaces; ns == nil || !ns.OwnNamespace || len(ns.Names) != 0 {
		t.Errorf("agent-self: namespaces %+v", ns)
	}
	for name, j := range jobs {
		for _, sd := range j.SD {
			if sd.Role != "node" && (sd.Namespaces == nil || (!sd.Namespaces.OwnNamespace && len(sd.Namespaces.Names) == 0)) {
				t.Errorf("%s: role %s discovers in every namespace", name, sd.Role)
			}
		}
	}

	empty := parseJobs(t, ForNamespaces(nil))
	if _, ok := empty["ceph-mgr"]; ok {
		t.Error("ceph-mgr kept without a namespace")
	}
	if _, ok := empty["rook-ceph-exporter"]; ok {
		t.Error("rook-ceph-exporter kept without a namespace")
	}
	for _, name := range []string{"kubelet-volume-stats", "node-resource", "agent-self"} {
		if _, ok := empty[name]; !ok {
			t.Errorf("%s dropped without a namespace", name)
		}
	}
	if DefaultYAML != ForNamespaces([]string{DefaultRookNamespace}) {
		t.Error("DefaultYAML is not the default Rook namespace's configuration")
	}
}

// TestKubeletProxyPathContract pins the kubelet jobs' API-server-proxy form. It
// is a wire contract: older agents scrape it verbatim, and newer agents only
// rewrite a job to direct kubelet access when its __metrics_path__ matches
// agent/internal/kubelet's proxyPath regex (^/api/v1/nodes/$1/proxy(/.*)$).
func TestKubeletProxyPathContract(t *testing.T) {
	var cfg struct {
		ScrapeConfigs []struct {
			JobName        string                  `yaml:"job_name"`
			KubernetesSD   []struct{ Role string } `yaml:"kubernetes_sd_configs"`
			RelabelConfigs []struct {
				SourceLabels []string `yaml:"source_labels"`
				TargetLabel  string   `yaml:"target_label"`
				Regex        string   `yaml:"regex"`
				Replacement  string   `yaml:"replacement"`
			} `yaml:"relabel_configs"`
		} `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(DefaultYAML), &cfg); err != nil {
		t.Fatalf("DefaultYAML is not valid YAML: %v", err)
	}
	want := map[string]string{
		"kubelet-volume-stats": "/api/v1/nodes/$1/proxy/metrics",
		"node-resource":        "/api/v1/nodes/$1/proxy/metrics/resource",
	}
	for _, sc := range cfg.ScrapeConfigs {
		path, ok := want[sc.JobName]
		if !ok {
			continue
		}
		delete(want, sc.JobName)
		if len(sc.KubernetesSD) != 1 || sc.KubernetesSD[0].Role != "node" {
			t.Errorf("%s: must use node-role service discovery", sc.JobName)
		}
		var address, metricsPath []string
		for _, rc := range sc.RelabelConfigs {
			switch rc.TargetLabel {
			case "__address__":
				address = append(address, rc.Replacement)
			case "__metrics_path__":
				metricsPath = append(metricsPath, rc.Replacement)
				if len(rc.SourceLabels) != 1 || rc.SourceLabels[0] != "__meta_kubernetes_node_name" || rc.Regex != "(.+)" {
					t.Errorf("%s: __metrics_path__ must be derived from the node name via (.+)", sc.JobName)
				}
			}
		}
		if len(address) != 1 || address[0] != "kubernetes.default.svc:443" {
			t.Errorf("%s: __address__ = %v, want the API server (kubernetes.default.svc:443)", sc.JobName, address)
		}
		if len(metricsPath) != 1 || metricsPath[0] != path {
			t.Errorf("%s: __metrics_path__ = %v, want exactly %q", sc.JobName, metricsPath, path)
		}
	}
	for job := range want {
		t.Errorf("kubelet job %q missing from DefaultYAML", job)
	}
}

// Kubelet spec criterion 45: no job of the API's configuration scrapes the
// kubelet's /metrics/cadvisor, directly or through the API-server proxy.
// Prometheus caches, per target, every series a scrape's metric relabelling
// drops, so a job that keeps two families of the cadvisor body holds almost
// all of it in the agent's heap for as long as the node exists. Container
// CPU and memory come from /metrics/resource (a few series per container),
// node root-fs from the agent's node filesystem collector.
func TestDefaultConfigHasNoCadvisorJob(t *testing.T) {
	var cfg struct {
		ScrapeConfigs []struct {
			JobName        string `yaml:"job_name"`
			MetricsPath    string `yaml:"metrics_path"`
			RelabelConfigs []struct {
				TargetLabel string `yaml:"target_label"`
				Replacement string `yaml:"replacement"`
			} `yaml:"relabel_configs"`
		} `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(DefaultYAML), &cfg); err != nil {
		t.Fatalf("DefaultYAML is not valid YAML: %v", err)
	}
	nodeJobs := 0
	for _, sc := range cfg.ScrapeConfigs {
		paths := []string{sc.MetricsPath}
		nodeType := false
		for _, rc := range sc.RelabelConfigs {
			switch rc.TargetLabel {
			case "__metrics_path__":
				paths = append(paths, rc.Replacement)
			case "cefiro_type":
				nodeType = rc.Replacement == "node"
			}
		}
		for _, p := range paths {
			if strings.HasSuffix(p, "/metrics/cadvisor") {
				t.Errorf("%s scrapes %s", sc.JobName, p)
			}
		}
		if nodeType {
			nodeJobs++
			if len(paths) != 2 || paths[1] != "/api/v1/nodes/$1/proxy/metrics/resource" {
				t.Errorf("%s: cefiro_type=node paths %v, want the kubelet's /metrics/resource", sc.JobName, paths)
			}
		}
	}
	if nodeJobs != 1 {
		t.Errorf("%d jobs tag cefiro_type=node, want one (the container CPU and memory the Monitoring tabs plot)", nodeJobs)
	}
}

// TestDefaultYAMLCredentialedJobsDoNotFollowRedirects: every job that carries
// a credential sets follow_redirects: false explicitly. Prometheus follows
// redirects by default and would attach the service-account token to the
// redirected request, whatever host it names; newer agents refuse such a job
// (docs/specs/kubelet-and-node-telemetry.md).
func TestDefaultYAMLCredentialedJobsDoNotFollowRedirects(t *testing.T) {
	var cfg struct {
		ScrapeConfigs []struct {
			JobName         string         `yaml:"job_name"`
			BearerTokenFile string         `yaml:"bearer_token_file"`
			BearerToken     string         `yaml:"bearer_token"`
			Authorization   map[string]any `yaml:"authorization"`
			BasicAuth       map[string]any `yaml:"basic_auth"`
			OAuth2          map[string]any `yaml:"oauth2"`
			FollowRedirects *bool          `yaml:"follow_redirects"`
		} `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(DefaultYAML), &cfg); err != nil {
		t.Fatalf("DefaultYAML is not valid YAML: %v", err)
	}
	credentialed := 0
	for _, sc := range cfg.ScrapeConfigs {
		if sc.BearerTokenFile == "" && sc.BearerToken == "" && sc.Authorization == nil && sc.BasicAuth == nil && sc.OAuth2 == nil {
			continue
		}
		credentialed++
		if sc.FollowRedirects == nil || *sc.FollowRedirects {
			t.Errorf("%s: carries a credential but does not set follow_redirects: false", sc.JobName)
		}
	}
	if credentialed == 0 {
		t.Fatal("no credentialed job found; the kubelet jobs carry the service-account token")
	}
}

// TestDefaultYAMLBoundsEveryJobAndNeverFollowsRedirects: the body and sample
// bounds are set globally (Prometheus' defaults are unlimited, so an old agent
// would otherwise read a gzip bomb whole) and every job, credentialed or not,
// sets follow_redirects: false (a redirect could send a credential-free job to
// any host). Newer agents enforce both themselves
// (docs/specs/kubelet-and-node-telemetry.md).
func TestDefaultYAMLBoundsEveryJobAndNeverFollowsRedirects(t *testing.T) {
	var cfg struct {
		Global struct {
			BodySizeLimit string `yaml:"body_size_limit"`
			SampleLimit   int    `yaml:"sample_limit"`
		} `yaml:"global"`
		ScrapeConfigs []struct {
			JobName         string `yaml:"job_name"`
			BodySizeLimit   string `yaml:"body_size_limit"`
			SampleLimit     *int   `yaml:"sample_limit"`
			FollowRedirects *bool  `yaml:"follow_redirects"`
			BearerTokenFile string `yaml:"bearer_token_file"`
		} `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(DefaultYAML), &cfg); err != nil {
		t.Fatalf("DefaultYAML is not valid YAML: %v", err)
	}
	if cfg.Global.BodySizeLimit != "16MiB" || cfg.Global.SampleLimit != 100000 {
		t.Errorf("global bounds = body %q, samples %d; want 16MiB and 100000", cfg.Global.BodySizeLimit, cfg.Global.SampleLimit)
	}
	for _, sc := range cfg.ScrapeConfigs {
		// Kubelet jobs (they carry the token) raise only the body bound, to the
		// agent's 64 MiB kubelet cap; every other job inherits the globals.
		wantBody := ""
		if sc.BearerTokenFile != "" {
			wantBody = "64MiB"
		}
		if sc.BodySizeLimit != wantBody || sc.SampleLimit != nil {
			t.Errorf("%s: body_size_limit %q (want %q), sample_limit override %v", sc.JobName, sc.BodySizeLimit, wantBody, sc.SampleLimit != nil)
		}
		if sc.FollowRedirects == nil || *sc.FollowRedirects {
			t.Errorf("%s: does not set follow_redirects: false", sc.JobName)
		}
	}
}

// jobRelabel is one job's target and metric relabel rules.
type jobRelabel struct{ target, metric []*relabel.Config }

// relabelRules decodes every job's relabel rules from DefaultYAML with
// Prometheus' defaults (relabel.Config's own unmarshalling) and validates them
// as the agent's parser does, by job name.
func relabelRules(t *testing.T) map[string]jobRelabel {
	t.Helper()
	var cfg struct {
		ScrapeConfigs []struct {
			JobName string            `yaml:"job_name"`
			Target  []*relabel.Config `yaml:"relabel_configs"`
			Metric  []*relabel.Config `yaml:"metric_relabel_configs"`
		} `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(DefaultYAML), &cfg); err != nil {
		t.Fatalf("DefaultYAML is not valid YAML: %v", err)
	}
	out := map[string]jobRelabel{}
	for _, sc := range cfg.ScrapeConfigs {
		for _, rc := range append(append([]*relabel.Config{}, sc.Target...), sc.Metric...) {
			if err := rc.Validate(model.UTF8Validation); err != nil {
				t.Fatalf("%s: %v", sc.JobName, err)
			}
		}
		out[sc.JobName] = jobRelabel{sc.Target, sc.Metric}
	}
	return out
}

// Verifies the dedicated Ceph jobs keep only their own targets (pinned to the
// right port + cefiro_type) and drop everything else — there is no generic
// pod/annotation tier, so an arbitrary customer workload is never scraped.
func TestScrapeJobs(t *testing.T) { // NOSONAR -- table verifies every scrape job contract in one scenario
	rules := relabelRules(t)
	rcsFor := func(job string) []*relabel.Config {
		r, ok := rules[job]
		if !ok {
			t.Fatalf("%s job not found", job)
		}
		return r.target
	}

	target := func(m map[string]string) labels.Labels {
		b := labels.NewBuilder(labels.EmptyLabels())
		for k, v := range m {
			b.Set(k, v)
		}
		return b.Labels()
	}

	tests := []struct {
		name     string
		job      string
		in       map[string]string
		wantKeep bool
		wantAddr string
		wantType string
	}{
		{
			// The mgr metrics endpoint is scraped via role:endpoints on :9283.
			name: "mgr endpoint on :9283 is kept as ceph-cluster",
			job:  "ceph-mgr",
			in: map[string]string{
				"__address__":                              "10.42.0.254:9283",
				"__meta_kubernetes_namespace":              "rook-ceph",
				"__meta_kubernetes_pod_name":               "rook-ceph-mgr-a-x",
				"__meta_kubernetes_pod_label_rook_cluster": "rook-ceph",
			},
			wantKeep: true, wantAddr: "10.42.0.254:9283", wantType: "ceph-cluster",
		},
		{
			name: "non-9283 endpoint is dropped by ceph-mgr",
			job:  "ceph-mgr",
			in: map[string]string{
				"__address__": "10.42.0.215:7000", // mgr dashboard
			},
			wantKeep: false,
		},
		{
			name: "exporter metrics port kept at its discovered address as cefiro_type=pod",
			job:  "rook-ceph-exporter",
			in: map[string]string{
				"__address__":                               "10.42.0.11:9926",
				"__meta_kubernetes_pod_label_app":           "rook-ceph-exporter",
				"__meta_kubernetes_pod_ip":                  "10.42.0.11",
				"__meta_kubernetes_pod_container_port_name": "http-metrics",
			},
			wantKeep: true, wantAddr: "10.42.0.11:9926", wantType: "pod",
		},
		{
			name: "exporter on IPv6 keeps the bracketed address",
			job:  "rook-ceph-exporter",
			in: map[string]string{
				"__address__":                               "[fd00::1]:9926",
				"__meta_kubernetes_pod_label_app":           "rook-ceph-exporter",
				"__meta_kubernetes_pod_ip":                  "fd00::1",
				"__meta_kubernetes_pod_container_port_name": "http-metrics",
			},
			wantKeep: true, wantAddr: "[fd00::1]:9926", wantType: "pod",
		},
		{
			name: "exporter on a port of its own keeps that port",
			job:  "rook-ceph-exporter",
			in: map[string]string{
				"__address__":                               "10.42.0.11:9999",
				"__meta_kubernetes_pod_label_app":           "rook-ceph-exporter",
				"__meta_kubernetes_pod_ip":                  "10.42.0.11",
				"__meta_kubernetes_pod_container_port_name": "http-metrics",
			},
			wantKeep: true, wantAddr: "10.42.0.11:9999", wantType: "pod",
		},
		{
			name: "exporter pod's other port is dropped",
			job:  "rook-ceph-exporter",
			in: map[string]string{
				"__address__":                               "10.42.0.11:8080",
				"__meta_kubernetes_pod_label_app":           "rook-ceph-exporter",
				"__meta_kubernetes_pod_ip":                  "10.42.0.11",
				"__meta_kubernetes_pod_container_port_name": "other",
			},
			wantKeep: false,
		},
		{
			name: "arbitrary customer pod is not scraped by the exporter job",
			job:  "rook-ceph-exporter",
			in: map[string]string{
				"__meta_kubernetes_pod_label_app": "customer-app",
				"__meta_kubernetes_pod_ip":        "10.0.0.2",
			},
			wantKeep: false,
		},
		{
			// The kubelet's /metrics/resource is scraped via the API-server
			// proxy, tagged cefiro_type=node (the metric_relabel keep is
			// exercised separately below).
			name: "node is scraped via the api-server proxy as cefiro_type=node",
			job:  "node-resource",
			in: map[string]string{
				"__meta_kubernetes_node_name": "worker-1",
			},
			wantKeep: true, wantAddr: "kubernetes.default.svc:443", wantType: "node",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// v0.311 dropped relabel.Process; ProcessBuilder mutates a Builder.
			lb := labels.NewBuilder(target(tt.in))
			keep := relabel.ProcessBuilder(lb, rcsFor(tt.job)...)
			out := lb.Labels()
			if keep != tt.wantKeep {
				t.Fatalf("keep = %v, want %v", keep, tt.wantKeep)
			}
			if !keep {
				return
			}
			if got := out.Get("__address__"); got != tt.wantAddr {
				t.Errorf("__address__ = %q, want %q", got, tt.wantAddr)
			}
			if got := out.Get("cefiro_type"); got != tt.wantType {
				t.Errorf("cefiro_type = %q, want %q", got, tt.wantType)
			}
		})
	}
}

// Kubelet spec criterion 45: the node job reads the kubelet's
// /metrics/resource and its metric_relabel keeps container memory and CPU of
// the rook-ceph-* and Ceph-CSI pods only, under the labels the Monitoring
// queries filter on (namespace, pod, container). The endpoint's pod-, node-
// and start-time series, other pods' series, and any cadvisor container_fs_*
// series are dropped.
func TestNodeResourceJobKeepsContainerSeries(t *testing.T) {
	mrc := relabelRules(t)["node-resource"].metric
	if mrc == nil {
		t.Fatal("node-resource job not found")
	}
	series := func(m map[string]string) labels.Labels {
		b := labels.NewBuilder(labels.EmptyLabels())
		for k, v := range m {
			b.Set(k, v)
		}
		return b.Labels()
	}
	// What /metrics/resource labels a container series with.
	container := func(name, pod, c string) map[string]string {
		return map[string]string{"__name__": name, "namespace": "rook-ceph", "pod": pod, "container": c}
	}
	tests := []struct {
		name string
		in   map[string]string
		want bool
	}{
		{"rook pod memory kept", container("container_memory_working_set_bytes", "rook-ceph-mgr-a-x", "mgr"), true},
		{"rook pod cpu kept", container("container_cpu_usage_seconds_total", "rook-ceph-osd-0-x", "osd"), true},
		{"rook operator memory kept", container("container_memory_working_set_bytes", "rook-ceph-operator-5d8f-x", "rook-ceph-operator"), true},
		{"non-rook memory dropped", container("container_memory_working_set_bytes", "customer-app-x", "app"), false},
		{"non-rook cpu dropped", container("container_cpu_usage_seconds_total", "customer-app-x", "app"), false},
		{"series without a pod dropped", map[string]string{"__name__": "container_cpu_usage_seconds_total"}, false},
		// CSI operator + plugin pods feed the CSI Monitoring tab: memory and CPU
		// kept for those pods only.
		{"csi operator memory kept", container("container_memory_working_set_bytes", "ceph-csi-controller-manager-7d9f", "manager"), true},
		{"csi operator cpu kept", container("container_cpu_usage_seconds_total", "ceph-csi-controller-manager-7d9f", "manager"), true},
		{"csi plugin memory kept", container("container_memory_working_set_bytes", "rbd.csi.ceph.com-nodeplugin-x2v", "plugin"), true},
		{"csi plugin cpu kept", container("container_cpu_usage_seconds_total", "cephfs.csi.ceph.com-ctrlplugin-abc-x", "plugin"), true},
		// The rest of /metrics/resource.
		{"start time dropped", container("container_start_time_seconds", "rook-ceph-osd-0-x", "osd"), false},
		{"pod memory dropped", map[string]string{"__name__": "pod_memory_working_set_bytes", "namespace": "rook-ceph", "pod": "rook-ceph-osd-0-x"}, false},
		{"pod cpu dropped", map[string]string{"__name__": "pod_cpu_usage_seconds_total", "namespace": "rook-ceph", "pod": "rook-ceph-osd-0-x"}, false},
		{"node memory dropped", map[string]string{"__name__": "node_memory_working_set_bytes"}, false},
		{"scrape error dropped", map[string]string{"__name__": "resource_scrape_error"}, false},
		// Node root-fs comes from the node filesystem collector, not cadvisor.
		{"cadvisor root fs dropped", map[string]string{"__name__": "container_fs_usage_bytes", "id": "/"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lb := labels.NewBuilder(series(tt.in))
			keep := relabel.ProcessBuilder(lb, mrc...)
			out := lb.Labels()
			if keep != tt.want {
				t.Fatalf("keep = %v, want %v", keep, tt.want)
			}
			if keep && !labels.Equal(out, series(tt.in)) {
				t.Errorf("kept series relabelled: %v, want %v", out, series(tt.in))
			}
		})
	}
}

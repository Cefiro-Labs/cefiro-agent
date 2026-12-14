package scrapeconfig

import (
	"testing"

	"gopkg.in/yaml.v3"
)

// Kubelet spec criterion 44: every job that discovers pods or endpoints in the
// CephCluster namespaces carries a label selector for each informer its role
// builds, so the agent's embedded Prometheus caches the pods it scrapes rather
// than every pod in those namespaces (twice: one cache per job). The relabel
// keep rules stay as defence in depth. agent-self discovers only in the
// agent's own namespace (own_namespace) and is not covered.
func TestRookJobsDiscoverOnlyScrapedPods(t *testing.T) {
	var cfg struct {
		ScrapeConfigs []struct {
			JobName string `yaml:"job_name"`
			SD      []struct {
				Role       string        `yaml:"role"`
				Namespaces *sdNamespaces `yaml:"namespaces"`
				Selectors  []struct {
					Role  string `yaml:"role"`
					Label string `yaml:"label"`
					Field string `yaml:"field"`
				} `yaml:"selectors"`
			} `yaml:"kubernetes_sd_configs"`
		} `yaml:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(ForNamespaces([]string{"rook-ceph", "storage"})), &cfg); err != nil {
		t.Fatalf("not valid YAML: %v", err)
	}
	// The informers Prometheus builds for each role, and the label the Rook
	// objects of each job carry (the job's keep rule names the same app).
	informers := map[string][]string{
		"pod":           {"pod"},
		"endpoints":     {"pod", "service", "endpoints"},
		"endpointslice": {"pod", "service", "endpointslice"},
	}
	want := map[string]string{
		"ceph-mgr":           "app=rook-ceph-mgr",
		"rook-ceph-exporter": "app=rook-ceph-exporter",
	}
	checked := map[string]bool{}
	for _, sc := range cfg.ScrapeConfigs {
		for _, sd := range sc.SD {
			roles, ok := informers[sd.Role]
			if !ok || (sd.Namespaces != nil && sd.Namespaces.OwnNamespace) {
				continue
			}
			checked[sc.JobName] = true
			got := map[string]string{}
			for _, s := range sd.Selectors {
				got[s.Role] = s.Label
				if s.Field != "" {
					t.Errorf("%s: %s selector has a field selector %q", sc.JobName, s.Role, s.Field)
				}
			}
			for _, role := range roles {
				if got[role] == "" {
					t.Errorf("%s (role %s): no %s label selector", sc.JobName, sd.Role, role)
				} else if w, ok := want[sc.JobName]; ok && got[role] != w {
					t.Errorf("%s (role %s): %s selector = %q, want %q", sc.JobName, sd.Role, role, got[role], w)
				}
			}
			if len(got) != len(roles) {
				t.Errorf("%s (role %s): selectors %v, want exactly %v", sc.JobName, sd.Role, got, roles)
			}
		}
	}
	for job := range want {
		if !checked[job] {
			t.Errorf("%s: no pod or endpoints discovery found", job)
		}
	}
}

package kubelet

import (
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/scrapeconfig"

	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"
	"github.com/prometheus/prometheus/scrape"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

func loadDefault(t *testing.T) *promconfig.Config {
	t.Helper()
	cfg, err := promconfig.Load(scrapeconfig.DefaultYAML, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("promconfig.Load: %v", err)
	}
	return cfg
}

func jobs(cfg *promconfig.Config) map[string]*promconfig.ScrapeConfig {
	out := map[string]*promconfig.ScrapeConfig{}
	for _, sc := range cfg.ScrapeConfigs {
		out[sc.JobName] = sc
	}
	return out
}

// nodeTarget is what Prometheus' node-role SD hands to relabeling for a node
// whose only address is the InternalIP ip.
func nodeTarget(job, node, ip string) *labels.Builder {
	b := labels.NewBuilder(labels.EmptyLabels())
	b.Set("job", job)
	b.Set("__address__", ip+":10250")
	b.Set("__scheme__", "https")
	b.Set("__metrics_path__", "/metrics")
	b.Set("__meta_kubernetes_node_name", node)
	b.Set("__meta_kubernetes_node_address_InternalIP", ip)
	return b
}

func newClient(t *testing.T, opts Options) *Client {
	t.Helper()
	c, err := New(&rest.Config{Host: "https://apiserver.invalid"}, fake.NewSimpleClientset(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestRewriteProxyModeLeavesConfigUntouched(t *testing.T) {
	cfg := loadDefault(t)
	before := len(cfg.ScrapeConfigs)
	vol := jobs(cfg)["kubelet-volume-stats"]
	c := newClient(t, Options{Mode: ModeProxy})
	if err := c.RewriteScrapeConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.ScrapeConfigs) != before || jobs(cfg)["kubelet-volume-stats"] != vol {
		t.Fatal("proxy mode rewrote the scrape config")
	}
}

func TestRewriteDirectMode(t *testing.T) {
	cfg := loadDefault(t)
	caFile := filepath.Join(t.TempDir(), "kubelet-ca.crt")
	if err := os.WriteFile(caFile, newKubeletServer(t, 200).caPEM(), 0o600); err != nil {
		t.Fatal(err)
	}
	c := newClient(t, Options{Mode: ModeDirect, Token: agentTokenOptIn, CAFile: caFile})
	if err := c.RewriteScrapeConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.GetScrapeConfigs(); err != nil {
		t.Fatalf("rewritten config rejected: %v", err)
	}
	js := jobs(cfg)
	for job, wantPath := range map[string]string{"kubelet-volume-stats": "/metrics", "node-resource": "/metrics/resource"} {
		sc := js[job]
		if sc == nil {
			t.Fatalf("job %s missing", job)
		}
		lb := nodeTarget(job, "w1", "10.0.0.1")
		if !relabel.ProcessBuilder(lb, sc.RelabelConfigs...) {
			t.Fatalf("%s: target dropped", job)
		}
		out := lb.Labels()
		if got := out.Get("__address__"); got != "10.0.0.1:10250" {
			t.Errorf("%s: __address__ = %q, want the kubelet endpoint", job, got)
		}
		if got := out.Get("__metrics_path__"); got != wantPath {
			t.Errorf("%s: __metrics_path__ = %q, want %q", job, got, wantPath)
		}
		if out.Get("cefiro_name") != "w1" || out.Get("cefiro_type") == "" {
			t.Errorf("%s: identity labels lost: %v", job, out)
		}
		if sc.HTTPClientConfig.TLSConfig.CAFile != caFile {
			t.Errorf("%s: CAFile = %q", job, sc.HTTPClientConfig.TLSConfig.CAFile)
		}
		// Load folds bearer_token_file into authorization.credentials_file.
		if a := sc.HTTPClientConfig.Authorization; sc.HTTPClientConfig.BearerTokenFile == "" && (a == nil || a.CredentialsFile == "") {
			t.Errorf("%s: bearer token file dropped", job)
		}
	}
	if _, ok := js["kubelet-volume-stats"+ProxyJobSuffix]; ok {
		t.Error("direct mode must not add proxy jobs")
	}
	// Non-kubelet jobs untouched.
	if _, ok := js["ceph-mgr"]; !ok {
		t.Error("ceph-mgr job lost")
	}
}

func TestRewriteInsecureFlag(t *testing.T) {
	cfg := loadDefault(t)
	c := newClient(t, Options{Mode: ModeDirect, Token: agentTokenOptIn, InsecureSkipVerify: true})
	if err := c.RewriteScrapeConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if !jobs(cfg)["node-resource"].HTTPClientConfig.TLSConfig.InsecureSkipVerify {
		t.Fatal("insecure flag not applied to the kubelet job")
	}
	if jobs(cfg)["ceph-mgr"].HTTPClientConfig.TLSConfig.InsecureSkipVerify {
		t.Fatal("insecure flag leaked into a non-kubelet job")
	}
}

const saTokenFile = "/var/run/secrets/kubernetes.io/serviceaccount/token"

// credentialFile is the one credential a job sends: Load folds
// bearer_token_file into authorization.credentials_file.
func credentialFile(t *testing.T, sc *promconfig.ScrapeConfig) string {
	t.Helper()
	h := sc.HTTPClientConfig
	if h.BearerToken != "" || h.BasicAuth != nil || h.OAuth2 != nil || h.HTTPHeaders != nil {
		t.Fatalf("%s: unexpected credential %+v", sc.JobName, h)
	}
	if h.BearerTokenFile != "" {
		if h.Authorization != nil {
			t.Fatalf("%s: two credentials", sc.JobName)
		}
		return h.BearerTokenFile
	}
	if h.Authorization == nil {
		return ""
	}
	if h.Authorization.Type != "Bearer" || h.Authorization.Credentials != "" || h.Authorization.CredentialsRef != "" {
		t.Fatalf("%s: unexpected authorization %+v", sc.JobName, h.Authorization)
	}
	return h.Authorization.CredentialsFile
}

// Kubelet spec criterion 36: kubelets see the kubelet reader's token; the API
// server proxy keeps the service-account token.
func TestRewriteDirectJobsCarryTheKubeletReaderToken(t *testing.T) {
	reader := TokenOptions{ServiceAccount: "cefiro-storage-agent-kubelet-reader", Namespace: "cefiro-storage-agent", File: "/var/run/cefiro/kubelet-token/token"}
	kubeletJobs := map[string]bool{"kubelet-volume-stats": true, "node-resource": true}
	for _, tc := range []struct {
		mode    Mode
		token   TokenOptions
		direct  string // credential of the direct kubelet jobs
		proxied bool
	}{
		{ModeDirect, reader, reader.File, false},
		{ModeAuto, reader, reader.File, true},
		{ModeDirect, agentTokenOptIn, saTokenFile, false},
		{ModeAuto, agentTokenOptIn, saTokenFile, true},
		{ModeProxy, reader, saTokenFile, false},
	} {
		c := newClient(t, Options{Mode: tc.mode, Token: tc.token})
		if tc.proxied {
			c.state["w2"] = &nodeState{useProxy: true, retryDirectAt: time.Now().Add(time.Hour)}
		}
		cfg := loadDefault(t)
		if err := c.RewriteScrapeConfig(cfg); err != nil {
			t.Fatal(err)
		}
		if _, err := cfg.GetScrapeConfigs(); err != nil {
			t.Fatalf("%s: rewritten config rejected: %v", tc.mode, err)
		}
		fallbacks := 0
		for _, sc := range cfg.ScrapeConfigs {
			got := credentialFile(t, sc)
			switch {
			case kubeletJobs[sc.JobName]:
				if got != tc.direct {
					t.Errorf("%s/%v: %s carries %q, want %q", tc.mode, tc.token.ServiceAccount != "", sc.JobName, got, tc.direct)
				}
			case strings.HasSuffix(sc.JobName, ProxyJobSuffix):
				fallbacks++
				if got != saTokenFile {
					t.Errorf("%s: proxy fallback %s carries %q", tc.mode, sc.JobName, got)
				}
			default:
				if got == reader.File {
					t.Errorf("%s: non-kubelet job %s carries the kubelet reader token", tc.mode, sc.JobName)
				}
			}
		}
		if tc.proxied && fallbacks != 2 {
			t.Errorf("%s: %d proxy fallback jobs, want 2", tc.mode, fallbacks)
		}
	}
	// The rewrite never edits the loaded job in place: the next rewrite starts
	// from the pushed credentials again.
	cfg := loadDefault(t)
	before := jobs(cfg)["node-resource"].HTTPClientConfig.Authorization
	if err := newClient(t, Options{Mode: ModeDirect, Token: reader}).RewriteScrapeConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if before == nil || before.CredentialsFile != saTokenFile {
		t.Fatalf("pushed job's credential changed in place: %+v", before)
	}
}

func TestRewriteAutoSplitsProxyNodes(t *testing.T) {
	c := newClient(t, Options{Mode: ModeAuto, Token: agentTokenOptIn})

	// No fallback decided yet: same shape as direct.
	cfg := loadDefault(t)
	if err := c.RewriteScrapeConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if _, ok := jobs(cfg)["node-resource"+ProxyJobSuffix]; ok {
		t.Fatal("proxy job added with no proxy nodes")
	}

	c.state["w2.example"] = &nodeState{useProxy: true, retryDirectAt: time.Now().Add(time.Hour)}
	cfg = loadDefault(t)
	if err := c.RewriteScrapeConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.GetScrapeConfigs(); err != nil {
		t.Fatalf("rewritten config rejected: %v", err)
	}
	js := jobs(cfg)
	direct, fallback := js["node-resource"], js["node-resource"+ProxyJobSuffix]
	if direct == nil || fallback == nil {
		t.Fatalf("jobs: %v", js)
	}

	// w1 direct only; w2 proxy only. The regex is anchored and escaped:
	// "w2xexample" must not match "w2.example".
	for _, tc := range []struct {
		node              string
		inDirect, inProxy bool
	}{{"w1", true, false}, {"w2.example", false, true}, {"w2xexample", true, false}} {
		if got := relabel.ProcessBuilder(nodeTarget("node-resource", tc.node, "10.0.0.9"), direct.RelabelConfigs...); got != tc.inDirect {
			t.Errorf("%s in direct job = %v", tc.node, got)
		}
		if got := relabel.ProcessBuilder(nodeTarget(fallback.JobName, tc.node, "10.0.0.9"), fallback.RelabelConfigs...); got != tc.inProxy {
			t.Errorf("%s in proxy job = %v", tc.node, got)
		}
	}

	lb := nodeTarget(fallback.JobName, "w2.example", "10.0.0.9")
	relabel.ProcessBuilder(lb, fallback.RelabelConfigs...)
	out := lb.Labels()
	if out.Get("__address__") != "kubernetes.default.svc:443" ||
		out.Get("__metrics_path__") != "/api/v1/nodes/w2.example/proxy/metrics/resource" ||
		out.Get("job") != "node-resource" {
		t.Fatalf("proxy job target = %v", out)
	}
}

// uncredentialedProxyJob is a pushed node-role job in the API-server proxy
// form that carries no credential, over http, with a __scheme__ rewrite: what
// the pushed-config validator admits for a job without the token.
const uncredentialedProxyJob = `scrape_configs:
  - job_name: open-kubelet
    scheme: http
    kubernetes_sd_configs:
      - role: node
    relabel_configs:
      - target_label: __scheme__
        replacement: http
      - source_labels: [__address__]
        regex: (.+)
        target_label: __address__
        replacement: $1:10255
      - source_labels: [__meta_kubernetes_node_name]
        regex: (.+)
        target_label: __metrics_path__
        replacement: /api/v1/nodes/$1/proxy/metrics
`

// Kubelet spec criterion 38: only a job that carried the service-account
// token is rewritten, so the kubelet-reader token never reaches a job the API
// pushed without credentials (which may use http, any port of the node and
// rewrite __scheme__).
func TestRewriteNeverAddsTokenToUncredentialedJob(t *testing.T) {
	reader := TokenOptions{ServiceAccount: "cefiro-storage-agent-kubelet-reader", Namespace: "cefiro-storage-agent", File: "/var/run/cefiro/kubelet-token/token"}
	for _, mode := range []Mode{ModeDirect, ModeAuto} {
		cfg, err := promconfig.Load(uncredentialedProxyJob, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		pushed := cfg.ScrapeConfigs[0]
		c := newClient(t, Options{Mode: mode, Token: reader})
		c.state["w2"] = &nodeState{useProxy: true, retryDirectAt: time.Now().Add(time.Hour)}
		if err := c.RewriteScrapeConfig(cfg); err != nil {
			t.Fatal(err)
		}
		if len(cfg.ScrapeConfigs) != 1 || cfg.ScrapeConfigs[0] != pushed {
			t.Fatalf("%s: uncredentialed job rewritten: %+v", mode, cfg.ScrapeConfigs)
		}
		if got := credentialFile(t, cfg.ScrapeConfigs[0]); got != "" {
			t.Fatalf("%s: uncredentialed job now carries %q", mode, got)
		}
	}
}

// credentialedJobWithLooseTransport is a token-carrying kubelet job whose
// transport the validator would refuse; the rewrite must not rely on that.
const credentialedJobWithLooseTransport = `scrape_configs:
  - job_name: kubelet
    scheme: http
    bearer_token_file: /var/run/secrets/kubernetes.io/serviceaccount/token
    tls_config:
      insecure_skip_verify: true
      server_name: elsewhere.example
    kubernetes_sd_configs:
      - role: node
    relabel_configs:
      - target_label: __address__
        replacement: kubernetes.default.svc:443
      - target_label: __scheme__
        replacement: http
      - source_labels: [__meta_kubernetes_node_name]
        regex: (.+)
        target_label: __metrics_path__
        replacement: /api/v1/nodes/$1/proxy/metrics
`

// Kubelet spec criterion 38: a rewritten direct job always scrapes https,
// with TLS taken only from the agent's kubelet options, and no rule writes
// __scheme__.
func TestRewriteForcesSchemeAndAgentTLS(t *testing.T) {
	caFile := filepath.Join(t.TempDir(), "kubelet-ca.crt")
	if err := os.WriteFile(caFile, newKubeletServer(t, 200).caPEM(), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		opts   Options
		wantCA string
	}{
		{Options{Mode: ModeDirect, Token: agentTokenOptIn, CAFile: caFile}, caFile},
		{Options{Mode: ModeAuto, Token: agentTokenOptIn}, "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"},
	} {
		cfg, err := promconfig.Load(credentialedJobWithLooseTransport, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		if err := newClient(t, tc.opts).RewriteScrapeConfig(cfg); err != nil {
			t.Fatal(err)
		}
		sc := jobs(cfg)["kubelet"]
		if sc.Scheme != "https" {
			t.Errorf("%s: scheme %q", tc.opts.Mode, sc.Scheme)
		}
		tls := sc.HTTPClientConfig.TLSConfig
		if tls.InsecureSkipVerify || tls.ServerName != "" || tls.CAFile != tc.wantCA || tls.CA != "" {
			t.Errorf("%s: TLS not from the agent's options: %+v", tc.opts.Mode, tls)
		}
		for _, rc := range sc.RelabelConfigs {
			if rc.TargetLabel == "__scheme__" {
				t.Errorf("%s: a rule still writes __scheme__", tc.opts.Mode)
			}
		}
		lb := nodeTarget("kubelet", "w1", "10.0.0.1")
		relabel.ProcessBuilder(lb, sc.RelabelConfigs...)
		if got := lb.Labels().Get("__scheme__"); got != "https" {
			t.Errorf("%s: target scheme %q", tc.opts.Mode, got)
		}
	}
	// The insecure flag comes from the agent only, and is applied when set.
	cfg, err := promconfig.Load(credentialedJobWithLooseTransport, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := newClient(t, Options{Mode: ModeDirect, Token: agentTokenOptIn, InsecureSkipVerify: true}).RewriteScrapeConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if !jobs(cfg)["kubelet"].HTTPClientConfig.TLSConfig.InsecureSkipVerify {
		t.Error("agent insecure flag not applied")
	}

	// Kubelet spec criteria 1, 36 and 38: a token-carrying job whose proxy
	// template names a kubelet path that is not a metrics path (/pods lists
	// every pod of the node) is no kubelet metrics job. It is left exactly as
	// pushed, which validation refuses, and never becomes a direct job with
	// the kubelet-reader token: the rewrite does not rely on the validator for
	// the path either.
	reader := TokenOptions{ServiceAccount: "cefiro-storage-agent-kubelet-reader", Namespace: "cefiro-storage-agent", File: "/var/run/cefiro/kubelet-token/token"}
	pods := strings.Replace(credentialedJobWithLooseTransport, "/proxy/metrics\n", "/proxy/pods\n", 1)
	for _, mode := range []Mode{ModeDirect, ModeAuto} {
		cfg, err := promconfig.Load(pods, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		pushed := cfg.ScrapeConfigs[0]
		c := newClient(t, Options{Mode: mode, Token: reader})
		c.state["w2"] = &nodeState{useProxy: true, retryDirectAt: time.Now().Add(time.Hour)}
		if err := c.RewriteScrapeConfig(cfg); err != nil {
			t.Fatal(err)
		}
		if len(cfg.ScrapeConfigs) != 1 || cfg.ScrapeConfigs[0] != pushed {
			t.Errorf("%s: a /pods job was rewritten: %v", mode, cfg.ScrapeConfigs)
		}
		for _, sc := range cfg.ScrapeConfigs {
			if got := credentialFile(t, sc); got == reader.File {
				t.Errorf("%s: %s carries the kubelet-reader token for /pods", mode, sc.JobName)
			}
		}
	}
}

// discoveredNode is the target Prometheus' node-role discovery builds for
// node (prometheus v0.315.0 discovery/kubernetes/node.go, buildNode and
// nodeAddress): the first address of each type as
// __meta_kubernetes_node_address_<type>, and __address__ from the first
// InternalIP, InternalDNS, ExternalIP, ExternalDNS, LegacyHostIP or Hostname
// entry joined with the reported port as is. ok is false for a node with no
// address, which gets no target.
func discoveredNode(node *corev1.Node) (model.LabelSet, bool) {
	first := map[corev1.NodeAddressType]string{}
	for _, a := range node.Status.Addresses {
		if _, seen := first[a.Type]; !seen {
			first[a.Type] = a.Address
		}
	}
	ls := model.LabelSet{NodeNameLabel: model.LabelValue(node.Name), model.InstanceLabel: model.LabelValue(node.Name)}
	for typ, addr := range first {
		ls[model.LabelName("__meta_kubernetes_node_address_"+string(typ))] = model.LabelValue(addr)
	}
	for _, typ := range []corev1.NodeAddressType{corev1.NodeInternalIP, corev1.NodeInternalDNS, corev1.NodeExternalIP, corev1.NodeExternalDNS, "LegacyHostIP", corev1.NodeHostName} {
		if addr, ok := first[typ]; ok {
			port := strconv.FormatInt(int64(node.Status.DaemonEndpoints.KubeletEndpoint.Port), 10)
			ls[model.AddressLabel] = model.LabelValue(net.JoinHostPort(addr, port))
			return ls, true
		}
	}
	return nil, false
}

// shadowedAddress reports whether node lists an empty address before a
// non-empty one of the same type: discovery exposes only the first, so the
// scrape job cannot see the address NodeEndpoint picks (the one documented
// divergence).
func shadowedAddress(node *corev1.Node) bool {
	empty := map[corev1.NodeAddressType]bool{}
	for _, a := range node.Status.Addresses {
		if a.Address == "" {
			empty[a.Type] = true
		} else if empty[a.Type] {
			return true
		}
	}
	return false
}

// Kubelet spec criteria 3 and 9: the rewritten direct scrape jobs reach the
// kubelet at NodeEndpoint's address (InternalIP, else ExternalIP, else
// Hostname; the reported port, 10250 when not positive), never at
// Prometheus' node-role address (InternalDNS before ExternalIP, port 0 when
// unset), and drop a node NodeEndpoint has no address for. The auto prober
// classifies exactly the endpoint the scrape uses.
func TestDirectJobAddressMatchesNodeEndpoint(t *testing.T) {
	mk := func(port int32, addrs ...corev1.NodeAddress) *corev1.Node {
		n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
		n.Status.Addresses = addrs
		n.Status.DaemonEndpoints.KubeletEndpoint.Port = port
		return n
	}
	addr := func(typ corev1.NodeAddressType, a string) corev1.NodeAddress {
		return corev1.NodeAddress{Type: typ, Address: a}
	}
	nodes := map[string]*corev1.Node{
		"no InternalIP, InternalDNS first": mk(0, addr(corev1.NodeInternalDNS, "n1.internal"), addr(corev1.NodeExternalIP, "203.0.113.7")),
		"hostname after external DNS":      mk(10255, addr(corev1.NodeExternalDNS, "n1.example"), addr(corev1.NodeHostName, "n1")),
		"IPv6 InternalIP, port unset":      mk(0, addr(corev1.NodeHostName, "n1"), addr(corev1.NodeInternalIP, "fd00::7")),
		"every type":                       mk(10250, addr(corev1.NodeInternalDNS, "n1.internal"), addr(corev1.NodeHostName, "n1"), addr(corev1.NodeExternalIP, "203.0.113.7"), addr(corev1.NodeInternalIP, "10.0.0.7")),
		"negative port":                    mk(-1, addr(corev1.NodeInternalIP, "10.0.0.7")),
		"DNS addresses only":               mk(0, addr(corev1.NodeInternalDNS, "n1.internal"), addr(corev1.NodeExternalDNS, "n1.example")),
		"empty InternalIP":                 mk(0, addr(corev1.NodeInternalIP, ""), addr(corev1.NodeExternalIP, "203.0.113.7")),
	}
	rng := rand.New(rand.NewPCG(3, 10250))
	ports := []int32{-1, 0, 1, 10250, 10255, 65535}
	for i := range 400 {
		n := mk(ports[rng.IntN(len(ports))])
		if rng.IntN(4) == 0 {
			n.Status.DaemonEndpoints.KubeletEndpoint.Port = int32(1 + rng.IntN(65535))
		}
		for range rng.IntN(6) {
			typ := addressTypes[rng.IntN(len(addressTypes))]
			value := ""
			switch rng.IntN(5) {
			case 0: // empty
			case 1:
				value = fmt.Sprintf("fd00::%x", rng.IntN(4096))
			case 2:
				value = fmt.Sprintf("host-%d.example", rng.IntN(100))
			default:
				value = fmt.Sprintf("10.0.%d.%d", rng.IntN(256), rng.IntN(256))
			}
			n.Status.Addresses = append(n.Status.Addresses, addr(typ, value))
		}
		nodes[fmt.Sprintf("generated %d %v port %d", i, n.Status.Addresses, n.Status.DaemonEndpoints.KubeletEndpoint.Port)] = n
	}

	checked, dropped := 0, 0
	for _, mode := range []Mode{ModeDirect, ModeAuto} {
		cfg := loadDefault(t)
		if err := newClient(t, Options{Mode: mode, Token: agentTokenOptIn}).RewriteScrapeConfig(cfg); err != nil {
			t.Fatal(err)
		}
		for _, job := range []string{"kubelet-volume-stats", "node-resource"} {
			sc := jobs(cfg)[job]
			for name, n := range nodes {
				target, ok := discoveredNode(n)
				if !ok || shadowedAddress(n) {
					continue
				}
				res, err := scrape.PopulateLabels(labels.NewBuilder(labels.EmptyLabels()), sc, target, nil)
				if err != nil {
					t.Fatalf("%s %s %s: %v", mode, job, name, err)
				}
				want, werr := NodeEndpoint(n)
				switch {
				case werr != nil:
					dropped++
					if !res.IsEmpty() {
						t.Errorf("%s %s %s: NodeEndpoint has no address (%v), but the direct job scrapes %s", mode, job, name, werr, res.Get(model.AddressLabel))
					}
				case res.IsEmpty():
					t.Errorf("%s %s %s: the direct job dropped a node NodeEndpoint reaches at %s", mode, job, name, want)
				case res.Get(model.AddressLabel) != want:
					t.Errorf("%s %s %s: the direct job scrapes %s, NodeEndpoint uses %s", mode, job, name, res.Get(model.AddressLabel), want)
				default:
					checked++
				}
			}
		}
	}
	if checked < 400 || dropped == 0 {
		t.Fatalf("the generated nodes cover too little: %d matched, %d dropped", checked, dropped)
	}
}

// Kubelet spec criterion 46: a kubelet target's identity (the labels its
// series carry) is the same in every access mode and on both sides of an
// auto-mode switch, so a node moving between direct and the API-server proxy
// keeps its series: instance is the node name, never the address (node
// IP:kubelet port directly, kubernetes.default.svc:443 through the proxy).
// The API's document sets it in every mode; under an older API's document
// (no instance rule) the agent's direct and fallback jobs still agree.
func TestKubeletTargetIdentityIndependentOfMode(t *testing.T) {
	oldAPI, err := os.ReadFile("../scraper/testdata/default-scrape-config-before-follow-redirects.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const node, ip = "w2.example", "10.0.0.9"
	// identity is the label set a target of node gets in job (the original
	// name, or its fallback), as Prometheus builds it: nil when dropped.
	identity := func(cfg *promconfig.Config, job string) labels.Labels {
		t.Helper()
		sc := jobs(cfg)[job]
		if sc == nil {
			t.Fatalf("job %s missing", job)
		}
		tl := model.LabelSet{"__address__": model.LabelValue(ip + ":10250"), NodeNameLabel: node, "__meta_kubernetes_node_address_InternalIP": ip}
		ls, err := scrape.PopulateLabels(labels.NewBuilder(labels.EmptyLabels()), sc, tl, nil)
		if err != nil {
			t.Fatalf("%s: %v", job, err)
		}
		if ls.IsEmpty() {
			return labels.EmptyLabels()
		}
		b := labels.NewBuilder(ls)
		ls.Range(func(l labels.Label) {
			if strings.HasPrefix(l.Name, "__") {
				b.Del(l.Name)
			}
		})
		return b.Labels()
	}
	rewrite := func(doc string, mode Mode, proxied bool) *promconfig.Config {
		t.Helper()
		cfg, err := promconfig.Load(doc, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		c := newClient(t, Options{Mode: mode, Token: agentTokenOptIn})
		if proxied {
			c.state[node] = &nodeState{useProxy: true, retryDirectAt: time.Now().Add(time.Hour)}
		}
		if err := c.RewriteScrapeConfig(cfg); err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	for _, tc := range []struct {
		doc   string
		jobs  []string
		proxy bool // the document sets the identity itself, so proxy mode agrees too
	}{
		{scrapeconfig.DefaultYAML, []string{"kubelet-volume-stats", "node-resource"}, true},
		{string(oldAPI), []string{"kubelet-volume-stats", "node-cadvisor"}, false},
	} {
		for _, job := range tc.jobs {
			want := identity(rewrite(tc.doc, ModeDirect, false), job)
			if want.Get("instance") != node || want.Get("job") != job {
				t.Errorf("%s direct: identity %v, want instance %q and job %q", job, want, node, job)
			}
			auto := rewrite(tc.doc, ModeAuto, true)
			got := map[string]labels.Labels{
				"auto, direct":   identity(rewrite(tc.doc, ModeAuto, false), job),
				"auto, fallback": identity(auto, job+ProxyJobSuffix),
			}
			if tc.proxy {
				got["proxy"] = identity(rewrite(tc.doc, ModeProxy, false), job)
			}
			for mode, ls := range got {
				if !labels.Equal(ls, want) {
					t.Errorf("%s %s: identity %v, want %v (direct)", job, mode, ls, want)
				}
			}
			if ls := identity(auto, job); !ls.IsEmpty() {
				t.Errorf("%s: a node on the fallback is also scraped directly: %v", job, ls)
			}
		}
	}
}

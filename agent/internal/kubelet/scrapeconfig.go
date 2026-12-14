package kubelet

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	commonconfig "github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery/kubernetes"
	"github.com/prometheus/prometheus/model/relabel"
	corev1 "k8s.io/api/core/v1"
)

// ProxyJobSuffix names the auto-mode fallback job that scrapes, through the
// API-server proxy, the nodes whose direct kubelet access failed. Its series
// keep the original `job` label.
const ProxyJobSuffix = "-apiserver-proxy"

// proxyPath matches the API pushed kubelet jobs' __metrics_path__ template
// (/api/v1/nodes/$1/proxy/metrics[/resource], /metrics/cadvisor from older
// APIs) and captures the kubelet path.
var proxyPath = regexp.MustCompile(`^/api/v1/nodes/\$(?:1|\{1\})/proxy(/.*)$`)

// NodeNameLabel is the node-role discovery label the $1 of a proxy path
// template is taken from.
const NodeNameLabel = "__meta_kubernetes_node_name"

// ProxyPathTarget returns the kubelet path a __metrics_path__ replacement of
// the API-server proxy form (/api/v1/nodes/$1/proxy/<path>) reaches.
func ProxyPathTarget(replacement string) (string, bool) {
	if m := proxyPath.FindStringSubmatch(replacement); m != nil {
		return m[1], true
	}
	return "", false
}

// RewriteScrapeConfig adapts the scrape configuration the API pushes (see
// api/pkg/scrapeconfig) to the kubelet access mode. Jobs that carry the
// service-account token and scrape the kubelet through
// /api/v1/nodes/<n>/proxy/... (nodes/proxy RBAC) become (any other job is
// left as pushed):
//   - proxy: unchanged.
//   - direct: a job against the node's kubelet endpoint (NodeEndpoint's
//     address: InternalIP, else ExternalIP, else Hostname, plus the kubelet
//     port; see kubeletAddressRules), over https with only the agent's kubelet
//     CA / insecure flag (no pushed TLS setting or __scheme__ rule survives)
//     and the kubelet reader's token file (when configured). RBAC:
//     nodes/metrics.
//   - auto: the direct job minus the nodes currently on the proxy fallback,
//     plus a "<job>-apiserver-proxy" job scraping only those nodes the old way.
//     Callers re-apply the config when ProxyNodes changes (see OnChange).
//
// The direct and the fallback job both end by setting instance to the node
// name, so a node's series keep one identity whichever way it is scraped (the
// default instance is the address, which the two set differently).
//
// cfg must come from promconfig.Load; it is modified in place.
func (c *Client) RewriteScrapeConfig(cfg *promconfig.Config) error {
	if cfg == nil || c.mode == ModeProxy {
		return nil
	}
	var proxied []string
	if c.mode == ModeAuto {
		proxied = c.ProxyNodes()
	}
	out := make([]*promconfig.ScrapeConfig, 0, len(cfg.ScrapeConfigs))
	for _, sc := range cfg.ScrapeConfigs {
		kubeletPath, pathIdx, ok := kubeletProxyJob(sc)
		if !ok {
			out = append(out, sc)
			continue
		}
		direct, err := c.directJob(sc, kubeletPath, pathIdx, proxied)
		if err != nil {
			return fmt.Errorf("rewrite scrape job %q for direct kubelet access: %w", sc.JobName, err)
		}
		out = append(out, direct)
		if len(proxied) > 0 {
			fallback, err := proxyFallbackJob(sc, sc.RelabelConfigs[pathIdx], proxied)
			if err != nil {
				return fmt.Errorf("rewrite scrape job %q proxy fallback: %w", sc.JobName, err)
			}
			out = append(out, fallback)
		}
	}
	cfg.ScrapeConfigs = out
	return nil
}

// kubeletProxyJob reports whether sc scrapes the kubelet through the API-server
// proxy, returning the kubelet path and the index of the __metrics_path__ rule.
func kubeletProxyJob(sc *promconfig.ScrapeConfig) (string, int, bool) {
	if !JobCarriesCredentials(sc) {
		return "", 0, false
	}
	nodeRole := false
	for _, sd := range sc.ServiceDiscoveryConfigs {
		if k, ok := sd.(*kubernetes.SDConfig); ok && k.Role == kubernetes.RoleNode {
			nodeRole = true
		}
	}
	if !nodeRole {
		return "", 0, false
	}
	for i, rc := range sc.RelabelConfigs {
		if rc.Action != relabel.Replace || rc.TargetLabel != "__metrics_path__" {
			continue
		}
		// The direct job carries the kubelet reader's token (or, under an
		// older chart, the agent's own) to this path: only a read-only
		// metrics path, whatever validation accepted before.
		if path, ok := ProxyPathTarget(rc.Replacement); ok && IsMetricsPath(path) {
			return path, i, true
		}
	}
	return "", 0, false
}

// nodeInstance sets the target's instance to its node name, cloned from
// template like nodeMatch.
func nodeInstance(template *relabel.Config) (*relabel.Config, error) {
	rc := *template
	rc.SourceLabels = append(template.SourceLabels[:0:0], NodeNameLabel)
	rc.Regex = relabel.MustNewRegexp("(.+)")
	rc.TargetLabel = model.InstanceLabel
	rc.Replacement = "$1"
	rc.Action = relabel.Replace
	return &rc, rc.Validate(template.NameValidationScheme)
}

// nodeMatch builds a relabel rule on the node name, cloned from template so
// the loaded defaults (separator, validation scheme) carry over.
func nodeMatch(template *relabel.Config, nodes []string, action relabel.Action) (*relabel.Config, error) {
	quoted := make([]string, len(nodes))
	for i, n := range nodes {
		quoted[i] = regexp.QuoteMeta(n)
	}
	re, err := relabel.NewRegexp(strings.Join(quoted, "|"))
	if err != nil {
		return nil, err
	}
	rc := *template
	rc.SourceLabels = append(template.SourceLabels[:0:0], NodeNameLabel)
	rc.Regex = re
	rc.TargetLabel = ""
	rc.Replacement = relabel.DefaultRelabelConfig.Replacement
	rc.Action = action
	return &rc, rc.Validate(template.NameValidationScheme)
}

// Temporary labels of the kubelet address rules (the __tmp prefix is never
// a target or series label).
const (
	kubeletHostLabel = "__tmp_cefiro_kubelet_host"
	kubeletPortLabel = "__tmp_cefiro_kubelet_port"
)

// nodeAddressLabel is the node-role discovery label of the node's first
// address of typ.
func nodeAddressLabel(typ corev1.NodeAddressType) string {
	return "__meta_kubernetes_node_address_" + string(typ)
}

// kubeletAddressRules set a direct job's __address__ to NodeEndpoint's: the
// node's InternalIP, else ExternalIP, else Hostname (a later non-empty one
// overwrites an earlier), with the reported kubelet port when positive, else
// DefaultPort. Prometheus' own node-role address prefers InternalDNS to
// ExternalIP and joins an unset port as ":0", so the auto prober would
// classify one endpoint while the scrape used another. A node with none of
// the three is dropped: NodeEndpoint refuses it too (in auto the prober has
// put it on the proxy fallback). Cloned from template like nodeMatch.
func kubeletAddressRules(template *relabel.Config) ([]*relabel.Config, error) {
	specs := []struct {
		source      []string
		regex       string
		target      string
		replacement string
		action      relabel.Action
	}{
		{nil, "(.*)", kubeletPortLabel, strconv.Itoa(DefaultPort), relabel.Replace},
		// The node-role __address__ ends with the reported port, as is.
		{[]string{model.AddressLabel}, `.*:([1-9][0-9]*)`, kubeletPortLabel, "$1", relabel.Replace},
		{[]string{nodeAddressLabel(corev1.NodeHostName)}, "(.+)", kubeletHostLabel, "$1", relabel.Replace},
		{[]string{nodeAddressLabel(corev1.NodeExternalIP)}, "(.+)", kubeletHostLabel, "$1", relabel.Replace},
		{[]string{nodeAddressLabel(corev1.NodeInternalIP)}, "(.+)", kubeletHostLabel, "$1", relabel.Replace},
		{[]string{kubeletHostLabel}, "", "", relabel.DefaultRelabelConfig.Replacement, relabel.Drop},
		{[]string{kubeletHostLabel, kubeletPortLabel}, "([^:]+);(.+)", model.AddressLabel, "$1:$2", relabel.Replace},
		// An IPv6 host, bracketed as net.JoinHostPort does.
		{[]string{kubeletHostLabel, kubeletPortLabel}, "(.+:.+);(.+)", model.AddressLabel, "[$1]:$2", relabel.Replace},
	}
	rcs := make([]*relabel.Config, 0, len(specs))
	for _, s := range specs {
		re, err := relabel.NewRegexp(s.regex)
		if err != nil {
			return nil, err
		}
		rc := *template
		rc.SourceLabels = template.SourceLabels[:0:0]
		for _, l := range s.source {
			rc.SourceLabels = append(rc.SourceLabels, model.LabelName(l))
		}
		rc.Separator = ";"
		rc.Regex = re
		rc.TargetLabel = s.target
		rc.Replacement = s.replacement
		rc.Action = s.action
		if err := rc.Validate(template.NameValidationScheme); err != nil {
			return nil, err
		}
		rcs = append(rcs, &rc)
	}
	return rcs, nil
}

func (c *Client) directJob(sc *promconfig.ScrapeConfig, kubeletPath string, pathIdx int, proxied []string) (*promconfig.ScrapeConfig, error) {
	d := *sc
	template := sc.RelabelConfigs[pathIdx]
	address, err := kubeletAddressRules(template)
	if err != nil {
		return nil, err
	}
	rcs := make([]*relabel.Config, 0, len(sc.RelabelConfigs)+len(address)+2)
	if len(proxied) > 0 {
		drop, err := nodeMatch(template, proxied, relabel.Drop)
		if err != nil {
			return nil, err
		}
		rcs = append(rcs, drop)
	}
	rcs = append(rcs, address...)
	for i, rc := range sc.RelabelConfigs {
		switch {
		case rc.TargetLabel == "__address__":
			// The kubelet address rules above set it.
			continue
		case rc.TargetLabel == "__scheme__":
			// The token only travels over https (forced below).
			continue
		case i == pathIdx:
			p := *rc
			p.Replacement = kubeletPath
			rcs = append(rcs, &p)
		default:
			rcs = append(rcs, rc)
		}
	}
	instance, err := nodeInstance(template)
	if err != nil {
		return nil, err
	}
	d.RelabelConfigs = append(rcs, instance)
	if c.tokens != nil {
		// The kubelet sees this token: the kubelet reader's, never the
		// agent's service-account token the pushed job names. Prometheus
		// reads the file on every scrape, so a rotated token is picked up.
		d.HTTPClientConfig.BearerToken = ""
		d.HTTPClientConfig.BearerTokenFile = ""
		d.HTTPClientConfig.Authorization = &commonconfig.Authorization{Type: "Bearer", CredentialsFile: c.opts.Token.File}
	}
	// Transport from the agent's kubelet options only, never from the pushed
	// job: https, verified against the kubelet CA (or the in-cluster CA), and
	// skipped only when the agent itself is configured to skip.
	d.Scheme = "https"
	caFile := c.opts.CAFile
	if caFile == "" {
		caFile = inClusterCAFile
	}
	d.HTTPClientConfig.TLSConfig = commonconfig.TLSConfig{CAFile: caFile, InsecureSkipVerify: c.opts.InsecureSkipVerify}
	return &d, nil
}

// inClusterCAFile verifies kubelets when no kubelet CA is configured, as the
// direct client does (the in-cluster rest.Config CA).
const inClusterCAFile = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"

// JobCarriesCredentials reports whether a pushed job sends the
// service-account token (promconfig.Load folds bearer_token_file into an
// Authorization block, so both forms count). Only such a job is rewritten: a
// job pushed without credentials never gains the kubelet-reader token.
func JobCarriesCredentials(sc *promconfig.ScrapeConfig) bool {
	h := sc.HTTPClientConfig
	return h.BearerToken != "" || h.BearerTokenFile != "" || h.Authorization != nil
}

// proxyFallbackJob keeps sc as pushed for the nodes on the proxy fallback,
// under its own job name; template is sc's __metrics_path__ rule.
func proxyFallbackJob(sc *promconfig.ScrapeConfig, template *relabel.Config, proxied []string) (*promconfig.ScrapeConfig, error) {
	p := *sc
	p.JobName = sc.JobName + ProxyJobSuffix
	keep, err := nodeMatch(template, proxied, relabel.Keep)
	if err != nil {
		return nil, err
	}
	job := *template
	job.SourceLabels = nil
	job.Regex = relabel.DefaultRelabelConfig.Regex
	job.TargetLabel = "job"
	job.Replacement = sc.JobName
	job.Action = relabel.Replace
	if err := job.Validate(template.NameValidationScheme); err != nil {
		return nil, err
	}
	instance, err := nodeInstance(template)
	if err != nil {
		return nil, err
	}
	rcs := append([]*relabel.Config{keep, &job}, sc.RelabelConfigs...)
	p.RelabelConfigs = append(rcs, instance)
	return &p, nil
}

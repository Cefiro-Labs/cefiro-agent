package scraper

import (
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kubelet"

	"github.com/alecthomas/units"
	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery/kubernetes"
	"github.com/prometheus/prometheus/model/relabel"
	"k8s.io/apimachinery/pkg/util/yaml"
)

// The scrape configuration arrives from the API in a command
// (set_scrape_config), which GitOps policy does not block. Prometheus would
// otherwise let that YAML scrape any URL, attach any local file as a bearer
// token, read client certificates, use a proxy or write a failure log. A
// pushed configuration is therefore held to what the agent's own telemetry
// needs: targets discovered from this cluster, and the service-account token
// only towards the API server's node proxy, for read-only kubelet metrics
// paths. See docs/specs/kubelet-and-node-telemetry.md.
const (
	serviceAccountTokenFile = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	serviceAccountCAFile    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	apiServerAddress        = "kubernetes.default.svc:443"

	// Per-scrape bounds. Prometheus reads a body (after gzip) and appends
	// samples without limit by default, so one target answering with a gzip
	// bomb would exhaust the agent's memory. 16 MiB of exposition text is far
	// more than any job in DefaultYAML returns after its relabelling, and the
	// sample bound matches the storage's own per-scrape cap.
	maxScrapeBodyBytes = 16 << 20
	maxScrapeSamples   = 100_000
	// Credentialed jobs scrape the kubelet (directly or through the API
	// server), a verified endpoint the cluster runs, not a discovered pod.
	// /metrics/cadvisor (older APIs' node job) on a dense node exceeds
	// 16 MiB before metric relabelling, so these jobs get the kubelet
	// client's own 64 MiB cap.
	maxCredentialedScrapeBodyBytes = kubelet.MaxBodyBytes
	// minScrapeInterval is the shortest scrape_interval a job may run with.
	// The confinement holds against a misbehaving API, so it bounds how
	// often a job runs too: at 1ms the credentialed kubelet jobs would scrape
	// every node back to back through the API server. The API's jobs use 15
	// and 30 seconds.
	minScrapeInterval = 10 * time.Second
)

// scrapeBodyLimit is the largest body_size_limit a job may run with, and the
// one it runs with when it sets none: the kubelet cap for credentialed jobs
// (kubelet.JobCarriesCredentials, the one credential predicate here), the
// discovered-target cap otherwise.
func scrapeBodyLimit(sc *promconfig.ScrapeConfig) units.Base2Bytes {
	if kubelet.JobCarriesCredentials(sc) {
		return maxCredentialedScrapeBodyBytes
	}
	return maxScrapeBodyBytes
}

// Labels whose removal would change where or how a target is scraped.
var controlLabels = []string{model.AddressLabel, model.SchemeLabel, model.MetricsPathLabel, model.ScrapeIntervalLabel, model.ScrapeTimeoutLabel}

// The read-only kubelet metrics paths (kubelet.IsMetricsPath), their API-server
// proxy form (kubelet.ProxyPathTarget) and the credential test
// (kubelet.JobCarriesCredentials) have one source: the kubelet package, which
// rewrites the same jobs for direct access.

// "$1:<port>" keeps the discovered host and only chooses the port.
var portOnlyAddress = regexp.MustCompile(`^\$(?:1|\{1\}):[0-9]{1,5}$`)

// discoveredAddressLabels may feed a port-only __address__ rewrite.
var discoveredAddressLabels = []string{"__address__", "__meta_kubernetes_pod_ip"}

// RejectedError is a pushed configuration the scraper refuses to run: it does
// not load, or it breaks the rules of ValidatePushedConfig. Nothing was
// stored or applied; set_scrape_config answers it with mutation_not_started.
type RejectedError struct{ err error }

func (e *RejectedError) Error() string { return "scrape config rejected: " + e.err.Error() }

func (e *RejectedError) Unwrap() error { return e.err }

// loadPushedConfig loads a configuration pushed by the API, normalizes it and
// applies ValidatePushedConfig to it as the agent will run it, or refuses it
// with a *RejectedError. Manager.applyLocked calls it on every apply and
// re-apply, so every configuration the scraper runs has passed it. An empty
// document is valid: it clears scraping.
//
// follow_redirects: a job that sets it to true is refused. One that omits it
// (every API before the field was added to DefaultYAML) is accepted, because
// the agent never runs it with Prometheus' default of true:
// NormalizePushedConfig forces false before validation. body_size_limit and
// sample_limit are filled the same way when omitted (or 0, which Prometheus
// reads as unlimited), and refused above the agent's bounds.
//
// It loads with a discarding logger, never the scraper's: promconfig.Load
// expands $VAR in global.external_labels from the agent's environment and
// logs the result at debug, before validation refuses the section.
func loadPushedConfig(configYAML string) (*promconfig.Config, error) {
	cfg, err := promconfig.Load(configYAML, slog.New(slog.DiscardHandler))
	if err != nil {
		return nil, &RejectedError{fmt.Errorf("error loading scrape config: %w", err)}
	}
	explicit, err := explicitFollowRedirects(configYAML)
	if err != nil {
		return nil, &RejectedError{fmt.Errorf("error reading follow_redirects: %w", err)}
	}
	var errs []error
	for _, sc := range cfg.ScrapeConfigs {
		if explicit[sc.JobName] {
			errs = append(errs, fmt.Errorf("job %q: follow_redirects: true is not allowed", sc.JobName))
		}
	}
	NormalizePushedConfig(cfg)
	if err := errors.Join(append(errs, ValidatePushedConfig(cfg))...); err != nil {
		return nil, &RejectedError{err}
	}
	return cfg, nil
}

// NormalizePushedConfig sets follow_redirects to false on every job, and the
// per-scrape body and sample bounds on every job that leaves them unlimited.
// Prometheus follows redirects by default: its authorization round tripper
// attaches the token to the redirected request whatever host it names, and a
// credential-free job would be sent to any host the target names. The scraper
// applies it to every loaded configuration, so an omitted field never means
// "follow" or "unlimited".
func NormalizePushedConfig(cfg *promconfig.Config) {
	if cfg == nil {
		return
	}
	for _, sc := range cfg.ScrapeConfigs {
		sc.HTTPClientConfig.FollowRedirects = false
		if sc.BodySizeLimit == 0 {
			sc.BodySizeLimit = scrapeBodyLimit(sc)
		}
		if sc.SampleLimit == 0 {
			sc.SampleLimit = maxScrapeSamples
		}
	}
}

// explicitFollowRedirects returns the jobs whose YAML sets follow_redirects to
// true. promconfig.Load cannot tell an explicit true from the default, and
// only the explicit one is refused; the omitted one is forced to false.
// Security does not rest on this parse: NormalizePushedConfig forces false
// either way.
func explicitFollowRedirects(configYAML string) (map[string]bool, error) {
	var raw struct {
		ScrapeConfigs []struct {
			JobName         string `json:"job_name"`
			FollowRedirects *bool  `json:"follow_redirects"`
		} `json:"scrape_configs"`
	}
	if err := yaml.Unmarshal([]byte(configYAML), &raw); err != nil {
		return nil, err
	}
	explicit := map[string]bool{}
	for _, sc := range raw.ScrapeConfigs {
		if sc.FollowRedirects != nil && *sc.FollowRedirects {
			explicit[sc.JobName] = true
		}
	}
	return explicit, nil
}

// ValidatePushedConfig refuses any scrape configuration that could reach a
// host not discovered from this cluster, read a local file other than the
// service-account token and CA, or send credentials anywhere but the API
// server's node proxy, for a read-only kubelet metrics path, over verified
// TLS.
func ValidatePushedConfig(cfg *promconfig.Config) error {
	if cfg == nil {
		return errors.New("scrape config is nil")
	}
	var errs []error
	if len(cfg.ScrapeConfigFiles) > 0 {
		errs = append(errs, errors.New("scrape_config_files is not allowed"))
	}
	// Sections the agent never runs are refused rather than ignored.
	// promconfig.Load expands $VAR in external labels from the agent's
	// environment (the API client secret included) and logs the result, so
	// the error names the section, never its values.
	if !cfg.GlobalConfig.ExternalLabels.IsEmpty() {
		errs = append(errs, errors.New("global.external_labels is not allowed"))
	}
	if len(cfg.RemoteWriteConfigs) > 0 {
		errs = append(errs, errors.New("remote_write is not allowed"))
	}
	if len(cfg.RemoteReadConfigs) > 0 {
		errs = append(errs, errors.New("remote_read is not allowed"))
	}
	if len(cfg.AlertingConfig.AlertmanagerConfigs) > 0 || len(cfg.AlertingConfig.AlertRelabelConfigs) > 0 {
		errs = append(errs, errors.New("alerting is not allowed"))
	}
	if len(cfg.RuleFiles) > 0 {
		errs = append(errs, errors.New("rule_files is not allowed"))
	}
	for _, sc := range cfg.ScrapeConfigs {
		if err := validatePushedJob(sc); err != nil {
			errs = append(errs, fmt.Errorf("job %q: %w", sc.JobName, err))
		}
	}
	return errors.Join(errs...)
}

func validatePushedJob(sc *promconfig.ScrapeConfig) error {
	errs := validateJobLimits(sc)
	nodeRoleOnly, sdErrs := validateJobDiscovery(sc)
	errs = append(errs, sdErrs...)
	if err := validateHTTPClient(sc); err != nil {
		errs = append(errs, err)
	}
	credentialed := kubelet.JobCarriesCredentials(sc)
	if credentialed {
		errs = append(errs, validateCredentialedJob(sc, nodeRoleOnly)...)
	}
	for i, rc := range sc.RelabelConfigs {
		if err := validateTargetRelabel(rc, credentialed); err != nil {
			errs = append(errs, fmt.Errorf("relabel_configs[%d]: %w", i, err))
		}
	}
	return errors.Join(errs...)
}

// validateJobLimits checks what bounds one job's cost: no failure log, no
// redirects, and its body size, sample count and interval in range.
func validateJobLimits(sc *promconfig.ScrapeConfig) []error {
	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if sc.ScrapeFailureLogFile != "" {
		fail("scrape_failure_log_file is not allowed")
	}
	if sc.HTTPClientConfig.FollowRedirects {
		fail("a redirect could name any host (follow_redirects must be false)")
	}
	if limit := scrapeBodyLimit(sc); sc.BodySizeLimit <= 0 || sc.BodySizeLimit > limit {
		fail("body_size_limit must be between 1 byte and %d bytes", limit)
	}
	if sc.SampleLimit == 0 || sc.SampleLimit > maxScrapeSamples {
		fail("sample_limit must be between 1 and %d", maxScrapeSamples)
	}
	// Load copies global.scrape_interval into every job that omits its own.
	if time.Duration(sc.ScrapeInterval) < minScrapeInterval {
		fail("scrape_interval %s is below the %s minimum", sc.ScrapeInterval, model.Duration(minScrapeInterval))
	}
	return errs
}

// validateJobDiscovery keeps the targets on in-cluster Kubernetes discovery in
// named namespaces, and reports whether every discovery is of role node.
func validateJobDiscovery(sc *promconfig.ScrapeConfig) (bool, []error) {
	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if len(sc.ServiceDiscoveryConfigs) == 0 {
		fail("targets must come from kubernetes_sd_configs")
	}
	nodeRoleOnly := len(sc.ServiceDiscoveryConfigs) > 0
	for _, sd := range sc.ServiceDiscoveryConfigs {
		k, ok := sd.(*kubernetes.SDConfig)
		if !ok {
			fail("only kubernetes_sd_configs is allowed, not %s", sd.Name())
			nodeRoleOnly = false
			continue
		}
		if k.APIServer.URL != nil || k.KubeConfig != "" {
			fail("kubernetes_sd_configs must use the in-cluster API server (no api_server or kubeconfig_file)")
		}
		if k.Role != kubernetes.RoleNode {
			nodeRoleOnly = false
			// Prometheus reads no namespaces as every namespace: any
			// tenant workload could then answer as a Ceph daemon.
			if !namesNamespaces(k.NamespaceDiscovery) {
				fail("role %s must name the namespaces it discovers in (namespaces.names or own_namespace)", k.Role)
			}
		}
	}
	return nodeRoleOnly, errs
}

// validateCredentialedJob keeps a job that carries the service-account token
// on role node, over verified https, to a read-only kubelet metrics path
// through the API server's node proxy.
func validateCredentialedJob(sc *promconfig.ScrapeConfig, nodeRoleOnly bool) []error {
	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if !nodeRoleOnly {
		fail("credentials are only allowed on role: node jobs")
	}
	if sc.Scheme != "https" {
		fail("credentials are only sent over https")
	}
	if t := sc.HTTPClientConfig.TLSConfig; t.InsecureSkipVerify || t.CAFile != serviceAccountCAFile || t.CA != "" || t.ServerName != "" {
		// Only the cluster CA (ca_file, checked above) may vouch for
		// the host the token goes to, under its own name.
		fail("credentials are only sent over TLS verified against %s, without insecure_skip_verify, an inline ca or server_name", serviceAccountCAFile)
	}
	if len(sc.Params) > 0 {
		fail("params are not allowed with credentials")
	}
	if !kubelet.IsMetricsPath(sc.MetricsPath) {
		fail("metrics_path %q is not a read-only kubelet metrics path", sc.MetricsPath)
	}
	if err := requireProxyForm(sc.RelabelConfigs); err != nil {
		errs = append(errs, err)
	}
	return errs
}

// requireProxyForm keeps a credentialed job on the API server's node proxy:
// exactly one rule writes __address__, a replace to the API server whose
// default regex (.*) matches every target, and a __metrics_path__ rule is in
// the proxy form. A job left on the node's discovered address would send the
// service-account token, with the agent's cluster-wide RBAC, to every
// kubelet. Direct kubelet access exists only through the agent's own rewrite
// (kubelet.RewriteScrapeConfig), which carries the kubelet reader's token.
func requireProxyForm(rcs []*relabel.Config) error {
	var errs []error
	addressRules, proxyPath := 0, false
	for _, rc := range rcs {
		if !writesTargetLabel(rc) {
			continue
		}
		switch rc.TargetLabel {
		case model.AddressLabel:
			addressRules++
			if rc.Action != relabel.Replace || rc.Replacement != apiServerAddress || rc.Regex.String() != "(.*)" {
				errs = append(errs, fmt.Errorf("a credentialed job's %s rule must replace every target's address with %s (regex (.*))", model.AddressLabel, apiServerAddress))
			}
		case model.MetricsPathLabel:
			if _, ok := kubelet.ProxyPathTarget(rc.Replacement); ok {
				proxyPath = true
			}
		}
	}
	if addressRules != 1 {
		errs = append(errs, fmt.Errorf("a credentialed job needs exactly one %s rule, to %s (it has %d): the token only goes to the API server", model.AddressLabel, apiServerAddress, addressRules))
	}
	if !proxyPath {
		errs = append(errs, fmt.Errorf("a credentialed job needs a %s rule in the API-server proxy form (/api/v1/nodes/$1/proxy<path>)", model.MetricsPathLabel))
	}
	return errors.Join(errs...)
}

// writesTargetLabel reports whether rc writes its target_label; filters
// (keep, drop, keepequal, dropequal) only read it.
func writesTargetLabel(rc *relabel.Config) bool {
	switch rc.Action {
	case relabel.Keep, relabel.Drop, relabel.KeepEqual, relabel.DropEqual, relabel.LabelDrop, relabel.LabelKeep, relabel.LabelMap:
		return false
	}
	return true
}

// namesNamespaces reports whether a discovery is limited to named namespaces
// (none of them empty) or to the agent's own.
func namesNamespaces(ns kubernetes.NamespaceDiscovery) bool {
	if slices.Contains(ns.Names, "") {
		return false
	}
	return ns.IncludeOwnNamespace || len(ns.Names) > 0
}

// validateHTTPClient refuses every setting that reads a local file other than
// the service-account token and CA, or sends traffic through anything but a
// direct connection.
func validateHTTPClient(sc *promconfig.ScrapeConfig) error {
	h := sc.HTTPClientConfig
	var errs []error
	if h.BasicAuth != nil || h.OAuth2 != nil {
		errs = append(errs, errors.New("basic_auth and oauth2 are not allowed"))
	}
	if h.HTTPHeaders != nil {
		errs = append(errs, errors.New("http_headers is not allowed"))
	}
	if h.ProxyURL.URL != nil || h.ProxyFromEnvironment || len(h.ProxyConnectHeader) > 0 {
		errs = append(errs, errors.New("proxy settings are not allowed"))
	}
	if h.BearerToken != "" || (h.BearerTokenFile != "" && h.BearerTokenFile != serviceAccountTokenFile) {
		errs = append(errs, errors.New("the only allowed credential is the service-account token file"))
	}
	if a := h.Authorization; a != nil {
		if (a.Type != "" && a.Type != "Bearer") || a.Credentials != "" || a.CredentialsRef != "" || a.CredentialsFile != serviceAccountTokenFile {
			errs = append(errs, fmt.Errorf("the only allowed credential is a Bearer %s", serviceAccountTokenFile))
		}
	}
	t := h.TLSConfig
	if t.CAFile != "" && t.CAFile != serviceAccountCAFile {
		errs = append(errs, fmt.Errorf("tls_config.ca_file must be empty or %s", serviceAccountCAFile))
	}
	if t.Cert != "" || t.Key != "" || t.CertFile != "" || t.KeyFile != "" || t.CARef != "" || t.CertRef != "" || t.KeyRef != "" {
		errs = append(errs, errors.New("client certificates are not allowed"))
	}
	return errors.Join(errs...)
}

// validateTargetRelabel keeps the scrape host one that discovery produced (or
// the in-cluster API server), and for credentialed jobs keeps the path on the
// read-only allowlist.
//
// The address and path rules trust their source labels
// (__meta_kubernetes_pod_ip, __meta_kubernetes_node_name, __address__) to be
// what discovery produced, so no rule may write a "__" label other than the
// target's own address, path, scheme and params, and no rule may write a
// label whose name it computes (labelmap, templated target_label).
func validateTargetRelabel(rc *relabel.Config, credentialed bool) error {
	if strings.Contains(rc.TargetLabel, "$") {
		return errors.New("a templated target_label is not allowed")
	}
	switch rc.Action {
	case relabel.LabelMap:
		return errors.New("labelmap is not allowed")
	case relabel.LabelKeep:
		return errors.New("labelkeep is not allowed: it drops the target's address, scheme or path unless it names them")
	case relabel.LabelDrop:
		for _, l := range controlLabels {
			if rc.Regex.MatchString(l) {
				return fmt.Errorf("labeldrop may not remove %s", l)
			}
		}
		return nil
	case relabel.Keep, relabel.Drop, relabel.KeepEqual, relabel.DropEqual:
		// Filters only; keepequal/dropequal read target_label, never write it.
		return nil
	}
	target := rc.TargetLabel
	if strings.HasPrefix(target, model.ReservedLabelPrefix) && target != model.AddressLabel && target != model.MetricsPathLabel &&
		target != model.SchemeLabel && !strings.HasPrefix(target, model.ParamLabelPrefix) {
		return fmt.Errorf("%s may not be written: of the %q labels only %s, %s, %s and %s* are", target, model.ReservedLabelPrefix, model.AddressLabel, model.MetricsPathLabel, model.SchemeLabel, model.ParamLabelPrefix)
	}
	switch {
	case target == model.AddressLabel:
		if rc.Action != relabel.Replace {
			return fmt.Errorf("%s may only be set with replace", target)
		}
		if rc.Replacement == apiServerAddress {
			return nil
		}
		if credentialed {
			return fmt.Errorf("a credentialed job may only set %s to %s", target, apiServerAddress)
		}
		// The whole, non-empty discovered value must be captured: a partial
		// capture could turn an address into some other host name, and an
		// empty one leaves ":<port>", which dials the agent's own pod.
		if portOnlyAddress.MatchString(rc.Replacement) && capturesWholeValue(rc) && len(rc.SourceLabels) == 1 &&
			slices.Contains(discoveredAddressLabels, string(rc.SourceLabels[0])) {
			return nil
		}
		return fmt.Errorf("%s may only keep the discovered host (regex (.+), replacement \"$1:<port>\", from one of %v) or be %s", target, discoveredAddressLabels, apiServerAddress)
	case !credentialed:
		return nil
	case target == model.MetricsPathLabel:
		if rc.Action != relabel.Replace {
			return fmt.Errorf("%s may only be set with replace", target)
		}
		if kubelet.IsMetricsPath(rc.Replacement) {
			return nil
		}
		if path, ok := kubelet.ProxyPathTarget(rc.Replacement); ok && kubelet.IsMetricsPath(path) &&
			capturesWholeValue(rc) && len(rc.SourceLabels) == 1 && rc.SourceLabels[0] == kubelet.NodeNameLabel {
			return nil
		}
		return fmt.Errorf("%s %q is not a read-only kubelet metrics path (regex (.+) over %s)", target, rc.Replacement, kubelet.NodeNameLabel)
	case target == model.SchemeLabel || strings.HasPrefix(target, model.ParamLabelPrefix):
		return fmt.Errorf("%s may not be rewritten in a credentialed job", target)
	}
	return nil
}

// capturesWholeValue reports whether rc's regex captures its whole, non-empty
// source value as $1 (Prometheus anchors relabel regexes).
func capturesWholeValue(rc *relabel.Config) bool {
	return rc.Regex.String() == "(.+)"
}

// Package kubelet reads kubelet HTTPS endpoints (/stats/summary, /metrics*) for
// every node without the `nodes/proxy` RBAC subresource.
//
// `nodes/proxy` GET is not "read only": the kubelet authorizes a WebSocket
// upgrade to /exec, /attach and /portforward as a GET on nodes/proxy, so a
// service account holding it can run commands in any pod on the node. The
// kubelet authorizes /stats/* as `nodes/stats` and /metrics* as
// `nodes/metrics`, so talking to the kubelet directly needs only those two
// narrow subresources.
//
// Three access modes (AGENT_K8S_KUBELET_ACCESS):
//   - direct: only https://<node address>:<kubelet port>. Needs nodes/stats +
//     nodes/metrics and network reachability from the agent pod to the kubelet.
//   - proxy: only the API-server proxy (/api/v1/nodes/<n>/proxy/...), the
//     historical behavior. Needs nodes/proxy.
//   - auto (default): direct first; on a connection/TLS error or a 401/403 the
//     node falls back to the proxy, the choice is cached per node and a
//     background prober retries direct after reprobeInterval. This keeps a new
//     agent binary working with an older chart that still grants only
//     nodes/proxy.
package kubelet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// Mode selects how the agent reaches the kubelet.
type Mode string

const (
	ModeDirect Mode = "direct"
	ModeProxy  Mode = "proxy"
	ModeAuto   Mode = "auto"
)

const (
	// DefaultPort is the kubelet's secure port when the node does not report one.
	DefaultPort = 10250
	// reprobeInterval is how long a node stays on the proxy fallback before
	// direct access is tried again: by the prober while it runs, otherwise by
	// the next request.
	reprobeInterval = 10 * time.Minute
	// requestTimeout bounds one kubelet request (per node, per attempt): the
	// in-cluster rest.Config has no client-side timeout, so one hung kubelet
	// would otherwise block a whole sequential scan.
	requestTimeout = 15 * time.Second
	// MaxBodyBytes caps a kubelet response body, direct or through the API
	// server, and the body of a scrape that carries a kubelet credential.
	// /stats/summary on a busy node is a few MiB; anything this large is a
	// misbehaving endpoint.
	MaxBodyBytes = 64 << 20
	// probePath is what the background prober GETs directly. Any /metrics* path
	// is authorized as nodes/metrics (what the Prometheus kubelet jobs need),
	// and /metrics/resource is the smallest of them. Only the status is read.
	probePath = "/metrics/resource"
	// probeTick is how often the prober looks for unknown or expired nodes.
	probeTick = time.Minute
	// probeWorkers bounds the probes in flight. Where the kubelet port drops
	// packets every probe waits out its bound, so one at a time a pass over N
	// nodes would take N times that before the last one is classified.
	probeWorkers = 16
	// probeDialTimeout bounds a probe's connection attempt (the request stays
	// bounded by requestTimeout): a dropped SYN costs a probe this, not 15
	// seconds.
	// It covers the first SYN retransmissions of a lossy network.
	probeDialTimeout = 5 * time.Second
)

// ParseMode validates an AGENT_K8S_KUBELET_ACCESS value. Empty means the
// default (auto).
func ParseMode(s string) (Mode, error) {
	switch m := Mode(s); m {
	case "":
		return ModeAuto, nil
	case ModeDirect, ModeProxy, ModeAuto:
		return m, nil
	default:
		return "", fmt.Errorf("invalid kubelet access mode %q: must be one of direct, proxy, auto", s)
	}
}

// Options configures a Client.
type Options struct {
	Mode Mode
	// CAFile verifies kubelet serving certificates. Empty = the rest.Config CA
	// (in-cluster: /var/run/secrets/kubernetes.io/serviceaccount/ca.crt).
	CAFile string
	// InsecureSkipVerify disables kubelet serving-cert verification. Wins over
	// CAFile.
	InsecureSkipVerify bool
	// Token selects the kubelet-reader credential for direct requests and the
	// direct scrape jobs. Without a ServiceAccount, auto uses only the
	// API-server proxy and direct is refused, unless Token.UseAgentToken lets
	// them carry the agent's own credentials (restCfg), as under charts that
	// predate the kubelet reader.
	Token TokenOptions

	// dial replaces the TCP dialer of direct kubelet connections (tests: a
	// network that drops or refuses). nil is client-go's dialer.
	dial dialFunc
}

// dialFunc opens a connection to a kubelet address.
type dialFunc func(ctx context.Context, network, address string) (net.Conn, error)

type nodeState struct {
	useProxy      bool
	retryDirectAt time.Time
	warned        bool
}

// Client fetches kubelet endpoints in the configured mode. Safe for concurrent use.
type Client struct {
	logger   *slog.Logger
	k8s      kubernetes.Interface
	mode     Mode
	opts     Options
	direct   *http.Client
	probeTo  *http.Client    // the prober's direct client (auto only): connection attempts bounded by probeDialTimeout
	proxy    *http.Client    // nil: no REST client (proxy requests fail)
	tokens   *tokenRefresher // nil: direct requests use the agent's credentials
	proxyGet func(ctx context.Context, node string, path string) ([]byte, error)
	now      func() time.Time
	// maxBodyBytes is MaxBodyBytes outside tests.
	maxBodyBytes int64

	mu       sync.Mutex
	state    map[string]*nodeState
	changed  chan struct{}
	onChange []func()

	runner background.Runner
	// probing is set while the auto prober runs: requests then leave a node
	// on the proxy until a probe clears it (onProxy).
	probing atomic.Bool
}

// New builds a Client. restCfg supplies the default CA for direct access and,
// only without opts.Token.ServiceAccount and with opts.Token.UseAgentToken, the
// credentials direct requests carry; k8s is used for the API-server proxy, the
// prober's node list and the kubelet-reader TokenRequest.
func New(restCfg *rest.Config, k8s kubernetes.Interface, opts Options, logger *slog.Logger) (*Client, error) {
	if logger == nil {
		logger = slog.Default()
	}
	mode, err := ParseMode(string(opts.Mode))
	if err != nil {
		return nil, err
	}
	// Without a kubelet reader a direct request could only carry the agent's
	// own token, and root on any node could replay it. auto keeps to the
	// API-server proxy, where that token goes only to the API server; direct
	// has no such route. Only an explicit opt-in sends it to kubelets.
	if opts.Token.ServiceAccount == "" && !opts.Token.UseAgentToken {
		switch mode {
		case ModeDirect:
			return nil, errors.New("direct kubelet access needs a kubelet reader: set AGENT_K8S_KUBELET_SERVICE_ACCOUNT, " +
				"or AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true to send the agent's own token to every kubelet")
		case ModeAuto:
			logger.Warn("AGENT_K8S_KUBELET_SERVICE_ACCOUNT is not set: kubelet access auto uses only the API-server proxy, which needs nodes/proxy, so the agent's own service-account token never reaches a kubelet; " +
				"upgrade the agent chart, which provides a kubelet-reader account, or set AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true to send the agent's own token to every kubelet as before")
			mode = ModeProxy
		}
	}
	opts.Mode = mode
	c := &Client{
		logger:       logger,
		k8s:          k8s,
		mode:         mode,
		opts:         opts,
		now:          time.Now,
		maxBodyBytes: MaxBodyBytes,
		state:        map[string]*nodeState{},
		changed:      make(chan struct{}, 1),
	}
	c.proxyGet = c.getViaProxy
	if mode != ModeDirect {
		c.proxy = proxyHTTPClient(k8s)
	}
	if mode != ModeProxy {
		if restCfg == nil {
			return nil, errors.New("kubelet direct access needs a rest.Config")
		}
		tokenFile := ""
		if opts.Token.ServiceAccount != "" {
			c.tokens, err = newTokenRefresher(k8s, opts.Token, logger)
			if err != nil {
				return nil, err
			}
			tokenFile = opts.Token.File
		} else {
			logger.Warn("AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true without AGENT_K8S_KUBELET_SERVICE_ACCOUNT: direct kubelet requests carry the agent's own service-account token, which any node's root could replay; upgrade the agent chart, which provides a kubelet-reader account")
		}
		rt, err := directTransport(restCfg, opts, tokenFile, opts.dial)
		if err != nil {
			return nil, fmt.Errorf("kubelet direct transport: %w", err)
		}
		c.direct = &http.Client{Transport: rt, CheckRedirect: neverFollowRedirects}
		if mode == ModeAuto {
			prt, err := directTransport(restCfg, opts, tokenFile, boundedDial(opts.dial, probeDialTimeout))
			if err != nil {
				return nil, fmt.Errorf("kubelet probe transport: %w", err)
			}
			c.probeTo = &http.Client{Transport: prt, CheckRedirect: neverFollowRedirects}
		}
	}
	return c, nil
}

// boundedDial bounds each connection attempt of dial (nil: a dialer like
// client-go's) to timeout; a connection once made is not affected.
func boundedDial(dial dialFunc, timeout time.Duration) dialFunc {
	if dial == nil {
		dial = (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext
	}
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return dial(ctx, network, address)
	}
}

// neverFollowRedirects makes a 3xx the answer. Following it would leave the
// path allowlist, and the bearer round tripper would attach the token to the
// new host.
func neverFollowRedirects(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// proxyHTTPClient is the REST client's HTTP client (transport, credentials,
// timeout) without redirects. client-go's own follows up to ten, and the API
// server's node proxy passes a kubelet's 3xx through, so following it would
// send the agent's own token wherever the kubelet points.
func proxyHTTPClient(k8s kubernetes.Interface) *http.Client {
	if k8s == nil {
		return nil
	}
	rc, ok := k8s.CoreV1().RESTClient().(*rest.RESTClient)
	if !ok || rc == nil || rc.Client == nil {
		return nil
	}
	return &http.Client{Transport: rc.Client.Transport, Timeout: rc.Client.Timeout, CheckRedirect: neverFollowRedirects}
}

// directTransport verifies the kubelet, not the API server. With a tokenFile
// it carries only that file's token (the kubelet reader's), read on every
// request, and none of the API client's credentials; while the file is
// missing or empty the request goes out without credentials (the kubelet
// refuses it), never with another one. Without a tokenFile it reuses the API
// client's authentication (older charts): rest.TransportFor wraps a
// BearerTokenFile in a refreshing round tripper, so rotated projected tokens
// are picked up.
func directTransport(restCfg *rest.Config, opts Options, tokenFile string, dial dialFunc) (http.RoundTripper, error) {
	cfg := rest.CopyConfig(restCfg)
	// The API client's wrappers answer for the API server. The kubelet has
	// its own redirect policy (neverFollowRedirects), and a redirect turned
	// into a transport error would read as an unreachable kubelet and fall
	// back to the proxy.
	cfg.WrapTransport = nil
	if tokenFile != "" {
		// TLS only: no bearer, token file, client certificate or auth plugin.
		cfg = &rest.Config{
			Host:            restCfg.Host,
			UserAgent:       restCfg.UserAgent,
			TLSClientConfig: rest.TLSClientConfig{CAFile: restCfg.CAFile, CAData: restCfg.CAData},
		}
	}
	if dial != nil {
		cfg.Dial = dial
	}
	// The API server's TLS server name would never match a kubelet.
	cfg.ServerName = ""
	if opts.CAFile != "" {
		cfg.CAFile = opts.CAFile
		cfg.CAData = nil
	}
	if opts.InsecureSkipVerify {
		// client-go rejects a CA together with Insecure.
		cfg.Insecure = true
		cfg.CAFile = ""
		cfg.CAData = nil
	}
	rt, err := rest.TransportFor(cfg)
	if err != nil || tokenFile == "" {
		return rt, err
	}
	return &tokenFileRoundTripper{file: tokenFile, next: rt}, nil
}

// tokenFileRoundTripper sets the bearer from file on every request. The file
// is a few hundred bytes on an in-memory volume, rewritten atomically.
type tokenFileRoundTripper struct {
	file string
	next http.RoundTripper
}

func (rt *tokenFileRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Del("Authorization")
	if b, err := os.ReadFile(rt.file); err == nil {
		if token := strings.TrimSpace(string(b)); token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
	}
	return rt.next.RoundTrip(req)
}

// Mode returns the effective access mode.
func (c *Client) Mode() Mode { return c.mode }

// metricsPaths are the kubelet metrics endpoints; with /stats/summary they are
// the only kubelet paths the agent requests. Under nodes/proxy the kubelet
// would also serve /exec, /attach, /portforward, /run, /logs and /pods;
// refusing everything else keeps the agent read-only whatever RBAC the chart
// grants.
var metricsPaths = []string{"/metrics", "/metrics/cadvisor", "/metrics/resource", "/metrics/probes"}

// IsMetricsPath reports whether path is a read-only kubelet metrics endpoint,
// the only kind a pushed scrape job may request.
func IsMetricsPath(path string) bool { return slices.Contains(metricsPaths, path) }

// IsReadOnlyPath reports whether path is one the agent may request from a
// kubelet, directly or through the API-server proxy.
func IsReadOnlyPath(path string) bool { return path == "/stats/summary" || IsMetricsPath(path) }

// Get GETs path (e.g. "/stats/summary") from node's kubelet. A path outside
// the read-only allowlist is refused before any connection is made.
func (c *Client) Get(ctx context.Context, node *corev1.Node, path string) ([]byte, error) {
	if node == nil {
		return nil, errors.New("kubelet get: nil node")
	}
	if !IsReadOnlyPath(path) {
		return nil, fmt.Errorf("kubelet get: %q is not a read-only kubelet path", path)
	}
	switch c.mode {
	case ModeProxy:
		return c.proxyGet(ctx, node.Name, path)
	case ModeDirect:
		body, err := c.getDirect(ctx, node, path)
		return body, errOf(err)
	}
	if c.onProxy(node.Name) {
		return c.proxyGet(ctx, node.Name, path)
	}
	body, err := c.getDirect(ctx, node, path)
	if err == nil {
		c.markDirect(node.Name)
		return body, nil
	}
	if !err.fallback || ctx.Err() != nil {
		return nil, err.err
	}
	c.markProxy(node.Name, err.err)
	body, perr := c.proxyGet(ctx, node.Name, path)
	if perr != nil {
		// The fallback's error classifies the read; the direct one is detail.
		return nil, fmt.Errorf("direct kubelet access failed (%v); API-server proxy fallback failed: %w", err.err, perr) //nolint:errorlint // see above
	}
	return body, nil
}

// directErr carries whether a direct failure should fall back to the proxy:
// the kubelet was unreachable, its certificate did not verify, or it refused
// the credentials (401/403 — e.g. an old chart without nodes/stats).
type directErr struct {
	err      error
	fallback bool
}

func errOf(e *directErr) error {
	if e == nil {
		return nil
	}
	return e.err
}

// NodeEndpoint returns host:port of node's kubelet: InternalIP, then
// ExternalIP, then Hostname; port from status.daemonEndpoints (default 10250).
func NodeEndpoint(node *corev1.Node) (string, error) {
	var host string
	for _, want := range []corev1.NodeAddressType{corev1.NodeInternalIP, corev1.NodeExternalIP, corev1.NodeHostName} {
		for _, a := range node.Status.Addresses {
			if a.Type == want && a.Address != "" {
				host = a.Address
				break
			}
		}
		if host != "" {
			break
		}
	}
	if host == "" {
		return "", fmt.Errorf("node %s reports no InternalIP, ExternalIP or Hostname address", node.Name)
	}
	port := int(node.Status.DaemonEndpoints.KubeletEndpoint.Port)
	if port <= 0 {
		port = DefaultPort
	}
	if port > 65535 {
		return "", fmt.Errorf("node %s reports kubelet port %d, outside 1-65535", node.Name, port)
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func (c *Client) directRequest(ctx context.Context, hc *http.Client, node *corev1.Node, path string) (*http.Response, *directErr) {
	endpoint, err := NodeEndpoint(node)
	if err != nil {
		return nil, &directErr{err: err, fallback: true}
	}
	u := url.URL{Scheme: "https", Host: endpoint, Path: path}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, &directErr{err: err}
	}
	resp, err := hc.Do(req)
	if err != nil {
		// Dial, TLS and timeout errors: the kubelet is unreachable or
		// unverifiable from here (NetworkPolicy, self-signed serving cert...).
		return nil, &directErr{err: fmt.Errorf("kubelet %s: %w", endpoint, err), fallback: true}
	}
	return resp, nil
}

func (c *Client) getDirect(ctx context.Context, node *corev1.Node, path string) ([]byte, *directErr) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	resp, derr := c.directRequest(ctx, c.direct, node, path)
	if derr != nil {
		return nil, derr
	}
	defer resp.Body.Close()
	body, err := c.readBounded(resp, func(code int) bool { return code == http.StatusOK }, "kubelet "+node.Name+path)
	if err != nil {
		// 401/403: the kubelet refused the credentials (an old chart without
		// nodes/stats); its body, however large, is read only for the snippet.
		return nil, &directErr{err: err, fallback: resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden}
	}
	return body, nil
}

// maxErrorBodyBytes is how much of an error answer is read, direct or
// through the proxy: enough for the error snippet, never the whole body.
const maxErrorBodyBytes = 4 << 10

// readBounded is the one read of a kubelet answer, for both routes; success
// is the route's own test of the status (direct: 200, proxy: any 2xx). Any
// other answer is read at most maxErrorBodyBytes and returned as an error
// naming its status with a snippet; a success body is read at most
// maxBodyBytes, and one over it is an error. what names the request in errors.
func (c *Client) readBounded(resp *http.Response, success func(int) bool, what string) ([]byte, error) {
	if !success(resp.StatusCode) {
		head, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		return nil, fmt.Errorf("%s: HTTP %d: %s", what, resp.StatusCode, snippet(head))
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", what, err)
	}
	if int64(len(body)) > c.maxBodyBytes {
		return nil, fmt.Errorf("%s: response exceeds %d bytes", what, c.maxBodyBytes)
	}
	return body, nil
}

func snippet(b []byte) string {
	const max = 200
	s := strings.TrimSpace(string(b))
	if len(s) > max {
		s = s[:max] + "..."
	}
	return s
}

// getViaProxy is the historical path through the API server. It requires the
// nodes/proxy subresource, which also authorizes kubelet exec/attach.
func (c *Client) getViaProxy(ctx context.Context, node string, path string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	var segments []string
	for _, s := range strings.Split(path, "/") {
		if s != "" {
			segments = append(segments, s)
		}
	}
	// The request is built by the REST client (URL, credentials) but sent
	// with its transport directly: client-go's Stream and DoRaw read a
	// non-2xx body whole to build their error, and the proxied kubelet is
	// held to the same cap as a direct read, error bodies included. A
	// redirect is such a non-2xx answer, never followed (proxyHTTPClient).
	rc, ok := c.k8s.CoreV1().RESTClient().(*rest.RESTClient)
	if !ok || rc == nil || c.proxy == nil {
		return nil, errors.New("kubelet API-server proxy: no REST client")
	}
	u := rc.Get().Resource("nodes").Name(node).SubResource("proxy").Suffix(segments...).URL()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.proxy.Do(req)
	if err != nil {
		return nil, fmt.Errorf("kubelet %s%s via the API server: %w", node, path, err)
	}
	defer resp.Body.Close()
	return c.readBounded(resp, func(code int) bool { return code >= 200 && code <= 299 }, "kubelet "+node+path+" via the API server")
}

// onProxy reports whether a request for node goes straight to the proxy.
// While the prober runs only it retries direct (it probes an expired node
// within probeTick): a request would pay the direct timeout for a node known
// to fail, and where packets are dropped that is 15 seconds each. Without the
// prober the next request after retryDirectAt tries direct.
func (c *Client) onProxy(node string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.state[node]
	return st != nil && st.useProxy && (c.probing.Load() || c.now().Before(st.retryDirectAt))
}

func (c *Client) markDirect(node string) {
	c.mu.Lock()
	st := c.state[node]
	if st == nil {
		c.state[node] = &nodeState{}
		c.mu.Unlock()
		// Unknown -> direct changes nothing for consumers that default to direct.
		return
	}
	was := st.useProxy
	st.useProxy = false
	st.warned = false
	c.mu.Unlock()
	if was {
		c.logger.Info("direct kubelet access restored; no longer using the API-server proxy", "node", node)
		c.notify()
	}
}

func (c *Client) markProxy(node string, cause error) {
	c.mu.Lock()
	st := c.state[node]
	if st == nil {
		st = &nodeState{}
		c.state[node] = st
	}
	was := st.useProxy
	st.useProxy = true
	st.retryDirectAt = c.now().Add(reprobeInterval)
	warn := !st.warned
	st.warned = true
	c.mu.Unlock()
	if warn {
		c.logger.Warn("direct kubelet access failed; falling back to the API-server nodes/proxy for this node (grant nodes/stats and nodes/metrics, allow agent->kubelet traffic, and drop nodes/proxy)",
			"node", node, "error", cause, "retry_direct_in", reprobeInterval.String())
	} else {
		c.logger.Debug("direct kubelet access still failing; staying on the API-server proxy", "node", node, "error", cause)
	}
	if !was {
		c.notify()
	}
}

func (c *Client) notify() {
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

// ProxyNodes returns the nodes currently served through the API-server proxy
// (auto mode only), sorted.
func (c *Client) ProxyNodes() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for n, st := range c.state {
		if st.useProxy {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

// OnChange registers fn, called after a node switches between direct and
// proxy from one goroutine of its own, so callbacks never overlap and never
// wait for a probe pass. Register before Start.
func (c *Client) OnChange(fn func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onChange = append(c.onChange, fn)
}

// Name is the component registry identity.
func (c *Client) Name() string { return "kubelet_access" }

// Start runs the auto-mode prober: nodes nobody has fetched yet, or whose
// proxy fallback expired, are probed directly so consumers that cannot fall
// back per request (the Prometheus kubelet jobs) learn the right mode. It also
// delivers OnChange callbacks. With a kubelet reader it first writes the
// reader's token (so the first probe does not mistake a missing token for an
// RBAC refusal) and keeps it fresh. No-op in proxy mode, and in direct mode
// without a kubelet reader.
func (c *Client) Start(ctx context.Context) error {
	if c.mode != ModeAuto && c.tokens == nil {
		return nil
	}
	if c.runner.Running() {
		return nil
	}
	if c.tokens != nil {
		c.tokens.refreshLogged(ctx, requestTimeout)
	}
	err := c.runner.Start(ctx, func(runCtx context.Context) error {
		var wg sync.WaitGroup
		if c.tokens != nil {
			wg.Go(func() { c.tokens.run(runCtx, requestTimeout) })
		}
		if c.mode == ModeAuto {
			wg.Go(func() { c.run(runCtx) })
			wg.Go(func() { c.deliverChanges(runCtx) })
		}
		wg.Wait()
		return nil
	})
	if errors.Is(err, background.ErrAlreadyRunning) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("kubelet access prober: %w", err)
	}
	return nil
}

// Stop cancels the prober and waits within ctx.
func (c *Client) Stop(ctx context.Context) error {
	if err := c.runner.Stop(ctx); err != nil {
		return fmt.Errorf("stop kubelet access prober: %w", err)
	}
	return nil
}

// run probes at once, then every probeTick. A pass or a probe that panics is
// recovered and counted, and the prober keeps running (background.Every).
func (c *Client) run(ctx context.Context) {
	c.probing.Store(true)
	defer c.probing.Store(false)
	background.Every(ctx, probeTick, true, c.logger, "kubelet", "probe", c.probeOnce)
}

// deliverChanges runs the OnChange callbacks after each switch. It is the one
// consumer of changed, so callbacks never run concurrently, and it runs apart
// from the probe pass, so a switch is re-applied without waiting for the rest
// of the pass.
func (c *Client) deliverChanges(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.changed:
			c.mu.Lock()
			fns := slices.Clone(c.onChange)
			c.mu.Unlock()
			for _, fn := range fns {
				fn()
			}
		}
	}
}

// probeOnce lists nodes (served from the API server's watch cache) and probes
// those with no decision yet or an expired proxy fallback, probeWorkers at a
// time.
func (c *Client) probeOnce(ctx context.Context) {
	nodes, err := c.k8s.CoreV1().Nodes().List(ctx, metav1.ListOptions{ResourceVersion: "0"})
	if err != nil {
		c.logger.Debug("kubelet access probe: node list failed", "error", err)
		return
	}
	c.pruneNodes(nodes.Items)
	slots := make(chan struct{}, probeWorkers)
	var wg sync.WaitGroup
	defer wg.Wait()
	for i := range nodes.Items {
		node := &nodes.Items[i]
		if !c.needsProbe(node.Name) {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case slots <- struct{}{}:
		}
		wg.Go(func() {
			defer func() { <-slots }()
			background.Recover(c.logger, "kubelet", "probe", func() { c.probe(ctx, node) })
		})
	}
}

// pruneNodes forgets the decisions for nodes a successful list no longer
// returns, so the map does not grow with every node ever seen. A removed
// node on the proxy fallback notifies: the scrape configuration's proxy job
// still names it.
func (c *Client) pruneNodes(listed []corev1.Node) {
	present := make(map[string]bool, len(listed))
	for i := range listed {
		present[listed[i].Name] = true
	}
	removedProxy := false
	c.mu.Lock()
	for name, st := range c.state {
		if present[name] {
			continue
		}
		removedProxy = removedProxy || st.useProxy
		delete(c.state, name)
	}
	c.mu.Unlock()
	if removedProxy {
		c.notify()
	}
}

func (c *Client) needsProbe(node string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.state[node]
	return st == nil || (st.useProxy && !c.now().Before(st.retryDirectAt))
}

// probe classifies direct access by status only: any HTTP answer other than
// 401/403 proves the kubelet is reachable and accepts the credentials. Its
// connection attempt is bounded by probeDialTimeout, the request by requestTimeout.
func (c *Client) probe(ctx context.Context, node *corev1.Node) {
	pctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	resp, derr := c.directRequest(pctx, c.probeTo, node, probePath)
	if derr == nil {
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			derr = &directErr{err: fmt.Errorf("kubelet %s%s: HTTP %d", node.Name, probePath, resp.StatusCode), fallback: true}
		}
	}
	if derr == nil {
		c.markDirect(node.Name)
		return
	}
	if ctx.Err() != nil || !derr.fallback {
		return
	}
	c.markProxy(node.Name, derr.err)
}

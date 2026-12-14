package kubelet

// Contract tests for docs/specs/kubelet-and-node-telemetry.md: the kubelet
// client is read-only, picks the node address in a fixed order, and falls back
// to the API-server proxy only for the documented failures, never to an
// unverified connection.

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

// specReadOnlyPaths is the allowlist stated in the spec, written out here so
// the test does not compare the code with itself.
var specReadOnlyPaths = []string{"/stats/summary", "/metrics", "/metrics/cadvisor", "/metrics/resource", "/metrics/probes"}

func inSpecAllowlist(path string) bool {
	for _, p := range specReadOnlyPaths {
		if p == path {
			return true
		}
	}
	return false
}

type seenRequest struct{ method, path string }

type recorder struct {
	mu   sync.Mutex
	seen []seenRequest
}

func (r *recorder) record(req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, seenRequest{req.Method, req.URL.Path})
}

func (r *recorder) take() []seenRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.seen
	r.seen = nil
	return out
}

// For every path and every access mode, the only requests that reach a
// kubelet (directly or through the API-server proxy) are GETs of an
// allowlisted path; anything else is refused before a connection is made.
func FuzzKubeletClientIsReadOnly(f *testing.F) {
	for _, p := range specReadOnlyPaths {
		f.Add(p, uint8(0))
		f.Add(p, uint8(5))
	}
	for _, p := range []string{
		"/exec/ns/pod/c", "/attach/ns/pod/c", "/portforward/ns/pod", "/run/ns/pod/c",
		"/runningpods/", "/pods", "/logs/", "/configz", "/debug/pprof/", "/checkpoint/ns/pod/c",
		"/stats/summary/../../exec/ns/pod/c", "/stats/summary?only_cpu_and_memory=true", "/metrics/../exec",
		"stats/summary", "", "/", "/METRICS", "/metrics/",
	} {
		for sel := uint8(0); sel < 6; sel++ {
			f.Add(p, sel)
		}
	}

	var kubeletSeen, apiSeen recorder
	var status sync.Mutex
	kubeletStatus := http.StatusOK
	ks := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		kubeletSeen.record(r)
		status.Lock()
		code := kubeletStatus
		status.Unlock()
		w.WriteHeader(code)
		_, _ = io.WriteString(w, summaryJSON)
	}))
	f.Cleanup(ks.Close)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiSeen.record(r)
		_, _ = io.WriteString(w, summaryJSON)
	}))
	f.Cleanup(api.Close)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: api.URL})
	if err != nil {
		f.Fatal(err)
	}
	_, portText, _ := net.SplitHostPort(ks.Listener.Addr().String())
	port, _ := strconv.Atoi(portText)
	node := nodeAt("n1", "127.0.0.1", int32(port))
	ca := (&kubeletServer{Server: ks}).caPEM()
	clients := map[Mode]*Client{}
	for _, m := range []Mode{ModeDirect, ModeProxy, ModeAuto} {
		c, err := New(restWithCA(ca), cs, Options{Mode: m, Token: agentTokenOptIn}, testLogger(io.Discard))
		if err != nil {
			f.Fatal(err)
		}
		clients[m] = c
	}

	f.Fuzz(func(t *testing.T, path string, sel uint8) {
		mode := []Mode{ModeDirect, ModeProxy, ModeAuto}[sel%3]
		// Odd selectors make the kubelet refuse, so auto takes the proxy path.
		status.Lock()
		kubeletStatus = map[bool]int{false: http.StatusOK, true: http.StatusForbidden}[sel/3%2 == 1]
		status.Unlock()
		c := clients[mode]
		c.mu.Lock()
		c.state = map[string]*nodeState{}
		c.mu.Unlock()
		kubeletSeen.take()
		apiSeen.take()

		_, getErr := c.Get(context.Background(), node, path)

		direct, proxied := kubeletSeen.take(), apiSeen.take()
		if !inSpecAllowlist(path) {
			if getErr == nil || len(direct)+len(proxied) != 0 {
				t.Fatalf("%s %q: err=%v, kubelet saw %v, API server saw %v; want a refusal with no request", mode, path, getErr, direct, proxied)
			}
			return
		}
		for _, r := range direct {
			if r.method != http.MethodGet || r.path != path {
				t.Fatalf("%s %q: kubelet saw %s %s", mode, path, r.method, r.path)
			}
		}
		for _, r := range proxied {
			if r.method != http.MethodGet || r.path != "/api/v1/nodes/n1/proxy"+path {
				t.Fatalf("%s %q: API server saw %s %s", mode, path, r.method, r.path)
			}
		}
		if len(direct)+len(proxied) == 0 {
			t.Fatalf("%s %q: an allowlisted path made no request", mode, path)
		}
	})
}

// A redirect from the kubelet is an error, never a second request: following
// it would leave the allowlist and carry the bearer token to another host. It
// is not a reason to fall back either, also when the direct transport reuses
// the agent's API rest.Config (an older chart, no kubelet reader), whose
// transport wrapper turns an API redirect into a transport error.
func TestDirectNeverFollowsRedirects(t *testing.T) {
	var seen recorder
	ks := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.record(r)
		http.Redirect(w, r, "/exec/ns/pod/c?command=id", http.StatusFound)
	}))
	t.Cleanup(ks.Close)
	_, portText, _ := net.SplitHostPort(ks.Listener.Addr().String())
	port, _ := strconv.Atoi(portText)
	ca := (&kubeletServer{Server: ks}).caPEM()
	agentAPI := restWithCA(ca)
	agentAPI.Wrap(func(rt http.RoundTripper) http.RoundTripper { return refusingRedirects{rt} })
	for name, restCfg := range map[string]*rest.Config{"plain": restWithCA(ca), "agent API config": agentAPI} {
		for _, mode := range []Mode{ModeDirect, ModeAuto} {
			c, err := New(restCfg, fake.NewSimpleClientset(), Options{Mode: mode, Token: agentTokenOptIn}, testLogger(io.Discard))
			if err != nil {
				t.Fatal(err)
			}
			proxyCalls := stubProxy(c, summaryJSON, nil)
			if _, err := c.Get(context.Background(), nodeAt("n1", "127.0.0.1", int32(port)), "/stats/summary"); err == nil {
				t.Fatalf("%s, %s: a redirect was accepted", name, mode)
			}
			if got := seen.take(); len(got) != 1 || got[0].path != "/stats/summary" {
				t.Fatalf("%s, %s: kubelet saw %v; want only the original request", name, mode, got)
			}
			if proxyCalls.Load() != 0 {
				t.Fatalf("%s, %s: a redirect fell back to the proxy", name, mode)
			}
		}
	}
}

// refusingRedirects stands for the agent's API transport wrapper
// (agent/internal/k8s): a 3xx becomes a transport error.
type refusingRedirects struct{ next http.RoundTripper }

func (t refusingRedirects) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err == nil && resp.StatusCode >= 300 && resp.StatusCode <= 399 {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("refused a redirect (HTTP %d)", resp.StatusCode)
	}
	return resp, err
}

// The API server's node proxy passes a kubelet's redirect through: another
// host unchanged, the same host rewritten to another kubelet path under
// /api/v1/nodes/<n>/proxy. client-go's HTTP client follows redirects, and its
// bearer round tripper sets the agent's own token on every request whatever
// the host. Through the proxy (proxy mode, auto fallback) a redirect is
// therefore an error, and the host it names receives nothing.
func TestProxyNeverFollowsRedirects(t *testing.T) {
	var elsewhere recorder
	var leaked atomic.Value
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		elsewhere.record(r)
		leaked.Store(r.Header.Get("Authorization"))
		_, _ = io.WriteString(w, summaryJSON)
	}))
	t.Cleanup(other.Close)
	var location atomic.Value
	var proxied recorder
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxied.record(r)
		if r.URL.Path != "/api/v1/nodes/n1/proxy/stats/summary" {
			_, _ = io.WriteString(w, summaryJSON)
			return
		}
		http.Redirect(w, r, location.Load().(string), http.StatusFound)
	}))
	t.Cleanup(api.Close)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: api.URL, BearerToken: "agent-sa-token"})
	if err != nil {
		t.Fatal(err)
	}
	// In auto the kubelet refuses the direct request, so the read falls back.
	ks := newKubeletServer(t, http.StatusForbidden)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))
	for _, target := range []string{other.URL + "/stats/summary", "/api/v1/nodes/n1/proxy/configz"} {
		location.Store(target)
		for _, mode := range []Mode{ModeProxy, ModeAuto} {
			c, err := New(restWithCA(ks.caPEM()), cs, Options{Mode: mode, Token: agentTokenOptIn}, testLogger(io.Discard))
			if err != nil {
				t.Fatal(err)
			}
			body, err := c.Get(context.Background(), node, "/stats/summary")
			if got := elsewhere.take(); len(got) != 0 {
				t.Fatalf("%s, redirect to %s: the named host received %v (Authorization %q)", mode, target, got, leaked.Load())
			}
			if got := proxied.take(); len(got) != 1 || got[0].path != "/api/v1/nodes/n1/proxy/stats/summary" {
				t.Fatalf("%s, redirect to %s: API server saw %v; want only the original request", mode, target, got)
			}
			if err == nil || !strings.Contains(err.Error(), "HTTP 302") {
				t.Fatalf("%s, redirect to %s: Get = %q, %v; want an HTTP 302 error", mode, target, body, err)
			}
		}
	}
}

func TestProbePathIsReadOnly(t *testing.T) {
	if !inSpecAllowlist(probePath) || !IsReadOnlyPath(probePath) {
		t.Fatalf("prober path %q is outside the read-only allowlist", probePath)
	}
}

var addressTypes = []corev1.NodeAddressType{corev1.NodeInternalIP, corev1.NodeExternalIP, corev1.NodeHostName, corev1.NodeInternalDNS, corev1.NodeExternalDNS}

// For every list of node addresses and every reported port, the kubelet host
// is the first non-empty InternalIP, else ExternalIP, else Hostname (DNS
// entries are never used), and the port is the reported one, 10250 when unset,
// and an error when out of range.
func FuzzNodeEndpointAddressOrder(f *testing.F) {
	f.Add([]byte{0, 1, 1, 2, 2, 3}, int32(0))
	f.Add([]byte{2, 1, 1, 2, 0, 0, 0, 3}, int32(10255))
	f.Add([]byte{3, 1, 4, 2, 2, 3}, int32(-1))
	f.Add([]byte{3, 1, 4, 2}, int32(1))
	f.Add([]byte{1, 0, 1, 5}, int32(65535))
	f.Add([]byte{0, 7}, int32(65536))
	f.Add([]byte{}, int32(0))
	f.Fuzz(func(t *testing.T, data []byte, port int32) {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n"}}
		node.Status.DaemonEndpoints.KubeletEndpoint.Port = port
		for i := 0; i+1 < len(data) && i < 32; i += 2 {
			value := ""
			if v := data[i+1] % 8; v != 0 {
				value = fmt.Sprintf("addr-%d-%d", i, v)
			}
			node.Status.Addresses = append(node.Status.Addresses, corev1.NodeAddress{Type: addressTypes[int(data[i])%len(addressTypes)], Address: value})
		}

		want := ""
		for _, typ := range []corev1.NodeAddressType{corev1.NodeInternalIP, corev1.NodeExternalIP, corev1.NodeHostName} {
			for _, a := range node.Status.Addresses {
				if a.Type == typ && a.Address != "" {
					want = a.Address
					break
				}
			}
			if want != "" {
				break
			}
		}
		got, err := NodeEndpoint(node)
		if want == "" || port > 65535 {
			if err == nil {
				t.Fatalf("NodeEndpoint(%v, port %d) = %q; want an error", node.Status.Addresses, port, got)
			}
			return
		}
		if err != nil {
			t.Fatalf("NodeEndpoint(%v, port %d): %v", node.Status.Addresses, port, err)
		}
		host, p, err := net.SplitHostPort(got)
		if err != nil {
			t.Fatal(err)
		}
		wantPort := strconv.Itoa(int(port))
		if port <= 0 {
			wantPort = "10250"
		}
		if host != want || p != wantPort {
			t.Fatalf("NodeEndpoint(%v, port %d) = %q; want %s:%s", node.Status.Addresses, port, got, want, wantPort)
		}
	})
}

// For every HTTP status the kubelet answers, auto mode uses the proxy exactly
// when the answer is 401 or 403; any other non-200 status is an error for that
// request and leaves the node on direct access.
func FuzzAutoFallsBackOnlyOnAuthRefusal(f *testing.F) {
	for _, s := range []int{200, 201, 204, 301, 302, 400, 401, 403, 404, 405, 429, 500, 502, 503} {
		f.Add(s)
	}
	ks := newKubeletServer(f, http.StatusOK)
	_, portText, _ := net.SplitHostPort(ks.Listener.Addr().String())
	port, _ := strconv.Atoi(portText)
	node := nodeAt("n1", "127.0.0.1", int32(port))
	f.Fuzz(func(t *testing.T, code int) {
		if code < 200 || code > 599 {
			code = 200 + (code%400+400)%400
		}
		ks.status.Store(int32(code))
		c, err := New(restWithCA(ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(io.Discard))
		if err != nil {
			t.Fatal(err)
		}
		proxyCalls := stubProxy(c, summaryJSON, nil)
		body, err := c.Get(context.Background(), node, "/stats/summary")
		fallback := code == http.StatusUnauthorized || code == http.StatusForbidden
		switch {
		case fallback:
			if err != nil || proxyCalls.Load() != 1 || strings.Join(c.ProxyNodes(), ",") != "n1" {
				t.Fatalf("HTTP %d: err=%v proxy=%d nodes=%v; want a proxy fallback", code, err, proxyCalls.Load(), c.ProxyNodes())
			}
		case code == http.StatusOK:
			if err != nil || string(body) != summaryJSON || proxyCalls.Load() != 0 {
				t.Fatalf("HTTP 200: err=%v proxy=%d", err, proxyCalls.Load())
			}
		default:
			if err == nil || proxyCalls.Load() != 0 || len(c.ProxyNodes()) != 0 {
				t.Fatalf("HTTP %d: err=%v proxy=%d nodes=%v; want the error, no fallback", code, err, proxyCalls.Load(), c.ProxyNodes())
			}
		}
	})
}

// A kubelet whose serving certificate does not verify is never read without
// verification: auto mode moves the node to the API-server proxy, and every
// later direct attempt still fails the handshake.
func TestAutoTLSFailureFallsBackToProxyNeverToInsecure(t *testing.T) {
	ks := newKubeletServer(t, http.StatusOK)
	untrusted := &rest.Config{Host: "https://apiserver.invalid", BearerToken: "sa-token"}
	c, err := New(untrusted, fake.NewSimpleClientset(), Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_000_000, 0)
	c.now = func() time.Time { return now }
	proxyCalls := stubProxy(c, summaryJSON, nil)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))
	for round := range 3 {
		body, err := c.Get(context.Background(), node, "/stats/summary")
		if err != nil || string(body) != summaryJSON {
			t.Fatalf("round %d: Get = %s, %v", round, body, err)
		}
		c.probe(context.Background(), node)
		now = now.Add(reprobeInterval)
	}
	if ks.hits.Load() != 0 {
		t.Fatalf("an unverified kubelet served %d requests", ks.hits.Load())
	}
	if proxyCalls.Load() != 3 || strings.Join(c.ProxyNodes(), ",") != "n1" {
		t.Fatalf("proxy calls=%d nodes=%v; want 3 and [n1]", proxyCalls.Load(), c.ProxyNodes())
	}
}

// With no override, a node stays on the proxy for exactly ten minutes before
// direct access is tried again.
func TestAutoReprobesDirectAfterTenMinutesByDefault(t *testing.T) {
	ks := newKubeletServer(t, http.StatusForbidden)
	c, err := New(restWithCA(ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1_000_000, 0)
	now := start
	c.now = func() time.Time { return now }
	stubProxy(c, summaryJSON, nil)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))
	get := func() {
		t.Helper()
		if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
			t.Fatal(err)
		}
	}
	get()
	now = start.Add(10*time.Minute - time.Second)
	get()
	if ks.hits.Load() != 1 {
		t.Fatalf("direct retried before ten minutes: hits=%d", ks.hits.Load())
	}
	now = start.Add(10 * time.Minute)
	get()
	if ks.hits.Load() != 2 {
		t.Fatalf("direct not retried after ten minutes: hits=%d", ks.hits.Load())
	}
}

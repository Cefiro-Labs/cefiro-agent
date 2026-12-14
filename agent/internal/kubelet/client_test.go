package kubelet

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const summaryJSON = `{"node":{"fs":{"availableBytes":100,"capacityBytes":200}}}`

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func testLogger(buf io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// kubeletServer is an httptest TLS "kubelet" that answers with status and
// records the Authorization header and path of every request.
type kubeletServer struct {
	*httptest.Server
	status atomic.Int32
	hits   atomic.Int32
	mu     sync.Mutex
	auth   string
	path   string
}

func newKubeletServer(t testing.TB, status int) *kubeletServer {
	t.Helper()
	ks := &kubeletServer{}
	ks.status.Store(int32(status))
	ks.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ks.hits.Add(1)
		ks.mu.Lock()
		ks.auth, ks.path = r.Header.Get("Authorization"), r.URL.Path
		ks.mu.Unlock()
		code := int(ks.status.Load())
		w.WriteHeader(code)
		if code == http.StatusOK {
			_, _ = io.WriteString(w, summaryJSON)
		} else {
			_, _ = io.WriteString(w, http.StatusText(code))
		}
	}))
	t.Cleanup(ks.Close)
	return ks
}

func (ks *kubeletServer) caPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ks.Certificate().Raw})
}

func (ks *kubeletServer) port(t *testing.T) int32 {
	t.Helper()
	_, p, err := net.SplitHostPort(ks.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	n, _ := strconv.Atoi(p)
	return int32(n)
}

func nodeAt(name, ip string, port int32) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.NodeStatus{
			Addresses:       []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: ip}},
			DaemonEndpoints: corev1.NodeDaemonEndpoints{KubeletEndpoint: corev1.DaemonEndpoint{Port: port}},
		},
	}
}

// agentTokenOptIn is AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true without a kubelet
// reader: direct requests carry restCfg's credentials, as before the reader.
// The transport and auto-fallback tests use it; without it, auto would use
// only the proxy and direct would not build (kubelet_token_test.go).
var agentTokenOptIn = TokenOptions{UseAgentToken: true}

func restWithCA(ca []byte) *rest.Config {
	return &rest.Config{Host: "https://apiserver.invalid", BearerToken: "sa-token", TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
}

// stubProxy replaces the API-server proxy path with a counter.
func stubProxy(c *Client, body string, err error) *atomic.Int32 {
	var calls atomic.Int32
	c.proxyGet = func(_ context.Context, _ string, _ string) ([]byte, error) {
		calls.Add(1)
		if err != nil {
			return nil, err
		}
		return []byte(body), nil
	}
	return &calls
}

func closedPort(t *testing.T) int32 {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, p, _ := net.SplitHostPort(l.Addr().String())
	_ = l.Close()
	n, _ := strconv.Atoi(p)
	return int32(n)
}

func TestParseMode(t *testing.T) {
	for in, want := range map[string]Mode{"": ModeAuto, "auto": ModeAuto, "direct": ModeDirect, "proxy": ModeProxy} {
		got, err := ParseMode(in)
		if err != nil || got != want {
			t.Errorf("ParseMode(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"Direct", "kubelet", "nodes/proxy", " auto"} {
		if _, err := ParseMode(bad); err == nil {
			t.Errorf("ParseMode(%q) accepted an invalid mode", bad)
		}
	}
	if _, err := New(&rest.Config{}, fake.NewSimpleClientset(), Options{Mode: "bogus"}, nil); err == nil {
		t.Error("New accepted an invalid mode")
	}
}

func TestNodeEndpoint(t *testing.T) {
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n"}, Status: corev1.NodeStatus{Addresses: []corev1.NodeAddress{
		{Type: corev1.NodeHostName, Address: "n.local"},
		{Type: corev1.NodeExternalIP, Address: "203.0.113.7"},
		{Type: corev1.NodeInternalIP, Address: "fd00::7"},
	}}}
	if got, _ := NodeEndpoint(n); got != "[fd00::7]:10250" {
		t.Errorf("InternalIP preferred with default port: got %q", got)
	}
	n.Status.Addresses = n.Status.Addresses[:2]
	n.Status.DaemonEndpoints.KubeletEndpoint.Port = 10255
	if got, _ := NodeEndpoint(n); got != "203.0.113.7:10255" {
		t.Errorf("ExternalIP before Hostname: got %q", got)
	}
	n.Status.Addresses = n.Status.Addresses[:1]
	if got, _ := NodeEndpoint(n); got != "n.local:10255" {
		t.Errorf("Hostname last: got %q", got)
	}
	n.Status.Addresses = nil
	if _, err := NodeEndpoint(n); err == nil {
		t.Error("expected an error for a node without addresses")
	}
}

func TestDirectSuccessUsesBearerTokenFile(t *testing.T) {
	ks := newKubeletServer(t, http.StatusOK)
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("projected-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &rest.Config{Host: "https://apiserver.invalid", BearerTokenFile: tokenFile, TLSClientConfig: rest.TLSClientConfig{CAData: ks.caPEM(), ServerName: "apiserver.invalid"}}
	for _, mode := range []Mode{ModeDirect, ModeAuto} {
		c, err := New(cfg, fake.NewSimpleClientset(), Options{Mode: mode, Token: agentTokenOptIn}, testLogger(io.Discard))
		if err != nil {
			t.Fatal(err)
		}
		proxyCalls := stubProxy(c, "", errors.New("proxy must not be used"))
		body, err := c.Get(context.Background(), nodeAt("n1", "127.0.0.1", ks.port(t)), "/stats/summary")
		if err != nil {
			t.Fatalf("%s: Get: %v", mode, err)
		}
		if string(body) != summaryJSON {
			t.Fatalf("%s: body = %s", mode, body)
		}
		if proxyCalls.Load() != 0 {
			t.Fatalf("%s: proxy used on direct success", mode)
		}
		ks.mu.Lock()
		auth, path := ks.auth, ks.path
		ks.mu.Unlock()
		if auth != "Bearer projected-token" || path != "/stats/summary" {
			t.Fatalf("%s: kubelet saw auth=%q path=%q", mode, auth, path)
		}
		if got := c.ProxyNodes(); len(got) != 0 {
			t.Fatalf("%s: ProxyNodes = %v", mode, got)
		}
	}
}

func TestAutoFallsBackToProxyOn403AndCachesPerNode(t *testing.T) {
	ks := newKubeletServer(t, http.StatusForbidden)
	var logs syncBuffer
	c, err := New(restWithCA(ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(&logs))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_000_000, 0)
	c.now = func() time.Time { return now }
	proxyCalls := stubProxy(c, summaryJSON, nil)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))

	body, err := c.Get(context.Background(), node, "/stats/summary")
	if err != nil || string(body) != summaryJSON {
		t.Fatalf("fallback Get = %s, %v", body, err)
	}
	if ks.hits.Load() != 1 || proxyCalls.Load() != 1 {
		t.Fatalf("direct hits=%d proxy calls=%d, want 1/1", ks.hits.Load(), proxyCalls.Load())
	}
	if got := c.ProxyNodes(); len(got) != 1 || got[0] != "n1" {
		t.Fatalf("ProxyNodes = %v", got)
	}
	select {
	case <-c.changed:
	default:
		t.Fatal("switch to proxy did not signal a change")
	}

	// Cached: the next cycles go straight to the proxy.
	for range 3 {
		if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
			t.Fatal(err)
		}
	}
	if ks.hits.Load() != 1 || proxyCalls.Load() != 4 {
		t.Fatalf("cached: direct hits=%d proxy calls=%d, want 1/4", ks.hits.Load(), proxyCalls.Load())
	}

	// After the reprobe interval direct is tried again; still 403 -> proxy,
	// but the warning is not repeated.
	now = now.Add(11 * time.Minute)
	if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
		t.Fatal(err)
	}
	if ks.hits.Load() != 2 {
		t.Fatalf("reprobe: direct hits=%d, want 2", ks.hits.Load())
	}
	if n := strings.Count(logs.String(), `level=WARN msg="direct kubelet access failed`); n != 1 {
		t.Fatalf("want exactly one WARN for the fallback, got %d:\n%s", n, logs.String())
	}

	// RBAC fixed: the next reprobe restores direct and signals a change.
	ks.status.Store(http.StatusOK)
	now = now.Add(11 * time.Minute)
	if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
		t.Fatal(err)
	}
	if got := c.ProxyNodes(); len(got) != 0 {
		t.Fatalf("ProxyNodes after recovery = %v", got)
	}
	if !strings.Contains(logs.String(), "direct kubelet access restored") {
		t.Fatalf("recovery not logged:\n%s", logs.String())
	}
}

func TestAutoFallsBackOnConnectionRefused(t *testing.T) {
	c, err := New(restWithCA(nil), fake.NewSimpleClientset(), Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	proxyCalls := stubProxy(c, summaryJSON, nil)
	body, err := c.Get(context.Background(), nodeAt("n1", "127.0.0.1", closedPort(t)), "/stats/summary")
	if err != nil || string(body) != summaryJSON {
		t.Fatalf("Get = %s, %v", body, err)
	}
	if proxyCalls.Load() != 1 {
		t.Fatalf("proxy calls = %d", proxyCalls.Load())
	}
}

func TestAutoFallsBackThroughRealAPIServerProxy(t *testing.T) {
	ks := newKubeletServer(t, http.StatusUnauthorized)
	var proxied atomic.Int32
	apiserver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/nodes/n1/proxy/stats/summary" {
			proxied.Add(1)
			_, _ = io.WriteString(w, summaryJSON)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(apiserver.Close)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: apiserver.URL})
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(restWithCA(ks.caPEM()), cs, Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	body, err := c.Get(context.Background(), nodeAt("n1", "127.0.0.1", ks.port(t)), "/stats/summary")
	if err != nil || string(body) != summaryJSON || proxied.Load() != 1 {
		t.Fatalf("Get = %s, %v (proxied %d)", body, err, proxied.Load())
	}
}

// A read through the API-server proxy is capped like a direct one: a body over
// MaxBodyBytes is an error, never read whole; one at the cap is returned.
func TestProxyReadIsBoundedLikeDirect(t *testing.T) {
	const max = 1024
	var size atomic.Int64
	apiserver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/nodes/n1/proxy/stats/summary" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, strings.Repeat("a", int(size.Load())))
	}))
	t.Cleanup(apiserver.Close)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: apiserver.URL})
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(nil, cs, Options{Mode: ModeProxy}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	c.maxBodyBytes = max // a small fixture; the bound is the same field as MaxBodyBytes
	node := nodeAt("n1", "127.0.0.1", 10250)

	size.Store(max + 1)
	if body, err := c.Get(context.Background(), node, "/stats/summary"); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized proxy body: got %d bytes, err %v", len(body), err)
	}
	size.Store(max)
	if body, err := c.Get(context.Background(), node, "/stats/summary"); err != nil || len(body) != max {
		t.Fatalf("body at the cap: got %d bytes, err %v", len(body), err)
	}
}

func TestAutoDoesNotFallBackOnOtherHTTPErrors(t *testing.T) {
	ks := newKubeletServer(t, http.StatusNotFound)
	c, err := New(restWithCA(ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	proxyCalls := stubProxy(c, summaryJSON, nil)
	if _, err := c.Get(context.Background(), nodeAt("n1", "127.0.0.1", ks.port(t)), "/stats/summary"); err == nil {
		t.Fatal("expected the 404 to surface")
	}
	if proxyCalls.Load() != 0 || len(c.ProxyNodes()) != 0 {
		t.Fatal("a 404 must not switch the node to the proxy")
	}
}

func TestDirectModeNeverFallsBack(t *testing.T) {
	ks := newKubeletServer(t, http.StatusForbidden)
	c, err := New(restWithCA(ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: ModeDirect, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	proxyCalls := stubProxy(c, summaryJSON, nil)
	for _, node := range []*corev1.Node{nodeAt("n1", "127.0.0.1", ks.port(t)), nodeAt("n2", "127.0.0.1", closedPort(t))} {
		if _, err := c.Get(context.Background(), node, "/stats/summary"); err == nil {
			t.Fatalf("%s: direct mode returned no error", node.Name)
		}
	}
	if proxyCalls.Load() != 0 {
		t.Fatalf("direct mode used the proxy %d times", proxyCalls.Load())
	}
	if len(c.ProxyNodes()) != 0 {
		t.Fatal("direct mode recorded proxy nodes")
	}
}

func TestProxyModeNeverDialsKubelet(t *testing.T) {
	ks := newKubeletServer(t, http.StatusOK)
	c, err := New(nil, fake.NewSimpleClientset(), Options{Mode: ModeProxy}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	proxyCalls := stubProxy(c, summaryJSON, nil)
	if _, err := c.Get(context.Background(), nodeAt("n1", "127.0.0.1", ks.port(t)), "/stats/summary"); err != nil {
		t.Fatal(err)
	}
	if ks.hits.Load() != 0 || proxyCalls.Load() != 1 {
		t.Fatalf("direct hits=%d proxy calls=%d", ks.hits.Load(), proxyCalls.Load())
	}
}

func TestKubeletTLSVerification(t *testing.T) {
	ks := newKubeletServer(t, http.StatusOK)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))
	noCA := &rest.Config{Host: "https://apiserver.invalid", BearerToken: "t"}

	// Unknown CA: direct fails with a TLS error (and would fall back in auto).
	c, err := New(noCA, fake.NewSimpleClientset(), Options{Mode: ModeDirect, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(context.Background(), node, "/stats/summary"); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("want a certificate error, got %v", err)
	}

	// Insecure flag skips verification.
	c, err = New(noCA, fake.NewSimpleClientset(), Options{Mode: ModeDirect, Token: agentTokenOptIn, InsecureSkipVerify: true}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
		t.Fatalf("insecure Get: %v", err)
	}

	// Insecure wins over a CA from the rest.Config or CAFile (client-go rejects both).
	c, err = New(restWithCA([]byte("not a pem")), fake.NewSimpleClientset(), Options{Mode: ModeDirect, Token: agentTokenOptIn, InsecureSkipVerify: true, CAFile: "/nonexistent"}, testLogger(io.Discard))
	if err != nil {
		t.Fatalf("insecure with CA: %v", err)
	}
	if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
		t.Fatalf("insecure-with-CA Get: %v", err)
	}

	// AGENT_K8S_KUBELET_CA_FILE replaces the in-cluster CA.
	caFile := filepath.Join(t.TempDir(), "kubelet-ca.crt")
	if err := os.WriteFile(caFile, ks.caPEM(), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err = New(restWithCA([]byte("ignored")), fake.NewSimpleClientset(), Options{Mode: ModeDirect, Token: agentTokenOptIn, CAFile: caFile}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
		t.Fatalf("CAFile Get: %v", err)
	}

	// A missing CA file fails construction instead of every request.
	if _, err := New(noCA, fake.NewSimpleClientset(), Options{Mode: ModeDirect, Token: agentTokenOptIn, CAFile: "/nonexistent/ca.crt"}, nil); err == nil {
		t.Fatal("expected an error for a missing kubelet CA file")
	}
}

func TestProberClassifiesNodesAndNotifies(t *testing.T) {
	ok := newKubeletServer(t, http.StatusOK)
	denied := newKubeletServer(t, http.StatusForbidden)
	cs := fake.NewSimpleClientset(
		nodeAt("good", "127.0.0.1", ok.port(t)),
		nodeAt("rbac", "127.0.0.1", denied.port(t)),
		nodeAt("down", "127.0.0.1", closedPort(t)),
	)
	// Both test servers share httptest's certificate.
	c, err := New(restWithCA(ok.caPEM()), cs, Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	proxyCalls := stubProxy(c, "", nil)
	changed := make(chan struct{}, 1)
	c.OnChange(func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changed:
	case <-time.After(10 * time.Second):
		t.Fatal("OnChange not called after the probe")
	}
	// The first switch is delivered as it happens, not after the pass, and
	// the probes run concurrently: wait for the pass to classify every node,
	// "good" included, before Stop cancels a probe still in flight.
	got := ""
	goodDecided := func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.state["good"] != nil
	}
	for deadline := time.Now().Add(10 * time.Second); (got != "down,rbac" || !goodDecided()) && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		got = strings.Join(c.ProxyNodes(), ",")
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	if err := c.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	if got != "down,rbac" {
		t.Fatalf("ProxyNodes = %q, want down,rbac", got)
	}
	if ok.hits.Load() != 1 || proxyCalls.Load() != 0 {
		t.Fatalf("probe: good hits=%d proxy calls=%d", ok.hits.Load(), proxyCalls.Load())
	}
	// Decided nodes are not probed again until their fallback expires.
	c.probeOnce(context.Background())
	if ok.hits.Load() != 1 || denied.hits.Load() != 1 {
		t.Fatalf("re-probed decided nodes: good=%d rbac=%d", ok.hits.Load(), denied.hits.Load())
	}
}

// Kubelet spec criterion 40: a successful node list removes the per-node
// state of nodes no longer listed, and a removed node that was on the proxy
// fallback notifies (so the scrape config drops it from the proxy job). A
// failed list prunes nothing.
func TestProbePrunesNodesGoneFromTheList(t *testing.T) {
	cs := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "kept"}})
	c, err := New(&rest.Config{Host: "https://apiserver.invalid"}, cs, Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(time.Hour)
	c.state["kept"] = &nodeState{}
	c.state["gone-direct"] = &nodeState{}
	c.probeOnce(context.Background())
	if _, ok := c.state["gone-direct"]; ok || c.state["kept"] == nil {
		t.Fatalf("state after prune: %v", c.state)
	}
	select {
	case <-c.changed:
		t.Fatal("pruning a direct node must not notify")
	default:
	}

	c.state["gone-proxy"] = &nodeState{useProxy: true, retryDirectAt: future}
	c.probeOnce(context.Background())
	if _, ok := c.state["gone-proxy"]; ok {
		t.Fatal("proxy node not pruned")
	}
	if got := c.ProxyNodes(); len(got) != 0 {
		t.Fatalf("ProxyNodes = %v", got)
	}
	select {
	case <-c.changed:
	default:
		t.Fatal("pruning a proxy node must notify")
	}

	c.state["gone-proxy"] = &nodeState{useProxy: true, retryDirectAt: future}
	cs.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list failed")
	})
	c.probeOnce(context.Background())
	if c.state["gone-proxy"] == nil {
		t.Fatal("a failed list must not prune")
	}
}

// Kubelet spec criterion 41: a non-2xx answer through the API-server proxy
// is read only up to a small cap, and the error carries a snippet, not the
// body.
func TestProxyErrorBodyIsCappedAndOnlySnippetReturned(t *testing.T) {
	const bodySize = 64 << 20
	var written atomic.Int64
	handlerDone := make(chan struct{})
	apiserver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handlerDone)
		w.WriteHeader(http.StatusInternalServerError)
		chunk := []byte(strings.Repeat("e", 64<<10))
		for written.Load() < bodySize {
			n, err := w.Write(chunk)
			written.Add(int64(n))
			if err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
	}))
	t.Cleanup(apiserver.Close)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: apiserver.URL})
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(nil, cs, Options{Mode: ModeProxy}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Get(context.Background(), nodeAt("n1", "127.0.0.1", 10250), "/stats/summary")
	if err == nil || !strings.Contains(err.Error(), "HTTP 500") || !strings.Contains(err.Error(), "eee") {
		t.Fatalf("err = %.300v", err)
	}
	if len(err.Error()) > 512 {
		t.Fatalf("error carries %d bytes of the body", len(err.Error()))
	}
	select {
	case <-handlerDone:
	case <-time.After(10 * time.Second):
		t.Fatal("the client kept reading the error body")
	}
	if written.Load() >= bodySize {
		t.Fatalf("the whole %d-byte error body was read", written.Load())
	}
}

// Kubelet spec criterion 7: the fallback warns once per episode, and
// recovery re-arms the warning, so a node that falls back again after
// recovering warns again instead of failing silently at debug level.
func TestFallbackWarningRearmsAfterRecovery(t *testing.T) {
	ks := newKubeletServer(t, http.StatusForbidden)
	var logs syncBuffer
	c, err := New(restWithCA(ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(&logs))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_000_000, 0)
	c.now = func() time.Time { return now }
	stubProxy(c, summaryJSON, nil)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))
	get := func() {
		t.Helper()
		if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
			t.Fatal(err)
		}
	}
	warnings := func() int { return strings.Count(logs.String(), `level=WARN msg="direct kubelet access failed`) }

	get() // 403: the first episode warns
	now = now.Add(reprobeInterval + time.Minute)
	get() // still 403 at the re-probe: the same episode, no new warning
	if n := warnings(); n != 1 {
		t.Fatalf("first episode: %d warnings, want 1:\n%s", n, logs.String())
	}
	ks.status.Store(http.StatusOK)
	now = now.Add(reprobeInterval + time.Minute)
	get() // recovery
	if !strings.Contains(logs.String(), "direct kubelet access restored") || len(c.ProxyNodes()) != 0 {
		t.Fatalf("recovery not logged or node still on the proxy (%v):\n%s", c.ProxyNodes(), logs.String())
	}
	ks.status.Store(http.StatusForbidden)
	get() // a new episode
	if n := warnings(); n != 2 {
		t.Fatalf("after recovery a new fallback logged %d warnings in all, want 2:\n%s", n, logs.String())
	}
}

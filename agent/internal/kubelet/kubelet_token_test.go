package kubelet

// Spec: docs/specs/kubelet-and-node-telemetry.md#credentials (criteria 33-35).

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const (
	agentToken  = "agent-sa-token-with-cluster-wide-rbac"
	readerName  = "cefiro-storage-agent-kubelet-reader"
	agentNS     = "cefiro-storage-agent"
	readerToken = "kubelet-reader-token"
)

// tokenAPI answers TokenRequests for the kubelet reader and records them.
type tokenAPI struct {
	mu       sync.Mutex
	requests []k8stesting.CreateActionImpl
	tokens   []string // successive tokens; the last repeats
	fail     atomic.Bool
	// skew is how far the API server's clock runs ahead of the agent's: it
	// stamps the expiry by its own clock.
	skew time.Duration
}

func (a *tokenAPI) clientset() *fake.Clientset {
	cs := fake.NewSimpleClientset()
	cs.PrependReactor("create", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		create, ok := action.(k8stesting.CreateActionImpl)
		if !ok || create.GetSubresource() != "token" {
			return false, nil, nil
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		a.requests = append(a.requests, create)
		if a.fail.Load() {
			return true, nil, errors.New("forbidden")
		}
		tr := create.GetObject().(*authenticationv1.TokenRequest).DeepCopy()
		token := a.tokens[min(len(a.requests), len(a.tokens))-1]
		tr.Status = authenticationv1.TokenRequestStatus{
			Token:               token,
			ExpirationTimestamp: metav1.NewTime(time.Now().Add(a.skew + time.Duration(*tr.Spec.ExpirationSeconds)*time.Second)),
		}
		return true, tr, nil
	})
	return cs
}

// agentRest is the agent's own in-cluster credential: it must never reach a
// kubelet once a kubelet reader is configured.
func agentRest(t *testing.T, ca []byte) *rest.Config {
	t.Helper()
	file := filepath.Join(t.TempDir(), "agent-token")
	if err := os.WriteFile(file, []byte(agentToken), 0o600); err != nil {
		t.Fatal(err)
	}
	return &rest.Config{Host: "https://apiserver.invalid", BearerToken: agentToken, BearerTokenFile: file,
		TLSClientConfig: rest.TLSClientConfig{CAData: ca}}
}

func readerOptions(t *testing.T) TokenOptions {
	return TokenOptions{ServiceAccount: readerName, Namespace: agentNS,
		File: filepath.Join(t.TempDir(), "token")}
}

func TestDirectCarriesTheKubeletReaderTokenNeverTheAgentToken(t *testing.T) {
	ks := newKubeletServer(t, http.StatusOK)
	api := &tokenAPI{tokens: []string{readerToken}}
	for _, mode := range []Mode{ModeDirect, ModeAuto} {
		opts := readerOptions(t)
		c, err := New(agentRest(t, ks.caPEM()), api.clientset(), Options{Mode: mode, Token: opts}, testLogger(io.Discard))
		if err != nil {
			t.Fatal(err)
		}
		stubProxy(c, "", errors.New("proxy must not be used"))
		if err := c.tokens.refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		node := nodeAt("n1", "127.0.0.1", ks.port(t))
		if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
			t.Fatalf("%s: Get: %v", mode, err)
		}
		ks.mu.Lock()
		auth := ks.auth
		ks.mu.Unlock()
		if auth != "Bearer "+readerToken {
			t.Fatalf("%s: kubelet saw %q, want the kubelet reader's token", mode, auth)
		}
		if mode == ModeAuto {
			c.probe(context.Background(), node)
			ks.mu.Lock()
			auth = ks.auth
			ks.mu.Unlock()
			if auth != "Bearer "+readerToken {
				t.Fatalf("prober sent %q", auth)
			}
		}
	}
}

func TestMissingKubeletReaderTokenNeverFallsBackToTheAgentToken(t *testing.T) {
	// A kubelet that rejects an empty bearer, as a real one does.
	ks := &kubeletServer{}
	ks.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ks.hits.Add(1)
		ks.mu.Lock()
		ks.auth = r.Header.Get("Authorization")
		ks.mu.Unlock()
		if strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer")) == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, summaryJSON)
	}))
	t.Cleanup(ks.Close)
	api := &tokenAPI{tokens: []string{readerToken}}
	api.fail.Store(true)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))
	for _, mode := range []Mode{ModeDirect, ModeAuto} {
		c, err := New(agentRest(t, ks.caPEM()), api.clientset(), Options{Mode: mode, Token: readerOptions(t)}, testLogger(io.Discard))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.tokens.refresh(context.Background()); err == nil {
			t.Fatal("refresh succeeded against a failing TokenRequest")
		}
		proxyCalls := stubProxy(c, summaryJSON, nil)
		_, err = c.Get(context.Background(), node, "/stats/summary")
		ks.mu.Lock()
		auth := ks.auth
		ks.mu.Unlock()
		if strings.Contains(auth, agentToken) || strings.TrimSpace(strings.TrimPrefix(auth, "Bearer")) != "" {
			t.Fatalf("%s: kubelet saw %q without a reader token", mode, auth)
		}
		switch mode {
		case ModeDirect:
			if err == nil || proxyCalls.Load() != 0 {
				t.Fatalf("direct: err=%v proxy=%d, want the 401 and no proxy", err, proxyCalls.Load())
			}
		case ModeAuto:
			if err != nil || proxyCalls.Load() != 1 {
				t.Fatalf("auto: err=%v proxy=%d, want the proxy fallback", err, proxyCalls.Load())
			}
		}
	}
}

func TestKubeletReaderTokenIsRequestedUnboundAndWrittenAtomically(t *testing.T) {
	api := &tokenAPI{tokens: []string{"first", "second"}}
	opts := readerOptions(t)
	r, err := newTokenRefresher(api.clientset(), opts, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	req := api.requests[0]
	tr := req.GetObject().(*authenticationv1.TokenRequest)
	if req.GetNamespace() != agentNS || req.Name != readerName {
		t.Fatalf("token requested for %s/%s", req.GetNamespace(), req.Name)
	}
	if tr.Spec.ExpirationSeconds == nil || *tr.Spec.ExpirationSeconds != 600 {
		t.Fatalf("expirationSeconds = %v, want 600", tr.Spec.ExpirationSeconds)
	}
	if len(tr.Spec.Audiences) != 0 {
		t.Fatalf("audiences = %v, want the API server default", tr.Spec.Audiences)
	}
	// The API server refuses to bind the reader's token to the agent's pod,
	// which runs as another account, so a bound request is never issued.
	if b := tr.Spec.BoundObjectRef; b != nil {
		t.Fatalf("bound object = %+v, want none", b)
	}
	assertTokenFile(t, opts.File, "first")
	if err := r.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertTokenFile(t, opts.File, "second")
	// A failed request keeps the previous token.
	api.fail.Store(true)
	if err := r.refresh(context.Background()); err == nil {
		t.Fatal("refresh succeeded against a failing TokenRequest")
	}
	assertTokenFile(t, opts.File, "second")
	entries, _ := os.ReadDir(filepath.Dir(opts.File))
	if len(entries) != 1 {
		t.Fatalf("temporary files left behind: %v", entries)
	}
}

// Kubelet spec criterion 34: a refresh replaces the token file by renaming a
// new file over it, never by rewriting it in place. The direct transport and
// Prometheus read the file while it is replaced: a reader that opened it
// before the refresh still reads the whole previous token, and the path then
// names another file holding the whole new one, so no read sees a partial
// token (which the kubelet would refuse, sending the node to the proxy).
func TestTokenFileWriteIsAtomic(t *testing.T) {
	const first = "the-first-and-longer-kubelet-reader-token"
	api := &tokenAPI{tokens: []string{first, "second"}}
	opts := readerOptions(t)
	r, err := newTokenRefresher(api.clientset(), opts, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	held, err := os.Open(opts.File)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	before, err := held.Stat()
	if err != nil {
		t.Fatal(err)
	}

	if err := r.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(held)
	if err != nil || string(b) != first {
		t.Fatalf("a reader holding the file across the refresh read %q (%v), want the whole previous token", b, err)
	}
	after, err := os.Stat(opts.File)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(before, after) {
		t.Fatal("the refresh rewrote the token file in place instead of replacing it")
	}
	assertTokenFile(t, opts.File, "second")
}

// Kubelet spec criterion 33: the direct transport reads the kubelet reader's
// token file on every request, so a refreshed token is sent from the next
// request on, in direct and in auto.
func TestDirectTransportRereadsReaderToken(t *testing.T) {
	ks := newKubeletServer(t, http.StatusOK)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))
	for _, mode := range []Mode{ModeDirect, ModeAuto} {
		api := &tokenAPI{tokens: []string{"token-a", "token-b"}}
		c, err := New(agentRest(t, ks.caPEM()), api.clientset(), Options{Mode: mode, Token: readerOptions(t)}, testLogger(io.Discard))
		if err != nil {
			t.Fatal(err)
		}
		stubProxy(c, "", errors.New("proxy must not be used"))
		var seen []string
		for range 2 {
			if err := c.tokens.refresh(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
				t.Fatalf("%s: Get: %v", mode, err)
			}
			ks.mu.Lock()
			seen = append(seen, ks.auth)
			ks.mu.Unlock()
		}
		if want := []string{"Bearer token-a", "Bearer token-b"}; strings.Join(seen, ",") != strings.Join(want, ",") {
			t.Fatalf("%s: the kubelet saw %q, want %q", mode, seen, want)
		}
	}
}

func assertTokenFile(t *testing.T, path, want string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil || string(b) != want {
		t.Fatalf("token file = %q (%v), want %q", b, err, want)
	}
	st, _ := os.Stat(path)
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("token file mode = %v, want 0600", st.Mode().Perm())
	}
}

func TestKubeletReaderTokenRefreshSchedule(t *testing.T) {
	api := &tokenAPI{tokens: []string{readerToken}}
	r, err := newTokenRefresher(api.clientset(), readerOptions(t), testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	if got := r.nextRefresh(); got != tokenRetryInterval {
		t.Fatalf("before the first token: %v, want %v", got, tokenRetryInterval)
	}
	// Kubelet spec criterion 34: the API server stamps the expiry by its own
	// clock. The refresh comes 80% into the 10 minutes requested, on the
	// agent's clock, whatever later expiry the server states (a clock ahead
	// of the agent's would otherwise push the refresh past the token's real
	// end); a server lifetime shorter than requested is honoured.
	var now time.Time
	r.now = func() time.Time { return now }
	for _, tc := range []struct {
		name     string
		skew     time.Duration
		min, max time.Duration
	}{
		{"same clock", 0, 8 * time.Minute, 8 * time.Minute},
		{"server an hour ahead", time.Hour, 8 * time.Minute, 8 * time.Minute},
		{"server five minutes behind", -5 * time.Minute, 4 * time.Minute, 4*time.Minute + time.Second},
		{"server twenty minutes behind", -20 * time.Minute, 8 * time.Minute, 8 * time.Minute},
	} {
		api.skew = tc.skew
		now = time.Now()
		if err := r.refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := r.nextRefresh(); got < tc.min || got > tc.max {
			t.Errorf("%s: next refresh in %v, want %v", tc.name, got, tc.min)
		}
	}
	api.skew = time.Hour
	now = time.Now()
	if err := r.refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	now = now.Add(9 * time.Minute)
	if got := r.nextRefresh(); got != 0 {
		t.Fatalf("overdue refresh waits %v", got)
	}
	api.fail.Store(true)
	_ = r.refresh(context.Background())
	if got := r.nextRefresh(); got != tokenRetryInterval {
		t.Fatalf("after a failure: %v, want %v", got, tokenRetryInterval)
	}
}

func TestStartWritesTheKubeletReaderTokenBeforeProbing(t *testing.T) {
	ks := newKubeletServer(t, http.StatusOK)
	api := &tokenAPI{tokens: []string{readerToken}}
	cs := api.clientset()
	if _, err := cs.CoreV1().Nodes().Create(context.Background(), nodeAt("n1", "127.0.0.1", ks.port(t)), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	opts := readerOptions(t)
	c, err := New(agentRest(t, ks.caPEM()), cs, Options{Mode: ModeAuto, Token: opts}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Stop(context.Background()) }()
	assertTokenFile(t, opts.File, readerToken)
	deadline := time.Now().Add(5 * time.Second)
	for ks.hits.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	ks.mu.Lock()
	auth := ks.auth
	ks.mu.Unlock()
	if auth != "Bearer "+readerToken {
		t.Fatalf("first probe carried %q", auth)
	}
	if got := c.ProxyNodes(); len(got) != 0 {
		t.Fatalf("first probe fell back to the proxy: %v", got)
	}
	// Direct mode with a reader runs the refresher too.
	d, err := New(agentRest(t, ks.caPEM()), api.clientset(), Options{Mode: ModeDirect, Token: readerOptions(t)}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertTokenFile(t, d.opts.Token.File, readerToken)
	if err := d.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// The configuration resolves the namespace (AGENT_POD_NAMESPACE, else the
// service-account file); without one the client is not built.
func TestKubeletReaderNeedsANamespace(t *testing.T) {
	opts := readerOptions(t)
	opts.Namespace = ""
	if _, err := New(agentRest(t, nil), fake.NewSimpleClientset(), Options{Mode: ModeAuto, Token: opts}, nil); err == nil ||
		!strings.Contains(err.Error(), "AGENT_POD_NAMESPACE") {
		t.Fatalf("err = %v, want a missing-namespace error", err)
	}
	opts = readerOptions(t)
	opts.File = "token"
	if _, err := New(agentRest(t, nil), fake.NewSimpleClientset(), Options{Mode: ModeAuto, Token: opts}, nil); err == nil {
		t.Fatal("relative token file accepted")
	}
}

// Kubelet spec criterion 35. Without a kubelet reader, auto uses only the
// API-server proxy: no kubelet receives a request, so the agent's own token
// goes only to the API server, the pushed kubelet jobs keep their proxy form
// and no prober runs. One warning names the variable. auto used to send the
// agent's own token (cluster-wide writes, every Secret) to every kubelet.
func TestAutoWithoutReaderUsesProxy(t *testing.T) {
	ks := newKubeletServer(t, http.StatusOK)
	var logs syncBuffer
	c, err := New(agentRest(t, ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: ModeAuto}, testLogger(&logs))
	if err != nil {
		t.Fatal(err)
	}
	if c.Mode() != ModeProxy {
		t.Fatalf("mode = %s, want proxy without a kubelet reader", c.Mode())
	}
	proxyCalls := stubProxy(c, summaryJSON, nil)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))
	if body, err := c.Get(context.Background(), node, "/stats/summary"); err != nil || string(body) != summaryJSON {
		t.Fatalf("Get = %s, %v", body, err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if ks.hits.Load() != 0 || proxyCalls.Load() != 1 {
		t.Fatalf("kubelet hits = %d, proxy calls = %d; want only the proxy", ks.hits.Load(), proxyCalls.Load())
	}
	cfg := loadDefault(t)
	before, vol := len(cfg.ScrapeConfigs), jobs(cfg)["kubelet-volume-stats"]
	if err := c.RewriteScrapeConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.ScrapeConfigs) != before || jobs(cfg)["kubelet-volume-stats"] != vol {
		t.Fatal("the pushed kubelet jobs were rewritten to reach kubelets")
	}
	if n := strings.Count(logs.String(), "AGENT_K8S_KUBELET_SERVICE_ACCOUNT"); n != 1 {
		t.Fatalf("warning logged %d times, want once:\n%s", n, logs.String())
	}
	// A deployment that granted only nodes/stats and nodes/metrics now gets
	// 403 from the proxy: the warning names the grant and the opt-in that
	// restores the old path.
	for _, want := range []string{"nodes/proxy", "AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("the warning does not name %s:\n%s", want, logs.String())
		}
	}
	// Proxy mode never talks to a kubelet: nothing to warn about.
	logs = syncBuffer{}
	if _, err := New(nil, fake.NewSimpleClientset(), Options{Mode: ModeProxy}, testLogger(&logs)); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "AGENT_K8S_KUBELET") {
		t.Fatalf("proxy mode warned about kubelet credentials:\n%s", logs.String())
	}
}

// Kubelet spec criterion 35. The agent's own token reaches a kubelet only with
// AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true. Without a reader and without the
// opt-in, direct refuses to build (naming both variables) and auto never dials
// a kubelet; with the opt-in both send the agent's token, as before the
// kubelet reader, and say so once.
func TestAgentTokenToKubeletOnlyWithOptIn(t *testing.T) {
	ks := newKubeletServer(t, http.StatusOK)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))
	for _, mode := range []Mode{ModeDirect, ModeAuto} {
		c, err := New(agentRest(t, ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: mode}, testLogger(io.Discard))
		switch mode {
		case ModeDirect:
			if err == nil || !strings.Contains(err.Error(), "AGENT_K8S_KUBELET_SERVICE_ACCOUNT") || !strings.Contains(err.Error(), "AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true") {
				t.Fatalf("direct without a reader: err = %v, want a refusal naming both variables", err)
			}
		case ModeAuto:
			if err != nil {
				t.Fatal(err)
			}
			stubProxy(c, summaryJSON, nil)
			if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
				t.Fatal(err)
			}
		}
		if n := ks.hits.Load(); n != 0 {
			t.Fatalf("%s without the opt-in: the kubelet received %d requests", mode, n)
		}

		var logs syncBuffer
		c, err = New(agentRest(t, ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: mode, Token: TokenOptions{UseAgentToken: true}}, testLogger(&logs))
		if err != nil {
			t.Fatal(err)
		}
		stubProxy(c, "", errors.New("proxy must not be used"))
		for range 3 {
			if _, err := c.Get(context.Background(), node, "/stats/summary"); err != nil {
				t.Fatalf("%s with the opt-in: %v", mode, err)
			}
		}
		ks.mu.Lock()
		auth := ks.auth
		ks.mu.Unlock()
		if auth != "Bearer "+agentToken {
			t.Fatalf("%s with the opt-in: kubelet saw %q", mode, auth)
		}
		if n := strings.Count(logs.String(), "AGENT_K8S_KUBELET_USE_AGENT_TOKEN"); n != 1 {
			t.Fatalf("%s: opt-in warning logged %d times, want once:\n%s", mode, n, logs.String())
		}
		ks.hits.Store(0)
	}
}

// Spec: docs/specs/agent-metrics.md criterion 12. The token refresh loop
// recovers a panicking refresh, counts it, and refreshes again on schedule.
func TestKubeletTokenRefreshLoopSurvivesAPanickingRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		cs := fake.NewSimpleClientset()
		cs.PrependReactor("create", "serviceaccounts", func(k8stesting.Action) (bool, runtime.Object, error) {
			attempts.Add(1)
			panic("token API exploded")
		})
		r, err := newTokenRefresher(cs, readerOptions(t), testLogger(io.Discard))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { r.run(ctx, time.Minute); close(done) }()
		time.Sleep(tokenRetryInterval + time.Second)
		synctest.Wait()
		time.Sleep(tokenRetryInterval)
		synctest.Wait()
		if got := attempts.Load(); got < 2 {
			t.Fatalf("refreshes after a panic = %d, want the loop to keep refreshing", got)
		}
		cancel()
		<-done
	})
}

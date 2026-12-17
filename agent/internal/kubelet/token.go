package kubelet

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"

	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
)

// Every kubelet sees the bearer token sent to it, so the agent's own
// service-account token (cluster-wide writes, every Secret, nodes/proxy) must
// never go to one: root on a single node could replay it. Direct requests carry
// the token of a separate ServiceAccount, the kubelet reader, whose only grant
// is get on nodes/stats and nodes/metrics. A pod's projected token is always its
// own account's, so the agent obtains that token with the TokenRequest API and
// keeps it in a file both the direct transport and the Prometheus kubelet jobs
// read. See docs/specs/kubelet-and-node-telemetry.md#credentials.
const (
	// tokenLifetime is the requested lifetime of a kubelet-reader token, the
	// TokenRequest minimum: short-lived if it leaks from a node.
	tokenLifetime = 10 * time.Minute
	// tokenRefreshFraction of the lifetime passes before a token is replaced.
	tokenRefreshFraction = 0.8
	// tokenRetryInterval separates attempts after a failed request.
	tokenRetryInterval = 30 * time.Second
)

// TokenOptions names the kubelet-reader ServiceAccount and where its token is
// written. With an empty ServiceAccount no kubelet gets a token unless
// UseAgentToken sends the agent's own (older charts).
type TokenOptions struct {
	ServiceAccount string
	// Namespace of the ServiceAccount: the agent's own, which the
	// configuration resolved (AGENT_POD_NAMESPACE, else the service-account
	// namespace file). Required.
	Namespace string
	// File is where the token is written (an in-memory emptyDir in the chart).
	File string
	// UseAgentToken, without a ServiceAccount, lets direct requests and the
	// direct scrape jobs carry the agent's own credentials
	// (AGENT_K8S_KUBELET_USE_AGENT_TOKEN=true).
	UseAgentToken bool
}

// tokenRefresher keeps a kubelet-reader token in a file.
type tokenRefresher struct {
	k8s       kubernetes.Interface
	logger    *slog.Logger
	namespace string
	opts      TokenOptions
	now       func() time.Time

	mu       sync.Mutex
	issuedAt time.Time
	expiry   time.Time
	failed   bool
}

func newTokenRefresher(k8s kubernetes.Interface, opts TokenOptions, logger *slog.Logger) (*tokenRefresher, error) {
	if k8s == nil {
		return nil, errors.New("kubelet reader token needs a Kubernetes client")
	}
	if !filepath.IsAbs(opts.File) {
		return nil, fmt.Errorf("kubelet reader token file %q must be an absolute path", opts.File)
	}
	if opts.Namespace == "" {
		return nil, errors.New("kubelet reader token: namespace unknown (set AGENT_POD_NAMESPACE)")
	}
	return &tokenRefresher{k8s: k8s, logger: logger, namespace: opts.Namespace, opts: opts, now: time.Now}, nil
}

// refresh requests a new token and replaces the file. On failure the previous
// file (if any) is left in place: it stays valid until it expires.
func (r *tokenRefresher) refresh(ctx context.Context) error {
	req := &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
		// No audiences: the API server's default, which is what kubelets
		// authenticate with TokenReview.
		ExpirationSeconds: ptr.To(int64(tokenLifetime / time.Second)),
		// No BoundObjectRef: the API server binds a token to a pod only when
		// the pod runs as the token's account, and the agent's pod runs as the
		// agent's, so a binding to it is refused and no token is ever issued.
		// The 10-minute lifetime bounds a leaked token instead.
	}}
	issued := r.now()
	tr, err := r.k8s.CoreV1().ServiceAccounts(r.namespace).CreateToken(ctx, r.opts.ServiceAccount, req, metav1.CreateOptions{})
	if err == nil && (tr == nil || tr.Status.Token == "") {
		err = errors.New("empty token in TokenRequest response")
	}
	if err == nil {
		err = writeFileAtomic(r.opts.File, []byte(tr.Status.Token))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.failed = true
		return fmt.Errorf("kubelet reader token for %s/%s: %w", r.namespace, r.opts.ServiceAccount, err)
	}
	r.failed = false
	r.issuedAt = issued
	// The expiry is stamped by the API server's clock, issued by the agent's.
	// The server never grants this token longer than requested, so a window
	// longer than the requested lifetime is clock skew (the server ahead):
	// refreshing at 80% of it would land after the token died by the clock
	// TokenReview uses. A missing or past expiry is skew the other way.
	r.expiry = tr.Status.ExpirationTimestamp.Time
	if d := r.expiry.Sub(issued); r.expiry.IsZero() || d <= 0 || d > tokenLifetime {
		r.expiry = issued.Add(tokenLifetime)
	}
	return nil
}

// nextRefresh is how long to wait before the next request: 80% into the
// current token's lifetime, or tokenRetryInterval after a failure or before
// the first token.
func (r *tokenRefresher) nextRefresh() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failed || r.issuedAt.IsZero() {
		return tokenRetryInterval
	}
	at := r.issuedAt.Add(time.Duration(float64(r.expiry.Sub(r.issuedAt)) * tokenRefreshFraction))
	if d := at.Sub(r.now()); d > 0 {
		return d
	}
	return 0
}

// refreshLogged refreshes within timeout and logs a failure.
func (r *tokenRefresher) refreshLogged(ctx context.Context, timeout time.Duration) {
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := r.refresh(rctx); err != nil && ctx.Err() == nil {
		r.logger.Warn("cannot obtain the kubelet reader token; direct kubelet requests are refused until it is (auto falls back to the API-server proxy)",
			"error", err, "retry_in", tokenRetryInterval.String())
	}
}

func (r *tokenRefresher) run(ctx context.Context, timeout time.Duration) {
	for retry.Sleep(ctx, r.nextRefresh()) {
		// A panic in a refresh is recovered and counted like the prober's,
		// and the next refresh runs on schedule.
		background.Recover(r.logger, "kubelet", "token_refresh", func() { r.refreshLogged(ctx, timeout) })
	}
}

// writeFileAtomic replaces path with data (mode 0600) through a temporary file
// in the same directory, so a reader never sees a partial token.
func writeFileAtomic(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".token-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer func() { _ = os.Remove(tmp) }()
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

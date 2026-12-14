package k8s

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
)

// apiOutcome is what the fake API server path does with the next request:
// answer with a status, or fail without an answer.
type apiOutcome struct {
	mu     sync.Mutex
	status int
	err    error
}

func (o *apiOutcome) set(status int, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.status, o.err = status, err
}

func (o *apiOutcome) RoundTrip(req *http.Request) (*http.Response, error) {
	o.mu.Lock()
	status, err := o.status, o.err
	o.mu.Unlock()
	if err != nil {
		return nil, err
	}
	header := http.Header{}
	if status >= 300 && status < 400 {
		header.Set("Location", "https://elsewhere.test/")
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(`{}`)), Request: req}, nil
}

// reachabilityFixture builds the agent's real rest.Config (redirect refusal and
// single-attempt writes included) on a fake transport, tracks it, and records
// every step-down the bound triggers.
type reachabilityFixture struct {
	api     *apiOutcome
	client  *http.Client
	mu      sync.Mutex
	stepped []string
}

func newReachabilityFixture(t *testing.T, bound time.Duration) *reachabilityFixture {
	t.Helper()
	f := &reachabilityFixture{api: &apiOutcome{status: http.StatusOK}}
	cfg, err := getK8sRestConfig(slog.New(slog.NewTextHandler(io.Discard, nil)), func() (*rest.Config, error) {
		return &rest.Config{Host: "https://10.43.0.1:443", Transport: f.api}, nil
	})
	require.NoError(t, err)
	reach := TrackReachability(cfg)
	reach.OnSustainedLoss(bound, func(detail string) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.stepped = append(f.stepped, detail)
	})
	f.client, err = rest.HTTPClientFor(cfg)
	require.NoError(t, err)
	return f
}

// request sends one request to path on host (the API server unless named).
func (f *reachabilityFixture) request(ctx context.Context, host string) {
	if host == "" {
		host = "10.43.0.1:443"
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+host+"/api/v1/namespaces", nil)
	if resp, err := f.client.Do(req); err == nil {
		resp.Body.Close()
	}
}

func (f *reachabilityFixture) stepDowns() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.stepped...)
}

var errUnreachable = errors.New("dial tcp 10.43.0.1:443: connect: no route to host")

// Self-termination criterion 9: when every request to the Kubernetes API has
// failed without an answer over the configured bound, the agent steps down
// once, naming how long and the last error; requests keep failing after it
// and nothing is called again.
func TestSustainedKubernetesLossStepsDownOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newReachabilityFixture(t, 10*time.Minute)
		f.request(t.Context(), "")
		f.api.set(0, errUnreachable)
		for range 20 { // 9m30s of failures, one every 30s.
			f.request(t.Context(), "")
			time.Sleep(30 * time.Second)
		}
		require.Empty(t, f.stepDowns(), "under the bound the agent keeps its identity")
		f.request(t.Context(), "") // 10m after the first failure
		got := f.stepDowns()
		require.Len(t, got, 1)
		require.Contains(t, got[0], "answered no request for 10m0s (limit 10m0s)")
		require.Contains(t, got[0], "no route to host")
		for range 10 {
			time.Sleep(time.Minute)
			f.request(t.Context(), "")
		}
		require.Len(t, f.stepDowns(), 1, "the step-down runs once")
	})
}

// An API server restart or upgrade shorter than the bound never makes the
// agent step down, however often it is retried; a bound of 0 never does.
func TestApiserverOutageUnderBoundDoesNotExit(t *testing.T) {
	t.Run("outages shorter than the bound", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newReachabilityFixture(t, 10*time.Minute)
			for range 3 {
				f.api.set(0, errUnreachable)
				for range 59 { // 9m50s of failures, one every 10s.
					f.request(t.Context(), "")
					time.Sleep(10 * time.Second)
				}
				f.request(t.Context(), "")
				f.api.set(http.StatusOK, nil)
				f.request(t.Context(), "")
			}
			require.Empty(t, f.stepDowns())
		})
	})
	t.Run("bound 0 never steps down", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newReachabilityFixture(t, 0)
			f.api.set(0, errUnreachable)
			for range 120 {
				f.request(t.Context(), "")
				time.Sleep(time.Minute)
			}
			require.Empty(t, f.stepDowns())
		})
	})
}

// Any answer from the API server resets the clock, whatever its status: a
// 403 (RBAC), a 5xx or 429, or a redirect the agent refuses. A request its
// caller cancelled and a request to another host (a kubelet) neither count
// nor reset it.
func TestAnyKubernetesSuccessResetsTheClock(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusForbidden, http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusTemporaryRedirect} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newReachabilityFixture(t, 10*time.Minute)
				f.api.set(0, errUnreachable)
				f.request(t.Context(), "")
				time.Sleep(9 * time.Minute)
				f.api.set(status, nil)
				f.request(t.Context(), "")
				f.api.set(0, errUnreachable)
				f.request(t.Context(), "")
				time.Sleep(9 * time.Minute)
				f.request(t.Context(), "")
				require.Empty(t, f.stepDowns(), "the answer restarted the clock")
				time.Sleep(time.Minute)
				f.request(t.Context(), "")
				require.Len(t, f.stepDowns(), 1, "a full bound of failures after it still steps down")
			})
		})
	}
	t.Run("cancelled requests and other hosts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := newReachabilityFixture(t, 10*time.Minute)
			f.api.set(0, errUnreachable)
			cancelled, cancel := context.WithCancel(t.Context())
			cancel()
			f.request(cancelled, "")
			f.request(t.Context(), "10.0.0.7:10250")
			time.Sleep(11 * time.Minute)
			f.request(t.Context(), "") // the first failure that counts
			require.Empty(t, f.stepDowns())
			f.api.set(http.StatusOK, nil)
			f.request(t.Context(), "10.0.0.7:10250") // a kubelet answering is not the API server
			f.api.set(0, errUnreachable)
			time.Sleep(10 * time.Minute)
			f.request(t.Context(), "")
			require.Len(t, f.stepDowns(), 1)
		})
	})
}

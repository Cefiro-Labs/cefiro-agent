package httpserver

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/stretchr/testify/require"
)

func snapshotServer(t *testing.T, collect snapshotSourceFunc) *DiagnosticServer {
	t.Helper()
	opts := testOptions()
	opts.ExposeSensitive = true
	opts.CephSnapshots = collect
	return NewDiagnosticServer(slog.New(slog.NewTextHandler(io.Discard, nil)), opts)
}

// Spec: agent-diagnostics.md criterion 5. A snapshot may take its whole
// collection budget (20s), longer than the server's 15s WriteTimeout. The route extends its own write deadline, so a
// slow but successful collection reaches the caller instead of a reset
// connection.
func TestSnapshotOutlivesTheServerWriteTimeout(t *testing.T) {
	require.Equal(t, 20*time.Second, snapshotTimeout)
	budget := make(chan time.Duration, 1)
	server := snapshotServer(t, func(ctx context.Context, ns string) (cephcontract.CephStateSnapshot, error) {
		deadline, _ := ctx.Deadline()
		budget <- time.Until(deadline)
		time.Sleep(300 * time.Millisecond)
		return cephcontract.CephStateSnapshot{Namespace: ns}, nil
	})
	ts := httptest.NewUnstartedServer(server.server.Handler)
	ts.Config.WriteTimeout = 100 * time.Millisecond // stands in for the 15s server default
	ts.Start()
	defer ts.Close()

	resp, err := ts.Client().Get(ts.URL + "/ceph/rook-ceph/snapshot")
	require.NoError(t, err, "the response was cut by the server write timeout")
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, string(body), "rook-ceph")
	collection := <-budget
	require.LessOrEqual(t, collection, snapshotTimeout, "each collection is bounded")
	require.Greater(t, collection, snapshotTimeout-5*time.Second)
}

// Spec: agent-diagnostics.md criterion 5. At most two collections run at
// once; further requests are refused at once with 429 and Retry-After
// instead of each starting a full RADOS collection against the customer's
// mons, and a finished collection gives its slot back.
func TestAtMostTwoSnapshotCollections(t *testing.T) {
	require.Equal(t, 2, maxConcurrentSnapshots)
	var active, peak atomic.Int32
	release := make(chan struct{})
	server := snapshotServer(t, func(ctx context.Context, ns string) (cephcontract.CephStateSnapshot, error) {
		n := active.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		defer active.Add(-1)
		<-release
		return cephcontract.CephStateSnapshot{Namespace: ns}, nil
	})
	mux := http.NewServeMux()
	server.setupRoutes(mux)

	const requests = maxConcurrentSnapshots + 4
	type outcome struct {
		code       int
		retryAfter string
	}
	codes := make(chan outcome, requests)
	var wg sync.WaitGroup
	for range requests {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ceph/rook-ceph/snapshot", nil))
			// Assertions stay on the test goroutine: FailNow here would skip the send.
			codes <- outcome{code: w.Code, retryAfter: w.Header().Get("Retry-After")}
		}()
	}
	refused := 0
	deadline := time.After(2 * time.Second)
	for refused < requests-maxConcurrentSnapshots {
		select {
		case got := <-codes:
			require.Equal(t, http.StatusTooManyRequests, got.code, "only refusals can finish while collections are blocked")
			require.NotEmpty(t, got.retryAfter, "a refusal names when to retry")
			refused++
		case <-deadline:
			close(release)
			wg.Wait()
			t.Fatalf("got %d refusals, want %d; peak concurrency %d", refused, requests-maxConcurrentSnapshots, peak.Load())
		}
	}
	close(release)
	wg.Wait()
	close(codes)
	for got := range codes {
		require.Equal(t, http.StatusOK, got.code)
	}
	require.LessOrEqual(t, peak.Load(), int32(maxConcurrentSnapshots))

	// Finished collections give their slot back.
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ceph/rook-ceph/snapshot", nil))
	require.Equal(t, http.StatusOK, w.Code)
}

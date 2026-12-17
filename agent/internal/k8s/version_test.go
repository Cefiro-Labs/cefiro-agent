package k8s

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s/k8stest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/discovery"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

// stubProvider hands out a discovery that is not the REST-backed client.
type stubProvider struct{ d discovery.DiscoveryInterfaces }

func (s stubProvider) Discovery() discovery.DiscoveryInterfaces { return s.d }

// Every case runs the production path: the clientset kubernetes.NewForConfig
// builds, served in process (k8stest), so the slow case runs on fake time.
func TestServerVersionWithin(t *testing.T) {
	ctx := context.Background()

	t.Run("returns the version", func(t *testing.T) {
		v, err := ServerVersionWithin(ctx, k8stest.NewClientset(t, k8stest.ServeVersion("v1.31.2")), time.Second)
		require.NoError(t, err)
		assert.Equal(t, "v1.31.2", v.GitVersion)
	})

	t.Run("propagates the server's error", func(t *testing.T) {
		_, err := ServerVersionWithin(ctx, k8stest.NewClientset(t, func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "apiserver is down", http.StatusInternalServerError)
		}), time.Second)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "apiserver is down")
	})

	t.Run("an unparsable answer is an error, not a zero version", func(t *testing.T) {
		v, err := ServerVersionWithin(ctx, k8stest.NewClientset(t, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("not json"))
		}), time.Second)
		require.Error(t, err)
		assert.Nil(t, v)
		assert.Contains(t, err.Error(), "unable to parse the server version")
	})

	t.Run("a server slower than the deadline ends the request at the deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			requestEnded := false
			client := k8stest.NewClientset(t, func(w http.ResponseWriter, r *http.Request) {
				select {
				case <-r.Context().Done():
					requestEnded = true
				case <-time.After(time.Minute): // answers, but far too late
					k8stest.ServeVersion("v1.31.2")(w, r)
				}
			})
			start := time.Now()
			_, err := ServerVersionWithin(ctx, client, 20*time.Millisecond)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Equal(t, context.DeadlineExceeded, err, "the error IS ctx.Err()")
			assert.True(t, requestEnded, "the deadline reached the HTTP request")
			assert.Equal(t, 20*time.Millisecond, time.Since(start))
		})
	})

	t.Run("a cancelled parent returns context.Canceled", func(t *testing.T) {
		parent, cancel := context.WithCancel(ctx)
		client := k8stest.NewClientset(t, func(_ http.ResponseWriter, r *http.Request) {
			cancel()
			<-r.Context().Done()
		})
		_, err := ServerVersionWithin(parent, client, time.Minute)
		assert.Equal(t, context.Canceled, err)
	})

	// The goroutine fallback for discoveries without a REST client is gone: it
	// called ServerVersion, which no deadline can stop, and only test fakes
	// reached it.
	t.Run("a discovery without a REST client is refused unread", func(t *testing.T) {
		fake := &fakediscovery.FakeDiscovery{Fake: &k8stesting.Fake{}, FakedServerVersion: &version.Info{GitVersion: "v1.31.2"}}
		v, err := ServerVersionWithin(ctx, stubProvider{d: fake}, time.Second)
		require.Error(t, err)
		assert.Nil(t, v)
		assert.Contains(t, err.Error(), "no REST client")
		assert.Empty(t, fake.Actions(), "ServerVersion was not called")
	})
}

// The same path over a real listener and net/http transport: the GET /version
// carries the deadline, so the HTTP request is cancelled and nothing outlives
// the call. A goroutine racing ServerVersion kept one parked for as long as the
// apiserver stayed silent (~2/min at one health check every 30s).
func TestServerVersionWithin_RealClientIsContextBound(t *testing.T) {
	t.Run("reads the version over the REST client", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			require.Equal(t, "/version", r.URL.Path)
			_, _ = w.Write([]byte(`{"gitVersion":"v1.31.2","major":"1","minor":"31"}`))
		}))
		defer ts.Close()

		client, err := kubernetes.NewForConfig(&rest.Config{Host: ts.URL})
		require.NoError(t, err)
		v, err := ServerVersionWithin(context.Background(), client, 5*time.Second)
		require.NoError(t, err)
		assert.Equal(t, "v1.31.2", v.GitVersion)
	})

	t.Run("a server that accepts and never answers ends at the deadline", func(t *testing.T) {
		release := make(chan struct{})
		ts := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			<-release // hang exactly like an unresponsive apiserver
		}))
		defer func() { close(release); ts.Close() }()

		client, err := kubernetes.NewForConfig(&rest.Config{Host: ts.URL})
		require.NoError(t, err)

		start := time.Now()
		_, err = ServerVersionWithin(context.Background(), client, 50*time.Millisecond)
		require.Error(t, err)
		assert.True(t, errors.Is(err, context.DeadlineExceeded), "got %v", err)
		// Returned at the deadline, and via the REST path — which takes no
		// goroutine at all, so there is nothing left parked on the hung server.
		assert.Less(t, time.Since(start), time.Second)
	})
}

package main

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s/k8stest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
)

// versionSource is an API server whose GET /version fails while failing
// reports true, and otherwise answers gitVersion.
type versionSource struct {
	failing    atomic.Bool
	gitVersion atomic.Value
}

// newVersionSource returns the source and the clientset production builds
// over it (k8stest), whose discovery is the REST client ServerVersionWithin
// requires.
func newVersionSource(t *testing.T, gitVersion string, failing bool) (*versionSource, *kubernetes.Clientset) {
	s := &versionSource{}
	s.gitVersion.Store(gitVersion)
	s.failing.Store(failing)
	return s, k8stest.NewClientset(t, func(w http.ResponseWriter, r *http.Request) {
		if s.failing.Load() {
			http.Error(w, "connection refused", http.StatusInternalServerError)
			return
		}
		k8stest.ServeVersion(s.gitVersion.Load().(string))(w, r)
	})
}

// Spec: docs/specs/agent-connection.md, criterion 35. A failed probe reports
// "" (the API then keeps the stored version), never a placeholder.
func TestKubernetesVersionProbeFailureReportsEmpty(t *testing.T) {
	source, client := newVersionSource(t, "v1.31.2", true)

	got, err := probeKubernetesVersion(context.Background(), client, time.Second)
	require.Error(t, err)
	assert.Empty(t, got)

	source.failing.Store(false)
	got, err = probeKubernetesVersion(context.Background(), client, time.Second)
	require.NoError(t, err)
	assert.Equal(t, "v1.31.2", got)
}

// Spec criterion 35: an unknown version is re-probed every minute until it is
// known, then refreshed every 10 minutes; a failed refresh keeps the last
// known value; the loop returns once its context ends.
func TestKubernetesVersionRefresherRetriesUntilKnown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source, client := newVersionSource(t, "v1.31.2", true)
		var mu sync.Mutex
		var reported []string
		r := newKubernetesVersionRefresher(testLogger(), client, "", func(v string) {
			mu.Lock()
			reported = append(reported, v)
			mu.Unlock()
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- r.run(ctx) }()
		snapshot := func() []string {
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			return append([]string(nil), reported...)
		}

		time.Sleep(kubernetesVersionRetryInterval + time.Second)
		assert.Empty(t, snapshot(), "a failed probe reports nothing")
		assert.Empty(t, r.Current())

		source.failing.Store(false)
		time.Sleep(kubernetesVersionRetryInterval)
		assert.Equal(t, []string{"v1.31.2"}, snapshot(), "retried a minute later")

		// Known: the next probe is 10 minutes away, and a failure keeps it.
		source.failing.Store(true)
		time.Sleep(kubernetesVersionRefreshInterval)
		assert.Equal(t, []string{"v1.31.2"}, snapshot())
		assert.Equal(t, "v1.31.2", r.Current())

		source.failing.Store(false)
		source.gitVersion.Store("v1.32.0")
		time.Sleep(kubernetesVersionRefreshInterval)
		assert.Equal(t, []string{"v1.31.2", "v1.32.0"}, snapshot(), "a cluster upgrade is picked up")

		cancel()
		require.NoError(t, <-done)
	})
}

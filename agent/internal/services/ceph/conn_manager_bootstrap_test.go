package ceph

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// scriptedCRDRM answers each CephCluster list with the next error of script;
// past its end, with a CRD not found.
type scriptedCRDRM struct {
	noAbsenceProof
	script []error
	calls  int
}

func (s *scriptedCRDRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
	i := s.calls
	s.calls++
	if i < len(s.script) {
		return nil, s.script[i]
	}
	return nil, &kube.CRDNotFoundError{GVK: gvk, Err: errors.New("not found")}
}

func (s *scriptedCRDRM) WatchResources(ctx context.Context, _ schema.GroupVersionKind, _ kube.ListOptions) (watch.Interface, error) {
	return newFakeWatcher(ctx), nil
}

// An absent CephCluster CRD must NOT park the manager for the life of the pod:
// Rook is often installed afterwards — from Cefiro's own operator wizard — and
// the agent cannot redeploy itself. Bootstrap keeps re-checking, so the attempt
// count must keep climbing past the point where the CRD looked permanently
// absent, and only cancellation ends the loop.
func TestCephConnManager_BootstrapRetriesAfterPermanentlyAbsent(t *testing.T) {
	deps := newTestDependencies()

	deps.sleep = func(context.Context, time.Duration) bool { return true }

	rm := &crdAbsentRM{}
	mgr := newTestConnManager(deps, rm, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := mgr.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	waitAttempts := func(n int64) bool {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if rm.attempts.Load() >= n {
				return true
			}
			time.Sleep(5 * time.Millisecond)
		}
		return false
	}

	if !waitAttempts(int64(maxCRDWaitAttempts)) {
		t.Fatalf("bootstrap gave up before %d attempts (got %d)", maxCRDWaitAttempts, rm.attempts.Load())
	}
	// Past the give-up threshold the loop must start a fresh wait episode.
	if !waitAttempts(int64(maxCRDWaitAttempts) + 1) {
		t.Fatal("bootstrap parked permanently instead of re-checking for a later Rook install")
	}

	// Cancellation is the only way out.
	if err := mgr.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// Cancelling the parent context ends bootstrap on its own, even while it waits
// out the slow re-check for a Rook installed later.
func TestCephConnManager_BootstrapContextCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &crdAbsentRM{}
		mgr := newTestConnManager(newTestDependencies(), rm, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ctx, cancel := context.WithCancel(context.Background())
		require.NoError(t, mgr.Start(ctx))
		time.Sleep(time.Hour)
		synctest.Wait()
		require.Greater(t, rm.attempts.Load(), int64(maxCRDWaitAttempts), "bootstrap keeps re-checking")

		drained := make(chan struct{})
		go func() {
			mgr.wg.Wait()
			close(drained)
		}()
		cancel()
		synctest.Wait()
		select {
		case <-drained:
		default:
			t.Fatal("bootstrap outlived its parent context")
		}
		require.NoError(t, mgr.Stop(context.Background()))
	})
}

// Only a CRD not found is evidence that Rook is absent: a transient list
// error reaches waitForCephCRD, which retries it and restarts the streak, so
// a blip just before the give-up threshold cannot park the manager.
func TestWaitForCephCRD_GenericErrorRestartsTheAbsenceStreak(t *testing.T) {
	deps := newTestDependencies()
	deps.sleep = func(context.Context, time.Duration) bool { return true }
	notFound := &kube.CRDNotFoundError{GVK: cephClusterGVK, Err: errors.New("not found")}
	var script []error
	for range maxCRDWaitAttempts - 1 {
		script = append(script, notFound)
	}
	script = append(script, errors.New("apiserver down"))
	rm := &scriptedCRDRM{script: script}
	mgr := newTestConnManager(deps, rm, slog.New(slog.NewTextHandler(io.Discard, nil)))

	err := mgr.waitForCephCRD(context.Background(), cephClusterGVK)
	require.ErrorIs(t, err, errCRDPermanentlyAbsent)
	require.Equal(t, len(script)+maxCRDWaitAttempts, rm.calls,
		"the absence verdict needs a full streak of not-found answers after the transient error")
}

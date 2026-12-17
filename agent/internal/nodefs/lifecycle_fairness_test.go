package nodefs

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

func TestNodeRingResumesAfterBudgetExpires(t *testing.T) {
	t.Parallel()
	objects := []runtime.Object{}
	for _, name := range []string{"c", "a", "b", "d"} {
		objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}
	var attempted []string
	var cancel context.CancelFunc
	c := NewCollector(nil, fake.NewSimpleClientset(objects...), summaries(t, func(ctx context.Context, name string) ([]byte, error) {
		attempted = append(attempted, name)
		cancel() // This node consumes the remainder of the collection budget.
		return nil, ctx.Err()
	}), func(*pb.CommandResult) error { return nil })
	for i := 0; i < 8; i++ {
		var ctx context.Context
		ctx, cancel = context.WithCancel(context.Background())
		c.collectOnce(ctx)
		cancel()
	}
	require.Equal(t, []string{"a", "b", "c", "d", "a", "b", "c", "d"}, attempted)
}

// Kubelet spec criterion 17 (Node filesystem stats): one cycle is bounded by
// 45 seconds. A kubelet read that never returns on its own ends at the
// cycle's deadline, the nodes after it wait for the next cycle, and the ring
// resumes after the node that used the budget up.
func TestCollectCycleIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const specCycleBudget = 45 * time.Second
		client := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "a"}}, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "b"}})
		release := make(chan struct{})
		var attempted []string
		c := NewCollector(nil, client, summaries(t, func(ctx context.Context, name string) ([]byte, error) {
			attempted = append(attempted, name)
			select {
			case <-ctx.Done(): // a kubelet read bounded only by the cycle
				return nil, ctx.Err()
			case <-release:
				return nil, errors.New("released by the test")
			}
		}), func(*pb.CommandResult) error { return nil })
		done := make(chan struct{})
		start := time.Now()
		go func() { c.collectOnce(context.Background()); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Minute):
			close(release)
			<-done
			t.Fatalf("a cycle whose kubelet read never returns ran for 10 minutes, want %v", specCycleBudget)
		}
		if elapsed := time.Since(start); elapsed != specCycleBudget {
			t.Fatalf("a cycle whose kubelet read never returns took %v, want its %v budget", elapsed, specCycleBudget)
		}
		require.Equal(t, []string{"a"}, attempted, "the node after the expired budget waits for the next cycle")
		require.Equal(t, "a", c.lastNode, "the next cycle resumes after the node that used the budget up")
	})
}

func TestNodeCollectorStopDeadlinePreventsOverlappingStart(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}})
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	var calls atomic.Int32
	c := NewCollector(nil, client, summaries(t, func(context.Context, string) ([]byte, error) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-release // Model a dependency that cannot interrupt an active request.
		return nil, errors.New("done")
	}), func(*pb.CommandResult) error { return nil })
	require.Equal(t, "nodefs_collector", c.Name())
	require.NoError(t, c.Start(context.Background()))
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("fetch not started")
	}
	var starts sync.WaitGroup
	for i := 0; i < 8; i++ {
		starts.Add(1)
		go func() {
			defer starts.Done()
			if err := c.Start(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	starts.Wait()
	require.EqualValues(t, 1, calls.Load())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, c.Stop(ctx), context.DeadlineExceeded)
	require.Error(t, c.Start(context.Background()))
	releaseOnce.Do(func() { close(release) })
	require.NoError(t, c.Stop(context.Background()))
	require.NoError(t, c.Start(context.Background()))
	require.NoError(t, c.Stop(context.Background()))
	require.NoError(t, c.Stop(context.Background()))
}

func TestNodeRingHandlesRemovedCursorNode(t *testing.T) {
	t.Parallel()
	client := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "a"}}, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "c"}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := NewCollector(nil, client, summaries(t, func(_ context.Context, name string) ([]byte, error) {
		if name != "c" {
			t.Errorf("cursor resumed at %q, want c", name)
		}
		cancel()
		return nil, context.Canceled
	}), func(*pb.CommandResult) error { return nil })
	c.lastNode = "b" // the previously visited node disappeared between lists
	c.collectOnce(ctx)
}

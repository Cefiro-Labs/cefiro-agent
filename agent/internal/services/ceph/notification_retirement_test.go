package ceph

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
)

func TestRetiredManagerDoesNotPublishDelayedNotifications(t *testing.T) {
	mgr := mgrWithConnInfoDeps(newTestDependencies(), readyConnInfo("ns"))
	owner, cancel := context.WithCancel(context.Background())
	defer cancel()
	mgr.runCtx = owner
	require.Equal(t, owner, mgr.NotificationContext("ns"))
	mgr.podNudgeDelay = time.Hour
	mgr.nudgeCollect(owner, "ns")
	mgr.scheduleNamespaceUpdate(owner, "ns", time.Hour)
	mgr.mu.Lock()
	require.Len(t, mgr.podNudges, 1)
	require.Len(t, mgr.pendingNotifications, 1)
	mgr.shutdown = true
	mgr.stopNotificationsLocked()
	require.Empty(t, mgr.podNudges)
	require.Empty(t, mgr.pendingNotifications)
	mgr.mu.Unlock()
	mgr.nudgeCollect(owner, "ns")
	mgr.scheduleNamespaceUpdate(owner, "ns", time.Millisecond)
	require.Empty(t, mgr.podNudges)
	require.Empty(t, mgr.pendingNotifications)
	require.Empty(t, mgr.takeUpdates(), "retired manager notified")
}

func TestCancelledNotificationOwnerCannotScheduleOrPublish(t *testing.T) {
	mgr := mgrWithConnInfoDeps(newTestDependencies(), readyConnInfo("ns"))
	ctx, cancel := context.WithCancel(context.Background())
	mgr.scheduleNamespaceUpdate(ctx, "ns", 10*time.Millisecond)
	cancel()
	mgr.nudgeCollect(ctx, "ns")
	mgr.scheduleNamespaceUpdate(ctx, "ns", time.Millisecond)
	require.Eventually(t, func() bool { mgr.mu.Lock(); defer mgr.mu.Unlock(); return len(mgr.pendingNotifications) == 0 }, time.Second, time.Millisecond)
	require.Empty(t, mgr.podNudges)
	require.Empty(t, mgr.takeUpdates(), "cancelled owner notified")
}

func TestSecretWatchIgnoresForeignObjectsAndDeletedEndpointsRevokeReadiness(t *testing.T) {
	mgr := mgrWithConnInfoDeps(newTestDependencies(), readyConnInfo("ns"))
	ctx := context.Background()
	w := newFakeWatcher(ctx)
	done := make(chan struct{})
	go func() { mgr.runSecretEvents(ctx, "ns", w); close(done) }()
	w.Send(watch.Event{Type: watch.Added, Object: &metav1.Status{}})
	for _, identity := range [][2]string{{"foreign", "rook-ceph-mon"}, {"ns", "unrelated"}} {
		obj := &unstructured.Unstructured{}
		obj.SetNamespace(identity[0])
		obj.SetName(identity[1])
		w.Send(watch.Event{Type: watch.Added, Object: obj})
	}
	w.Stop()
	awaitCephTest(t, done)
	info, ok := mgr.GetConnInfo("ns")
	require.True(t, ok)
	require.Equal(t, readyConnInfo("ns").SecretKey, info.SecretKey)
	w = newFakeWatcher(ctx)
	done = make(chan struct{})
	go func() { mgr.runConfigMapEvents(ctx, "ns", w); close(done) }()
	endpoints := &unstructured.Unstructured{}
	endpoints.SetNamespace("ns")
	endpoints.SetName("rook-ceph-mon-endpoints")
	w.Send(watch.Event{Type: watch.Deleted, Object: endpoints})
	w.Stop()
	awaitCephTest(t, done)
	info, ok = mgr.GetConnInfo("ns")
	require.True(t, ok)
	require.Empty(t, info.MonHosts)
	require.NotEmpty(t, info.SecretKey)
}

package logtail

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// podCaches serves the pods of the tracked namespaces from one informer per
// namespace, so a tick reads pods from memory instead of listing every pod of
// every namespace (several MB a tick on a cluster with a thousand OSDs). The
// informers are started and stopped with the namespace set, the way the
// discoverer's workload watchers are. The map is confined to Run's goroutine;
// each informer runs on its own.
type podCaches struct {
	kube   kubernetes.Interface
	logger *slog.Logger
	caches map[string]*podCache
}

// podCache is one namespace's informer and how to stop it.
type podCache struct {
	informer cache.SharedIndexInformer
	cancel   context.CancelFunc
	done     chan struct{}
}

// podListWarnInterval bounds how often one namespace warns about a failed pod
// list or watch; the informer retries with its own back-off.
const podListWarnInterval = time.Minute

func newPodCaches(kube kubernetes.Interface, logger *slog.Logger) *podCaches {
	return &podCaches{kube: kube, logger: logger, caches: make(map[string]*podCache)}
}

// track reconciles the caches with namespaces, the tick's sorted namespace
// set: a namespace without a cache starts one, and a cache whose namespace
// left the set stops. A nil set means "not known yet" and changes nothing.
// It then waits, until ctx ends, for the caches it started to sync, never for
// an older one: a namespace whose list is slow or failing keeps syncing in the
// background without holding back a later tick.
func (c *podCaches) track(ctx context.Context, namespaces []string) {
	if namespaces == nil {
		return
	}
	keep := make(map[string]bool, len(namespaces))
	for _, ns := range namespaces {
		keep[ns] = true
	}
	for ns, pc := range c.caches {
		if !keep[ns] {
			c.logger.Info("logtail: stopped watching pods of a namespace that left the set", "namespace", ns)
			pc.stop()
			delete(c.caches, ns)
		}
	}
	var started []*podCache
	for _, ns := range namespaces {
		if _, ok := c.caches[ns]; !ok {
			c.logger.Info("logtail: watching pods", "namespace", ns)
			pc := c.start(ns) //nolint:contextcheck // a pod cache outlives this tick: track stops it when its namespace leaves, stop when Run returns
			c.caches[ns] = pc
			started = append(started, pc)
		}
	}
	for _, pc := range started {
		select {
		case <-pc.informer.HasSyncedChecker().Done():
		case <-ctx.Done():
			return
		}
	}
}

// start runs an informer over the pods of ns, keeping only what log discovery
// reads (podForLogs).
func (c *podCaches) start(ns string) *podCache {
	informer := coreinformers.NewPodInformer(c.kube, ns, 0, cache.Indexers{})
	// Neither call can fail on an informer that has not started.
	_ = informer.SetTransform(podForLogs)
	var warned time.Time // touched only by this informer's reflector goroutine
	_ = informer.SetWatchErrorHandlerWithContext(func(_ context.Context, _ *cache.Reflector, err error) {
		const msg = "logtail: pod list or watch failed, retrying; until the namespace's pods list once, its logs are not shipped"
		if routineWatchEnd(err) || time.Since(warned) < podListWarnInterval {
			c.logger.Debug(msg, "namespace", ns, "error", err)
			return
		}
		warned = time.Now()
		c.logger.Warn(msg, "namespace", ns, "error", err)
	})
	ctx, cancel := context.WithCancel(context.Background())
	pc := &podCache{informer: informer, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(pc.done)
		informer.RunWithContext(ctx)
	}()
	return pc
}

// routineWatchEnd reports a list or watch end the informer recovers from on
// its own: an expired resource version, a closed watch or a stop.
func routineWatchEnd(err error) bool {
	return apierrors.IsResourceExpired(err) || apierrors.IsGone(err) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.Canceled)
}

// pods returns the cached pods of ns; false while its cache has not synced
// (or ns has none), so the namespace counts as not listed.
func (c *podCaches) pods(ns string) ([]*corev1.Pod, bool) {
	pc, ok := c.caches[ns]
	if !ok || !pc.informer.HasSynced() {
		return nil, false
	}
	items := pc.informer.GetStore().List()
	pods := make([]*corev1.Pod, 0, len(items))
	for _, item := range items {
		if pod, ok := item.(*corev1.Pod); ok {
			pods = append(pods, pod)
		}
	}
	return pods, true
}

// stop stops every cache and waits for its informer to end.
func (c *podCaches) stop() {
	for ns, pc := range c.caches {
		pc.stop()
		delete(c.caches, ns)
	}
}

func (pc *podCache) stop() {
	pc.cancel()
	<-pc.done
}

// podForLogs keeps the fields of a pod that log discovery reads: its name,
// labels (isCephPod), phase and start time, its containers' names, and of
// each container status the name, ID, restart count and the start and finish
// of its running or terminated state. The cache then holds a small record per
// pod instead of the whole object.
func podForLogs(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace, ResourceVersion: pod.ResourceVersion, Labels: pod.Labels},
		Spec:       corev1.PodSpec{InitContainers: containerNames(pod.Spec.InitContainers), Containers: containerNames(pod.Spec.Containers)},
		Status: corev1.PodStatus{Phase: pod.Status.Phase, StartTime: pod.Status.StartTime,
			InitContainerStatuses: statusesForLogs(pod.Status.InitContainerStatuses),
			ContainerStatuses:     statusesForLogs(pod.Status.ContainerStatuses)},
	}, nil
}

func containerNames(containers []corev1.Container) []corev1.Container {
	if containers == nil {
		return nil
	}
	names := make([]corev1.Container, len(containers))
	for i, c := range containers {
		names[i] = corev1.Container{Name: c.Name}
	}
	return names
}

func statusesForLogs(statuses []corev1.ContainerStatus) []corev1.ContainerStatus {
	if statuses == nil {
		return nil
	}
	kept := make([]corev1.ContainerStatus, len(statuses))
	for i, st := range statuses {
		kept[i] = corev1.ContainerStatus{Name: st.Name, ContainerID: st.ContainerID, RestartCount: st.RestartCount}
		if r := st.State.Running; r != nil {
			kept[i].State.Running = &corev1.ContainerStateRunning{StartedAt: r.StartedAt}
		}
		if t := st.State.Terminated; t != nil {
			kept[i].State.Terminated = &corev1.ContainerStateTerminated{StartedAt: t.StartedAt, FinishedAt: t.FinishedAt}
		}
	}
	return kept
}

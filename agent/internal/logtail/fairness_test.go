package logtail

import (
	"context"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

func TestTickEveryContainerProgressesUnderSustainedBudgetPressure(t *testing.T) {
	for _, multiNamespace := range []bool{false, true} {
		name := "one-pod"
		if multiNamespace {
			name = "multiple-namespaces"
		}
		t.Run(name, func(t *testing.T) {
			runFairnessCase(t, multiNamespace)
		})
	}
}

func runFairnessCase(t *testing.T, multiNamespace bool) {
	pod := cephPod()
	pod.Spec.InitContainers = []corev1.Container{{Name: "init"}}
	pod.Spec.Containers = []corev1.Container{{Name: "busy"}, {Name: "sidecar"}}
	objects := []runtime.Object{pod}
	namespaces := []string{pod.Namespace}
	if multiNamespace {
		other := pod.DeepCopy()
		other.Namespace = "another-rook"
		objects = append(objects, other)
		namespaces = append(namespaces, other.Namespace)
	}
	client := &fakeAgentCommandClient{}
	s := newTestService(t, fake.NewSimpleClientset(objects...), client)
	s.namespaces = func() []string { return namespaces }
	reads := map[string]int{}
	s.readLogs = func(_ context.Context, ns, pod, container string, wm watermark, budget int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		key := ns + "/" + pod + "/" + container
		reads[key]++
		return []*pb.LogEntry{{Namespace: ns, Pod: pod, Container: container, Line: "busy"}}, watermark{ts: time.Now(), lineAtTS: 1}, budget, time.Time{}, nil
	}
	sourceCount := 3 * len(namespaces)
	for tick := 0; tick < 2*sourceCount; tick++ {
		if len(namespaces) == 2 {
			namespaces[0], namespaces[1] = namespaces[1], namespaces[0]
		}
		s.tick(context.Background())
	}
	if len(reads) != sourceCount {
		t.Fatalf("sources starved: %v", reads)
	}
	for key, count := range reads {
		if count != 2 {
			t.Errorf("%s got %d reads, want 2", key, count)
		}
	}
	if client.shipN != 2*sourceCount {
		t.Fatalf("unshipped ticks: %d", client.shipN)
	}
}

package mountmaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

var updateInventoryGolden = flag.Bool("update-inventory-golden", false, "rewrite testdata/inventory_golden.json")

const (
	goldenSets        = 10
	goldenPodsPerSet  = 200
	goldenBystanders  = 200
	goldenNodeB       = "node-b"
	goldenBudgetedSet = "set-0"
)

// goldenCluster is the fixture plus a second node, ten StatefulSets with 200
// identical Ready consumer pods each (2,000 consumers, alternating between
// the nodes), 200 pods that mount nothing, and a disruption budget selecting
// one set's pods. The clock is fixed, so every output is deterministic.
func goldenCluster(t *testing.T) (*Controller, *kubefake.Clientset, *v1.CephxMountMaintenanceRequest) {
	t.Helper()
	c, k, req := fixture(t)
	c.now = func() time.Time { return time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC) }
	require.NoError(t, k.Tracker().Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: goldenNodeB, UID: "node-b-uid", ResourceVersion: "1"}, Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: "boot-b", KernelVersion: "7.0.1", OperatingSystem: "linux"}, Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}))
	for s := range goldenSets {
		set := fmt.Sprintf("set-%d", s)
		uid := types.UID(set + "-uid")
		require.NoError(t, k.Tracker().Add(&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: set, UID: uid}, Spec: appsv1.StatefulSetSpec{Replicas: ptr.To(int32(goldenPodsPerSet))}}))
		for n := range goldenPodsPerSet {
			name := set + "-" + strconv.Itoa(n)
			pod := consumerPod(name, types.UID(name+"-uid"), controllerRef("StatefulSet", set, uid), true)
			pod.Labels = map[string]string{"app": set}
			if n%2 == 1 {
				pod.Spec.NodeName = goldenNodeB
			}
			require.NoError(t, k.Tracker().Add(pod))
		}
	}
	for n := range goldenBystanders {
		name := "web-" + strconv.Itoa(n)
		require.NoError(t, k.Tracker().Add(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "web", Name: name, UID: types.UID(name + "-uid")}, Spec: corev1.PodSpec{NodeName: "node"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}))
	}
	require.NoError(t, k.Tracker().Add(&policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: "set-0-budget", Namespace: "apps", Generation: 1}, Spec: policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": goldenBudgetedSet}}}, Status: policyv1.PodDisruptionBudgetStatus{ObservedGeneration: 1, DisruptionsAllowed: 1}}))
	return c, k, req
}

// blockGoldenCluster adds what blocks a plan on top of goldenCluster: a
// consumer that is not Ready, one that tolerates the cordon's taint, a second
// budget, allowing no eviction, over two of the first one's pods, and a
// Ceph-CSI image without a version.
func blockGoldenCluster(t *testing.T, k *kubefake.Clientset) {
	t.Helper()
	setPodReady(t, k, "set-3-7", false)
	obj, err := k.Tracker().Get(podsResource, "apps", "set-4-8")
	require.NoError(t, err)
	tolerant := obj.(*corev1.Pod).DeepCopy()
	tolerant.Spec.Tolerations = []corev1.Toleration{{Operator: corev1.TolerationOpExists}}
	require.NoError(t, k.Tracker().Update(podsResource, tolerant, "apps"))
	for _, name := range []string{"set-0-0", "set-0-1"} {
		obj, err := k.Tracker().Get(podsResource, "apps", name)
		require.NoError(t, err)
		pod := obj.(*corev1.Pod).DeepCopy()
		pod.Labels["pair"] = "yes"
		require.NoError(t, k.Tracker().Update(podsResource, pod, "apps"))
	}
	require.NoError(t, k.Tracker().Add(&policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: "set-0-second", Namespace: "apps", Generation: 1}, Spec: policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"pair": "yes"}}}, Status: policyv1.PodDisruptionBudgetStatus{ObservedGeneration: 1, DisruptionsAllowed: 0}}))
	obj, err = k.Tracker().Get(podsResource, "rook", "csi")
	require.NoError(t, err)
	csi := obj.(*corev1.Pod).DeepCopy()
	csi.Status.ContainerStatuses[0].Image = "quay.io/cephcsi/cephcsi@sha256:0123"
	require.NoError(t, k.Tracker().Update(podsResource, csi, "rook"))
}

// goldenSnapshot is one recorded output: its digest pins every byte, the
// rest says what it was when the digest no longer matches.
type goldenSnapshot struct {
	Digest    string   `json:"digest"`
	Phase     string   `json:"phase"`
	CanStart  bool     `json:"can_start"`
	Blockers  []string `json:"blockers"`
	Nodes     []string `json:"nodes"`
	Workloads int      `json:"workloads"`
}

func snapshotOf(t *testing.T, s *cephx.MountMaintenance) goldenSnapshot {
	t.Helper()
	raw, err := json.Marshal(s)
	require.NoError(t, err)
	sum := sha256.Sum256(raw)
	out := goldenSnapshot{Digest: hex.EncodeToString(sum[:]), Phase: s.Phase, CanStart: s.CanStart, Blockers: s.Blockers, Nodes: []string{}}
	for _, node := range s.Nodes {
		out.Nodes = append(out.Nodes, node.Name+" "+node.Phase+": "+node.Message)
		out.Workloads += len(node.Workloads)
	}
	return out
}

func journalDigest(t *testing.T, k *kubefake.Clientset) string {
	t.Helper()
	raw, err := json.Marshal(storedJournal(t, k))
	require.NoError(t, err)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Mount maintenance inventories every pod, claim and volume on each action.
// The plan, the start, a run of steps that cordon and drain, a status read
// and a blocked plan over 2,000 identical consumers were recorded before the
// inventory kept slim records instead of full objects, indexed its
// consumers and paged by 500: the outputs and the stored journal must not
// change by one byte. Regenerate only for an intended behaviour change, with
// -update-inventory-golden.
func TestInventoryGolden(t *testing.T) {
	ctx := context.Background()
	got := map[string]any{}

	c, k, req := goldenCluster(t)
	evictByDeleting(k)
	plan, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.True(t, plan.CanStart, "%v", plan.Blockers)
	got["plan"] = snapshotOf(t, plan)
	s := start(t, c, req)
	got["start"] = snapshotOf(t, s)
	for n := 1; n <= 12; n++ {
		s = advance(t, c, req, s)
		got[fmt.Sprintf("step-%02d", n)] = snapshotOf(t, s)
	}
	got["journal"] = journalDigest(t, k)
	status, err := c.Execute(ctx, freshRequest(req, "status"))
	require.NoError(t, err)
	got["status"] = snapshotOf(t, status)
	// A complete journal re-judges its workloads on every status: the evicted
	// pods are gone and their sets still want them, so a fresh plan answers.
	completeJournal(t, c, req)
	revoked, err := c.Execute(ctx, freshRequest(req, "status"))
	require.NoError(t, err)
	got["complete-status"] = snapshotOf(t, revoked)

	c, k, req = goldenCluster(t)
	blockGoldenCluster(t, k)
	blocked, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.False(t, blocked.CanStart)
	got["blocked-plan"] = snapshotOf(t, blocked)

	raw, err := json.MarshalIndent(got, "", "  ")
	require.NoError(t, err)
	path := filepath.Join("testdata", "inventory_golden.json")
	if *updateInventoryGolden {
		require.NoError(t, os.WriteFile(path, append(raw, '\n'), 0o644))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.JSONEq(t, string(want), string(raw))
}

// Mount maintenance lists in pages of 500 items, client-go's and kubectl's
// default chunk size: at the spec's bounds a list of 200-item pages took about
// 125 sequential round trips per action. Every inventory list asks for 500,
// and the continue tokens still lead through every page.
func TestInventoryPagesOf500(t *testing.T) {
	c, k, req := fixture(t)
	const extra = 1_200
	for n := range extra {
		name := "app-" + strconv.Itoa(n+1)
		require.NoError(t, k.Tracker().Add(consumerPod(name, types.UID(name+"-uid"), controllerRef("StatefulSet", "app", "owner"), true)))
	}
	all, err := k.Tracker().List(podsResource, corev1.SchemeGroupVersion.WithKind("Pod"), "")
	require.NoError(t, err)
	pods := all.(*corev1.PodList).Items
	pages := 0
	k.PrependReactor("list", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		opts := a.(ktesting.ListActionImpl).ListOptions
		offset := 0
		if opts.Continue != "" {
			offset, _ = strconv.Atoi(opts.Continue)
		}
		end := min(offset+int(opts.Limit), len(pods))
		page := &corev1.PodList{Items: pods[offset:end]}
		if end < len(pods) {
			page.Continue = strconv.Itoa(end)
		}
		pages++
		return true, page, nil
	})
	k.ClearActions()

	plan, err := c.Execute(context.Background(), req)
	require.NoError(t, err)

	lists := 0
	kinds := map[string]bool{}
	for _, action := range k.Actions() {
		if list, ok := action.(ktesting.ListActionImpl); ok {
			lists++
			kinds[list.GetResource().Resource] = true
			assert.EqualValuesf(t, 500, list.ListOptions.Limit, "list %s", list.GetResource().Resource)
		}
	}
	require.Positive(t, lists)
	for _, kind := range []string{"pods", "nodes", "persistentvolumes", "persistentvolumeclaims", "poddisruptionbudgets"} {
		assert.Truef(t, kinds[kind], "the inventory lists %s in pages of 500", kind)
	}
	assert.Equal(t, 3, pages, "1,202 pods in pages of 500")
	assert.Len(t, plan.Nodes[0].Workloads, extra+1, "every page is read")
}

// workloadsRecovered runs on every waiting_ready and final-verification step
// and on every status of a complete journal. It looped over every pod for
// every approved owner and copied each Pod to the heap on every iteration: at
// the spec's bound of 10,000 pods and 1,000 owners, about 12 GB allocated per
// call. It now indexes the pods once per call, so the allocations do not grow
// with the number of owners times the pods.
func TestWorkloadsRecoveredIsLinear(t *testing.T) {
	c, _, _ := fixture(t)
	allocsPerPod := func(owners, perOwner int) float64 {
		j := &journal{Nodes: []nodeState{{Evicted: []types.UID{"gone"}}}}
		var pods []corev1.Pod
		for o := range owners {
			uid := types.UID("owner-" + strconv.Itoa(o))
			j.Owners = append(j.Owners, ownerState{Namespace: "apps", Name: string(uid), Kind: "StatefulSet", UID: uid, Ready: perOwner})
			for n := range perOwner {
				name := string(uid) + "-" + strconv.Itoa(n)
				pods = append(pods, *consumerPod(name, types.UID(name), controllerRef("StatefulSet", string(uid), uid), true))
			}
		}
		live := &inventory{pods: podRecords(pods)}
		allocs := testing.AllocsPerRun(5, func() {
			recovered, err := c.workloadsRecovered(context.Background(), j, live.pods)
			if err != nil || !recovered {
				t.Fatalf("recovered %v, %v", recovered, err)
			}
		})
		return allocs / float64(len(pods))
	}
	small, large := allocsPerPod(20, 50), allocsPerPod(80, 50)
	assert.Less(t, small, 1.0, "fewer than one allocation per pod")
	assert.Less(t, large, 1.0, "fewer than one allocation per pod, with four times the owners")
}

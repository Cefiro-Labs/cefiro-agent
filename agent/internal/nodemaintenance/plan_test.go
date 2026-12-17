package nodemaintenance

import (
	"context"
	"fmt"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

// Criterion 2: the OSDs of the node are asked in one call; a refusal names the
// placement groups, at most 10, then how many more. A node without OSDs skips
// the call.
func TestPlanBlocksWhenTheNodesOSDsAreNotAllSafeToStop(t *testing.T) {
	h := newHarness(t)
	h.rookPod("rook-ceph-osd", "rook-ceph-osd-2-x", map[string]string{"ceph-osd-id": "2"})
	var bad []string
	for i := 0; i < 10; i++ {
		bad = append(bad, fmt.Sprintf("2.%x", i))
	}
	h.insp.facts.OSDOkToStop = &nodemaint.Verdict{OK: false, BadPGs: bad, More: 7}
	st := h.plan()
	require.False(t, st.CanStart)
	require.Equal(t, nodemaint.PhaseBlocked, st.Phase)
	require.True(t, hasBlocker(st, "2.0, 2.1"), "%v", st.Blockers)
	require.True(t, hasBlocker(st, "and 7 more"), "%v", st.Blockers)
	require.Len(t, h.insp.calls, 1)
	require.Equal(t, []int{0, 2}, h.insp.calls[0].OSDs)
	for _, d := range st.Daemons {
		if d.Type == "osd" {
			require.Equal(t, nodemaint.VerdictBlocks, d.Verdict)
		}
	}

	// More than ten names are cut to ten and counted.
	h.insp.facts.OSDOkToStop = &nodemaint.Verdict{OK: false, BadPGs: append(bad, "2.a", "2.b")}
	st = h.plan()
	require.False(t, strings.Contains(st.Blockers[0], "2.a"), "%v", st.Blockers)
	require.True(t, hasBlocker(st, "and 2 more"), "%v", st.Blockers)

	// A node without OSDs asks Ceph about none, and is not blocked by the answer.
	none := newBareHarness(t)
	none.addNode(nodeName, "node-uid", "boot")
	none.rookPod("rook-ceph-mon", "rook-ceph-mon-a-x", map[string]string{"mon": "a"})
	none.insp.facts.OSDOkToStop = &nodemaint.Verdict{OK: false}
	st = none.plan()
	require.True(t, st.CanStart, "%v", st.Blockers)
	require.Empty(t, none.insp.calls[0].OSDs)
}

// An OSD pod whose ceph-osd-id is missing or not a number cannot be asked
// about, so it blocks instead of being drained unchecked.
func TestPlanBlocksAnOSDPodWithoutANumericID(t *testing.T) {
	h := newHarness(t)
	h.rookPod("rook-ceph-osd", "rook-ceph-osd-odd-x", map[string]string{"ceph-osd-id": "abc"})
	h.insp.facts.OSDOkToStop = &nodemaint.Verdict{OK: true}
	st := h.plan()
	require.False(t, st.CanStart)
	require.True(t, hasBlocker(st, "rook-ceph-osd-odd-x"), "%v", st.Blockers)
	require.True(t, hasBlocker(st, "ceph-osd-id"), "%v", st.Blockers)
}

// Criterion 3.
func TestPlanBlocksWhenStoppingTheMonitorsBreaksQuorum(t *testing.T) {
	h := newHarness(t)
	h.insp.facts.MonOkToStop = &nodemaint.Verdict{OK: false, Remaining: 1}
	st := h.plan()
	require.False(t, st.CanStart)
	require.True(t, hasBlocker(st, "1 of 3 monitors"), "%v", st.Blockers)
	require.Equal(t, []string{"a"}, h.insp.calls[0].Mons)
}

// Criterion 4.
func TestPlanBlocksOnALossCephHasNotRecoveredFrom(t *testing.T) {
	cases := map[string]func(*harness){
		"an OSD elsewhere is down": func(h *harness) { h.insp.setOSD(1, false, true) },
		"an OSD elsewhere is out":  func(h *harness) { h.insp.setOSD(1, true, false) },
		"a PG is inactive": func(h *harness) {
			h.insp.facts.Inactive, h.insp.facts.InactivePGs = 1, []string{"3.1f"}
		},
		"HEALTH_ERR": func(h *harness) { h.insp.facts.Health = "HEALTH_ERR" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			mutate(h)
			st := h.plan()
			require.False(t, st.CanStart)
			require.NotEmpty(t, st.Blockers)
		})
	}
	t.Run("HEALTH_WARN lists notes and does not block", func(t *testing.T) {
		h := newHarness(t)
		h.insp.facts.Health, h.insp.facts.Checks = "HEALTH_WARN", []string{"POOL_NO_REDUNDANCY"}
		st := h.plan()
		require.True(t, st.CanStart, "%v", st.Blockers)
		require.Contains(t, strings.Join(st.Notes, "\n"), "POOL_NO_REDUNDANCY")
	})
	t.Run("an OSD of the node being down does not block", func(t *testing.T) {
		h := newHarness(t)
		h.insp.setOSD(0, false, true)
		require.True(t, h.plan().CanStart)
	})
}

// Criterion 5.
func TestPlanBlocksUnlessRookManagesBudgetsAndIsReady(t *testing.T) {
	h := newHarness(t)
	h.setCluster([]string{"spec", "disruptionManagement", "managePodBudgets"}, false)
	st := h.plan()
	require.False(t, st.CanStart)
	require.True(t, hasBlocker(st, "Manage PodDisruptionBudgets"), "%v", st.Blockers)

	// Rook reads an absent field as false.
	h = newHarness(t)
	unstructured.RemoveNestedField(h.cluster.Object, "spec", "disruptionManagement")
	h.rebuild()
	st = h.plan()
	require.False(t, st.CanStart)
	require.True(t, hasBlocker(st, "Manage PodDisruptionBudgets"), "%v", st.Blockers)

	h = newHarness(t)
	h.setCluster([]string{"status", "phase"}, "Progressing")
	st = h.plan()
	require.False(t, st.CanStart)
	require.True(t, hasBlocker(st, "not Ready"), "%v", st.Blockers)
}

// Criterion 6.
func TestPlanBlocksANodeThatIsNotReadyButNotOneAlreadyCordoned(t *testing.T) {
	h := newHarness(t)
	h.updateNode(nodeName, func(n *corev1.Node) { n.Status.Conditions[0].Status = corev1.ConditionFalse })
	st := h.plan()
	require.False(t, st.CanStart)
	require.True(t, hasBlocker(st, "not Ready"), "%v", st.Blockers)

	h = newHarness(t)
	h.updateNode(nodeName, func(n *corev1.Node) { n.Spec.Unschedulable = true })
	st = h.plan()
	require.True(t, st.CanStart, "%v", st.Blockers)
	require.True(t, st.Node.WasUnschedulable)
}

// Criterion 7.
func TestPlanBlocksOnAnotherMaintenance(t *testing.T) {
	cases := map[string]func(*harness){
		"another node maintenance marker": func(h *harness) {
			h.addNode("node-b", "b-uid", "boot")
			h.updateNode("node-b", func(n *corev1.Node) { n.Annotations = map[string]string{nodemaint.MarkerAnnotation: "other-op"} })
		},
		"the mount maintenance marker": func(h *harness) {
			h.addNode("node-b", "b-uid", "boot")
			h.updateNode("node-b", func(n *corev1.Node) { n.Annotations = map[string]string{mountMarker: "mount-op"} })
		},
		"a running mount maintenance journal": func(h *harness) {
			require.NoError(h.t, h.k.Tracker().Add(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: agentNS, Name: mountJournalName},
				Data: map[string]string{"state.json": `{"status":{"operation_id":"mount-op","phase":"draining"}}`}}))
		},
		"an unreadable mount maintenance journal": func(h *harness) {
			require.NoError(h.t, h.k.Tracker().Add(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: agentNS, Name: mountJournalName},
				Data: map[string]string{"state.json": `{`}}))
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			mutate(h)
			st := h.plan()
			require.False(t, st.CanStart)
			require.NotEmpty(t, st.Blockers)
		})
	}
	t.Run("names the node and the operation", func(t *testing.T) {
		h := newHarness(t)
		cases["another node maintenance marker"](h)
		require.Contains(t, h.plan().Blockers[0], "node-b")
		require.Contains(t, h.plan().Blockers[0], "other-op")
	})
	t.Run("a finished mount maintenance does not block", func(t *testing.T) {
		h := newHarness(t)
		require.NoError(t, h.k.Tracker().Add(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: agentNS, Name: mountJournalName},
			Data: map[string]string{"state.json": `{"status":{"operation_id":"mount-op","phase":"complete"}}`}}))
		require.True(t, h.plan().CanStart)
	})
}

// Criterion 8.
func TestPlanBlocksPodsThatCannotBeRecreatedOrWouldReturn(t *testing.T) {
	t.Run("a pod without a controller", func(t *testing.T) {
		h := newHarness(t)
		h.workload("apps", "lonely", noController())
		st := h.plan()
		require.False(t, st.CanStart)
		require.True(t, hasBlocker(st, "apps/lonely"), "%v", st.Blockers)
	})
	t.Run("a pod pinned by its controller", func(t *testing.T) {
		h := newHarness(t)
		h.workload("apps", "pinned-0", owner("StatefulSet", "pinned"))
		require.NoError(t, h.k.Tracker().Add(&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "pinned"},
			Spec: appsv1.StatefulSetSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{NodeName: nodeName}}}}))
		st := h.plan()
		require.False(t, st.CanStart)
		require.True(t, hasBlocker(st, "StatefulSet apps/pinned"), "%v", st.Blockers)
	})
	t.Run("a pod that tolerates the cordon", func(t *testing.T) {
		h := newHarness(t)
		h.workload("apps", "stubborn-0", tolerateCordon())
		st := h.plan()
		require.False(t, st.CanStart)
		require.True(t, hasBlocker(st, "apps/stubborn-0"), "%v", st.Blockers)
	})
	t.Run("a controller that cannot be read blocks", func(t *testing.T) {
		h := newHarness(t)
		h.workload("apps", "orphan-0", owner("StatefulSet", "missing"))
		require.False(t, h.plan().CanStart)
	})
}

// Criterion 9.
func TestPlanBlocksOnDisruptionBudgets(t *testing.T) {
	t.Run("a budget that allows no disruption", func(t *testing.T) {
		h := newHarness(t)
		h.pdb("apps", "web", map[string]string{"app": "web"}, 0)
		st := h.plan()
		require.False(t, st.CanStart)
		require.True(t, hasBlocker(st, "apps/web-0"), "%v", st.Blockers)
		require.True(t, hasBlocker(st, "web: allows no disruption"), "%v", st.Blockers)
	})
	t.Run("a budget that allows one does not block", func(t *testing.T) {
		h := newHarness(t)
		h.pdb("apps", "web", map[string]string{"app": "web"}, 1)
		require.True(t, h.plan().CanStart)
	})
	t.Run("more than one budget selects the pod", func(t *testing.T) {
		h := newHarness(t)
		h.pdb("apps", "web-a", map[string]string{"app": "web"}, 1)
		h.pdb("apps", "web-b", map[string]string{"app": "web"}, 1)
		st := h.plan()
		require.False(t, st.CanStart)
		require.True(t, hasBlocker(st, "apps/web-0"), "%v", st.Blockers)
		require.True(t, hasBlocker(st, "web-a, web-b"), "%v", st.Blockers)
	})
	t.Run("a stale or invalid budget", func(t *testing.T) {
		h := newHarness(t)
		h.pdb("apps", "web", map[string]string{"app": "web"}, 1)
		b, _ := h.k.PolicyV1().PodDisruptionBudgets("apps").Get(context.Background(), "web", metav1.GetOptions{})
		b.Generation = 2
		require.NoError(t, h.k.Tracker().Update(pdbGVR, b, "apps"))
		require.False(t, h.plan().CanStart)

		h = newHarness(t)
		h.pdb("apps", "web", map[string]string{"app": "web"}, 1)
		b, _ = h.k.PolicyV1().PodDisruptionBudgets("apps").Get(context.Background(), "web", metav1.GetOptions{})
		b.Spec.Selector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: "Bogus"}}}
		require.NoError(t, h.k.Tracker().Update(pdbGVR, b, "apps"))
		st := h.plan()
		require.False(t, st.CanStart)
		require.True(t, hasBlocker(st, "invalid"), "%v", st.Blockers)
	})
	t.Run("budgets that cannot be listed", func(t *testing.T) {
		h := newHarness(t)
		h.k.PrependReactor("list", "poddisruptionbudgets", func(ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewServiceUnavailable("etcd down")
		})
		_, err := h.exec(h.req(nodemaint.ActionStatus))
		require.Error(t, err)
	})
}

// Criterion 10.
func TestPlanNotesWhatIsUnavailableWhileTheNodeIsDown(t *testing.T) {
	h := newHarness(t)
	h.rookPod("rook-ceph-mds", "rook-ceph-mds-fs-a-x", map[string]string{"ceph_daemon_id": "fs-a", "rook_file_system": "fs"})
	h.rookPod("rook-ceph-rgw", "rook-ceph-rgw-store-a-x", map[string]string{"rook_object_store": "store"})
	h.workload("apps", "scratch-0", emptyDir())
	h.insp.facts.MDSOkToStop = map[string]nodemaint.Verdict{"fs-a": {OK: false}}
	h.insp.facts.MgrStandbys = 0
	st := h.plan()
	require.True(t, st.CanStart, "notes never block: %v", st.Blockers)
	notes := strings.Join(st.Notes, "\n")
	for _, want := range []string{"MDS fs-a", "Object store store", "active manager a", "emptyDir", "failover timeout"} {
		require.Contains(t, notes, want)
	}
	require.Equal(t, []string{"fs-a"}, h.insp.calls[0].MDS)

	// A second running gateway elsewhere, and a standby, remove those notes.
	h.rookPod("rook-ceph-rgw", "rook-ceph-rgw-store-b-x", map[string]string{"rook_object_store": "store"}, onNode("node-b"))
	h.insp.facts.MgrStandbys = 1
	notes = strings.Join(h.plan().Notes, "\n")
	require.NotContains(t, notes, "Object store")
	require.NotContains(t, notes, "active manager")
}

// Criterion 11: groups, staying pods, Rook's hold and a token that binds the
// node, the pods and controllers, the blockers and the notes.
func TestPlanListsPodsHoldAndABindingReviewToken(t *testing.T) {
	h := newHarness(t)
	h.daemonSetPod("kube-system", "proxy-x")
	h.pod("kube-system", "kubelet-static", static())
	h.pod("apps", "done-0", phase(corev1.PodSucceeded))
	h.workload("apps", "web-1", emptyDir())
	st := h.plan()
	require.True(t, st.CanStart, "%v", st.Blockers)
	require.Equal(t, nodemaint.PhaseStartable, st.Phase)
	require.Len(t, st.Groups, 4)
	require.Equal(t, nodemaint.GroupWorkloads, st.Groups[0].Group)
	require.Equal(t, []nodemaint.NamespacePods{{Namespace: "apps", Pods: 2, EmptyDir: 1}}, st.Groups[0].Namespaces)
	require.Equal(t, []int{1, 3, 4, 5}, []int{st.Groups[0].Group, st.Groups[1].Group, st.Groups[2].Group, st.Groups[3].Group})
	require.Equal(t, []nodemaint.PodRef{{Namespace: "kube-system", Name: "kubelet-static", Reason: "static pod"}, {Namespace: "kube-system", Name: "proxy-x", Reason: "DaemonSet pod"}}, st.Staying)
	require.Equal(t, &nodemaint.Hold{FailureDomain: nodeName, TimeoutMinutes: 30}, st.Hold)
	require.Equal(t, "node-uid", st.Node.UID)
	require.NotEmpty(t, st.ReviewToken)
	require.Equal(t, st.ReviewToken, h.plan().ReviewToken, "the token is stable while nothing changes")

	// Rook's own timeout setting is the hold's.
	h.setCluster([]string{"spec", "disruptionManagement", "osdMaintenanceTimeout"}, int64(45))
	require.Equal(t, 45, h.plan().Hold.TimeoutMinutes)
}

func TestReviewTokenBindsNodePodsControllersBlockersAndNotes(t *testing.T) {
	token := func(h *harness) string { return h.plan().ReviewToken }
	base := token(newHarness(t))
	changes := map[string]func(*harness){
		"another pod": func(h *harness) { h.workload("apps", "web-9") },
		"a pod replaced under the same name": func(h *harness) {
			require.NoError(t, h.k.Tracker().Delete(podsGVR, "apps", "web-0"))
			h.workload("apps", "web-0", func(p *corev1.Pod) { p.UID = "new-uid" })
		},
		"another controller": func(h *harness) {
			require.NoError(t, h.k.Tracker().Delete(podsGVR, "apps", "web-0"))
			h.workload("apps", "web-0", owner("Deployment", "other"))
		},
		"another node UID": func(h *harness) { h.updateNode(nodeName, func(n *corev1.Node) { n.UID = "replaced" }) },
		"a blocker":        func(h *harness) { h.insp.facts.Health = "HEALTH_ERR" },
		"a note":           func(h *harness) { h.insp.facts.Health, h.insp.facts.Checks = "HEALTH_WARN", []string{"OSDMAP_FLAGS"} },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			change(h)
			require.NotEqual(t, base, token(h))
		})
	}
}

func TestStartWithAnotherTokenIsRefusedBeforeAnyWrite(t *testing.T) {
	h := newHarness(t)
	p := h.plan()
	for name, token := range map[string]string{"another": "0000", "empty": ""} {
		t.Run(name, func(t *testing.T) {
			h.k.ClearActions()
			r := h.req(nodemaint.ActionStart)
			r.OperationId, r.ReviewToken, r.MaintenanceApproved = opID, token, true
			_, err := h.exec(r)
			require.Error(t, err)
			require.True(t, nodemaint.NotStarted(err))
			require.Empty(t, h.mutations())
		})
	}
	_ = p
}

// Criterion 12: every list is read in full, in pages of 500; a list that fails
// or passes its bound fails the plan.
func TestPlanReadsEveryPageAndFailsOnAListThatFailsOrOverflows(t *testing.T) {
	pagedPods := func(h *harness, total int, observed *[]int) {
		page := 0
		h.k.PrependReactor("list", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
			la := a.(ktesting.ListAction)
			if la.GetListRestrictions().Fields.String() != "spec.nodeName=node-a" && la.GetNamespace() != "" {
				return false, nil, nil
			}
			*observed = append(*observed, int(la.(ktesting.ListActionImpl).ListOptions.Limit))
			list := &corev1.PodList{}
			from := page * nodemaint.ListPageSize
			for i := from; i < min(from+nodemaint.ListPageSize, total); i++ {
				list.Items = append(list.Items, corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "kube-system", Name: fmt.Sprintf("ds-%d", i), UID: types.UID(fmt.Sprint(i)),
					OwnerReferences: []metav1.OwnerReference{{Kind: "DaemonSet", Name: "ds", Controller: ptr.To(true)}}}, Spec: corev1.PodSpec{NodeName: nodeName}})
			}
			page++
			if from+nodemaint.ListPageSize < total {
				list.Continue = fmt.Sprint(page)
			}
			return true, list, nil
		})
	}
	t.Run("in full", func(t *testing.T) {
		h := newBareHarness(t)
		h.addNode(nodeName, "node-uid", "boot")
		var limits []int
		pagedPods(h, 1200, &limits)
		st := h.plan()
		require.Len(t, st.Staying, 1200)
		require.Equal(t, []int{500, 500, 500}, limits)
	})
	t.Run("bound of 2000 pods", func(t *testing.T) {
		h := newBareHarness(t)
		h.addNode(nodeName, "node-uid", "boot")
		var limits []int
		pagedPods(h, 2001, &limits)
		_, err := h.exec(h.req(nodemaint.ActionStatus))
		require.ErrorContains(t, err, "bound")
		h = newBareHarness(t)
		h.addNode(nodeName, "node-uid", "boot")
		pagedPods(h, 2000, &limits)
		st, err := h.exec(h.req(nodemaint.ActionStatus))
		require.NoError(t, err)
		require.Len(t, st.Staying, 2000)
	})
	t.Run("a failing page", func(t *testing.T) {
		h := newHarness(t)
		calls := 0
		h.k.PrependReactor("list", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
			calls++
			if calls == 1 {
				return true, &corev1.PodList{ListMeta: metav1.ListMeta{Continue: "2"}}, nil
			}
			return true, nil, apierrors.NewTimeoutError("slow", 1)
		})
		_, err := h.exec(h.req(nodemaint.ActionStatus))
		require.Error(t, err)
	})
	t.Run("bound of 5000 budgets", func(t *testing.T) {
		h := newHarness(t)
		page := 0
		h.k.PrependReactor("list", "poddisruptionbudgets", func(ktesting.Action) (bool, runtime.Object, error) {
			list := &policyList{}
			list.Items = make([]policyItem, nodemaint.ListPageSize)
			page++
			if page <= 10 {
				list.Continue = fmt.Sprint(page)
			}
			return true, list.object(), nil
		})
		_, err := h.exec(h.req(nodemaint.ActionStatus))
		require.ErrorContains(t, err, "bound")
	})
}

var _ = v1.NodeMaintenanceRequest{}

// Criterion 44: Rook makes its OSD budgets, and holds noout, only for a cluster
// that declares a pool, a filesystem or an object store (lab 2026-11-11). A
// cluster whose namespace holds no OSD budget at all blocks the plan before any
// eviction; Rook's drain mode, which deletes the default budget and makes one
// per other failure domain, does not.
func TestPlanBlocksWhenTheClusterHasNoOSDBudgets(t *testing.T) {
	h := newHarness(t)
	require.True(t, h.plan().CanStart, "Rook's default OSD budget covers the node's OSD")

	require.NoError(t, h.k.Tracker().Delete(pdbGVR, clusterNS, "rook-ceph-osd"))
	st := h.plan()
	require.False(t, st.CanStart)
	require.True(t, hasBlocker(st, "No disruption budget covers the OSD pods rook/rook-ceph-osd-0-x"), "%v", st.Blockers)
	require.True(t, hasBlocker(st, "would not hold noout"), "%v", st.Blockers)

	// A budget of another namespace selecting the same labels does not count.
	h.pdb("apps", "osd-lookalike", map[string]string{"app": "rook-ceph-osd"}, 1)
	require.False(t, h.plan().CanStart)

	// Nor does a catch-all budget (an empty selector selects every pod of the
	// namespace): it is not Rook's, so Rook still made no OSD budget.
	h.pdb(clusterNS, "catch-all", map[string]string{}, 1)
	st = h.plan()
	require.False(t, st.CanStart)
	require.True(t, hasBlocker(st, "No disruption budget covers the OSD pods"), "%v", st.Blockers)
}

// Rook's drain mode (an OSD of the node down, placement groups not clean) has
// deleted the default budget and made one for the other failure domain only:
// no budget selects the node's own OSD pod, and the plan still starts.
func TestPlanStartsWhileRookDrainsTheNodesFailureDomain(t *testing.T) {
	h := newHarness(t)
	require.NoError(t, h.k.Tracker().Delete(pdbGVR, clusterNS, "rook-ceph-osd"))
	h.pdb(clusterNS, "rook-ceph-osd-host-node-b", map[string]string{"topology-location-host": "node-b"}, 0)
	h.insp.setOSD(0, false, true)
	st := h.plan()
	require.True(t, st.CanStart, "%v", st.Blockers)
}

// Criterion 10: the monitor note says what Rook's failover does while the
// node is down. On a three-node cluster no other node can take a replacement
// (lab trial 2026-12-10).
func TestPlanNotesWhetherRookCanReplaceTheNodesMonitor(t *testing.T) {
	threeNodes := func(t *testing.T) *harness {
		h := newHarness(t)
		h.addNode("node-b", "b-uid", "boot")
		h.addNode("node-c", "c-uid", "boot")
		h.rookPod("rook-ceph-mon", "rook-ceph-mon-b-x", map[string]string{"mon": "b"}, onNode("node-b"))
		h.rookPod("rook-ceph-mon", "rook-ceph-mon-c-x", map[string]string{"mon": "c"}, onNode("node-c"))
		return h
	}
	note := func(h *harness) string {
		st := h.plan()
		require.True(h.t, st.CanStart, "the note never blocks: %v", st.Blockers)
		for _, n := range st.Notes {
			if strings.Contains(n, "monitor a") {
				return n
			}
		}
		require.Fail(h.t, "no monitor note", "%v", st.Notes)
		return ""
	}
	t.Run("a three-node cluster has no node for a replacement", func(t *testing.T) {
		n := note(threeNodes(t))
		require.Contains(t, n, "Rook cannot replace monitor a while this node is down")
		require.Contains(t, n, "quorum runs 1 monitor(s) short until the node returns")
		require.Contains(t, n, "about every 20 minutes, twice its failover timeout")
	})
	t.Run("a fourth node free of a monitor can take it", func(t *testing.T) {
		h := threeNodes(t)
		h.addNode("node-d", "d-uid", "boot")
		require.Contains(t, note(h), "Rook replaces monitor a on another node once it has been out of quorum for about 20 minutes, twice its failover timeout of 10 minutes")
	})
	t.Run("a placement the note does not evaluate keeps the generic wording", func(t *testing.T) {
		h := threeNodes(t)
		h.addNode("node-d", "d-uid", "boot")
		h.setCluster([]string{"spec", "placement", "mon", "nodeAffinity"}, map[string]any{"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{}})
		require.Contains(t, note(h), "which nodes can was not read")
	})
	t.Run("the cluster's own failover timeout", func(t *testing.T) {
		h := threeNodes(t)
		h.addNode("node-d", "d-uid", "boot")
		h.setCluster([]string{"spec", "healthCheck", "daemonHealth", "mon", "timeout"}, "120s")
		require.Contains(t, note(h), "about 4 minutes, twice its failover timeout of 2 minutes")
	})
	unfit := map[string]func(*corev1.Node){
		"cordoned":  func(n *corev1.Node) { n.Spec.Unschedulable = true },
		"not Ready": func(n *corev1.Node) { n.Status.Conditions[0].Status = corev1.ConditionFalse },
		"tainted against the monitor": func(n *corev1.Node) {
			n.Spec.Taints = []corev1.Taint{{Key: "dedicated", Value: "db", Effect: corev1.TaintEffectNoSchedule}}
		},
	}
	for name, change := range unfit {
		t.Run("a fourth node that is "+name+" does not count", func(t *testing.T) {
			h := threeNodes(t)
			h.addNode("node-d", "d-uid", "boot")
			h.updateNode("node-d", change)
			require.Contains(t, note(h), "Rook cannot replace monitor a")
		})
	}
	t.Run("a taint the node's monitor tolerates counts", func(t *testing.T) {
		h := newHarness(t)
		require.NoError(t, h.k.Tracker().Delete(podsGVR, clusterNS, "rook-ceph-mon-a-x"))
		h.rookPod("rook-ceph-mon", "rook-ceph-mon-a-x", map[string]string{"mon": "a"}, func(p *corev1.Pod) {
			p.Spec.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "db", Effect: corev1.TaintEffectNoSchedule}}
		})
		h.addNode("node-d", "d-uid", "boot")
		h.updateNode("node-d", unfit["tainted against the monitor"])
		require.Contains(t, note(h), "Rook replaces monitor a on another node")
	})
	t.Run("a cluster that allows several monitors per node", func(t *testing.T) {
		h := threeNodes(t)
		h.setCluster([]string{"spec", "mon", "allowMultiplePerNode"}, true)
		require.Contains(t, note(h), "Rook replaces monitor a on another node")
	})
	t.Run("a cluster whose monitor failover is disabled", func(t *testing.T) {
		h := threeNodes(t)
		h.setCluster([]string{"spec", "healthCheck", "daemonHealth", "mon", "disabled"}, true)
		require.Contains(t, note(h), "Rook's monitor failover is disabled for this cluster, so monitor a stays out of quorum until the node returns")
	})
	t.Run("monitors that cannot be listed", func(t *testing.T) {
		h := threeNodes(t)
		h.k.PrependReactor("list", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
			if a.(ktesting.ListAction).GetListRestrictions().Labels.String() == "app=rook-ceph-mon" {
				return true, nil, apierrors.NewServiceUnavailable("etcd down")
			}
			return false, nil, nil
		})
		require.Contains(t, note(h), "which nodes can was not read")
	})
}

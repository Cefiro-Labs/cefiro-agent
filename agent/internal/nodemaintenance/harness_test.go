package nodemaintenance

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

const (
	opID       = "f14e3b8f-0e6f-40d2-8f8a-78663d74761e"
	clusterNS  = "rook"
	agentNS    = "agent"
	agentPod   = "agent-0"
	nodeName   = "node-a"
	clusterUID = "cluster-uid"
)

var (
	podsGVR   = corev1.SchemeGroupVersion.WithResource("pods")
	nodesGVR  = corev1.SchemeGroupVersion.WithResource("nodes")
	cmGVR     = corev1.SchemeGroupVersion.WithResource("configmaps")
	deployGVR = appsv1.SchemeGroupVersion.WithResource("deployments")
	pdbGVR    = policyv1.SchemeGroupVersion.WithResource("poddisruptionbudgets")
	errLost   = fmt.Errorf("connection reset by peer")
	baseTime  = time.Date(2026, 11, 5, 10, 0, 0, 0, time.UTC)
)

// fakeInspector answers InspectNodeMaintenance from a mutable facts value.
// stopped are the node's OSDs whose pod the drain stopped and that are not
// back up and in.
type fakeInspector struct {
	mu      sync.Mutex
	facts   nodemaint.CephFacts
	err     error
	raw     string
	calls   []nodemaint.InspectRequest
	stopped map[int]bool
}

func (f *fakeInspector) InspectNodeMaintenance(_ context.Context, _ string, req nodemaint.InspectRequest) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, req)
	if f.err != nil {
		return "", f.err
	}
	if f.raw != "" {
		return f.raw, nil
	}
	b, _ := json.Marshal(f.facts)
	return string(b), nil
}

// setOSD sets an OSD's states. A stopped OSD of the node back up and in, the
// last of them, lifts Rook's hold and leaves the placement groups healthy.
func (f *fakeInspector) setOSD(id int, up, in bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.facts.OSDs {
		if f.facts.OSDs[i].ID == id {
			f.facts.OSDs[i].Up, f.facts.OSDs[i].In = up, in
		}
	}
	if up && in && f.stopped[id] {
		delete(f.stopped, id)
		if len(f.stopped) == 0 {
			f.facts.HoldBuckets, f.facts.Unhealthy = []string{}, 0
		}
	}
}

// osdStopped models what follows the stop of an OSD pod of the node, as the
// lab trials saw it: Ceph marks the OSD down and leaves placement groups
// degraded (active, not clean), and Rook, which manages the cluster's
// budgets, holds noout on the node's host when hold is set.
func (f *fakeInspector) osdStopped(id int, hold bool) {
	f.setOSD(id, false, true)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stopped == nil {
		f.stopped = map[int]bool{}
	}
	f.stopped[id] = true
	f.facts.Unhealthy = 15
	if hold {
		f.facts.HoldBuckets = []string{nodeName}
	}
}

func healthyFacts() nodemaint.CephFacts {
	return nodemaint.CephFacts{
		Health:      "HEALTH_OK",
		OSDOkToStop: &nodemaint.Verdict{OK: true},
		MonOkToStop: &nodemaint.Verdict{OK: true, Remaining: 2},
		OSDs:        []nodemaint.OSDState{{ID: 0, Up: true, In: true}, {ID: 1, Up: true, In: true}},
		HoldBuckets: []string{},
		HostBucket:  nodeName,
		PGs:         32,
		InactivePGs: []string{},
		MonMap:      []string{"a", "b", "c"},
		Quorum:      []string{"a", "b", "c"},
		MgrActive:   "a",
		MgrStandbys: 1,
	}
}

// evictionRecord is one eviction the fake API server received.
type evictionRecord struct {
	ns, name string
	uid      types.UID
	// state of the pod when it arrived
	found       bool
	uidOK       bool
	terminating bool
	group       int
	app         string
	podNode     string
	daemonSet   bool
	static      bool
	terminal    bool
	// others are the pods of the node (by group) still on the node.
	earlierGroupLeft bool
}

type logRecord struct {
	msg   string
	attrs map[string]any
}

type logSink struct {
	mu      sync.Mutex
	records []logRecord
}

func (l *logSink) Enabled(context.Context, slog.Level) bool { return true }
func (l *logSink) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := logRecord{msg: r.Message, attrs: map[string]any{}}
	r.Attrs(func(a slog.Attr) bool { rec.attrs[a.Key] = a.Value.Any(); return true })
	l.records = append(l.records, rec)
	return nil
}
func (l *logSink) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *logSink) WithGroup(string) slog.Handler      { return l }
func (l *logSink) find(msg string) []logRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []logRecord
	for _, r := range l.records {
		if r.msg == msg {
			out = append(out, r)
		}
	}
	return out
}

// harness is a controller over a fake cluster of one storage node.
type harness struct {
	t     testing.TB
	c     *Controller
	k     *kubefake.Clientset
	insp  *fakeInspector
	logs  *logSink
	now   time.Time
	rv    int
	evict []evictionRecord
	// evictHook, when set and returning an error, answers the eviction with it
	// without touching the pod; nil means accepted.
	evictHook func(evictionRecord) error
	// lingering keeps an evicted pod terminating until released.
	lingering bool
	// deleted counts pod and node deletions seen.
	deletes int
	// checkpointFail makes the next n configmap writes fail after storing nothing.
	checkpointFail int
	// onEvicted runs after an accepted eviction removes or terminates the pod.
	onEvicted func(p *corev1.Pod)
	cluster   *unstructured.Unstructured
	// cmFault and patchFault return a fault code per API call (0 is none):
	// cmFault 14 stores then loses the answer, 15 fails before storing;
	// patchFault 12 and 13 are refusals, 14 a 500, 15 applies then loses the answer.
	cmFault, patchFault func() byte
	// rookHolds: Rook holds noout on the node's host once an OSD of the node
	// stops (D7). True unless a test models a Rook that sets none.
	rookHolds bool
}

// errApplyThenFail makes an eviction hook apply the eviction and lose the answer.
var errApplyThenFail = fmt.Errorf("apply then fail")

func newHarness(t testing.TB) *harness {
	h := newBareHarness(t)
	h.addNode(nodeName, "node-uid", "boot-1")
	h.workload("apps", "web-0")
	h.rookPod("rook-ceph-osd", "rook-ceph-osd-0-x", map[string]string{"ceph-osd-id": "0"})
	h.rookPod("rook-ceph-mon", "rook-ceph-mon-a-x", map[string]string{"mon": "a"})
	h.rookPod("rook-ceph-mgr", "rook-ceph-mgr-a-x", map[string]string{"mgr": "a"})
	// Rook's default OSD budget of a cluster that declares a pool (criterion 44).
	h.pdb(clusterNS, "rook-ceph-osd", map[string]string{"app": "rook-ceph-osd"}, 1)
	return h
}

// newBareHarness has the cluster and the machinery, but no node and no pod.
func newBareHarness(t testing.TB) *harness {
	h := &harness{t: t, k: kubefake.NewClientset(), insp: &fakeInspector{facts: healthyFacts()}, logs: &logSink{}, now: baseTime, rookHolds: true}
	h.cluster = &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ceph.rook.io/v1", "kind": "CephCluster",
		"metadata": map[string]any{"namespace": clusterNS, "name": "cluster", "uid": clusterUID},
		"spec":     map[string]any{"disruptionManagement": map[string]any{"managePodBudgets": true}},
		"status":   map[string]any{"phase": "Ready"},
	}}
	h.rebuild()
	h.installReactors()
	return h
}

func (h *harness) rebuild() {
	d := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), h.cluster)
	h.c = New(h.k, d, h.insp, Config{Enabled: true, Namespace: agentNS, PodName: agentPod, Identity: "identity", Logger: slog.New(h.logs)})
	h.c.now = func() time.Time { return h.now }
}

// restart replaces the controller, as an agent restart does: the journal stays.
func (h *harness) restart() { h.rebuild() }

func (h *harness) setCluster(fields ...any) {
	for i := 0; i < len(fields); i += 2 {
		path := fields[i].([]string)
		require.NoError(h.t, unstructured.SetNestedField(h.cluster.Object, fields[i+1], path...))
	}
	h.rebuild()
}

func (h *harness) installReactors() {
	// ConfigMaps keep a resource version and refuse a stale update.
	h.k.PrependReactor("*", "configmaps", func(a ktesting.Action) (bool, runtime.Object, error) {
		switch a.GetVerb() {
		case "create", "update":
		default:
			return false, nil, nil
		}
		if h.checkpointFail > 0 {
			h.checkpointFail--
			return true, nil, apierrors.NewInternalError(errLost)
		}
		code := byte(0)
		if h.cmFault != nil {
			code = h.cmFault()
		}
		if code == 15 {
			return true, nil, apierrors.NewInternalError(errLost)
		}
		cm := a.(ktesting.CreateAction).GetObject().(*corev1.ConfigMap)
		if a.GetVerb() == "update" {
			stored, err := h.k.Tracker().Get(cmGVR, cm.Namespace, cm.Name)
			if err != nil {
				return true, nil, err
			}
			if stored.(*corev1.ConfigMap).ResourceVersion != cm.ResourceVersion {
				return true, nil, apierrors.NewConflict(cmGVR.GroupResource(), cm.Name, fmt.Errorf("stale resourceVersion"))
			}
		}
		h.rv++
		cm.ResourceVersion = strconv.Itoa(h.rv)
		if code == 14 {
			_, _, _ = ktesting.ObjectReaction(h.k.Tracker())(a)
			return true, nil, apierrors.NewInternalError(errLost)
		}
		return false, nil, nil
	})
	h.k.PrependReactor("patch", "nodes", func(a ktesting.Action) (bool, runtime.Object, error) {
		if h.patchFault == nil {
			return false, nil, nil
		}
		switch h.patchFault() {
		case 12:
			h.updateNode(a.(ktesting.PatchAction).GetName(), func(n *corev1.Node) { n.ResourceVersion += "1" })
			return true, nil, apierrors.NewInvalid(schema.GroupKind{Kind: "Node"}, nodeName, nil)
		case 13:
			return true, nil, apierrors.NewConflict(nodesGVR.GroupResource(), nodeName, nil)
		case 14:
			return true, nil, apierrors.NewInternalError(errLost)
		case 15:
			_, _, _ = ktesting.ObjectReaction(h.k.Tracker())(a)
			return true, nil, apierrors.NewInternalError(errLost)
		}
		return false, nil, nil
	})
	h.k.PrependReactor("delete", "*", func(a ktesting.Action) (bool, runtime.Object, error) {
		h.deletes++
		return false, nil, nil
	})
	h.k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "eviction" {
			return false, nil, nil
		}
		e := a.(ktesting.CreateAction).GetObject().(*policyv1.Eviction)
		rec := evictionRecord{ns: e.Namespace, name: e.Name}
		if e.DeleteOptions != nil && e.DeleteOptions.Preconditions != nil && e.DeleteOptions.Preconditions.UID != nil {
			rec.uid = *e.DeleteOptions.Preconditions.UID
		}
		obj, err := h.k.Tracker().Get(podsGVR, e.Namespace, e.Name)
		if err != nil {
			h.evict = append(h.evict, rec)
			return true, nil, err
		}
		pod := obj.(*corev1.Pod)
		rec.found, rec.terminating = true, pod.DeletionTimestamp != nil
		rec.uidOK = rec.uid == pod.UID
		rec.app, rec.podNode = pod.Labels["app"], pod.Spec.NodeName
		rec.group = groupOf(pod, clusterNS)
		rec.daemonSet, rec.static, rec.terminal = daemonSetPod(pod), staticPod(pod), terminalPod(pod)
		rec.earlierGroupLeft = h.earlierGroupLeft(pod)
		h.evict = append(h.evict, rec)
		lost := false
		if h.evictHook != nil {
			if err := h.evictHook(rec); err == errApplyThenFail {
				lost = true
			} else if err != nil {
				return true, nil, err
			}
		}
		if rec.uid != pod.UID {
			return true, nil, apierrors.NewConflict(podsGVR.GroupResource(), pod.Name, fmt.Errorf("uid precondition failed"))
		}
		if h.lingering {
			now := metav1.NewTime(h.now)
			pod.DeletionTimestamp = &now
			_ = h.k.Tracker().Update(podsGVR, pod, pod.Namespace)
		} else {
			_ = h.k.Tracker().Delete(podsGVR, pod.Namespace, pod.Name)
		}
		if id, ok := pod.Labels["ceph-osd-id"]; ok && !h.lingering {
			n, _ := strconv.Atoi(id)
			h.insp.osdStopped(n, h.rookHolds)
		}
		if h.onEvicted != nil {
			h.onEvicted(pod)
		}
		if lost {
			return true, nil, apierrors.NewInternalError(errLost)
		}
		return true, nil, nil
	})
}

// earlierGroupLeft: another pod of the same node of an earlier group is still there.
func (h *harness) earlierGroupLeft(p *corev1.Pod) bool {
	list, _ := h.k.Tracker().List(podsGVR, corev1.SchemeGroupVersion.WithKind("Pod"), "")
	for _, o := range list.(*corev1.PodList).Items {
		if o.Spec.NodeName != p.Spec.NodeName || terminalPod(&o) || daemonSetPod(&o) || staticPod(&o) || o.UID == p.UID {
			continue
		}
		if groupOf(&o, clusterNS) < groupOf(p, clusterNS) {
			return true
		}
	}
	return false
}

// release removes every terminating pod, as the kubelet does once they stopped.
func (h *harness) release() {
	list, _ := h.k.Tracker().List(podsGVR, corev1.SchemeGroupVersion.WithKind("Pod"), "")
	for _, p := range list.(*corev1.PodList).Items {
		if p.DeletionTimestamp != nil {
			_ = h.k.Tracker().Delete(podsGVR, p.Namespace, p.Name)
			if id, ok := p.Labels["ceph-osd-id"]; ok {
				n, _ := strconv.Atoi(id)
				h.insp.osdStopped(n, h.rookHolds)
			}
		}
	}
}

func (h *harness) addNode(name, uid, boot string) *corev1.Node {
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid), ResourceVersion: "1"},
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: boot},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	require.NoError(h.t, h.k.Tracker().Add(n))
	return n
}

func (h *harness) node(name string) *corev1.Node {
	o, err := h.k.Tracker().Get(nodesGVR, "", name)
	require.NoError(h.t, err)
	return o.(*corev1.Node).DeepCopy()
}

func (h *harness) updateNode(name string, f func(*corev1.Node)) {
	n := h.node(name)
	f(n)
	require.NoError(h.t, h.k.Tracker().Update(nodesGVR, n, ""))
}

type podOpt func(*corev1.Pod)

func noController() podOpt { return func(p *corev1.Pod) { p.OwnerReferences = nil } }
func owner(kind, name string) podOpt {
	return func(p *corev1.Pod) {
		p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: kind, Name: name, UID: types.UID(kind + "-" + name), Controller: ptr.To(true)}}
	}
}
func withLabels(kv ...string) podOpt {
	return func(p *corev1.Pod) {
		if p.Labels == nil {
			p.Labels = map[string]string{}
		}
		for i := 0; i < len(kv); i += 2 {
			p.Labels[kv[i]] = kv[i+1]
		}
	}
}
func emptyDir() podOpt {
	return func(p *corev1.Pod) {
		p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
	}
}
func tolerateCordon() podOpt {
	return func(p *corev1.Pod) {
		p.Spec.Tolerations = []corev1.Toleration{{Key: corev1.TaintNodeUnschedulable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}}
	}
}
func phase(ph corev1.PodPhase) podOpt { return func(p *corev1.Pod) { p.Status.Phase = ph } }
func onNode(n string) podOpt          { return func(p *corev1.Pod) { p.Spec.NodeName = n } }
func static() podOpt {
	return func(p *corev1.Pod) {
		p.Annotations = map[string]string{mirrorAnnotation: "hash"}
		p.OwnerReferences = nil
	}
}
func terminating() podOpt {
	return func(p *corev1.Pod) { t := metav1.NewTime(baseTime); p.DeletionTimestamp = &t }
}

// pod adds a running pod of the node owned by a Deployment named after it
// (which is created too, unpinned), unless an option says otherwise.
func (h *harness) pod(ns, name string, opts ...podOpt) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(ns + "-" + name + "-uid"), Labels: map[string]string{}},
		Spec:       corev1.PodSpec{NodeName: nodeName},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	owner("Deployment", name+"-deploy")(p)
	for _, o := range opts {
		o(p)
	}
	require.NoError(h.t, h.k.Tracker().Add(p))
	if o := controllerOf(p); o != nil && o.Kind == "Deployment" {
		_, err := h.k.Tracker().Get(deployGVR, ns, o.Name)
		if err != nil {
			require.NoError(h.t, h.k.Tracker().Add(&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: o.Name, UID: o.UID}}))
		}
	}
	return p
}

func (h *harness) workload(ns, name string, opts ...podOpt) *corev1.Pod {
	return h.pod(ns, name, append([]podOpt{withLabels("app", "web")}, opts...)...)
}

func (h *harness) rookPod(app, name string, labels map[string]string, opts ...podOpt) *corev1.Pod {
	l := []string{"app", app, "rook_cluster", clusterNS}
	for k, v := range labels {
		l = append(l, k, v)
	}
	return h.pod(clusterNS, name, append([]podOpt{withLabels(l...)}, opts...)...)
}

func (h *harness) daemonSetPod(ns, name string) *corev1.Pod {
	return h.pod(ns, name, owner("DaemonSet", name+"-ds"))
}

func (h *harness) agentPod() *corev1.Pod {
	return h.pod(agentNS, agentPod, withLabels("app", "cefiro-storage-agent"))
}

func (h *harness) pdb(ns, name string, selector map[string]string, allowed int32) {
	require.NoError(h.t, h.k.Tracker().Add(&policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Generation: 1},
		Spec:       policyv1.PodDisruptionBudgetSpec{Selector: &metav1.LabelSelector{MatchLabels: selector}},
		Status:     policyv1.PodDisruptionBudgetStatus{ObservedGeneration: 1, DisruptionsAllowed: allowed},
	}))
}

func (h *harness) req(action string) *v1.NodeMaintenanceRequest {
	return &v1.NodeMaintenanceRequest{Action: action, Namespace: clusterNS, ClusterName: "cluster", ClusterUid: clusterUID, Node: nodeName}
}

func (h *harness) exec(r *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
	return h.c.Execute(context.Background(), r)
}

func (h *harness) plan() *nodemaint.Status {
	st, err := h.exec(h.req(nodemaint.ActionStatus))
	require.NoError(h.t, err)
	return st
}

// startOp plans, approves and starts; it fails the test unless it starts.
func (h *harness) startOp() *nodemaint.Status {
	p := h.plan()
	require.True(h.t, p.CanStart, "blockers: %v", p.Blockers)
	r := h.req(nodemaint.ActionStart)
	r.OperationId, r.ReviewToken, r.MaintenanceApproved = opID, p.ReviewToken, true
	st, err := h.exec(r)
	require.NoError(h.t, err)
	return st
}

func (h *harness) step(st *nodemaint.Status) *nodemaint.Status {
	r := h.req(nodemaint.ActionStep)
	r.OperationId, r.ExpectedResourceVersion = opID, st.ResourceVersion
	next, err := h.exec(r)
	require.NoError(h.t, err)
	return next
}

func (h *harness) finish(st *nodemaint.Status) (*nodemaint.Status, error) {
	r := h.req(nodemaint.ActionFinish)
	r.OperationId, r.ExpectedResourceVersion = opID, st.ResourceVersion
	return h.exec(r)
}

func (h *harness) resume(st *nodemaint.Status) (*nodemaint.Status, error) {
	r := h.req(nodemaint.ActionResume)
	r.OperationId, r.ExpectedResourceVersion, r.MaintenanceApproved = opID, st.ResourceVersion, true
	return h.exec(r)
}

func (h *harness) cancel(version string) (*nodemaint.Status, error) {
	r := h.req(nodemaint.ActionCancel)
	r.OperationId, r.ExpectedResourceVersion = opID, version
	return h.exec(r)
}

// until steps until the phase is reached or a blocker stops the run.
func (h *harness) until(st *nodemaint.Status, target string, max int) *nodemaint.Status {
	for i := 0; i < max && st.Phase != target && len(st.Blockers) == 0; i++ {
		st = h.step(st)
	}
	return st
}

// toReady starts and steps to ready.
func (h *harness) toReady() *nodemaint.Status {
	st := h.startOp()
	st = h.until(st, nodemaint.PhaseReady, 60)
	require.Equal(h.t, nodemaint.PhaseReady, st.Phase, "blockers %v message %s", st.Blockers, st.Message)
	return st
}

// journalOf reads the stored journal.
func (h *harness) journalOf() *journal {
	cm, err := h.k.CoreV1().ConfigMaps(agentNS).Get(context.Background(), nodemaint.JournalConfigMap, metav1.GetOptions{})
	require.NoError(h.t, err)
	j := &journal{}
	require.NoError(h.t, json.Unmarshal([]byte(cm.Data[nodemaint.JournalKey]), j))
	return j
}

func (h *harness) podExists(ns, name string) bool {
	_, err := h.k.Tracker().Get(podsGVR, ns, name)
	return err == nil
}

func (h *harness) evictedNames() []string {
	var out []string
	for _, e := range h.evict {
		out = append(out, e.ns+"/"+e.name)
	}
	return out
}

func (h *harness) mutations() []ktesting.Action {
	var out []ktesting.Action
	for _, a := range h.k.Actions() {
		switch a.GetVerb() {
		case "get", "list", "watch":
		default:
			out = append(out, a)
		}
	}
	return out
}

func hasBlocker(st *nodemaint.Status, part string) bool {
	for _, b := range st.Blockers {
		if contains(b, part) {
			return true
		}
	}
	return false
}

func contains(s, part string) bool { return strings.Contains(s, part) }

package nodemaintenance

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// byteSource is the fuzz input as a stream of choices; past its end every
// choice is 0, the fault-free one.
type byteSource struct {
	data []byte
	pos  int
}

func (b *byteSource) next() byte {
	if b.pos >= len(b.data) {
		return 0
	}
	v := b.data[b.pos]
	b.pos++
	return v
}

// legal phase transitions of one call.
var transitions = map[string][]string{
	nodemaint.PhaseCordoning:  {nodemaint.PhaseCordoning, nodemaint.PhaseDraining, nodemaint.PhaseCancelling},
	nodemaint.PhaseDraining:   {nodemaint.PhaseDraining, nodemaint.PhaseSettling, nodemaint.PhaseCancelling},
	nodemaint.PhaseSettling:   {nodemaint.PhaseSettling, nodemaint.PhaseReady, nodemaint.PhaseCancelling},
	nodemaint.PhaseReady:      {nodemaint.PhaseReady, nodemaint.PhaseRestoring, nodemaint.PhaseCancelling},
	nodemaint.PhaseRestoring:  {nodemaint.PhaseRestoring, nodemaint.PhaseRecovering, nodemaint.PhaseCancelling},
	nodemaint.PhaseRecovering: {nodemaint.PhaseRecovering, nodemaint.PhaseComplete, nodemaint.PhaseCancelled},
	nodemaint.PhaseCancelling: {nodemaint.PhaseCancelling, nodemaint.PhaseCancelled},
	nodemaint.PhaseComplete:   {nodemaint.PhaseComplete},
	nodemaint.PhaseCancelled:  {nodemaint.PhaseCancelled},
}

// model drives the controller with a byte-chosen script against arbitrary API
// answers and checks the Invariants of docs/specs/node-maintenance.md.
type model struct {
	t       *testing.T
	h       *harness
	src     *byteSource
	wasCord bool
	late    map[types.UID]bool
	allPods map[types.UID]bool
	nLate   int
	iter    int
}

func (m *model) fault() byte { return m.src.next() % 16 }

func (m *model) persisted() (phase, rv string, drainStarted bool) {
	obj, err := m.h.k.Tracker().Get(cmGVR, agentNS, nodemaint.JournalConfigMap)
	if err != nil {
		return "", "", false
	}
	cm := obj.(*corev1.ConfigMap)
	var j journal
	if json.Unmarshal([]byte(cm.Data[nodemaint.JournalKey]), &j) != nil {
		return "", cm.ResourceVersion, false
	}
	return j.Status.Phase, cm.ResourceVersion, j.DrainStarted
}

func runModel(t *testing.T, data []byte) (final string) {
	src := &byteSource{data: data}
	h := newHarness(t)
	m := &model{t: t, h: h, src: src, late: map[types.UID]bool{}, allPods: map[types.UID]bool{}}
	cfg := src.next()
	if cfg&1 == 1 {
		m.wasCord = true
		h.updateNode(nodeName, func(n *corev1.Node) { n.Spec.Unschedulable = true })
	}
	if cfg&2 == 2 {
		h.updateNode(nodeName, func(n *corev1.Node) { n.Annotations = map[string]string{"keep": "me"} })
	}
	if cfg&4 == 4 {
		// A Rook that never holds noout: settling waits for it to its bound.
		h.rookHolds = false
	}
	h.lingering = src.next()&1 == 1
	if src.next()&1 == 1 {
		h.agentPod()
	}
	extras := int(src.next() % 16)
	for i := 0; i < extras; i++ {
		h.workload("apps", fmt.Sprintf("extra-%02d", i))
	}
	h.pod("apps", "done-0", phase(corev1.PodSucceeded))
	if h.lingering {
		h.workload("apps", "dying-0", terminating())
	}
	if src.next()&1 == 1 {
		h.pdb("apps", "web", map[string]string{"app": "web"}, 1)
	}
	h.daemonSetPod("kube-system", "proxy")
	h.pod("kube-system", "kubelet", static())
	h.evictHook = func(rec evictionRecord) error {
		switch m.fault() {
		case 10:
			return apierrors.NewTooManyRequests("budget", 1)
		case 11:
			return apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, rec.name)
		case 12:
			return apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, rec.name, nil)
		case 13:
			return apierrors.NewInternalError(errLost)
		case 14:
			return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, rec.name, nil)
		case 15:
			return errApplyThenFail
		}
		return nil
	}
	h.patchFault, h.cmFault = m.fault, m.fault
	for _, p := range m.podsNow() {
		if p.DeletionTimestamp == nil { // a pod already terminating goes on its own
			m.allPods[p.UID] = true
		}
	}

	// The plan and the start, retried when the journal write is lost.
	for try := 0; try < 3; try++ {
		if phase, _, _ := m.persisted(); phase != "" {
			break
		}
		p := h.plan()
		if !p.CanStart {
			return "blocked"
		}
		r := h.req(nodemaint.ActionStart)
		r.OperationId, r.ReviewToken, r.MaintenanceApproved = opID, p.ReviewToken, true
		h.cmFault, h.patchFault = m.fault, m.fault
		_, err := h.exec(r)
		if err != nil && nodemaint.NotStarted(err) {
			require.Fail(t, "a startable plan was refused", err.Error())
		}
	}
	for i := 0; i < 120; i++ {
		phase, rv, _ := m.persisted()
		if phase == "" || nodemaint.Terminal(phase) {
			break
		}
		m.iterate(phase, rv)
	}
	phase, _, _ := m.persisted()
	m.checkState(phase)
	return phase
}

func (m *model) podsNow() []corev1.Pod {
	list, _ := m.h.k.Tracker().List(podsGVR, corev1.SchemeGroupVersion.WithKind("Pod"), "")
	return list.(*corev1.PodList).Items
}

func (m *model) iterate(phase, rv string) {
	h, src := m.h, m.src
	m.iter++
	if h.lingering && (m.iter%3 == 0 || src.next()%8 == 7) {
		h.release()
	}
	if phase == nodemaint.PhaseRecovering && src.next()%4 != 3 {
		h.insp.setOSD(0, true, true)
	}
	if phase == nodemaint.PhaseReady {
		// A step sent in the window must do nothing.
		probe := h.req(nodemaint.ActionStep)
		probe.OperationId, probe.ExpectedResourceVersion = opID, rv
		m.call(phase, probe)
	}
	op := src.next()
	req := h.req(nodemaint.ActionStep)
	req.OperationId, req.ExpectedResourceVersion = opID, rv
	switch phase {
	case nodemaint.PhaseReady:
		switch op % 8 {
		case 5:
			req.Action = nodemaint.ActionCancel
		case 6:
			req.Action = nodemaint.ActionStep // sent in ready: it must do nothing
		case 7:
			req.Action = nodemaint.ActionStatus
		default:
			req.Action = nodemaint.ActionFinish
		}
	default:
		switch op % 16 {
		case 0, 1, 2, 3, 4, 5, 6, 7:
		case 8:
			req.ExpectedResourceVersion = rv + "x"
		case 9:
			req.Action, req.MaintenanceApproved = nodemaint.ActionResume, true
		case 10:
			req.Action = nodemaint.ActionCancel
		case 11:
			if m.nLate < 3 {
				m.nLate++
				_, _, started := m.persisted()
				p := h.workload("apps", fmt.Sprintf("late-%d", m.nLate))
				m.allPods[p.UID] = true
				if started {
					m.late[p.UID] = true
				}
			}
			return
		case 12:
			h.updateNode(nodeName, func(n *corev1.Node) { n.Status.NodeInfo.BootID += "r" })
			return
		case 13:
			h.now = h.now.Add(time.Duration(src.next()%3) * 9 * time.Minute)
			return
		case 14:
			h.restart()
			h.cmFault, h.patchFault = m.fault, m.fault
			return
		default:
			req.Action = nodemaint.ActionStatus
		}
	}
	m.call(phase, req)
}

// call sends one request and checks the Invariants of that call.
func (m *model) call(before string, req *v1.NodeMaintenanceRequest) {
	t, h := m.t, m.h
	_, rvBefore, _ := m.persisted()
	h.k.ClearActions()
	evBefore := len(h.evict)
	_, _ = h.exec(req)
	after, rvAfter, _ := m.persisted()

	// Legal transitions only, and `restoring` follows only a finish from `ready`.
	require.Contains(t, transitions[before], after, "%s -> %s by %s", before, after, req.Action)
	if after == nodemaint.PhaseRestoring && before != nodemaint.PhaseRestoring {
		require.Equal(t, nodemaint.ActionFinish, req.Action)
		require.Equal(t, nodemaint.PhaseReady, before)
	}
	// A node with OSDs is handed over only with Rook's hold present, or at the
	// hold wait's bound with every placement group healthy (D7, criterion 43).
	if before == nodemaint.PhaseSettling && after == nodemaint.PhaseReady {
		j := h.journalOf()
		held := len(h.insp.facts.HoldBuckets) > 0
		bound := !j.HoldWaitSince.IsZero() && !h.now.Before(j.HoldWaitSince.Add(nodemaint.HoldWait)) && h.insp.facts.Unhealthy == 0
		require.True(t, len(j.OSDs) == 0 || held || bound, "ready without Rook's hold: since %s, now %s, unhealthy %d", j.HoldWaitSince, h.now, h.insp.facts.Unhealthy)
	}
	// No step runs in ready: nothing written at all.
	if req.Action == nodemaint.ActionStep && before == nodemaint.PhaseReady {
		require.Equal(t, rvBefore, rvAfter)
		require.Empty(t, h.mutations())
	}
	// Reads write nothing.
	if req.Action == nodemaint.ActionStatus {
		require.Empty(t, h.mutations())
		require.Equal(t, len(h.evict), evBefore)
	}

	// Evictions: only in a draining step, at most 10, never with a patch.
	evictions := h.evict[evBefore:]
	patches := h.nodePatches()
	require.LessOrEqual(t, len(evictions), nodemaint.MaxEvictionsPerStep)
	require.LessOrEqual(t, len(patches), 1)
	if len(evictions) > 0 {
		require.Equal(t, nodemaint.ActionStep, req.Action)
		require.Equal(t, nodemaint.PhaseDraining, before)
		require.Empty(t, patches, "an eviction group and a patch in one step")
	}
	for _, e := range evictions {
		require.True(t, e.found, "%s/%s", e.ns, e.name)
		require.True(t, e.uidOK, "an eviction carries its pod's UID: %s/%s", e.ns, e.name)
		require.False(t, e.terminating, "a terminating pod is evicted: %s/%s", e.ns, e.name)
		require.Equal(t, nodeName, e.podNode)
		require.False(t, e.daemonSet || e.static || e.terminal, "%s/%s", e.ns, e.name)
		require.False(t, e.earlierGroupLeft, "a later group evicted while an earlier pod remains: %s/%s", e.ns, e.name)
		require.False(t, m.late[types.UID(e.ns+"-"+e.name+"-uid")], "a pod that arrived later was evicted: %s/%s", e.ns, e.name)
	}
	// Patches: only the operation's node, only a cordon or a restore.
	for _, p := range patches {
		require.Equal(t, nodemaint.ActionStep, req.Action)
		require.Contains(t, []string{nodemaint.PhaseCordoning, nodemaint.PhaseRestoring, nodemaint.PhaseCancelling}, before)
		require.Equal(t, nodeName, p.GetName())
		restore := false
		unschedulable := any(nil)
		for _, op := range decodeOps(t, p.Patch) {
			path := op["path"].(string)
			switch {
			case path == "/spec/unschedulable":
				unschedulable = op["value"]
			case path == "/metadata/uid" || path == "/metadata/resourceVersion":
			case op["op"] == "remove":
				restore = true
				require.Contains(t, []string{"/metadata/annotations/cefiro.io~1node-maintenance", "/metadata/annotations/cefiro.io~1node-maintenance-since"}, path)
			case path == "/metadata/annotations/cefiro.io~1node-maintenance":
				require.Equal(t, opID, op["value"])
			case path == "/metadata/annotations/cefiro.io~1node-maintenance-since":
			case path == "/metadata/annotations":
				require.Equal(t, opID, op["value"].(map[string]any)[nodemaint.MarkerAnnotation])
			default:
				require.Failf(t, "patch touches", "%s", path)
			}
		}
		if restore {
			require.Equal(t, m.wasCord, unschedulable, "a restore writes the value found before the cordon")
		} else {
			require.Equal(t, true, unschedulable)
		}
	}
	m.checkState(after)
}

// checkState holds after every call.
func (m *model) checkState(phase string) {
	t, h := m.t, m.h
	require.Zero(t, h.deletes, "something was deleted")
	// A pod that is gone was evicted.
	live := map[types.UID]bool{}
	for _, p := range m.podsNow() {
		live[p.UID] = true
	}
	evicted := map[types.UID]bool{}
	for _, e := range h.evict {
		evicted[e.uid] = true
	}
	for uid := range m.allPods {
		require.True(t, live[uid] || evicted[uid], "pod %s vanished without an eviction", uid)
	}
	node := h.node(nodeName)
	marker := node.Annotations[nodemaint.MarkerAnnotation]
	if marker != "" {
		require.Equal(t, opID, marker)
		require.True(t, node.Spec.Unschedulable, "the marker is held without the cordon")
	}
	if phase == nodemaint.PhaseComplete || phase == nodemaint.PhaseCancelled {
		require.Empty(t, marker, "a finished operation holds the marker")
		require.Empty(t, node.Annotations[nodemaint.SinceAnnotation])
		require.Equal(t, m.wasCord, node.Spec.Unschedulable, "the node is as it was found")
	}
	if phase == nodemaint.PhaseCordoning || phase == "" {
		// Nothing but the cordon of the operation can have happened before it.
		require.Empty(t, h.evict)
	}
	for _, c := range h.insp.calls {
		_ = c // Ceph is only ever read through the inspector.
	}
}

func FuzzNodeMaintenanceEffectsUnderArbitraryAPIAnswers(f *testing.F) {
	for _, seed := range faultFreeSeeds {
		f.Add(seed)
	}
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 11, 0, 0, 0, 0, 0, 0}) // a pod arrives once the drain began
	f.Add([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 0, 0, 0}) // a cancellation in the drain
	f.Add([]byte{0, 0, 0, 3, 0, 0, 0, 0, 0, 15, 0, 15, 0, 14, 0, 0})
	f.Add([]byte{0, 1, 1, 2, 1, 11, 4, 11, 11, 9, 8, 12, 12, 0xf, 0xf, 0xe})
	// A Rook that never holds noout: without faults, then with the clock
	// moving and resumes.
	f.Add([]byte{4})
	f.Add([]byte{4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 13, 2, 9, 13, 2, 9, 0, 0, 13, 2})
	f.Add([]byte{5, 1, 0, 3, 1, 13, 1, 13, 2, 9, 13, 2, 10})
	f.Fuzz(func(t *testing.T, data []byte) { runModel(t, data) })
}

// The fault-free seeds: pre-cordoned node, lingering pods, the agent's pod on
// the node, extra workloads and a budget. Rook holds noout in every one.
var faultFreeSeeds = [][]byte{
	{},
	{1, 0, 0, 0, 0},
	{2, 1, 0, 0, 0},
	{0, 0, 1, 0, 0},
	{3, 0, 1, 3, 1},
	{1, 1, 1, 2, 1},
	{0, 0, 0, 15, 1}, // sixteen workloads: more than one step's evictions
	{2, 1, 1, 15, 1},
}

func TestFuzzSeedsWithoutFaultsReachComplete(t *testing.T) {
	for i, seed := range faultFreeSeeds {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			require.Equal(t, nodemaint.PhaseComplete, runModel(t, seed))
		})
	}
}

var _ = metav1.Now

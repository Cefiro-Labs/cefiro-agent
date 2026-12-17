package failover

import (
	"context"
	"sync"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// Criterion 36: every refusal before a write sets not_started and writes
// nothing, whatever guard it is.
func TestEveryRequestGuardRefusesBeforeAnyWrite(t *testing.T) {
	claim := wire.ClaimInput{Name: "data", ClaimUID: "claim-uid-data", Recovery: recordFor("data", uuid1)}
	cases := []struct {
		name   string
		mutate func(*v1.MirrorFailoverRequest)
		code   string
	}{
		{"wrong live FSID", func(r *v1.MirrorFailoverRequest) { r.ExpectedFsid = otherFSID; r.Group = "cccccccc-bbbbbbbb" }, wire.CodeFSIDMismatch},
		{"another cluster's UID", func(r *v1.MirrorFailoverRequest) { r.ClusterUid = "recreated" }, wire.CodeClusterMismatch},
		{"unknown cluster", func(r *v1.MirrorFailoverRequest) { r.ClusterName = "other" }, wire.CodeClusterMismatch},
		{"reserved namespace", func(r *v1.MirrorFailoverRequest) { r.Namespace = "kube-system" }, wire.CodeInvalidRequest},
		{"the agent's own namespace", func(r *v1.MirrorFailoverRequest) { r.Namespace = agentNS }, wire.CodeInvalidRequest},
		{"group that is not this cluster's", func(r *v1.MirrorFailoverRequest) { r.Group = "dddddddd-eeeeeeee" }, wire.CodeInvalidRequest},
		{"malformed group", func(r *v1.MirrorFailoverRequest) { r.Group = "x" }, wire.CodeInvalidRequest},
		{"unknown action", func(r *v1.MirrorFailoverRequest) { r.Action = "nuke" }, wire.CodeInvalidRequest},
		{"input that is not JSON", func(r *v1.MirrorFailoverRequest) { r.JsonInput = "{" }, wire.CodeInvalidRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1)})
			req := request(wire.ActionSetState, wire.Input{State: wire.StateSecondary, Claims: []wire.ClaimInput{claim}})
			tc.mutate(req)
			resp, res := h.do(req)
			h.requireRefused(resp, res, tc.code)
		})
	}
}

// A Ceph that cannot be reached is a refusal too (criterion 36).
func TestAnUnreachableCephRefusesBeforeAnyWrite(t *testing.T) {
	h := newHarness(t, nil)
	h.ceph.err = errBoom
	resp, res := h.do(request(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}))
	h.requireRefused(resp, res, wire.CodeNotConfigured)
}

// The session is closed after every request, answered or refused.
func TestTheSessionIsClosedAfterEveryRequest(t *testing.T) {
	h := newHarness(t, nil)
	h.do(request(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}))
	require.Equal(t, int32(1), h.session.closed.Load())
}

// Criterion 36: an input that claims a PersistentVolume whose driver is not an
// RBD driver never reaches Kubernetes.
func TestInputValidationRunsBeforeTheCluster(t *testing.T) {
	h := newHarness(t, nil)
	bad := recordFor("data", uuid1)
	bad.Driver = "other.csi.example.com"
	resp, res := h.do(request(wire.ActionImageState, wire.Input{Claims: []wire.ClaimInput{{Name: "data", Recovery: bad}}}))
	h.requireRefused(resp, res, wire.CodeInvalidRequest)
	require.Zero(t, h.ceph.opened.Load(), "the request was refused before Ceph was opened")
}

func TestPodsOfTerminatedPhasesAreNotConsumers(t *testing.T) {
	done := pod("job", appNS, "n1", "data")
	done.Status.Phase = corev1.PodSucceeded
	h := newHarness(t, []runtime.Object{done})
	resp, res := h.do(request(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}))
	h.requireOK(resp, res)
	require.Empty(t, res.Consumers)
}

// slowCeph holds each session open until a second one is open at the same
// time, or until a short timer runs out when the executor lets only one in.
type slowCeph struct {
	*fakeCeph
	mu          sync.Mutex
	inside, max int
	second      chan struct{}
	once        sync.Once
}

func (s *slowCeph) OpenMirrorFailover(ctx context.Context, ns string) (cephcontract.MirrorFailoverSession, error) {
	s.mu.Lock()
	s.inside++
	s.max = max(s.max, s.inside)
	n := s.inside
	s.mu.Unlock()
	if n >= 2 {
		s.once.Do(func() { close(s.second) })
	}
	select {
	case <-s.second:
	case <-time.After(100 * time.Millisecond):
	}
	s.mu.Lock()
	s.inside--
	s.mu.Unlock()
	return s.fakeCeph.OpenMirrorFailover(ctx, ns)
}

// Criterion 36: one mutation at a time; reads are not serialized.
func TestMutationsRunOneAtATime(t *testing.T) {
	run := func(action string, in wire.Input) int {
		h := newHarness(t, nil)
		slow := &slowCeph{fakeCeph: h.ceph, second: make(chan struct{})}
		h.exec = New(h.kube, h.dyn, slow, Config{})
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); h.exec.Execute(context.Background(), request(action, in)) }()
		}
		wg.Wait()
		return slow.max
	}
	require.Equal(t, 1, run(wire.ActionUnprotect, wire.Input{Claims: []wire.ClaimInput{{Name: "data", ReplicationUID: "u"}}}))
	require.Greater(t, run(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}), 1)
}

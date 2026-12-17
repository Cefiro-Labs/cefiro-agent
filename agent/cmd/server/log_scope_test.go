package main

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/dynamic/fake"
)

// Spec: docs/specs/agent-log-access.md, What is shipped and criteria 10, 18,
// 27 and 28; agent-data-scope criterion 13. The shipped set is the
// connection's and the last full scan's Rook/CSI namespaces, never a system
// one; the on-demand log scope reads the Ceph stack pods of the connection's
// and the tracked namespaces that hold Ceph, the pods mounting a confirmed
// Ceph-backed claim (never shipped), and only the operator's pods of an
// operator-only namespace; the read scope is all of their namespaces.
func TestLogScopesUnion(t *testing.T) {
	before, _ := logScopes(nil, scanLogScope{})
	after, _ := logScopes(nil, scanLogScope{rook: []string{}})
	assert.Nil(t, before)
	reserved, _ := logScopes([]string{"kube-system"}, scanLogScope{})
	assert.Nil(t, reserved)
	assert.NotNil(t, after)
	assert.Empty(t, after)
	operatorPods, err := labels.Parse("app=rook-ceph-operator")
	require.NoError(t, err)
	for _, tc := range []struct {
		name             string
		conn             []string
		scan             scanLogScope
		wantShip         []string
		wantCeph         []string
		wantClaims       map[string][]string
		wantOperatorOnly []string
		wantRead         []string
	}{
		{name: "nothing known yet"},
		{name: "connection only", conn: []string{"rook-ceph"}, wantShip: []string{"rook-ceph"}, wantCeph: []string{"rook-ceph"}, wantRead: []string{"rook-ceph"}},
		{name: "tracked namespace", scan: scanLogScope{rook: []string{"ceph-csi"}}, wantShip: []string{"ceph-csi"}, wantCeph: []string{"ceph-csi"}, wantRead: []string{"ceph-csi"}},
		{
			name: "operator-only namespace", scan: scanLogScope{rook: []string{"rook-ceph-operator"},
				operatorOnly: map[string][]labels.Selector{"rook-ceph-operator": {operatorPods}}},
			wantShip: []string{"rook-ceph-operator"}, wantOperatorOnly: []string{"rook-ceph-operator"}, wantRead: []string{"rook-ceph-operator"},
		},
		{
			name: "union without duplicates", conn: []string{"rook-ceph", "ceph-b"}, scan: scanLogScope{rook: []string{"rook-ceph", "rook-ceph-operator"}},
			wantShip: []string{"ceph-b", "rook-ceph", "rook-ceph-operator"}, wantCeph: []string{"ceph-b", "rook-ceph", "rook-ceph-operator"},
			wantRead: []string{"ceph-b", "rook-ceph", "rook-ceph-operator"},
		},
		{
			name: "claims are on demand only", conn: []string{"rook-ceph"}, scan: scanLogScope{claims: map[string][]string{"apps": {"data"}}},
			wantShip: []string{"rook-ceph"}, wantCeph: []string{"rook-ceph"}, wantClaims: map[string][]string{"apps": {"data"}},
			wantRead: []string{"apps", "rook-ceph"},
		},
		{
			name: "a system namespace is never shipped", scan: scanLogScope{rook: []string{"kube-system", "rook-ceph"}},
			wantShip: []string{"rook-ceph"}, wantCeph: []string{"kube-system", "rook-ceph"}, wantRead: []string{"kube-system", "rook-ceph"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ship, onDemand := logScopes(tc.conn, tc.scan)
			assert.ElementsMatch(t, tc.wantShip, ship)
			assert.ElementsMatch(t, tc.wantCeph, onDemand.Ceph)
			assert.Equal(t, tc.wantClaims, onDemand.Claims)
			assert.ElementsMatch(t, tc.wantOperatorOnly, slices.Collect(maps.Keys(onDemand.OperatorOnly)))
			assert.ElementsMatch(t, tc.wantRead, readNamespaces(tc.conn, tc.scan))
		})
	}
}

// scopePod is a Pod for the wiring test's cluster, mounting claim when one
// is named. The fake dynamic client's tracker keeps typed Pods.
func scopePod(namespace, name string, podLabels map[string]string, claim string) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, UID: "observed-pod", Labels: podLabels}}
	if claim != "" {
		pod.Spec.Volumes = []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim}}}}
	}
	return pod
}

// Spec: docs/specs/agent-log-access.md criteria 10, 18 and 28;
// agent-data-scope criteria 13 and 14. The command stream an agent built by
// NewAgent starts checks every get_logs_request against the on-demand scope,
// and every list of a Pod, ConfigMap or Event against the read scope: a pod
// mounting a confirmed claim and a Ceph pod of a tracked namespace are read;
// a pod of a claims namespace that mounts none, and a namespace outside
// every source, are refused (the latter before Kubernetes); the shipped set
// stays without the claims namespace.
func TestOnDemandScopeIsWiredToDispatcher(t *testing.T) {
	stream := &scriptedCommandStream{recv: make(chan *v1.Command, 8)}
	a := newTestAgent(t, withCommandClient(&scriptedCommandClient{stream: stream}),
		withResourceManager(newFakeResourceManagerForCeph(t, func(c *fake.FakeDynamicClient) {
			for _, pod := range []*corev1.Pod{
				scopePod("apps", "consumer", nil, "data"),
				scopePod("apps-b", "other", nil, "scratch"),
				scopePod("rook-ceph", "rook-ceph-mon-a", map[string]string{"rook_cluster": "rook-ceph"}, ""),
			} {
				require.NoError(t, c.Tracker().Add(pod))
			}
		})),
		withDependencies(func(deps *agentDependencies) {
			deps.logScanNamespaces = func(*Agent) scanLogScope {
				return scanLogScope{rook: []string{"rook-ceph"}, claims: map[string][]string{"apps": {"data"}, "apps-b": {"data"}}}
			}
		}))
	assert.Equal(t, []string{"rook-ceph"}, a.logtailNamespaces(), "a claims namespace is never shipped")

	// NewAgent's own wiring: the command stream's callbacks are installed
	// when it is built.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, a.commandStreamService.Start(ctx))
	require.True(t, a.commandStreamService.IsRunning(), "the command stream started")
	defer func() { _ = a.commandStreamService.StopContext(context.Background()) }()

	await := func(cmd *v1.Command) *v1.CommandResult {
		t.Helper()
		stream.recv <- cmd
		var result *v1.CommandResult
		require.Eventually(t, func() bool { result = stream.result(cmd.Id); return result != nil }, 10*time.Second, 10*time.Millisecond, cmd.Id)
		return result
	}
	for _, tc := range []struct {
		namespace, pod string
		admitted       bool
	}{
		{"apps", "consumer", true},             // mounts a confirmed Ceph claim
		{"rook-ceph", "rook-ceph-mon-a", true}, // a Ceph pod of a tracked namespace
		{"apps-b", "other", false},             // a claims namespace's pod that mounts none
		{"default", "pod", false},              // in no source
	} {
		resp := await(&v1.Command{Id: "logs-" + tc.namespace, Payload: &v1.Command_GetLogsRequest{GetLogsRequest: &v1.GetLogsRequest{Namespace: tc.namespace, PodName: tc.pod}}}).GetGetLogsResponse()
		require.NotNil(t, resp, tc.namespace)
		if tc.admitted {
			assert.NotContains(t, resp.GetError(), agentwire.LogScopeRefusal, tc.namespace)
			assert.NotEmpty(t, resp.GetLogs(), "%s: the read reaches Kubernetes", tc.namespace)
		} else {
			assert.Contains(t, resp.GetError(), agentwire.LogScopeRefusal, tc.namespace)
		}
	}

	list := func(namespace string) *v1.ListResourcesResponse {
		return await(&v1.Command{Id: "list-" + namespace, Payload: &v1.Command_ListResourcesRequest{ListResourcesRequest: &v1.ListResourcesRequest{ApiVersion: "v1", Kind: "Pod", Namespace: namespace}}}).GetListResourcesResponse()
	}
	assert.Empty(t, list("apps").GetError(), "a claims namespace's pods may be listed")
	assert.Contains(t, list("default").GetError(), agentwire.ReadScopeRefusal)
	assert.Contains(t, list("kube-system").GetError(), agentwire.ReadScopeRefusal)
}

package handlers

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"testing"
)

func policyObjects() (*unstructured.Unstructured, *unstructured.Unstructured) {
	claim := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "claim", "namespace": "ns", "uid": "claim-uid", "resourceVersion": "42"}, "spec": map[string]any{"volumeName": "pv"}}}
	volume := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "pv", "uid": "pv-uid", "resourceVersion": "99"}, "spec": map[string]any{"persistentVolumeReclaimPolicy": "Retain", "claimRef": map[string]any{"name": "claim", "namespace": "ns", "uid": "claim-uid"}}}}
	return claim, volume
}
func expectPolicyRead(rm *MockResourceManager, kind, namespace, name string, obj *unstructured.Unstructured) {
	list := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{}}
	if obj != nil {
		list.Items = append(list.Items, *obj)
	}
	rm.On("ListResources", mock.Anything, schema.GroupVersionKind{Version: "v1", Kind: kind}, mock.MatchedBy(func(o kube.ListOptions) bool {
		return o.SinglePage && o.Limit == 2 && o.Continue == "" && o.Namespace == namespace && o.FieldSelector == "metadata.name="+name
	})).Return(list, nil).Once()
}
func policyRequest() *pb.VolumeReclaimPolicyRequest {
	return &pb.VolumeReclaimPolicyRequest{Namespace: "ns", ClaimName: "claim", ExpectedClaimUid: "claim-uid"}
}

func TestVolumePolicyReadsOnlyReviewedClaimAndBackingPV(t *testing.T) {
	for _, policy := range []string{"Delete", "Retain", "Recycle"} {
		rm := &MockResourceManager{}
		claim, volume := policyObjects()
		require.NoError(t, unstructured.SetNestedField(volume.Object, policy, "spec", "persistentVolumeReclaimPolicy"))
		expectPolicyRead(rm, "PersistentVolumeClaim", "ns", "claim", claim)
		expectPolicyRead(rm, "PersistentVolume", "", "pv", volume)
		got := HandleVolumeReclaimPolicy(context.Background(), "cmd", rm, policyRequest(), readsIn("ns")).GetVolumeReclaimPolicyResponse()
		require.Empty(t, got.ErrorCode)
		require.Equal(t, "bound", got.State)
		require.Equal(t, policy, got.Policy)
		require.Equal(t, "claim-uid", got.ClaimUid)
		require.Equal(t, "pv-uid", got.VolumeUid)
		rm.AssertNumberOfCalls(t, "ListResources", 2)
		rm.AssertExpectations(t)
	}
}
func TestVolumePolicyRejectsReplacementClaimWithoutReadingPV(t *testing.T) {
	rm := &MockResourceManager{}
	claim, _ := policyObjects()
	claim.SetUID("replacement")
	expectPolicyRead(rm, "PersistentVolumeClaim", "ns", "claim", claim)
	got := HandleVolumeReclaimPolicy(context.Background(), "cmd", rm, policyRequest(), readsIn("ns")).GetVolumeReclaimPolicyResponse()
	require.Equal(t, "CONFLICT", got.ErrorCode)
	require.Empty(t, got.Policy)
	rm.AssertNumberOfCalls(t, "ListResources", 1)
}
func TestVolumePolicyUnboundDoesNotLoadFleet(t *testing.T) {
	rm := &MockResourceManager{}
	claim, _ := policyObjects()
	unstructured.RemoveNestedField(claim.Object, "spec", "volumeName")
	expectPolicyRead(rm, "PersistentVolumeClaim", "ns", "claim", claim)
	got := HandleVolumeReclaimPolicy(context.Background(), "cmd", rm, policyRequest(), readsIn("ns")).GetVolumeReclaimPolicyResponse()
	require.Empty(t, got.ErrorCode)
	require.Equal(t, "unbound", got.State)
	require.Empty(t, got.Policy)
	rm.AssertNumberOfCalls(t, "ListResources", 1)
}
func TestVolumePolicyRejectsMismatchedBinding(t *testing.T) {
	for _, field := range []string{"name", "namespace", "uid"} {
		rm := &MockResourceManager{}
		claim, volume := policyObjects()
		require.NoError(t, unstructured.SetNestedField(volume.Object, "replacement", "spec", "claimRef", field))
		expectPolicyRead(rm, "PersistentVolumeClaim", "ns", "claim", claim)
		expectPolicyRead(rm, "PersistentVolume", "", "pv", volume)
		got := HandleVolumeReclaimPolicy(context.Background(), "cmd", rm, policyRequest(), readsIn("ns")).GetVolumeReclaimPolicyResponse()
		require.Equal(t, "CONFLICT", got.ErrorCode)
		require.Empty(t, got.Policy)
	}
}
func TestVolumePolicyProviderFailureIsNotEmptyPolicy(t *testing.T) {
	rm := &MockResourceManager{}
	rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return((*unstructured.UnstructuredList)(nil), errors.New("private detail")).Once()
	got := HandleVolumeReclaimPolicy(context.Background(), "cmd", rm, policyRequest(), readsIn("ns")).GetVolumeReclaimPolicyResponse()
	require.Equal(t, "DEPENDENCY", got.ErrorCode)
	require.Empty(t, got.State)
	require.Empty(t, got.Policy)
}
func TestVolumePolicyRejectsInvalidQueriesBeforeKubernetes(t *testing.T) {
	for _, req := range []*pb.VolumeReclaimPolicyRequest{nil, {}, {Namespace: "ns", ClaimName: "name", ExpectedClaimUid: ""}, {Namespace: "bad/ns", ClaimName: "name", ExpectedClaimUid: "uid"}, {Namespace: "ns", ClaimName: "name,metadata.name=other", ExpectedClaimUid: "uid"}} {
		rm := &MockResourceManager{}
		require.Equal(t, "BAD_REQUEST", HandleVolumeReclaimPolicy(context.Background(), "cmd", rm, req, readsIn("ns")).GetVolumeReclaimPolicyResponse().ErrorCode)
		rm.AssertNotCalled(t, "ListResources", mock.Anything, mock.Anything, mock.Anything)
	}
}

func TestVolumePolicyTimeoutIsTyped(t *testing.T) {
	rm := &MockResourceManager{}
	rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return((*unstructured.UnstructuredList)(nil), context.DeadlineExceeded).Once()
	got := HandleVolumeReclaimPolicy(context.Background(), "cmd", rm, policyRequest(), readsIn("ns")).GetVolumeReclaimPolicyResponse()
	require.Equal(t, "TIMEOUT", got.ErrorCode)
	require.Empty(t, got.Policy)
}

// Spec: agent-data-scope criterion 15 (OD-P2). The reclaim policy lookup is
// a read, bounded like the other namespace-scoped reads: a claim of a
// namespace the read scope does not name, of a system namespace or of the
// agent's own is answered OUT_OF_SCOPE with no Kubernetes call; one of a
// namespace it names is read.
func TestReclaimPolicyReadFollowsReadScope(t *testing.T) {
	for _, tc := range []struct {
		name, namespace string
		scope           ReadScope
		refused         bool
	}{
		{"a namespace holding Ceph claims", "ns", readsIn("ns"), false},
		{"another team's namespace", "payments", readsIn("ns"), true},
		{"a system namespace, even when named", "kube-system", readsIn("kube-system"), true},
		{"the agent's own namespace", "cefiro-storage-agent", readsIn("cefiro-storage-agent"), true},
		{"before the scope is known", "ns", ReadScope{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rm := new(MockResourceManager)
			if !tc.refused {
				rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return(&unstructured.UnstructuredList{}, nil)
			}
			req := policyRequest()
			req.Namespace = tc.namespace
			out := HandleVolumeReclaimPolicy(context.Background(), "cmd", rm, req, tc.scope).GetVolumeReclaimPolicyResponse()
			if tc.refused {
				require.Equal(t, agentwire.ReclaimPolicyOutOfScope, out.ErrorCode)
				rm.AssertNotCalled(t, "ListResources", mock.Anything, mock.Anything, mock.Anything)
				return
			}
			require.NotEqual(t, agentwire.ReclaimPolicyOutOfScope, out.ErrorCode)
			rm.AssertCalled(t, "ListResources", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

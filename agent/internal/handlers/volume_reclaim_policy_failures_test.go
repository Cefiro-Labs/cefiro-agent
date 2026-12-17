package handlers

import (
	"context"
	"strings"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

type volumePolicyReadCase struct {
	name                        string
	alter                       func(*unstructured.Unstructured, *unstructured.Unstructured)
	claimMissing, volumeMissing bool
	code                        string
}

func TestVolumePolicyIncompleteReadsNeverAuthorizeReclaim(t *testing.T) {
	for _, tc := range []volumePolicyReadCase{
		{name: "claim absent", claimMissing: true, code: "NOT_FOUND"},
		{name: "PV disappeared", volumeMissing: true, code: "CONFLICT"},
		{name: "claim missing spec", alter: func(c, _ *unstructured.Unstructured) { delete(c.Object, "spec") }, code: "DEPENDENCY"},
		{name: "claim malformed volume", alter: func(c, _ *unstructured.Unstructured) { c.Object["spec"] = map[string]any{"volumeName": int64(3)} }, code: "DEPENDENCY"},
		{name: "claim invalid volume name", alter: func(c, _ *unstructured.Unstructured) { c.Object["spec"] = map[string]any{"volumeName": "invalid/name"} }, code: "DEPENDENCY"},
		{name: "unknown policy", alter: func(_, v *unstructured.Unstructured) {
			v.Object["spec"].(map[string]any)["persistentVolumeReclaimPolicy"] = "unknown"
		}, code: "DEPENDENCY"},
		{name: "malformed policy", alter: func(_, v *unstructured.Unstructured) {
			v.Object["spec"].(map[string]any)["persistentVolumeReclaimPolicy"] = int64(3)
		}, code: "DEPENDENCY"},
	} {
		t.Run(tc.name, func(t *testing.T) { checkVolumePolicyIncompleteReadsNeverAuthorizeReclaim(t, tc) })
	}
}

func TestVolumePolicyRejectsAmbiguousAndMalformedListIdentity(t *testing.T) {
	for _, tc := range []string{"nil list", "continued", "duplicates", "wrong name", "wrong namespace", "empty UID", "long UID", "empty version", "long version"} {
		t.Run(tc, func(t *testing.T) {
			claim, _ := policyObjects()
			list := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{*claim}}
			switch tc {
			case "nil list":
				list = nil
			case "continued":
				list.SetContinue("next-page")
			case "duplicates":
				list.Items = append(list.Items, *claim)
			case "wrong name":
				list.Items[0].SetName("other")
			case "wrong namespace":
				list.Items[0].SetNamespace("other")
			case "empty UID":
				list.Items[0].SetUID("")
			case "long UID":
				list.Items[0].Object["metadata"].(map[string]any)["uid"] = strings.Repeat("u", 129)
			case "empty version":
				list.Items[0].SetResourceVersion("")
			case "long version":
				list.Items[0].SetResourceVersion(strings.Repeat("1", 257))
			}
			rm := &MockResourceManager{}
			rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return(list, nil).Once()
			out := HandleVolumeReclaimPolicy(context.Background(), "cmd", rm, policyRequest(), readsIn("ns")).GetVolumeReclaimPolicyResponse()
			require.Equal(t, "DEPENDENCY", out.ErrorCode)
			require.Empty(t, out.Policy)
			rm.AssertExpectations(t)
		})
	}
}

func TestVolumePolicyPVReadTimeoutRetainsClaimEvidence(t *testing.T) {
	rm := &MockResourceManager{}
	claim, _ := policyObjects()
	expectPolicyRead(rm, "PersistentVolumeClaim", "ns", "claim", claim)
	rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return((*unstructured.UnstructuredList)(nil), context.DeadlineExceeded).Once()
	out := HandleVolumeReclaimPolicy(context.Background(), "cmd", rm, policyRequest(), readsIn("ns")).GetVolumeReclaimPolicyResponse()
	require.Equal(t, "TIMEOUT", out.ErrorCode)
	require.Equal(t, "claim-uid", out.ClaimUid)
	require.Equal(t, "42", out.ClaimResourceVersion)
	require.Empty(t, out.Policy)
	rm.AssertExpectations(t)
	req := &pb.VolumeReclaimPolicyRequest{Namespace: "ns", ClaimName: "claim", ExpectedClaimUid: strings.Repeat("u", 129)}
	require.Equal(t, "BAD_REQUEST", HandleVolumeReclaimPolicy(context.Background(), "cmd", nil, req, readsIn("ns")).GetVolumeReclaimPolicyResponse().ErrorCode)
}

func checkVolumePolicyIncompleteReadsNeverAuthorizeReclaim(t *testing.T, tc volumePolicyReadCase) {
	rm := &MockResourceManager{}
	claim, volume := policyObjects()
	if tc.alter != nil {
		tc.alter(claim, volume)
	}
	if tc.claimMissing {
		claim = nil
	}
	if tc.volumeMissing {
		volume = nil
	}
	expectPolicyRead(rm, "PersistentVolumeClaim", "ns", "claim", claim)
	if claim != nil {
		name, _, _ := unstructured.NestedString(claim.Object, "spec", "volumeName")
		if name == "pv" {
			expectPolicyRead(rm, "PersistentVolume", "", "pv", volume)
		}
	}
	result := HandleVolumeReclaimPolicy(context.Background(), "correlated", rm, policyRequest(), readsIn("ns"))
	require.Equal(t, "correlated", result.CommandId)
	out := result.GetVolumeReclaimPolicyResponse()
	require.Equal(t, tc.code, out.ErrorCode)
	require.Empty(t, out.Policy)
	require.Empty(t, out.State)
	rm.AssertExpectations(t)
}

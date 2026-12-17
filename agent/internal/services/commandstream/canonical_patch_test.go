package commandstream

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
)

// docs/specs/kubernetes-writes.md, criteria 49 and 50, on the agent: its
// write scope refuses a patch with more than one reading before any
// Kubernetes call, whatever the API sent and whatever the kind (the recovery
// kinds included), and Kubernetes gets the canonical re-encoding of the patch
// the scope judged.

func patchCommand(payload string, group, kind, namespace, patchType, data string) *v1.Command {
	r := &v1.UpdateResourceRequest{Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: "x", PatchType: patchType, PatchData: data}
	switch payload {
	case "feature":
		r.Origin = v1.WriteOrigin_WRITE_ORIGIN_FEATURE
		return &v1.Command{Id: "patch", Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: r}}
	case "editor":
		return &v1.Command{Id: "patch", Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: r}}
	}
	return &v1.Command{Id: "patch", Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: r}}
}

func TestAgentRefusesNonCanonicalPatch(t *testing.T) {
	for name, tc := range map[string]struct{ group, kind, patchType, data string }{
		"cluster finalizers behind a test":  {"ceph.rook.io", "CephCluster", "json", `[{"op":"remove","path":"/metadata/finalizers","Op":"test"}]`},
		"cluster finalizers behind a label": {"ceph.rook.io", "CephCluster", "json", `[{"op":"remove","path":"/metadata/finalizers","PATH":"/metadata/labels/x"}]`},
		"cluster unrooted finalizers":       {"ceph.rook.io", "CephCluster", "json", `[{"op":"remove","path":"x/metadata/finalizers"}]`},
		"cluster repeated metadata":         {"ceph.rook.io", "CephCluster", "merge", `{"metadata":{"finalizers":null},"metadata":{}}`},
		"pv reclaim policy behind a test":   {"", "PersistentVolume", "json", `[{"op":"replace","path":"/spec/persistentVolumeReclaimPolicy","value":"Delete","Op":"test"}]`},
		"content deletion policy variant":   {"snapshot.storage.k8s.io", "VolumeSnapshotContent", "json", `[{"op":"replace","path":"/spec/deletionPolicy","value":"Delete","Op":"test"}]`},
		"configmap unknown member":          {"", "ConfigMap", "json", `[{"op":"add","path":"/data/a","value":"b","note":"x"}]`},
	} {
		for _, payload := range []string{"legacy", "feature", "editor"} {
			if payload == "editor" && resourcepolicy.RequiresManagedMutation(tc.group, tc.kind) {
				continue // the editor never patches these kinds at all
			}
			t.Run(name+" "+payload, func(t *testing.T) {
				spy := &effectSpy{}
				d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), spy, nil, nil, newRunContext(context.Background())))
				d.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}
				result := d.dispatch(context.Background(), patchCommand(payload, tc.group, tc.kind, "rook-ceph", tc.patchType, tc.data))
				require.True(t, result.GetMutationNotStarted(), "a refused patch claims not started")
				require.Contains(t, result.GetErrorResponse().GetError(), resourcepolicy.ErrOutsideCommandScope.Error())
				require.Empty(t, spy.snapshot(), "nothing reaches Kubernetes")
			})
		}
	}
}

func TestAgentSendsKubernetesTheCanonicalPatch(t *testing.T) {
	for _, tc := range []struct{ kind, patchType, data, want string }{
		{"ConfigMap", "merge", "{ \"data\" : { \"b\" : \"1\", \"a\" : \"\\u0032\" } }", `{"data":{"b":"1","a":"2"}}`},
		{"PersistentVolume", "json", `[{"path":"/metadata/finalizers","op":"remove","value":"ignored"}]`, `[{"op":"remove","path":"/metadata/finalizers"}]`},
		{"ConfigMap", "json", `[{"value":{"k":1.50},"path":"/data","op":"replace"}]`, `[{"op":"replace","path":"/data","value":{"k":1.50}}]`},
	} {
		for _, payload := range []string{"legacy", "feature"} {
			t.Run(tc.kind+" "+tc.patchType+" "+payload, func(t *testing.T) {
				spy := &effectSpy{}
				d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), spy, nil, nil, newRunContext(context.Background())))
				d.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}
				result := d.dispatch(context.Background(), patchCommand(payload, "", tc.kind, "", tc.patchType, tc.data))
				require.Empty(t, result.GetUpdateResourceResponse().GetError())
				sent := spy.sent()
				require.Len(t, sent, 1)
				require.True(t, strings.HasSuffix(sent[0], " "+tc.want), "sent %s, want %s", sent[0], tc.want)
			})
		}
	}
}

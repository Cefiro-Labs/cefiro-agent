package commandstream

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
	"context"
	"github.com/stretchr/testify/require"
	"log/slog"
	"testing"
)

func TestGenericCommandsEnforcePolicyBeforeKubernetes(t *testing.T) {
	// No resource manager: reaching Kubernetes would panic. Every request must
	// be rejected by the dispatcher itself even if a caller bypasses HTTP checks.
	dispatcher := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	for _, cmd := range []*v1.Command{
		{Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: "apiVersion: ceph.rook.io/v1\nkind: CephCluster\nmetadata:\n  name: rook\n"}}},
		{Payload: &v1.Command_GenericApplyYamlRequest{}},
		{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Kind: "Pod", PatchType: "strategic", PatchData: `{"metadata":{"$patch":"replace"}}`}}},
		{Payload: &v1.Command_GenericUpdateResourceRequest{}},
		{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Kind: "PersistentVolume"}}},
		{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Kind: "Pod", Force: true}}},
		{Payload: &v1.Command_GenericDeleteResourceRequest{}},
	} {
		result := dispatcher.dispatch(context.Background(), cmd)
		require.NotNil(t, result.GetErrorResponse(), "payload %T", cmd.Payload)
		require.True(t, result.MutationNotStarted, "refused before any handler: payload %T", cmd.Payload)
	}
}

// Spec: agent-mutation-lifecycle, mutation_not_started. An editor apply the
// agent's generic policy refuses (an API on another resourcepolicy version
// admitted it) is refused before any handler like a refused editor patch or
// delete: flagged, and nothing is written.
func TestEditorApplyRefusalIsFlagged(t *testing.T) {
	spy := &effectSpy{}
	cmd := &v1.Command{Id: "editor-apply", Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{
		Yaml: "apiVersion: ceph.rook.io/v1\nkind: CephCluster\nmetadata:\n  name: rook\n  namespace: rook-ceph\n"}}}
	require.NoError(t, resourcepolicy.ValidateCommandScope(cmd, resourcepolicy.CommandScope{}), "the write scope admits it; only the generic policy refuses it")
	result := spyDispatcher(context.Background(), spy).Dispatch(cmd)
	require.Contains(t, result.GetErrorResponse().GetError(), "dedicated management API")
	require.True(t, result.MutationNotStarted)
	require.Empty(t, spy.snapshot())
}

// For any generic write of origin EDITOR the API's validator refuses (and any
// forced editor delete), the agent refuses it too, before any call reaches
// the cluster: it does not trust that the API ran the check. A generic write
// of origin FEATURE gets the feature inventory of its legacy form instead,
// never the generic policy: it reaches the cluster only when the write scope
// admits that legacy form, and never through the editor's field manager
// (docs/specs/kubernetes-writes.md, criteria 12, 43 and 44).
func FuzzGenericWritesAreRevalidatedBeforeKubernetes(f *testing.F) {
	f.Add(uint8(0), "", "PersistentVolume", "", "", false, false, "")
	f.Add(uint8(0), "", "Pod", "", "", true, false, "")
	f.Add(uint8(0), "", "Namespace", "", "", false, false, "")
	f.Add(uint8(0), "csi.ceph.io", "Driver", "", "", false, false, "")
	f.Add(uint8(1), "", "Pod", "merge", `{"metadata":{"finalizers":null}}`, false, false, "")
	f.Add(uint8(1), "", "Pod", "json", `[{"op":"remove","path":"/metadata/finalizers/0"}]`, false, false, "")
	f.Add(uint8(0), "ceph.rook.io", "CephBlockPool", "", "", false, false, "")
	f.Add(uint8(0), "ceph.rook.io", "cephblockpool", "", "", false, false, "")
	f.Add(uint8(1), "ceph.rook.io", "CephCluster", "merge", `{"spec":{}}`, false, false, "")
	// The dedicated routes' mirroring and data pool gates (rados-namespaces-and-subvolume-groups criterion 116).
	f.Add(uint8(1), "ceph.rook.io", "CephBlockPool", "merge", `{"spec":{"mirroring":{"enabled":false}}}`, false, false, "")
	f.Add(uint8(1), "ceph.rook.io", "CephFilesystem", "json", `[{"op":"remove","path":"/spec/dataPools/1"}]`, false, false, "")
	f.Add(uint8(1), "apps", "Deployment", "merge", `{"spec":{"replicas":2}}`, false, false, "")
	f.Add(uint8(2), "", "", "", "apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: PersistentVolume\n  metadata:\n    name: pv\n", false, false, "")
	f.Add(uint8(2), "", "", "", "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  finalizers: []\n", false, false, "")
	// Feature writes: the forced Pod delete pinned to its UID, a CephCluster
	// patch and create-only manifest the editor may not send, and their
	// refused neighbours (a forced delete without a UID, a Namespace delete,
	// a Pod manifest).
	f.Add(uint8(0), "", "Pod", "", "", true, true, "uid")
	f.Add(uint8(0), "", "Pod", "", "", true, true, "")
	f.Add(uint8(0), "", "PersistentVolume", "", "", false, true, "")
	f.Add(uint8(0), "", "Namespace", "", "", false, true, "uid")
	f.Add(uint8(1), "ceph.rook.io", "CephCluster", "merge", `{"spec":{}}`, false, true, "")
	f.Add(uint8(1), "", "PersistentVolume", "merge", `{"metadata":{"finalizers":null}}`, false, true, "")
	f.Add(uint8(2), "", "", "", "apiVersion: ceph.rook.io/v1\nkind: CephCluster\nmetadata:\n  name: c\n  namespace: rook-ceph\n", true, true, "")
	f.Add(uint8(2), "", "", "", "apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\n  namespace: rook-ceph\n", false, true, "")
	f.Fuzz(func(t *testing.T, selector uint8, group, kind, patchType, data string, force, feature bool, uid string) {
		origin := v1.WriteOrigin_WRITE_ORIGIN_EDITOR
		if feature {
			origin = v1.WriteOrigin_WRITE_ORIGIN_FEATURE
		} else {
			uid = "" // An editor delete names no identity; criterion 46 covers one that does.
		}
		cmd := &v1.Command{Id: "generic"}
		var refused bool
		switch selector % 3 {
		case 0:
			cmd.Payload = &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Group: group, ApiVersion: "v1", Kind: kind, Namespace: "ns", Name: "x", Force: force, Origin: origin, ExpectedUid: uid}}
			refused = force || resourcepolicy.ValidateGenericDeletion(group, kind) != nil
		case 1:
			cmd.Payload = &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Group: group, ApiVersion: "v1", Kind: kind, Namespace: "ns", Name: "x", PatchType: patchType, PatchData: data, Origin: origin}}
			refused = resourcepolicy.ValidateGenericPatch(group, kind, patchType, data) != nil
		default:
			cmd.Payload = &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: data, Origin: origin, CreateOnly: feature && force}}
			// The route's rules before it dispatches (criterion 58).
			refused = resourcepolicy.ValidateGenericManifest(data) != nil || resourcepolicy.RefuseListManifest(data) != nil
		}
		spy := &effectSpy{}
		dispatcher := spyDispatcher(context.Background(), spy)
		// The generic policy's refusal of this write, were it the editor's.
		write, _ := resourcepolicy.KubernetesWrite(cmd)
		write.Origin = v1.WriteOrigin_WRITE_ORIGIN_EDITOR
		editorRefusal := resourcepolicy.ValidateEditorWrite(write)
		if feature {
			refused = resourcepolicy.ValidateCommandScope(resourcepolicy.LegacyWireCommand(cmd), dispatcher.writeScope) != nil
		}
		result := dispatcher.dispatch(context.Background(), cmd)
		if feature {
			for _, call := range spy.snapshot() {
				require.NotContainsf(t, []string{"ApplyEditorManifest", "PatchEditorResource"}, call.method, "a feature write ran as the editor's")
			}
			if !refused && editorRefusal != nil {
				require.NotEqual(t, editorRefusal.Error(), result.GetErrorResponse().GetError(), "a feature write the scope admits was judged by the generic policy")
			}
		}
		if !refused {
			return
		}
		require.NotEmpty(t, result.GetErrorResponse().GetError(), "a refused generic write reports an error")
		require.True(t, result.MutationNotStarted, "refused before any handler: nothing ran")
		for _, call := range spy.snapshot() {
			require.Falsef(t, call.write, "%s reached the cluster although policy refuses it", call.method)
		}
	})
}

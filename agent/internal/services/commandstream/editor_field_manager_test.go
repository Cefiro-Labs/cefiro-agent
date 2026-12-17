package commandstream

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	kt "k8s.io/client-go/testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
)

// docs/specs/kubernetes-writes.md, criterion 52: the write's origin picks the
// Server-Side Apply field manager. The generic editor applies as
// cefiro-editor, so its partial manifests never prune what Cefiro's features
// applied as cefiro-storage-agent, and it never migrates the agent's own ownership
// (criterion 51).
func TestEditorApplyUsesEditorFieldManager(t *testing.T) {
	const manifest = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: apps\ndata:\n  a: b\n"
	dispatcher := func(t *testing.T, dryRunErr error) (*CommandDispatcher, *dynamicfake.FakeDynamicClient) {
		t.Helper()
		client := dynamicfake.NewSimpleDynamicClient(scheme.Scheme)
		client.PrependReactor("patch", "configmaps", func(action kt.Action) (bool, runtime.Object, error) {
			if dryRunErr != nil && len(action.(kt.PatchActionImpl).GetPatchOptions().DryRun) > 0 {
				return true, nil, dryRunErr
			}
			return true, &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
				"metadata": map[string]any{"name": "c", "namespace": "apps"}}}, nil
		})
		mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
			return &meta.RESTMapping{GroupVersionKind: gvk, Resource: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, Scope: meta.RESTScopeNamespace}, nil
		}
		rm, err := kube.NewResourceManager(client, kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), mapper, discardLogger())
		require.NoError(t, err)
		d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), rm, nil, nil, newRunContext(context.Background())))
		d.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}
		return d, client
	}
	editor := func() *v1.Command {
		return &v1.Command{Id: "apply", Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: manifest}}}
	}

	for name, tc := range map[string]struct {
		cmd     *v1.Command
		manager string
	}{
		"editor": {editor(), "cefiro-editor"},
		"generic feature": {&v1.Command{Id: "apply", Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{
			Yaml: manifest, Origin: v1.WriteOrigin_WRITE_ORIGIN_FEATURE}}}, "cefiro-storage-agent"},
		"legacy feature": {&v1.Command{Id: "apply", Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: manifest}}}, "cefiro-storage-agent"},
	} {
		t.Run(name, func(t *testing.T) {
			d, client := dispatcher(t, nil)
			result := d.dispatch(context.Background(), tc.cmd)
			require.Empty(t, result.GetApplyYamlResponse().GetError())
			patches := 0
			for _, action := range client.Actions() {
				patch, ok := action.(kt.PatchActionImpl)
				require.True(t, ok, "an apply only patches: %s", action.GetVerb())
				patches++
				require.Equal(t, types.ApplyPatchType, patch.GetPatchType())
				require.Equal(t, tc.manager, patch.GetPatchOptions().FieldManager, "dry-run=%v", patch.GetPatchOptions().DryRun)
				require.Nil(t, patch.GetPatchOptions().Force)
			}
			require.Equal(t, 2, patches, "the dry-run and the apply")
		})
	}

	t.Run("editor never migrates the agent's ownership", func(t *testing.T) {
		conflict := k8serrors.NewApplyConflict([]metav1.StatusCause{{Type: metav1.CauseTypeFieldManagerConflict,
			Message: `conflict with "cefiro-storage-agent" using v1`, Field: ".data.a"}}, "Apply failed with 1 conflict")
		d, client := dispatcher(t, conflict)
		result := d.dispatch(context.Background(), editor())
		require.Contains(t, result.GetErrorResponse().GetError(), "nothing was applied")
		require.True(t, result.MutationNotStarted, "the refused pre-flight wrote nothing")
		require.Len(t, client.Actions(), 1, "only the editor's dry-run: no read, no migration, no apply")
		require.Equal(t, "cefiro-editor", client.Actions()[0].(kt.PatchActionImpl).GetPatchOptions().FieldManager)
	})
}

// docs/specs/kubernetes-writes.md, criterion 29: the write's origin picks the
// field manager of a patch too. An editor patch, dry-run or not, is recorded
// as cefiro-editor, never as the agent's own Update ownership that a feature
// apply migrates and overwrites (criterion 51); feature patches, legacy or
// generic, keep cefiro-storage-agent.
func TestEditorPatchUsesEditorFieldManager(t *testing.T) {
	patch := func(origin v1.WriteOrigin, dryRun bool) *v1.UpdateResourceRequest {
		return &v1.UpdateResourceRequest{ApiVersion: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "c",
			PatchType: "merge", PatchData: `{"data":{"u":"user"}}`, DryRun: dryRun, Origin: origin}
	}
	for name, tc := range map[string]struct {
		cmd     *v1.Command
		manager string
	}{
		"editor":         {&v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: patch(v1.WriteOrigin_WRITE_ORIGIN_EDITOR, false)}}, "cefiro-editor"},
		"editor dry-run": {&v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: patch(v1.WriteOrigin_WRITE_ORIGIN_EDITOR, true)}}, "cefiro-editor"},
		"generic feature": {&v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: patch(v1.WriteOrigin_WRITE_ORIGIN_FEATURE, false)}},
			"cefiro-storage-agent"},
		"legacy feature":         {&v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: patch(v1.WriteOrigin_WRITE_ORIGIN_EDITOR, false)}}, "cefiro-storage-agent"},
		"legacy feature dry-run": {&v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: patch(v1.WriteOrigin_WRITE_ORIGIN_EDITOR, true)}}, "cefiro-storage-agent"},
	} {
		t.Run(name, func(t *testing.T) {
			client := dynamicfake.NewSimpleDynamicClient(scheme.Scheme, &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "c", "namespace": "apps"},
				"data": map[string]any{"a": "1"}}})
			mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
				return &meta.RESTMapping{GroupVersionKind: gvk, Resource: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, Scope: meta.RESTScopeNamespace}, nil
			}
			rm, err := kube.NewResourceManager(client, kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), mapper, discardLogger())
			require.NoError(t, err)
			d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), rm, nil, nil, newRunContext(context.Background())))
			d.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}
			tc.cmd.Id = "patch"
			result := d.dispatch(context.Background(), tc.cmd)
			require.Empty(t, result.GetUpdateResourceResponse().GetError())
			require.Len(t, client.Actions(), 1, "one patch, nothing else")
			sent, ok := client.Actions()[0].(kt.PatchActionImpl)
			require.True(t, ok, "a patch only patches: %s", client.Actions()[0].GetVerb())
			require.Equal(t, types.MergePatchType, sent.GetPatchType())
			require.Equal(t, tc.manager, sent.GetPatchOptions().FieldManager)
			require.Equal(t, tc.cmd.GetGenericUpdateResourceRequest().GetDryRun() || tc.cmd.GetUpdateResourceRequest().GetDryRun(), len(sent.GetPatchOptions().DryRun) > 0)
		})
	}
}

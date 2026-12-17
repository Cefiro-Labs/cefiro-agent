//go:build envtest

package commandstream

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/csiownership"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
)

// Field ownership of the agent's manifest and patch writes against a real
// kube-apiserver (docs/specs/kubernetes-writes.md, criteria 51 and 52): the
// commands the API sends, through the dispatcher and the real resource
// manager, with the apiserver's own Server-Side Apply field manager. Opt-in,
// with the binaries of setup-envtest:
//
//	KUBEBUILDER_ASSETS=$(setup-envtest use 1.37.x -p path) \
//	  go test -tags envtest -run TestWriteOwnershipWithKubeAPIServer ./internal/services/commandstream/
func TestWriteOwnershipWithKubeAPIServer(t *testing.T) {
	require.NotEmpty(t, os.Getenv("KUBEBUILDER_ASSETS"), "set KUBEBUILDER_ASSETS to the kube-apiserver and etcd of setup-envtest")
	env := &envtest.Environment{}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { _ = env.Stop() })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	dyn, err := dynamic.NewForConfig(cfg)
	require.NoError(t, err)
	typed, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	apiext, err := apiextensionsclient.NewForConfig(cfg)
	require.NoError(t, err)
	mapper, err := kube.NewMapper(cfg, logger)
	require.NoError(t, err)
	rm, err := kube.NewResourceManager(dyn, typed, apiext.ApiextensionsV1(), mapper.RESTMapping, logger)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	d := withoutPolicyGate(NewCommandDispatcher(logger, rm, nil, nil, newRunContext(ctx)))
	d.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}

	const ns = "cefiro-envtest"
	configMaps := dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace(ns)
	clusterRoles := dyn.Resource(schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"})
	_, err = dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}).Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": ns}}}, metav1.CreateOptions{FieldManager: "envtest-setup"})
	require.NoError(t, err)

	sequence := 0
	run := func(t *testing.T, cmd *v1.Command) *v1.CommandResult {
		t.Helper()
		sequence++
		cmd.Id = fmt.Sprintf("envtest-%d", sequence)
		return d.dispatch(ctx, cmd)
	}
	manifest := func(t *testing.T, cmd *v1.Command) string {
		t.Helper()
		result := run(t, cmd)
		// A manifest refused before any write (its pre-flight) answers a
		// flagged ErrorResponse (docs/specs/kubernetes-writes.md, criterion 19).
		if refused := result.GetErrorResponse(); refused != nil {
			require.True(t, result.MutationNotStarted, refused.GetError())
			return refused.GetError()
		}
		response := result.GetApplyYamlResponse()
		require.NotNil(t, response)
		return response.GetError()
	}
	featureApply := func(yaml string) *v1.Command {
		return &v1.Command{Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: yaml}}}
	}
	featureCreate := func(yaml string) *v1.Command {
		return &v1.Command{Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: yaml}}}
	}
	editorApply := func(yaml string) *v1.Command {
		return &v1.Command{Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: yaml}}}
	}
	featurePatch := func(name, data string) *v1.Command {
		return &v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
			ApiVersion: "v1", Kind: "ConfigMap", Namespace: ns, Name: name, PatchType: "merge", PatchData: data}}}
	}
	editorPatch := func(name, data string) *v1.Command {
		return &v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{
			ApiVersion: "v1", Kind: "ConfigMap", Namespace: ns, Name: name, PatchType: "merge", PatchData: data}}}
	}
	configMap := func(name, data string) string {
		return fmt.Sprintf("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: %s\n  namespace: %s\ndata: %s\n", name, ns, data)
	}
	liveData := func(t *testing.T, name string) map[string]any {
		t.Helper()
		obj, err := configMaps.Get(ctx, name, metav1.GetOptions{})
		require.NoError(t, err)
		data, _, _ := unstructured.NestedMap(obj.Object, "data")
		return data
	}
	// ownUpdateEntries counts the agent's own Update ownership: what a create
	// or a patch records, and what would conflict with its next apply.
	ownUpdateEntries := func(obj *unstructured.Unstructured) int {
		count := 0
		for _, entry := range obj.GetManagedFields() {
			if entry.Manager == "cefiro-storage-agent" && entry.Operation == metav1.ManagedFieldsOperationUpdate {
				count++
			}
		}
		return count
	}

	// Criterion 51: a bundle a wizard created (create_yaml_request) is later
	// upgraded with apply_yaml_request, every document changing.
	t.Run("wizard install then upgrade", func(t *testing.T) {
		bundle := func(version, extraRule, extraLabel string) string {
			return fmt.Sprintf(`apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: envtest-rook-system
  labels:
    app.kubernetes.io/version: %[1]s%[4]s
rules:
- apiGroups: [""]
  resources: [configmaps]
  verbs: [get, list]
%[2]s---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: rook-envtest
  namespace: %[3]s
  labels:
    app.kubernetes.io/version: %[1]s
`, version, extraRule, ns, extraLabel)
		}
		require.Empty(t, manifest(t, featureCreate(bundle("v1.20.0", "", "\n    envtest.cefiro.io/dropped-by-upgrade: \"yes\""))))
		created, err := clusterRoles.Get(ctx, "envtest-rook-system", metav1.GetOptions{})
		require.NoError(t, err)
		assert.Zero(t, ownUpdateEntries(created), "a created object is owned by the agent's Apply manager from birth: %v", created.GetManagedFields())

		require.Empty(t, manifest(t, featureApply(bundle("v1.20.5", "- apiGroups: [\"\"]\n  resources: [pods/exec]\n  verbs: [create]\n", ""))))
		upgraded, err := clusterRoles.Get(ctx, "envtest-rook-system", metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, "v1.20.5", upgraded.GetLabels()["app.kubernetes.io/version"])
		require.NotContains(t, upgraded.GetLabels(), "envtest.cefiro.io/dropped-by-upgrade", "the apply is the agent's whole desired state")
		rules, _, _ := unstructured.NestedSlice(upgraded.Object, "rules")
		require.Len(t, rules, 2)
	})

	// Criterion 51: create-only CRDs, which the API server's own status
	// writer changes right after their Create, are still born with the
	// agent's Apply ownership (the migration reads them again after a lost
	// race), and a later upgrade that changes them applies.
	t.Run("create-only CRDs then upgrade", func(t *testing.T) {
		crds := func(label string) string {
			out := ""
			for i := 0; i < 5; i++ {
				out += fmt.Sprintf(`---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: things%[1]d.envtest.cefiro.io
  labels:
    app.kubernetes.io/version: %[2]s
spec:
  group: envtest.cefiro.io
  scope: Namespaced
  names: {kind: Thing%[1]d, listKind: Thing%[1]dList, plural: things%[1]d, singular: thing%[1]d}
  versions:
  - name: v1
    served: true
    storage: true
    schema:
      openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}
`, i, label)
			}
			return out
		}
		require.Empty(t, manifest(t, featureCreate(crds("v1.20.0"))))
		for i := 0; i < 5; i++ {
			crd, err := apiext.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, fmt.Sprintf("things%d.envtest.cefiro.io", i), metav1.GetOptions{})
			require.NoError(t, err)
			for _, entry := range crd.ManagedFields {
				assert.False(t, entry.Manager == "cefiro-storage-agent" && entry.Operation == metav1.ManagedFieldsOperationUpdate,
					"CRD %d keeps the agent's Update ownership: %v", i, crd.ManagedFields)
			}
		}
		require.Empty(t, manifest(t, featureApply(crds("v1.20.5"))))
		crd, err := apiext.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, "things0.envtest.cefiro.io", metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, "v1.20.5", crd.Labels["app.kubernetes.io/version"])
	})

	// Criteria 6 and 51: the CSI ownership patch tests the version the
	// ownership migration of the same Create left, so both apply.
	t.Run("csi bundle ownership after the migration", func(t *testing.T) {
		_, err := apiext.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, &apiextv1.CustomResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: "drivers.csi.ceph.io"},
			Spec: apiextv1.CustomResourceDefinitionSpec{Group: "csi.ceph.io", Scope: apiextv1.NamespaceScoped,
				Names: apiextv1.CustomResourceDefinitionNames{Kind: "Driver", ListKind: "DriverList", Plural: "drivers", Singular: "driver"},
				Versions: []apiextv1.CustomResourceDefinitionVersion{{Name: "v1", Served: true, Storage: true, Schema: &apiextv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: ptr.To(true)}}}}}}, metav1.CreateOptions{})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			_, err := mapper.RESTMapping(schema.GroupVersionKind{Group: "csi.ceph.io", Version: "v1", Kind: "Driver"})
			if err != nil {
				mapper.ForceReset()
			}
			return err == nil
		}, 30*time.Second, 200*time.Millisecond)
		label := "\n  labels:\n    " + csiownership.InstallationLabel + ": envtest\n"
		bundle := "apiVersion: csi.ceph.io/v1\nkind: Driver\nmetadata:\n  name: envtest.rbd.csi.ceph.com\n  namespace: " + ns + label +
			"---\napiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: envtest-csi-rbd\n  namespace: " + ns + label
		require.Empty(t, manifest(t, featureCreate(bundle)))
		account, err := dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}).Namespace(ns).Get(ctx, "envtest-csi-rbd", metav1.GetOptions{})
		require.NoError(t, err)
		require.NotEmpty(t, account.GetAnnotations()[csiownership.OwnerAnnotation], "the CSI ownership patch applied")
		require.Zero(t, ownUpdateEntries(account), "%v", account.GetManagedFields())
	})

	// Criterion 51: objects an earlier agent created, or the agent patched,
	// carry its Update ownership; an apply whose only conflicts are those
	// migrates them and applies.
	t.Run("earlier create and feature patch", func(t *testing.T) {
		_, err := configMaps.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "legacy-config", "namespace": ns},
			"data": map[string]any{"a": "1"}}}, metav1.CreateOptions{FieldManager: "cefiro-storage-agent"})
		require.NoError(t, err)
		require.Empty(t, run(t, featurePatch("legacy-config", `{"data":{"b":"1"}}`)).GetUpdateResourceResponse().GetError())

		require.Empty(t, manifest(t, featureApply(configMap("legacy-config", `{"a": "2", "b": "2"}`))))
		require.Equal(t, map[string]any{"a": "2", "b": "2"}, liveData(t, "legacy-config"))
		live, err := configMaps.Get(ctx, "legacy-config", metav1.GetOptions{})
		require.NoError(t, err)
		require.Zero(t, ownUpdateEntries(live), "%v", live.GetManagedFields())
	})

	t.Run("applied, patched by a feature, applied again", func(t *testing.T) {
		require.Empty(t, manifest(t, featureApply(configMap("values-config", `{"a": "1"}`))))
		require.Empty(t, run(t, featurePatch("values-config", `{"data":{"a":"2"}}`)).GetUpdateResourceResponse().GetError())
		require.Empty(t, manifest(t, featureApply(configMap("values-config", `{"a": "3"}`))))
		require.Equal(t, map[string]any{"a": "3"}, liveData(t, "values-config"))
	})

	// Criterion 51: ownership held by any other manager still conflicts, and
	// nothing is written, the agent's own ownership included.
	t.Run("another manager blocks without any write", func(t *testing.T) {
		_, err := configMaps.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "shared-config", "namespace": ns},
			"data": map[string]any{"a": "1"}}}, metav1.CreateOptions{FieldManager: "helm"})
		require.NoError(t, err)
		require.Empty(t, run(t, featurePatch("shared-config", `{"data":{"b":"1"}}`)).GetUpdateResourceResponse().GetError())
		before, err := configMaps.Get(ctx, "shared-config", metav1.GetOptions{})
		require.NoError(t, err)

		failure := manifest(t, featureApply(configMap("shared-config", `{"a": "2", "b": "2"}`)))
		require.Contains(t, failure, `"helm"`)
		require.Contains(t, failure, "nothing was applied")
		after, err := configMaps.Get(ctx, "shared-config", metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, before.GetResourceVersion(), after.GetResourceVersion(), "a refused apply writes nothing, not even the agent's own ownership")
		require.Equal(t, before.GetManagedFields(), after.GetManagedFields())
	})

	// Criterion 52: the generic editor applies under its own field manager,
	// so a partial editor apply never prunes what a feature applied, a
	// conflicting value fails, and a feature re-apply keeps the editor's.
	t.Run("editor and feature keep each other's fields", func(t *testing.T) {
		require.Empty(t, manifest(t, featureApply(configMap("operator-config", `{"a": "1", "b": "1"}`))))
		require.Empty(t, manifest(t, editorApply(configMap("operator-config", `{"c": "1"}`))))
		require.Equal(t, map[string]any{"a": "1", "b": "1", "c": "1"}, liveData(t, "operator-config"), "a partial editor apply keeps the feature's fields")

		failure := manifest(t, editorApply(configMap("operator-config", `{"a": "9"}`)))
		require.Contains(t, failure, `conflict with "cefiro-storage-agent"`)
		require.Equal(t, "1", liveData(t, "operator-config")["a"])

		require.Empty(t, manifest(t, featureApply(configMap("operator-config", `{"a": "1", "b": "1"}`))))
		require.Equal(t, "1", liveData(t, "operator-config")["c"], "a feature re-apply keeps the editor's field")
		live, err := configMaps.Get(ctx, "operator-config", metav1.GetOptions{})
		require.NoError(t, err)
		managers := []string{}
		for _, entry := range live.GetManagedFields() {
			managers = append(managers, entry.Manager+"/"+string(entry.Operation))
		}
		require.Contains(t, strings.Join(managers, ","), "cefiro-editor/Apply")
	})

	// Criterion 29: an editor patch is recorded as cefiro-editor, so a
	// feature apply never migrates its fields as the agent's own: it keeps
	// a field the editor added, and conflicts with "cefiro-editor" on a value
	// the editor changed, writing nothing.
	t.Run("editor patch and feature apply keep each other's fields", func(t *testing.T) {
		require.Empty(t, manifest(t, featureApply(configMap("patched-config", `{"a": "1"}`))))
		require.Empty(t, run(t, editorPatch("patched-config", `{"data":{"u":"user-added"}}`)).GetUpdateResourceResponse().GetError())
		require.Empty(t, manifest(t, featureApply(configMap("patched-config", `{"a": "2"}`))))
		require.Equal(t, map[string]any{"a": "2", "u": "user-added"}, liveData(t, "patched-config"), "a feature apply keeps the editor's field")

		require.Empty(t, run(t, editorPatch("patched-config", `{"data":{"a":"user"}}`)).GetUpdateResourceResponse().GetError())
		before, err := configMaps.Get(ctx, "patched-config", metav1.GetOptions{})
		require.NoError(t, err)
		failure := manifest(t, featureApply(configMap("patched-config", `{"a": "3"}`)))
		require.Contains(t, failure, `conflict with "cefiro-editor"`)
		require.Contains(t, failure, "nothing was applied")
		after, err := configMaps.Get(ctx, "patched-config", metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, before.GetResourceVersion(), after.GetResourceVersion(), "the refused apply migrates nothing")
		require.Equal(t, map[string]any{"a": "user", "u": "user-added"}, liveData(t, "patched-config"))
	})

	// Criteria 29 and 51: on an object an older agent created (its Update
	// ownership), an editor patch's field survives the migration a feature
	// apply makes for its own conflicting field.
	t.Run("editor patch survives the migration of the agent's own fields", func(t *testing.T) {
		_, err := configMaps.Create(ctx, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "older-config", "namespace": ns},
			"data": map[string]any{"a": "1"}}}, metav1.CreateOptions{FieldManager: "cefiro-storage-agent"})
		require.NoError(t, err)
		require.Empty(t, run(t, editorPatch("older-config", `{"data":{"u":"user-added"}}`)).GetUpdateResourceResponse().GetError())
		require.Empty(t, manifest(t, featureApply(configMap("older-config", `{"a": "2"}`))))
		require.Equal(t, map[string]any{"a": "2", "u": "user-added"}, liveData(t, "older-config"))
		live, err := configMaps.Get(ctx, "older-config", metav1.GetOptions{})
		require.NoError(t, err)
		require.Zero(t, ownUpdateEntries(live), "%v", live.GetManagedFields())
	})
}

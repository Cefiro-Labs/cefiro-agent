//go:build envtest

package commandstream

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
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
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
)

// A team's merge patch names metadata.uid (docs/specs/partition-delegation.md, criterion 31): against a real
// kube-apiserver, a patch carrying the UID of an object deleted and created again under the same name is refused
// (422, metadata.uid immutable) and writes nothing, while the same patch with the current UID applies. The report
// of the new object is held back by construction: no discoverer runs. Opt-in, as the proofs of
// kubernetes-writes.md criteria 51 and 52:
//
//	KUBEBUILDER_ASSETS=$(setup-envtest use 1.37.x -p path) \
//	  go test -tags envtest -run TestAMergePatchNamingAReplacedUIDIsRefusedAndWritesNothing ./internal/services/commandstream/
func TestAMergePatchNamingAReplacedUIDIsRefusedAndWritesNothing(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)

	// Structural stand-ins for the two Rook and Object Bucket kinds a team patches.
	type kindUnderTest struct {
		group, version, kind, plural, namespace, name string
		spec, patch                                   map[string]any
		field                                         []string
	}
	kinds := []kindUnderTest{
		{"ceph.rook.io", "v1", "CephBlockPoolRadosNamespace", "cephblockpoolradosnamespaces", "team-a", "ns1",
			map[string]any{"blockPoolName": "pool", "mirroring": map[string]any{"mode": "image"}},
			map[string]any{"mirroring": map[string]any{"mode": "pool"}}, []string{"spec", "mirroring", "mode"}},
		{"objectbucket.io", "v1alpha1", "ObjectBucketClaim", "objectbucketclaims", "team-a", "claim1",
			map[string]any{"storageClassName": "buckets", "additionalConfig": map[string]any{"bucketPolicy": "{}"}},
			map[string]any{"additionalConfig": map[string]any{"bucketPolicy": "{\"v\":1}"}}, []string{"spec", "additionalConfig", "bucketPolicy"}},
	}
	for _, k := range kinds {
		_, err = apiext.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, &apiextv1.CustomResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: k.plural + "." + k.group},
			Spec: apiextv1.CustomResourceDefinitionSpec{
				Group: k.group, Scope: apiextv1.NamespaceScoped,
				Names: apiextv1.CustomResourceDefinitionNames{Kind: k.kind, Plural: k.plural, Singular: k.plural[:len(k.plural)-1], ListKind: k.kind + "List"},
				Versions: []apiextv1.CustomResourceDefinitionVersion{{Name: k.version, Served: true, Storage: true,
					Schema: &apiextv1.CustomResourceValidation{OpenAPIV3Schema: &apiextv1.JSONSchemaProps{Type: "object",
						XPreserveUnknownFields: ptr.To(true)}}}},
			}}, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		for _, k := range kinds {
			crd, err := apiext.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, k.plural+"."+k.group, metav1.GetOptions{})
			if err != nil {
				return false
			}
			established := false
			for _, c := range crd.Status.Conditions {
				established = established || (c.Type == apiextv1.Established && c.Status == apiextv1.ConditionTrue)
			}
			if !established {
				return false
			}
		}
		return true
	}, 30*time.Second, 100*time.Millisecond)
	_, err = dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}).Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "team-a"}}}, metav1.CreateOptions{})
	require.NoError(t, err)

	mapper, err := kube.NewMapper(cfg, logger)
	require.NoError(t, err)
	rm, err := kube.NewResourceManager(dyn, typed, apiext.ApiextensionsV1(), mapper.RESTMapping, logger)
	require.NoError(t, err)
	d := withoutPolicyGate(NewCommandDispatcher(logger, rm, nil, nil, newRunContext(ctx)))
	d.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}

	for _, k := range kinds {
		t.Run(k.kind, func(t *testing.T) {
			res := dyn.Resource(schema.GroupVersionResource{Group: k.group, Version: k.version, Resource: k.plural}).Namespace(k.namespace)
			object := func() *unstructured.Unstructured {
				return &unstructured.Unstructured{Object: map[string]any{"apiVersion": k.group + "/" + k.version, "kind": k.kind,
					"metadata": map[string]any{"name": k.name, "namespace": k.namespace}, "spec": k.spec}}
			}
			old, err := res.Create(ctx, object(), metav1.CreateOptions{FieldManager: "envtest-setup"})
			require.NoError(t, err)
			require.NoError(t, res.Delete(ctx, k.name, metav1.DeleteOptions{}))
			replaced, err := res.Create(ctx, object(), metav1.CreateOptions{FieldManager: "envtest-setup"})
			require.NoError(t, err)
			require.NotEqual(t, old.GetUID(), replaced.GetUID())

			sequence := 0
			var notStarted bool
			patch := func(uid string) *v1.UpdateResourceResponse {
				sequence++
				raw, err := json.Marshal(map[string]any{"metadata": map[string]any{"uid": uid}, "spec": k.patch})
				require.NoError(t, err)
				result := d.dispatch(ctx, &v1.Command{Id: k.name + string(rune('a'+sequence)), Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
					ApiVersion: k.group + "/" + k.version, Group: k.group, Kind: k.kind, Namespace: k.namespace, Name: k.name, PatchType: "merge", PatchData: string(raw)}}})
				notStarted = result.GetMutationNotStarted()
				response := result.GetUpdateResourceResponse()
				require.NotNil(t, response, "the answer is the update response: %v", result)
				return response
			}

			refused := patch(string(old.GetUID()))
			assert.NotEmpty(t, refused.GetError(), "the stale UID is refused")
			assert.Contains(t, refused.GetError(), "metadata.uid")
			assert.Contains(t, refused.GetError(), "immutable")
			assert.True(t, notStarted, "the refusal is a confirmed rejection (mutation_not_started)")
			untouched, err := res.Get(ctx, k.name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.Equal(t, replaced.GetResourceVersion(), untouched.GetResourceVersion(), "the new object is not written")
			assert.Equal(t, replaced.Object["spec"], untouched.Object["spec"])
			for _, entry := range untouched.GetManagedFields() {
				assert.NotEqual(t, "cefiro-storage-agent", entry.Manager, "no field of the new object is owned by the agent")
			}

			applied := patch(string(replaced.GetUID()))
			assert.Empty(t, applied.GetError(), "the control: the current UID applies")
			after, err := res.Get(ctx, k.name, metav1.GetOptions{})
			require.NoError(t, err)
			value, _, _ := unstructured.NestedString(after.Object, k.field...)
			want, _, _ := unstructured.NestedString(map[string]any{"spec": k.patch}, k.field...)
			assert.Equal(t, want, value)
		})
	}
}

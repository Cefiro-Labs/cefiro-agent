package handlers

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/csiownership"

	"github.com/stretchr/testify/require"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	k8stesting "k8s.io/client-go/testing"
)

// A CSI installation bundle whose Driver create fails after a clean
// pre-flight leaves the ServiceAccount and Role it created without
// ownership. The answer counts the Driver as the one document that failed to
// apply and the other two as created without established ownership, and
// leads with the Driver's own Kubernetes error, which the API audits. It
// never says that every document failed: two exist
// (docs/specs/kubernetes-writes.md, criterion 6).
func TestPartialCSIBundleAnswerLeadsWithTheFailedWrite(t *testing.T) {
	resources := map[string]schema.GroupVersionResource{
		"ServiceAccount": {Version: "v1", Resource: "serviceaccounts"},
		"Role":           {Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"},
		"Driver":         {Group: "csi.ceph.io", Version: "v1", Resource: "drivers"},
	}
	mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		gvr, ok := resources[gvk.Kind]
		if !ok {
			return nil, &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
		}
		return &meta.RESTMapping{GroupVersionKind: gvk, Resource: gvr, Scope: meta.RESTScopeNamespace}, nil
	}
	client := fake.NewSimpleDynamicClient(scheme.Scheme)
	// The pre-flight's dry-runs persist nothing; the Driver's real Create is
	// refused after the auxiliaries before it were created.
	client.PrependReactor("create", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
		create := action.(k8stesting.CreateActionImpl)
		if len(create.GetCreateOptions().DryRun) > 0 {
			return true, create.GetObject(), nil
		}
		if action.GetResource().Resource == "drivers" {
			return true, nil, k8serrors.NewForbidden(resources["Driver"].GroupResource(), "rbd.csi.ceph.com", errors.New("exceeded quota"))
		}
		return false, nil, nil
	})
	rm, err := kube.NewResourceManager(client, kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), mapper, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	label := "\n  labels:\n    " + csiownership.InstallationLabel + ": installation\n"
	bundle := "apiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: rbd-nodeplugin\n  namespace: ceph-csi" + label +
		"---\napiVersion: rbac.authorization.k8s.io/v1\nkind: Role\nmetadata:\n  name: rbd-nodeplugin\n  namespace: ceph-csi" + label +
		"rules:\n- apiGroups: [\"\"]\n  resources: [\"configmaps\"]\n  verbs: [\"get\"]\n" +
		"---\napiVersion: csi.ceph.io/v1\nkind: Driver\nmetadata:\n  name: rbd.csi.ceph.com\n  namespace: ceph-csi" + label

	result := HandleCreateYAML(t.Context(), "id", rm, &pb.ApplyYamlRequest{Yaml: bundle})

	require.False(t, result.MutationNotStarted, "two objects were created")
	resp := result.GetApplyYamlResponse()
	require.NotNil(t, resp)
	require.Equal(t, `1 of 3 documents failed to apply; 2 created without established ownership (first error: Driver/rbd.csi.ceph.com: drivers.csi.ceph.io "rbd.csi.ceph.com" is forbidden: exceeded quota)`, resp.GetError())
	var summary struct {
		Applied   int                    `json:"applied"`
		Failed    int                    `json:"failed"`
		Resources []kube.AppliedResource `json:"resources"`
	}
	require.NoError(t, json.Unmarshal([]byte(resp.GetJsonOutput()), &summary))
	require.Equal(t, 0, summary.Applied)
	require.Equal(t, 3, summary.Failed, "json_output counts every document not reported applied")
	require.Len(t, summary.Resources, 3)
	for _, r := range summary.Resources[:2] {
		require.Equal(t, "created CSI resource ownership not established: bundle incomplete", r.Error, r.Kind)
	}
}

package handlers

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/mock"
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

func TestDeleteRejectionEvidence(t *testing.T) {
	for _, tc := range []struct {
		name            string
		err             error
		force, rejected bool
	}{
		{"forbidden", k8serrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "pod", errors.New("denied")), false, true},
		{"conflict", k8serrors.NewConflict(schema.GroupResource{Resource: "pods"}, "pod", errors.New("UID changed")), false, true},
		{"timeout", context.DeadlineExceeded, false, false},
		{"server timeout", k8serrors.NewTimeoutError("unknown result", 1), false, false},
		{"unknown", errors.New("connection lost"), false, false},
		{"force partial failure", k8serrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "pod", errors.New("finalizer patch denied")), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var result *pb.CommandResult
			if tc.force {
				req := &pb.GuardedDeleteResourceRequest{Resource: newDeleteReq(), ExpectedUid: "observed"}
				req.Resource.Force = true
				rm := new(MockResourceManager)
				rm.On("DeleteResourceIfUID", mock.Anything, mock.Anything, "ns", "pvc", "observed", "", true).Return(tc.err).Once()
				result = HandleGuardedDeleteResource(t.Context(), "id", rm, req)
				rm.AssertExpectations(t)
			} else {
				rm := new(MockResourceManager)
				rm.On("DeleteResource", mock.Anything, mock.Anything, "ns", "pvc").Return(tc.err)
				result = HandleDeleteResource(t.Context(), "id", rm, newDeleteReq())
				rm.AssertExpectations(t)
			}
			require.Equal(t, tc.rejected, result.MutationNotStarted)
			require.NotEmpty(t, result.GetDeleteResourceResponse().Error)
		})
	}
}

// A strategic merge patch of a custom resource is answered 415 by the
// apiserver before any change, and strategic is the default patch type. 413
// and 406 are refused before the write too (docs/specs/agent-mutation-lifecycle.md,
// mutation_not_started).
func TestUnsupportedMediaTypeIsNotStarted(t *testing.T) {
	pools := schema.GroupResource{Group: "ceph.rook.io", Resource: "cephblockpools"}
	for name, err := range map[string]error{
		"415 strategic patch of a custom resource": k8serrors.NewGenericServerResponse(http.StatusUnsupportedMediaType, "patch", pools, "pool", "the body of the request was in an unknown format", 0, false),
		"413 request entity too large":             k8serrors.NewRequestEntityTooLargeError("limit is 3145728"),
		"406 not acceptable":                       k8serrors.NewGenericServerResponse(http.StatusNotAcceptable, "patch", pools, "pool", "", 0, false),
	} {
		t.Run(name, func(t *testing.T) {
			rm := new(MockResourceManager)
			rm.On("PatchResource", mock.Anything, mock.Anything, "rook-ceph", "pool", mock.Anything, mock.Anything).Return(nil, err)
			rm.On("DeleteResource", mock.Anything, mock.Anything, "rook-ceph", "pool").Return(err)
			update := HandleUpdateResource(t.Context(), "update", rm, nil, &pb.UpdateResourceRequest{
				Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephBlockPool", Namespace: "rook-ceph", Name: "pool",
				PatchData: `{"spec":{"replicated":{"size":3}}}`})
			require.NotEmpty(t, update.GetUpdateResourceResponse().GetError())
			require.True(t, update.MutationNotStarted, "patch")
			del := HandleDeleteResource(t.Context(), "delete", rm, &pb.DeleteResourceRequest{
				Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephBlockPool", Namespace: "rook-ceph", Name: "pool"})
			require.NotEmpty(t, del.GetDeleteResourceResponse().GetError())
			require.True(t, del.MutationNotStarted, "delete")
			restart := HandleRestartResource(t.Context(), "restart", &pb.RestartResourceRequest{
				Kind: "Deployment", Namespace: "rook-ceph", Name: "pool"}, rm, slog.New(slog.NewTextHandler(io.Discard, nil)))
			require.NotEmpty(t, restart.GetRestartResourceResponse().GetError())
			require.True(t, restart.MutationNotStarted, "restart")
		})
	}
}

// notStartedCluster is a real ResourceManager over fake clients that knows
// ConfigMaps (namespaced), StorageClasses (cluster-scoped) and Deployments,
// and records every request.
func notStartedCluster(t *testing.T) (*kube.ResourceManager, *fake.FakeDynamicClient) {
	t.Helper()
	mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		switch gvk.Kind {
		case "ConfigMap":
			return &meta.RESTMapping{GroupVersionKind: gvk, Resource: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, Scope: meta.RESTScopeNamespace}, nil
		case "Deployment":
			return &meta.RESTMapping{GroupVersionKind: gvk, Resource: schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}, Scope: meta.RESTScopeNamespace}, nil
		case "StorageClass":
			return &meta.RESTMapping{GroupVersionKind: gvk, Resource: schema.GroupVersionResource{Group: "storage.k8s.io", Version: "v1", Resource: "storageclasses"}, Scope: meta.RESTScopeRoot}, nil
		}
		return nil, &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
	}
	client := fake.NewSimpleDynamicClient(scheme.Scheme)
	rm, err := kube.NewResourceManager(client, kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), mapper, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	return rm, client
}

// The resource manager refuses some writes before sending anything: an
// unknown kind, a namespaced kind without a namespace, a namespace on a
// cluster-scoped kind; the delete handler refuses a missing kind or name.
// Nothing reached the cluster, so each answer sets mutation_not_started and
// the API can release the reservation. A forced delete still never sets it.
func TestPreRequestRefusalsCarryNotStartedEvidence(t *testing.T) {
	patch := func(kind, namespace, name string) func(*kube.ResourceManager) *pb.CommandResult {
		return func(rm *kube.ResourceManager) *pb.CommandResult {
			return HandleUpdateResource(t.Context(), "id", rm, nil, &pb.UpdateResourceRequest{ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: name, PatchType: "merge", PatchData: `{"metadata":{"labels":{"a":"b"}}}`})
		}
	}
	del := func(kind, namespace, name string) func(*kube.ResourceManager) *pb.CommandResult {
		return func(rm *kube.ResourceManager) *pb.CommandResult {
			return HandleDeleteResource(t.Context(), "id", rm, &pb.DeleteResourceRequest{ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: name})
		}
	}
	guarded := func(kind, namespace, name string, force bool) func(*kube.ResourceManager) *pb.CommandResult {
		return func(rm *kube.ResourceManager) *pb.CommandResult {
			return HandleGuardedDeleteResource(t.Context(), "id", rm, &pb.GuardedDeleteResourceRequest{
				Resource: &pb.DeleteResourceRequest{ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: name, Force: force}, ExpectedUid: "uid"})
		}
	}
	for _, tc := range []struct {
		name       string
		run        func(*kube.ResourceManager) *pb.CommandResult
		notStarted bool
	}{
		{"patch of an unknown kind", patch("Widget", "ns", "w"), true},
		{"patch of a namespaced kind without a namespace", patch("ConfigMap", "", "cfg"), true},
		{"patch of a cluster-scoped kind with a namespace", patch("StorageClass", "ns", "fast"), true},
		{"delete of an unknown kind", del("Widget", "ns", "w"), true},
		{"delete of a namespaced kind without a namespace", del("ConfigMap", "", "cfg"), true},
		{"delete of a cluster-scoped kind with a namespace", del("StorageClass", "ns", "fast"), true},
		{"delete without a name", del("ConfigMap", "ns", ""), true},
		{"delete without a kind", del("", "ns", "cfg"), true},
		{"guarded delete of an unknown kind", guarded("Widget", "ns", "w", false), true},
		{"forced delete of an unknown kind", guarded("Widget", "ns", "w", true), false},
		{"restart without a namespace", func(rm *kube.ResourceManager) *pb.CommandResult {
			return HandleRestartResource(t.Context(), "id", &pb.RestartResourceRequest{Kind: "Deployment", Name: "web"}, rm, slog.New(slog.NewTextHandler(io.Discard, nil)))
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rm, client := notStartedCluster(t)
			result := tc.run(rm)
			require.Equal(t, "id", result.CommandId)
			require.Equal(t, tc.notStarted, result.MutationNotStarted)
			require.Empty(t, client.Actions(), "nothing reached the cluster")
			require.True(t, commandFailed(result))
		})
	}
}

// An apply or create whose pre-flight failed sent only dry-run requests:
// nothing was written. It answers a flagged ErrorResponse, which the API
// accepts as a confirmed rejection for every mutating payload; partial
// runtime failures and any other error stay uncertain.
func TestApplyPreflightFailureIsFlaggedErrorResponse(t *testing.T) {
	const manifest = "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: cfg\n  namespace: ns\ndata:\n  a: \"1\"\n"
	for name, handle := range map[string]func(context.Context, string, kube.CommandResourceManager, *pb.ApplyYamlRequest) *pb.CommandResult{
		"apply":        HandleApplyYAML,
		"create":       HandleCreateYAML,
		"editor apply": HandleEditorApplyYAML,
	} {
		t.Run(name, func(t *testing.T) {
			rm, client := notStartedCluster(t)
			refuse := func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, k8serrors.NewInvalid(schema.GroupKind{Kind: "ConfigMap"}, "cfg", nil)
			}
			client.PrependReactor("patch", "configmaps", refuse)
			client.PrependReactor("create", "configmaps", refuse)

			result := handle(t.Context(), "id", rm, &pb.ApplyYamlRequest{Yaml: manifest})
			require.True(t, result.MutationNotStarted)
			require.Contains(t, result.GetErrorResponse().GetError(), "pre-flight validation failed")
			for _, action := range client.Actions() {
				require.Contains(t, []string{"patch", "create"}, action.GetVerb())
				var dryRun []string
				switch a := action.(type) {
				case k8stesting.PatchActionImpl:
					dryRun = a.GetPatchOptions().DryRun
				case k8stesting.CreateActionImpl:
					dryRun = a.GetCreateOptions().DryRun
				}
				require.NotEmpty(t, dryRun, "only dry-run requests were sent")
			}
		})
	}
	t.Run("empty manifest", func(t *testing.T) {
		result := HandleApplyYAML(t.Context(), "id", nil, &pb.ApplyYamlRequest{})
		require.True(t, result.MutationNotStarted)
		require.Contains(t, result.GetErrorResponse().GetError(), "empty manifest")
	})
	t.Run("an error without evidence stays uncertain", func(t *testing.T) {
		rm := new(MockResourceManager)
		rm.On("ApplyManifest", mock.Anything, mock.Anything).Return(nil, errors.New("connection reset")).Once()
		result := HandleApplyYAML(t.Context(), "id", rm, &pb.ApplyYamlRequest{Yaml: manifest})
		require.False(t, result.MutationNotStarted)
		require.Equal(t, "connection reset", result.GetApplyYamlResponse().GetError())
	})
	t.Run("a partial runtime failure stays uncertain", func(t *testing.T) {
		rm := new(MockResourceManager)
		rm.On("ApplyManifest", mock.Anything, mock.Anything).Return([]kube.AppliedResource{{Kind: "ConfigMap", Name: "cfg", Error: "denied"}}, nil).Once()
		result := HandleApplyYAML(t.Context(), "id", rm, &pb.ApplyYamlRequest{Yaml: manifest})
		require.False(t, result.MutationNotStarted)
		require.Contains(t, result.GetApplyYamlResponse().GetError(), "failed to apply")
	})
}

// commandFailed reports whether a handler answered with an error, in any of
// the shapes the write handlers use.
func commandFailed(result *pb.CommandResult) bool {
	return result.GetErrorResponse() != nil || result.GetUpdateResourceResponse().GetError() != "" ||
		result.GetDeleteResourceResponse().GetError() != "" || result.GetApplyYamlResponse().GetError() != "" ||
		result.GetRestartResourceResponse().GetError() != ""
}

// A write refused because its kind's CRD is confirmed absent answers the typed
// ErrorResponse, flagged mutation_not_started (object storage criterion 322).
func TestMutationRejectionCarriesTheKindCode(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "objectbucket.io", Version: "v1alpha1", Kind: "ObjectBucketClaim"}
	absent := kube.NotStarted(&kube.KindNotInstalledError{GVK: gvk, Err: errors.New("unknown resource kind (no CRD installed)")})

	check := func(t *testing.T, result *pb.CommandResult) {
		t.Helper()
		require.True(t, result.MutationNotStarted)
		er := result.GetErrorResponse()
		require.NotNil(t, er)
		require.Equal(t, KindNotInstalledCode, er.GetCode())
		require.Equal(t, "objectbucket.io", er.GetGroup())
		require.Equal(t, "ObjectBucketClaim", er.GetKind())
	}

	t.Run("delete", func(t *testing.T) {
		rm := new(MockResourceManager)
		rm.On("DeleteResource", mock.Anything, mock.Anything, "ns", "pvc").Return(absent)
		check(t, HandleDeleteResource(t.Context(), "id", rm, newDeleteReq()))
	})

	t.Run("an untyped refusal keeps its own response", func(t *testing.T) {
		rm := new(MockResourceManager)
		rm.On("DeleteResource", mock.Anything, mock.Anything, "ns", "pvc").Return(kube.NotStarted(errors.New("refused")))
		result := HandleDeleteResource(t.Context(), "id", rm, newDeleteReq())
		require.Nil(t, result.GetErrorResponse())
		require.NotEmpty(t, result.GetDeleteResourceResponse().Error)
	})
}

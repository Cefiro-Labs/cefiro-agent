package handlers

import (
	"context"
	"errors"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// stubPatchNotifier returns a PatchNotifier that answers ok, and whether it
// was called.
func stubPatchNotifier(ok bool) (PatchNotifier, *bool) {
	called := new(bool)
	return func(schema.GroupVersionKind, *unstructured.Unstructured) bool {
		*called = true
		return ok
	}, called
}

func TestHandleUpdateResource(t *testing.T) {
	cmdID := uuid.New().String()
	validPatchData := `{"spec":{"replicas":3}}`

	t.Run("missing name returns error", func(t *testing.T) {
		req := &pb.UpdateResourceRequest{PatchData: validPatchData}
		result := HandleUpdateResource(context.Background(), cmdID, nil, nil, req)
		resp := result.GetUpdateResourceResponse()
		require.NotNil(t, resp)
		assert.Contains(t, resp.GetError(), "name is required")
	})

	t.Run("missing patch data returns error", func(t *testing.T) {
		req := &pb.UpdateResourceRequest{Name: "demo"}
		result := HandleUpdateResource(context.Background(), cmdID, nil, nil, req)
		resp := result.GetUpdateResourceResponse()
		require.NotNil(t, resp)
		assert.Contains(t, resp.GetError(), "Patch data is required")
	})

	t.Run("invalid patch type returns error", func(t *testing.T) {
		req := &pb.UpdateResourceRequest{Name: "demo", PatchData: validPatchData, PatchType: "yaml"}
		result := HandleUpdateResource(context.Background(), cmdID, nil, nil, req)
		resp := result.GetUpdateResourceResponse()
		require.NotNil(t, resp)
		assert.Contains(t, resp.GetError(), "Invalid patch type")
	})

	t.Run("invalid JSON patch data returns error", func(t *testing.T) {
		req := &pb.UpdateResourceRequest{Name: "demo", PatchData: "not-json"}
		result := HandleUpdateResource(context.Background(), cmdID, nil, nil, req)
		resp := result.GetUpdateResourceResponse()
		require.NotNil(t, resp)
		assert.Contains(t, resp.GetError(), "Invalid patch data")
	})

	t.Run("patch failure surfaces error", func(t *testing.T) {
		mockRM := new(MockResourceManager)
		req := &pb.UpdateResourceRequest{
			Group: "apps", ApiVersion: "v1", Kind: "Deployment",
			Namespace: "default", Name: "my-deployment", PatchData: validPatchData,
		}
		mockRM.On("PatchResource", mock.Anything, mock.Anything, "default", "my-deployment", mock.Anything, types.StrategicMergePatchType).
			Return(nil, errors.New("patch failed")).Once()
		notifier, notified := stubPatchNotifier(true)

		result := HandleUpdateResource(context.Background(), cmdID, mockRM, notifier, req)
		resp := result.GetUpdateResourceResponse()
		require.NotNil(t, resp)
		assert.Equal(t, "patch failed", resp.GetError())
		assert.False(t, *notified, "a failed patch persisted nothing to report")
	})

	t.Run("should patch resource successfully with strategic merge", func(t *testing.T) {
		mockRM := new(MockResourceManager)
		req := &pb.UpdateResourceRequest{
			Group:      "apps",
			ApiVersion: "v1",
			Kind:       "Deployment",
			Namespace:  "default",
			Name:       "my-deployment",
			PatchData:  validPatchData,
			PatchType:  "strategic",
		}

		patchedObject := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "apps/v1",
				"kind":       "Deployment",
			},
		}

		expectedGVK := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
		mockRM.On("PatchResource", mock.Anything, expectedGVK, "default", "my-deployment", []byte(validPatchData), types.StrategicMergePatchType).Return(patchedObject, nil).Once()

		result := HandleUpdateResource(context.Background(), cmdID, mockRM, nil, req)

		require.NotNil(t, result)
		assert.Equal(t, cmdID, result.CommandId)
		responsePayload := result.GetUpdateResourceResponse()
		require.NotNil(t, responsePayload)
		assert.Empty(t, responsePayload.Error)
		mockRM.AssertExpectations(t)
	})

	t.Run("json and merge patch types are accepted", func(t *testing.T) {
		for _, pt := range []struct {
			name      string
			patchType string
			data      string
			want      types.PatchType
		}{
			{"json", "json", `[{"op":"replace","path":"/spec/replicas","value":3}]`, types.JSONPatchType},
			{"merge", "merge", validPatchData, types.MergePatchType},
		} {
			t.Run(pt.name, func(t *testing.T) {
				mockRM := new(MockResourceManager)
				req := &pb.UpdateResourceRequest{
					Name: "svc", PatchData: pt.data, PatchType: pt.patchType,
				}
				patched := &unstructured.Unstructured{Object: map[string]interface{}{"kind": "Service"}}
				mockRM.On("PatchResource", mock.Anything, mock.Anything, "", "svc", mock.Anything, pt.want).
					Return(patched, nil).Once()

				result := HandleUpdateResource(context.Background(), cmdID, mockRM, nil, req)
				resp := result.GetUpdateResourceResponse()
				require.NotNil(t, resp)
				assert.Empty(t, resp.GetError())
				assert.Contains(t, resp.GetJsonOutput(), "Service")
				mockRM.AssertExpectations(t)
			})
		}
	})

	t.Run("notifier is invoked on successful patch", func(t *testing.T) {
		mockRM := new(MockResourceManager)
		notifier, notified := stubPatchNotifier(true)
		req := &pb.UpdateResourceRequest{Name: "demo", PatchData: validPatchData}
		patched := &unstructured.Unstructured{Object: map[string]interface{}{"kind": "ConfigMap"}}
		mockRM.On("PatchResource", mock.Anything, mock.Anything, "", "demo", mock.Anything, types.StrategicMergePatchType).
			Return(patched, nil).Once()

		result := HandleUpdateResource(context.Background(), cmdID, mockRM, notifier, req)
		resp := result.GetUpdateResourceResponse()
		require.NotNil(t, resp)
		assert.Empty(t, resp.GetError())
		assert.True(t, *notified)
	})

	t.Run("notifier returning false still succeeds", func(t *testing.T) {
		mockRM := new(MockResourceManager)
		notifier, notified := stubPatchNotifier(false)
		req := &pb.UpdateResourceRequest{Name: "demo", PatchData: validPatchData}
		patched := &unstructured.Unstructured{Object: map[string]interface{}{"kind": "ConfigMap"}}
		mockRM.On("PatchResource", mock.Anything, mock.Anything, "", "demo", mock.Anything, types.StrategicMergePatchType).
			Return(patched, nil).Once()

		result := HandleUpdateResource(context.Background(), cmdID, mockRM, notifier, req)
		resp := result.GetUpdateResourceResponse()
		require.NotNil(t, resp)
		assert.Empty(t, resp.GetError())
		assert.True(t, *notified)
	})

	t.Run("dry-run uses PatchResourceDryRun and skips notifier", func(t *testing.T) {
		mockRM := new(MockResourceManager)
		notifier, notified := stubPatchNotifier(true)
		req := &pb.UpdateResourceRequest{Name: "demo", PatchData: validPatchData, DryRun: true}
		patched := &unstructured.Unstructured{Object: map[string]interface{}{"kind": "ConfigMap", "dry": true}}
		mockRM.On("PatchResourceDryRun", mock.Anything, mock.Anything, "", "demo", mock.Anything, types.StrategicMergePatchType).
			Return(patched, nil).Once()

		result := HandleUpdateResource(context.Background(), cmdID, mockRM, notifier, req)
		resp := result.GetUpdateResourceResponse()
		require.NotNil(t, resp)
		assert.Empty(t, resp.GetError())
		assert.False(t, *notified)
		mockRM.AssertExpectations(t)
	})
}

func TestHandleUpdateResource_MarshalError(t *testing.T) {
	rm := new(MockResourceManager)
	rm.On("PatchResource", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(&unstructured.Unstructured{Object: map[string]interface{}{"kind": "Deployment", "invalid": make(chan int)}}, nil).Once()
	res := HandleUpdateResource(context.Background(), "c1", rm, nil, &pb.UpdateResourceRequest{
		Group: "apps", ApiVersion: "v1", Kind: "Deployment", Namespace: "ns", Name: "api",
		PatchData: `{"metadata":{"labels":{"x":"y"}}}`,
	}).GetUpdateResourceResponse()
	assert.Contains(t, res.Error, "unsupported type")
}

// docs/specs/kubernetes-writes.md, criterion 50: the handler sends Kubernetes
// the canonical re-encoding of the patch, never the bytes it received, for a
// patch and for its dry-run; a patch with more than one reading never reaches
// Kubernetes and is refused as not started.
func TestHandleUpdateResourceSendsCanonicalPatch(t *testing.T) {
	for _, tc := range []struct {
		patchType string
		want      types.PatchType
		data      string
		canonical string
	}{
		{"", types.StrategicMergePatchType, "{ \"spec\" : { \"replicas\" : 3 } }", `{"spec":{"replicas":3}}`},
		{"merge", types.MergePatchType, `{"metadata":{"labels":{"b":"1","a":"\u0032"}}}`, `{"metadata":{"labels":{"b":"1","a":"2"}}}`},
		{"json", types.JSONPatchType, `[{"value":3,"path":"/spec/replicas","op":"replace"},{"op":"remove","path":"/spec/x","from":"/ignored"}]`, `[{"op":"replace","path":"/spec/replicas","value":3},{"op":"remove","path":"/spec/x"}]`},
	} {
		for _, dryRun := range []bool{false, true} {
			name := tc.patchType
			if name == "" {
				name = "default"
			}
			if dryRun {
				name += " dry-run"
			}
			t.Run(name, func(t *testing.T) {
				var sent []byte
				rm := new(MockResourceManager)
				write := "PatchResource"
				if dryRun {
					write = "PatchResourceDryRun"
				}
				rm.On(write, mock.Anything, mock.Anything, "apps", "d", mock.Anything, tc.want).
					Run(func(args mock.Arguments) { sent = args.Get(4).([]byte) }).
					Return(&unstructured.Unstructured{Object: map[string]interface{}{"kind": "Deployment"}}, nil).Once()
				res := HandleUpdateResource(context.Background(), "c1", rm, nil, &pb.UpdateResourceRequest{
					Group: "apps", ApiVersion: "v1", Kind: "Deployment", Namespace: "apps", Name: "d", PatchType: tc.patchType, PatchData: tc.data, DryRun: dryRun,
				})
				require.Empty(t, res.GetUpdateResourceResponse().GetError())
				require.Equal(t, tc.canonical, string(sent))
			})
		}
	}
	for _, tc := range []struct{ patchType, data string }{
		{"json", `[{"op":"remove","path":"/metadata/finalizers","Op":"test"}]`},
		{"json", `[{"op":"remove","path":"x/metadata/finalizers"}]`},
		{"json", `{"spec":{}}`},
		{"merge", `{"spec":{},"spec":{"replicas":0}}`},
		{"strategic", `[]`},
	} {
		t.Run(tc.data, func(t *testing.T) {
			rm := new(MockResourceManager)
			result := HandleUpdateResource(context.Background(), "c1", rm, nil, &pb.UpdateResourceRequest{
				Group: "apps", ApiVersion: "v1", Kind: "Deployment", Namespace: "apps", Name: "d", PatchType: tc.patchType, PatchData: tc.data,
			})
			assert.Contains(t, result.GetUpdateResourceResponse().GetError(), "Invalid patch data")
			assert.True(t, result.GetMutationNotStarted())
			rm.AssertNotCalled(t, "PatchResource", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// docs/specs/kubernetes-writes.md, criterion 29: an editor patch, dry-run
// included, goes only through PatchEditorResource (the editor's field
// manager), never through a feature patch or a feature dry-run.
func TestHandleEditorUpdateResourceNeverPatchesAsAFeature(t *testing.T) {
	req := func(dryRun bool) *pb.UpdateResourceRequest {
		return &pb.UpdateResourceRequest{ApiVersion: "v1", Kind: "ConfigMap", Namespace: "apps", Name: "c", PatchType: "merge", PatchData: `{"data":{"u":"1"}}`, DryRun: dryRun}
	}
	for _, dryRun := range []bool{false, true} {
		t.Run(map[bool]string{false: "patch", true: "dry-run"}[dryRun], func(t *testing.T) {
			rm := new(MockResourceManager)
			rm.On("PatchEditorResource", mock.Anything, schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}, "apps", "c", []byte(`{"data":{"u":"1"}}`), types.MergePatchType, dryRun).
				Return(&unstructured.Unstructured{Object: map[string]interface{}{"kind": "ConfigMap"}}, nil).Once()
			notifier, notified := stubPatchNotifier(true)
			result := HandleEditorUpdateResource(context.Background(), "c1", rm, notifier, req(dryRun))
			require.Empty(t, result.GetUpdateResourceResponse().GetError())
			assert.Equal(t, !dryRun, *notified, "only a persisted patch is fast-pathed")
			rm.AssertExpectations(t)
			rm.AssertNotCalled(t, "PatchResource", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			rm.AssertNotCalled(t, "PatchResourceDryRun", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

func TestAdminCapsPatchReturnsTypedPreconditionOnlyForIdentityConflicts(t *testing.T) {
	resource := schema.GroupResource{Group: "ceph.rook.io", Resource: "cephobjectstoreusers"}
	kind := schema.GroupKind{Group: resource.Group, Kind: "CephObjectStoreUser"}
	const name = "test-cefiro-admin"
	invalid := func(path *field.Path) error {
		return k8serrors.NewInvalid(kind, name, field.ErrorList{field.Invalid(path, "test", "immutable")})
	}
	for _, tc := range []struct {
		name    string
		err     error
		changed bool
	}{
		{"stale version", k8serrors.NewConflict(resource, name, errors.New("version changed")), true},
		{"gone", k8serrors.NewNotFound(resource, name), true},
		{"recreated", invalid(field.NewPath("metadata", "uid")), true},
		{"other field", invalid(field.NewPath("spec", "capabilities")), false},
		{"unavailable", errors.New("unavailable"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rm := new(MockResourceManager)
			rm.On("PatchResource", mock.Anything, mock.Anything, "agents", name, mock.Anything, types.MergePatchType).Return(nil, tc.err).Once()
			req := &pb.UpdateResourceRequest{Group: kind.Group, ApiVersion: "v1", Kind: kind.Kind, Namespace: "agents", Name: name, PatchType: "merge", PatchData: rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatch, "observed-uid", "7")}
			reply := HandleUpdateResource(t.Context(), "test", rm, nil, req)
			if tc.changed {
				require.Equal(t, pb.AdminCapsPreconditionCode, reply.GetErrorResponse().GetCode())
				require.True(t, reply.GetMutationNotStarted())
			} else {
				require.NotEmpty(t, reply.GetUpdateResourceResponse().GetError())
				require.Empty(t, reply.GetErrorResponse().GetCode())
			}
			rm.AssertExpectations(t)
		})
	}
}

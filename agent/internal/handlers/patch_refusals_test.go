package handlers

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// A dry-run (a patch preview) never reaches the real patch: the feature
// preview goes to PatchResourceDryRun and the editor's to PatchEditorResource
// with dryRun, the would-be object comes back, and nothing is fast-pathed to
// the reporting stream (docs/specs/kubernetes-writes.md, criterion 16). The
// mock has no PatchResource expectation, so a call to it fails the test.
func TestDryRunNeverCallsPatch(t *testing.T) {
	wouldBe := &unstructured.Unstructured{Object: map[string]any{"kind": "ConfigMap", "data": map[string]any{"a": "2"}}}
	for _, editor := range []bool{false, true} {
		t.Run(map[bool]string{false: "feature", true: "editor"}[editor], func(t *testing.T) {
			rm := new(MockResourceManager)
			handle := HandleUpdateResource
			if editor {
				handle = HandleEditorUpdateResource
				rm.On("PatchEditorResource", mock.Anything, mock.Anything, "ns", "cfg", mock.Anything, types.MergePatchType, true).Return(wouldBe, nil).Once()
			} else {
				rm.On("PatchResourceDryRun", mock.Anything, mock.Anything, "ns", "cfg", mock.Anything, types.MergePatchType).Return(wouldBe, nil).Once()
			}
			notifier, notified := stubPatchNotifier(true)
			result := handle(t.Context(), "preview", rm, notifier, &pb.UpdateResourceRequest{
				ApiVersion: "v1", Kind: "ConfigMap", Namespace: "ns", Name: "cfg", PatchType: "merge", PatchData: `{"data":{"a":"2"}}`, DryRun: true})
			require.Empty(t, result.GetUpdateResourceResponse().GetError())
			require.JSONEq(t, `{"kind":"ConfigMap","data":{"a":"2"}}`, result.GetUpdateResourceResponse().GetJsonOutput())
			require.False(t, *notified, "a preview persisted nothing to report")
			rm.AssertExpectations(t)
			rm.AssertNotCalled(t, "PatchResource", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// The patch and restart handlers' mutation_not_started, by case
// (docs/specs/kubernetes-writes.md, criteria 15, 16 and 19). Every validation
// refusal sets it and makes no call. An explicit Kubernetes rejection of the
// one write request (Forbidden, Conflict, NotFound, Invalid) or the resource
// manager's refusal before any request sets it; a timeout or an error after
// the request was sent does not. A dry-run persists nothing, so its failure
// always sets it.
func TestPatchAndRestartRefusalsTable(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	patch := func(mutate func(*pb.UpdateResourceRequest)) *pb.UpdateResourceRequest {
		req := &pb.UpdateResourceRequest{Group: "apps", ApiVersion: "v1", Kind: "Deployment", Namespace: "ns", Name: "web", PatchType: "merge", PatchData: `{"spec":{"replicas":2}}`}
		if mutate != nil {
			mutate(req)
		}
		return req
	}
	restart := func(group, version, kind, name string) *pb.RestartResourceRequest {
		return &pb.RestartResourceRequest{Group: group, ApiVersion: version, Kind: kind, Namespace: "ns", Name: name}
	}
	handlers := map[string]func(context.Context, string, kube.CommandResourceManager, PatchNotifier, *pb.UpdateResourceRequest) *pb.CommandResult{
		"patch":        HandleUpdateResource,
		"editor patch": HandleEditorUpdateResource,
	}

	t.Run("validation", func(t *testing.T) {
		patchRefusals := map[string]*pb.UpdateResourceRequest{
			"nil request":        nil,
			"no name":            patch(func(r *pb.UpdateResourceRequest) { r.Name = "" }),
			"no data":            patch(func(r *pb.UpdateResourceRequest) { r.PatchData = "" }),
			"invalid JSON":       patch(func(r *pb.UpdateResourceRequest) { r.PatchData = "not-json" }),
			"unknown patch type": patch(func(r *pb.UpdateResourceRequest) { r.PatchType = "yaml" }),
			"more than a reading": patch(func(r *pb.UpdateResourceRequest) {
				r.PatchType, r.PatchData = "json", `[{"op":"add","path":"/a","value":1,"PATH":"/b"}]`
			}),
		}
		for name, req := range patchRefusals {
			for handler, handle := range handlers {
				t.Run(handler+"/"+name, func(t *testing.T) {
					rm := new(MockResourceManager) // No expectations: any call fails.
					result := handle(t.Context(), "id", rm, nil, req)
					require.NotEmpty(t, result.GetUpdateResourceResponse().GetError())
					require.True(t, result.MutationNotStarted, "refused before any request")
					rm.AssertExpectations(t)
				})
			}
		}
		restartRefusals := map[string]*pb.RestartResourceRequest{
			"nil request":                nil,
			"no kind":                    restart("apps", "v1", "", "web"),
			"no name":                    restart("apps", "v1", "Deployment", ""),
			"another kind":               restart("", "v1", "Pod", "web"),
			"a CRD named Deployment":     restart("example.com", "v1", "Deployment", "web"),
			"an apps version not served": restart("apps", "v1beta1", "StatefulSet", "web"),
		}
		for name, req := range restartRefusals {
			t.Run("restart/"+name, func(t *testing.T) {
				rm := new(MockResourceManager)
				result := HandleRestartResource(t.Context(), "id", req, rm, logger)
				require.NotEmpty(t, result.GetErrorResponse().GetError())
				require.True(t, result.MutationNotStarted, "refused before any request")
				rm.AssertExpectations(t)
			})
		}
	})

	deployments := schema.GroupResource{Group: "apps", Resource: "deployments"}
	for name, tc := range map[string]struct {
		err      error
		rejected bool
	}{
		"forbidden":                {k8serrors.NewForbidden(deployments, "web", errors.New("denied")), true},
		"conflict":                 {k8serrors.NewConflict(deployments, "web", errors.New("changed")), true},
		"not found":                {k8serrors.NewNotFound(deployments, "web"), true},
		"invalid":                  {k8serrors.NewInvalid(schema.GroupKind{Group: "apps", Kind: "Deployment"}, "web", nil), true},
		"refused before a request": {kube.NotStarted(errors.New("unknown kind")), true},
		"server timeout":           {k8serrors.NewTimeoutError("unknown result", 1), false},
		"deadline":                 {context.DeadlineExceeded, false},
		"connection reset":         {errors.New("connection reset after request was sent"), false},
	} {
		t.Run(name, func(t *testing.T) {
			for _, dryRun := range []bool{false, true} {
				for handler, handle := range handlers {
					rm := new(MockResourceManager)
					switch {
					case handler == "editor patch":
						rm.On("PatchEditorResource", mock.Anything, mock.Anything, "ns", "web", mock.Anything, types.MergePatchType, dryRun).Return(nil, tc.err).Once()
					case dryRun:
						rm.On("PatchResourceDryRun", mock.Anything, mock.Anything, "ns", "web", mock.Anything, types.MergePatchType).Return(nil, tc.err).Once()
					default:
						rm.On("PatchResource", mock.Anything, mock.Anything, "ns", "web", mock.Anything, types.MergePatchType).Return(nil, tc.err).Once()
					}
					result := handle(t.Context(), "id", rm, nil, patch(func(r *pb.UpdateResourceRequest) { r.DryRun = dryRun }))
					require.NotEmpty(t, result.GetUpdateResourceResponse().GetError(), "%s dry-run=%v", handler, dryRun)
					require.Equal(t, tc.rejected || dryRun, result.MutationNotStarted, "%s dry-run=%v", handler, dryRun)
					rm.AssertExpectations(t)
				}
			}
			rm := new(MockResourceManager)
			rm.On("PatchResource", mock.Anything, schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}, "ns", "web", mock.Anything, types.StrategicMergePatchType).Return(nil, tc.err).Once()
			result := HandleRestartResource(t.Context(), "id", restart("", "", "Deployment", "web"), rm, logger)
			require.NotEmpty(t, result.GetRestartResourceResponse().GetError(), "restart")
			require.Equal(t, tc.rejected, result.MutationNotStarted, "restart")
			rm.AssertExpectations(t)
		})
	}
}

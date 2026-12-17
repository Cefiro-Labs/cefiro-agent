package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

func TestHandleRestartResource_UnsupportedKind(t *testing.T) {
	req := &pb.RestartResourceRequest{Kind: "Pod", Name: "demo"}
	result := HandleRestartResource(context.Background(), "cmd-2", req, nil, slog.Default())
	errResp := result.GetErrorResponse()
	require.NotNil(t, errResp)
	assert.Contains(t, errResp.GetError(), "restart not supported")
}

func TestHandleRestartResource_MissingFields(t *testing.T) {
	result := HandleRestartResource(context.Background(), "cmd-3", &pb.RestartResourceRequest{Kind: "Deployment"}, nil, slog.Default())
	errResp := result.GetErrorResponse()
	require.NotNil(t, errResp)
	assert.Contains(t, errResp.GetError(), "kind and name are required")
}

func TestHandleRestartResource_Success(t *testing.T) {
	mockRM := new(MockResourceManager)
	mockRM.On("PatchResource", mock.Anything, mock.Anything, "ns", "web", mock.Anything, types.StrategicMergePatchType).
		Return(&unstructured.Unstructured{}, nil)

	req := &pb.RestartResourceRequest{
		Group: "apps", ApiVersion: "v1", Kind: "Deployment", Namespace: "ns", Name: "web",
	}
	result := HandleRestartResource(context.Background(), "cmd-4", req, mockRM, slog.Default())
	resp := result.GetRestartResourceResponse()
	require.NotNil(t, resp)
	assert.Contains(t, resp.GetMessage(), "Successfully restarted")
	mockRM.AssertExpectations(t)
}

func TestDistinctRestartCommandsChangeTheTemplate(t *testing.T) {
	rm := new(MockResourceManager)
	rm.On("PatchResource", mock.Anything, mock.Anything, "ns", "web", mock.Anything, types.StrategicMergePatchType).Return(&unstructured.Unstructured{}, nil)
	for _, id := range []string{"first", "second"} {
		r := HandleRestartResource(t.Context(), id, &pb.RestartResourceRequest{Kind: "Deployment", Namespace: "ns", Name: "web"}, rm, slog.Default())
		require.Empty(t, r.GetRestartResourceResponse().GetError())
		var patch map[string]any
		require.NoError(t, json.Unmarshal(rm.Calls[len(rm.Calls)-1].Arguments.Get(4).([]byte), &patch))
		got, found, err := unstructured.NestedString(patch, "spec", "template", "metadata", "annotations", "cefiro.io/restart-operation")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, id, got)
	}
}

func TestHandleRestartResource_PatchFailure(t *testing.T) {
	mockRM := new(MockResourceManager)
	mockRM.On("PatchResource", mock.Anything, mock.Anything, "ns", "web", mock.Anything, types.StrategicMergePatchType).
		Return(nil, errors.New("forbidden"))

	req := &pb.RestartResourceRequest{
		Group: "apps", ApiVersion: "v1", Kind: "StatefulSet", Namespace: "ns", Name: "web",
	}
	result := HandleRestartResource(context.Background(), "cmd-5", req, mockRM, slog.Default())
	resp := result.GetRestartResourceResponse()
	require.NotNil(t, resp)
	assert.Contains(t, resp.GetError(), "failed to restart StatefulSet/web")
	assert.Contains(t, resp.GetError(), "forbidden")
	assert.False(t, result.MutationNotStarted, "an error that is not a Kubernetes rejection proves nothing")
	mockRM.AssertExpectations(t)
}

// A restart's PATCH is a write request. When Kubernetes or the resource
// manager refuses it, the handler answers in its own response with the flag,
// never a flagged ErrorResponse, which comes only before any write request
// (docs/specs/agent-mutation-lifecycle.md criterion 50). Its own validation,
// before the PATCH, still answers a flagged ErrorResponse.
func TestRestartPatchRejectionAnswersRestartResponseWithFlag(t *testing.T) {
	deployments := schema.GroupResource{Group: "apps", Resource: "deployments"}
	for name, tc := range map[string]struct {
		err        error
		notStarted bool
	}{
		"forbidden":                {k8serrors.NewForbidden(deployments, "web", errors.New("denied")), true},
		"not found":                {k8serrors.NewNotFound(deployments, "web"), true},
		"refused before a request": {kube.NotStarted(errors.New("unknown kind")), true},
		"timeout":                  {k8serrors.NewTimeoutError("unknown result", 1), false},
		"connection reset":         {errors.New("connection reset after request was sent"), false},
	} {
		t.Run(name, func(t *testing.T) {
			rm := new(MockResourceManager)
			rm.On("PatchResource", mock.Anything, mock.Anything, "ns", "web", mock.Anything, types.StrategicMergePatchType).Return(nil, tc.err)
			result := HandleRestartResource(t.Context(), "restart", &pb.RestartResourceRequest{Kind: "Deployment", Namespace: "ns", Name: "web"}, rm, slog.New(slog.NewTextHandler(io.Discard, nil)))
			require.Equal(t, "restart", result.CommandId)
			require.Nil(t, result.GetErrorResponse(), "a refused write request answers in the restart's own response")
			require.Contains(t, result.GetRestartResourceResponse().GetError(), "failed to restart Deployment/web")
			require.Equal(t, tc.notStarted, result.MutationNotStarted)
			rm.AssertExpectations(t)
		})
	}

	validation := HandleRestartResource(t.Context(), "restart", &pb.RestartResourceRequest{Kind: "Pod", Namespace: "ns", Name: "web"}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NotNil(t, validation.GetErrorResponse(), "validation before the PATCH")
	require.True(t, validation.MutationNotStarted)
}

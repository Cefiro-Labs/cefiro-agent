package handlers

import (
	"context"
	"log/slog"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// A rollout restart targets the apps/v1 workload kinds only. A same-named
// kind in another API group (a CRD called Deployment) is never patched.
func TestRestartRequiresAppsV1(t *testing.T) {
	for _, tc := range []struct{ group, version string }{
		{"evil.example.com", "v1"},
		{"apps", "v1beta1"},
		{"extensions", "v1beta1"},
		{"", "v2"},
	} {
		mockRM := new(MockResourceManager)
		req := &pb.RestartResourceRequest{Group: tc.group, ApiVersion: tc.version, Kind: "Deployment", Namespace: "ns", Name: "web"}
		result := HandleRestartResource(context.Background(), "cmd", req, mockRM, slog.Default())
		require.Contains(t, result.GetErrorResponse().GetError(), "apps/v1", "%s/%s", tc.group, tc.version)
		require.True(t, result.MutationNotStarted)
		mockRM.AssertNotCalled(t, "PatchResource", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	}
	// An empty group and version mean apps/v1, as the API fills them.
	mockRM := new(MockResourceManager)
	mockRM.On("PatchResource", mock.Anything, schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "DaemonSet"}, "ns", "web", mock.Anything, types.StrategicMergePatchType).
		Return(&unstructured.Unstructured{}, nil)
	result := HandleRestartResource(context.Background(), "cmd", &pb.RestartResourceRequest{Kind: "DaemonSet", Namespace: "ns", Name: "web"}, mockRM, slog.Default())
	require.NotNil(t, result.GetRestartResourceResponse())
	mockRM.AssertExpectations(t)
}

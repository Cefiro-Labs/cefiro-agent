package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

// MockResourceManager is the handlers' one fake of the write contract they
// take, kube.CommandResourceManager: every method is recorded, so a test that
// sets no expectation for a call fails on it.
type MockResourceManager struct {
	mock.Mock
}

var _ kube.CommandResourceManager = (*MockResourceManager)(nil)

func (m *MockResourceManager) ListResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (*unstructured.UnstructuredList, error) {
	args := m.Called(ctx, gvk, options)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*unstructured.UnstructuredList), args.Error(1)
}

func (m *MockResourceManager) ApplyManifest(ctx context.Context, manifest []byte) ([]kube.AppliedResource, error) {
	args := m.Called(ctx, manifest)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]kube.AppliedResource), args.Error(1)
}

func (m *MockResourceManager) ApplyEditorManifest(ctx context.Context, manifest []byte) ([]kube.AppliedResource, error) {
	args := m.Called(ctx, manifest)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]kube.AppliedResource), args.Error(1)
}

func (m *MockResourceManager) DeleteResource(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) error {
	args := m.Called(ctx, gvk, namespace, name)
	return args.Error(0)
}

func (m *MockResourceManager) PatchResource(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, patchData []byte, patchType types.PatchType) (*unstructured.Unstructured, error) {
	args := m.Called(ctx, gvk, namespace, name, patchData, patchType)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*unstructured.Unstructured), args.Error(1)
}

func (m *MockResourceManager) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, options kube.ListOptions) (watch.Interface, error) {
	args := m.Called(ctx, gvk, options)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(watch.Interface), args.Error(1)
}

func (m *MockResourceManager) ResourceExists(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string) (bool, error) {
	args := m.Called(ctx, gvk, namespace, name)
	return args.Bool(0), args.Error(1)
}

func (m *MockResourceManager) PatchResourceDryRun(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, patchData []byte, patchType types.PatchType) (*unstructured.Unstructured, error) { // NOSONAR -- cohesive contract/test double keeps explicit branch and interface semantics.
	args := m.Called(ctx, gvk, namespace, name, patchData, patchType)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*unstructured.Unstructured), args.Error(1)
}

func (m *MockResourceManager) PatchEditorResource(ctx context.Context, gvk schema.GroupVersionKind, namespace, name string, patchData []byte, patchType types.PatchType, dryRun bool) (*unstructured.Unstructured, error) {
	args := m.Called(ctx, gvk, namespace, name, patchData, patchType, dryRun)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*unstructured.Unstructured), args.Error(1)
}

func (m *MockResourceManager) CreateManifest(ctx context.Context, manifest []byte) ([]kube.AppliedResource, error) {
	args := m.Called(ctx, manifest)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]kube.AppliedResource), args.Error(1)
}

func (m *MockResourceManager) DeleteResourceIfUID(ctx context.Context, gvk schema.GroupVersionKind, namespace, name, uid, version string, force bool) error {
	args := m.Called(ctx, gvk, namespace, name, uid, version, force)
	return args.Error(0)
}

func (m *MockResourceManager) GetPodLogs(ctx context.Context, namespace, podName string, opts kube.PodLogOptions) (string, bool, error) {
	args := m.Called(ctx, namespace, podName, opts)
	return args.String(0), args.Bool(1), args.Error(2)
}

func TestHandleListResources(t *testing.T) {
	cmdID := uuid.New().String()

	t.Run("should list resources and return json on success", func(t *testing.T) {
		// Arrange
		mockRM := new(MockResourceManager)
		req := &pb.ListResourcesRequest{
			Group:         "apps",
			ApiVersion:    "v1",
			Kind:          "Deployment",
			Namespace:     "default",
			LabelSelector: "app=my-app",
		}

		mockResources := &unstructured.UnstructuredList{
			Items: []unstructured.Unstructured{
				{
					Object: map[string]interface{}{
						"apiVersion": "apps/v1",
						"kind":       "Deployment",
						"metadata": map[string]interface{}{
							"name":      "test-deployment",
							"namespace": "default",
						},
					},
				},
			},
		}

		expectedGVK := schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}
		// A full list follows every page within the answer's cap, counted by
		// the hook that strips each page (agent-commands criterion 24).
		expectedOptions := mock.MatchedBy(func(opts kube.ListOptions) bool {
			return opts.Namespace == "default" && opts.LabelSelector == "app=my-app" && opts.Limit == maxListItems &&
				!opts.SinglePage && opts.MaxBytes == maxListJSONBytes && opts.PageBytes != nil
		})

		mockRM.On("ListResources", mock.Anything, expectedGVK, expectedOptions).Return(mockResources, nil).Once()

		// Act
		result := HandleListResources(context.Background(), cmdID, mockRM, req, readsIn("default"))

		// Assert
		require.NotNil(t, result)
		assert.Equal(t, cmdID, result.CommandId)

		responsePayload := result.GetListResourcesResponse()
		require.NotNil(t, responsePayload)
		assert.Empty(t, responsePayload.Error)

		expectedJSON, err := json.Marshal(mockResources.Items)
		require.NoError(t, err)
		assert.JSONEq(t, string(expectedJSON), responsePayload.JsonOutput)

		mockRM.AssertExpectations(t)
	})

	t.Run("should strip managedFields and last-applied annotation", func(t *testing.T) {
		// Arrange
		mockRM := new(MockResourceManager)
		req := &pb.ListResourcesRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "default"}

		mockResources := &unstructured.UnstructuredList{
			Items: []unstructured.Unstructured{
				{
					Object: map[string]interface{}{
						"apiVersion": "v1",
						"kind":       "Pod",
						"metadata": map[string]interface{}{
							"name":      "noisy-pod",
							"namespace": "default",
							"managedFields": []interface{}{
								map[string]interface{}{"manager": "kubelet", "operation": "Update"},
							},
							"annotations": map[string]interface{}{
								"kubectl.kubernetes.io/last-applied-configuration": `{"huge":"blob"}`,
								"keep-me": "yes",
							},
						},
					},
				},
			},
		}
		mockRM.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return(mockResources, nil).Once()

		// Act
		result := HandleListResources(context.Background(), cmdID, mockRM, req, readsIn("default"))

		// Assert
		responsePayload := result.GetListResourcesResponse()
		require.NotNil(t, responsePayload)
		require.Empty(t, responsePayload.Error)
		assert.NotContains(t, responsePayload.JsonOutput, "managedFields")
		assert.NotContains(t, responsePayload.JsonOutput, "last-applied-configuration")
		assert.Contains(t, responsePayload.JsonOutput, "keep-me")
		mockRM.AssertExpectations(t)
	})

	t.Run("should return an error if resource manager fails", func(t *testing.T) {
		// Arrange
		mockRM := new(MockResourceManager)
		req := &pb.ListResourcesRequest{
			Kind:      "Pod",
			Namespace: "default",
		}
		expectedError := errors.New("kubernetes API is down")
		mockRM.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return(nil, expectedError).Once()

		// Act
		result := HandleListResources(context.Background(), cmdID, mockRM, req, readsIn("default"))

		// Assert
		require.NotNil(t, result)
		responsePayload := result.GetListResourcesResponse()
		require.NotNil(t, responsePayload)

		assert.Equal(t, expectedError.Error(), responsePayload.Error)
		assert.Empty(t, responsePayload.JsonOutput)

		mockRM.AssertExpectations(t)
	})
}

func TestListResourcesRejectsSensitiveAndUnknownKindsBeforeKubernetes(t *testing.T) {
	for _, kind := range []string{"Secret", "secret", "secrets", "SecretList", "TokenRequest", "Unknown"} {
		t.Run(kind, func(t *testing.T) {
			rm := new(MockResourceManager)
			result := HandleListResources(context.Background(), "deny", rm, &pb.ListResourcesRequest{ApiVersion: "v1", Kind: kind}, readsIn())
			require.NotEmpty(t, result.GetListResourcesResponse().GetError())
			require.Empty(t, result.GetListResourcesResponse().GetJsonOutput())
			rm.AssertNotCalled(t, "ListResources", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

func TestHandleListResources_MarshalError(t *testing.T) {
	rm := new(MockResourceManager)
	rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).
		Return(&unstructured.UnstructuredList{Items: []unstructured.Unstructured{{Object: map[string]interface{}{"invalid": make(chan int)}}}}, nil).Once()
	res := HandleListResources(context.Background(), "c1", rm, &pb.ListResourcesRequest{
		ApiVersion: "v1", Kind: "Pod", Namespace: "ns",
	}, readsIn("ns")).GetListResourcesResponse()
	assert.Contains(t, res.Error, "unsupported type")
}

// ConfirmKindAbsent: this fake has no CRD read, so it never confirms an absence.
func (m *MockResourceManager) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	return fmt.Errorf("fake reader cannot confirm %s is absent", gvk.Kind)
}

// readsIn is a read scope that admits namespaces (and refuses the reserved
// ones whatever they are).
func readsIn(namespaces ...string) ReadScope {
	return ReadScope{Command: resourcepolicy.CommandScope{AgentNamespace: "cefiro-storage-agent"}, Namespaces: func() []string { return namespaces }}
}

// Spec: agent-data-scope criterion 13 (OD-P2). A list or a page of Pods,
// ConfigMaps or Events reads only a namespace the read scope admits: one
// outside it, every namespace, a Kubernetes system namespace or the agent's
// own, even when the scope names it, are refused with the read scope refusal
// and no Kubernetes call; other kinds are not bounded by namespace.
func TestListResourcesRefusesSystemNamespacesForScopedKinds(t *testing.T) {
	scope := readsIn("rook-ceph", "apps", "kube-system", "cefiro-storage-agent")
	for _, kind := range []string{"Pod", "ConfigMap", "Event"} {
		for _, namespace := range []string{"", "kube-system", "kube-public", "kube-node-lease", "cefiro-storage-agent"} {
			for _, pageSize := range []int32{0, 10} {
				rm := new(MockResourceManager)
				res := HandleListResources(context.Background(), "c", rm, &pb.ListResourcesRequest{ApiVersion: "v1", Kind: kind, Namespace: namespace, PageSize: pageSize}, scope).GetListResourcesResponse()
				assert.True(t, strings.HasPrefix(res.GetError(), agentwire.ReadScopeRefusal), "%s in %q: %q", kind, namespace, res.GetError())
				assert.Empty(t, res.GetJsonOutput())
				rm.AssertNotCalled(t, "ListResources", mock.Anything, mock.Anything, mock.Anything)
			}
		}
	}
}

// Spec: agent-data-scope criterion 13 (OD-P2). A Pod, ConfigMap or Event
// list of a namespace the scope does not name (another team's) is refused
// before any read, and so is every such list before the scope is known; one
// of a namespace it names is read; a Deployment or a claim list is not
// bounded by namespace.
func TestListResourcesOutsideReadScopeIsRefused(t *testing.T) {
	ok := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{}}
	for _, tc := range []struct {
		name    string
		scope   ReadScope
		req     *pb.ListResourcesRequest
		refused bool
	}{
		{"another team's pods", readsIn("rook-ceph"), &pb.ListResourcesRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "payments"}, true},
		{"another team's configmaps", readsIn("rook-ceph"), &pb.ListResourcesRequest{ApiVersion: "v1", Kind: "ConfigMap", Namespace: "payments"}, true},
		{"scope not known yet", ReadScope{}, &pb.ListResourcesRequest{ApiVersion: "v1", Kind: "Event", Namespace: "rook-ceph"}, true},
		{"a tracked namespace's events", readsIn("rook-ceph"), &pb.ListResourcesRequest{ApiVersion: "v1", Kind: "Event", Namespace: "rook-ceph"}, false},
		{"deployments elsewhere", readsIn("rook-ceph"), &pb.ListResourcesRequest{Group: "apps", ApiVersion: "v1", Kind: "Deployment", Namespace: "payments"}, false},
		{"claims everywhere", readsIn(), &pb.ListResourcesRequest{ApiVersion: "v1", Kind: "PersistentVolumeClaim"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rm := new(MockResourceManager)
			if !tc.refused {
				rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return(ok, nil).Once()
			}
			res := HandleListResources(context.Background(), "c", rm, tc.req, tc.scope).GetListResourcesResponse()
			if tc.refused {
				assert.True(t, strings.HasPrefix(res.GetError(), agentwire.ReadScopeRefusal), res.GetError())
				rm.AssertNotCalled(t, "ListResources", mock.Anything, mock.Anything, mock.Anything)
				return
			}
			assert.Empty(t, res.GetError())
			rm.AssertExpectations(t)
		})
	}
}

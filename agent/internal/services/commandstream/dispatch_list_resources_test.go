package commandstream

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
)

// TestCommandDispatcher_ListResources exercises the production command dispatch
// path (CommandDispatcher.Dispatch, with the policy gate on, to
// handlers.HandleListResources) against a real ResourceManager on fake clients.
func TestCommandDispatcher_ListResources(t *testing.T) {
	testPod := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]interface{}{
				"name":      "test-pod-1",
				"namespace": "default",
			},
		},
	}

	mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		gvr, _ := meta.UnsafeGuessKindToResource(gvk)
		return &meta.RESTMapping{Resource: gvr, GroupVersionKind: gvk, Scope: meta.RESTScopeNamespace}, nil
	}
	resourceManager, err := kube.NewResourceManager(fake.NewSimpleDynamicClient(scheme.Scheme, testPod),
		kubefake.NewSimpleClientset(), apiextensionsfake.NewSimpleClientset().ApiextensionsV1(), mapper, discardLogger())
	require.NoError(t, err)

	dispatcher := NewCommandDispatcher(discardLogger(), resourceManager, nil, nil, newRunContext(context.Background()))
	// Pods are read only in a namespace the read scope names.
	dispatcher.hooks.ReadNamespaces = func() []string { return []string{"default"} }

	cmd := &pb.Command{
		Id: uuid.NewString(),
		Payload: &pb.Command_ListResourcesRequest{
			ListResourcesRequest: &pb.ListResourcesRequest{
				ApiVersion: "v1",
				Kind:       "Pod",
				Namespace:  "default",
			},
		},
	}

	result := dispatcher.Dispatch(cmd)

	require.NotNil(t, result)
	assert.Equal(t, cmd.Id, result.CommandId)

	responsePayload := result.GetListResourcesResponse()
	require.NotNil(t, responsePayload)
	assert.Empty(t, responsePayload.Error)

	var resources []map[string]interface{}
	require.NoError(t, json.Unmarshal([]byte(responsePayload.JsonOutput), &resources))
	require.Len(t, resources, 1)
	assert.Equal(t, "test-pod-1", resources[0]["metadata"].(map[string]interface{})["name"])
}

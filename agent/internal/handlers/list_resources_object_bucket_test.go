package handlers

import (
	"context"
	"strings"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// docs/specs/agent-data-scope.md criterion 24: the on-demand list of
// ObjectBuckets answers them without spec.authentication, whole or paged, and
// the listed object keeps its field; every other field ships as written.
func TestListResourcesDropsObjectBucketAuthentication(t *testing.T) {
	for name, req := range map[string]*pb.ListResourcesRequest{
		"full list": {Group: "objectbucket.io", ApiVersion: "v1alpha1", Kind: "ObjectBucket"},
		"one page":  {Group: "objectbucket.io", ApiVersion: "v1alpha1", Kind: "ObjectBucket", PageSize: 10},
	} {
		t.Run(name, func(t *testing.T) {
			spec := map[string]interface{}{
				"storageClassName": "ceph-bucket",
				"authentication":   map[string]interface{}{"accessKeys": map[string]interface{}{"secretAccessKey": "TOP-SECRET"}},
			}
			list := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{{Object: map[string]interface{}{
				"apiVersion": "objectbucket.io/v1alpha1", "kind": "ObjectBucket",
				"metadata": map[string]interface{}{"name": "obc-app-photos"}, "spec": spec,
			}}}}
			rm := new(MockResourceManager)
			rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return(list, nil).Once()

			result := HandleListResources(context.Background(), "id", rm, req, ReadScope{})

			response := result.GetListResourcesResponse()
			require.Empty(t, response.Error)
			require.NotContains(t, response.JsonOutput, "authentication")
			require.NotContains(t, strings.ToLower(response.JsonOutput), "top-secret")
			require.Contains(t, response.JsonOutput, "ceph-bucket")
			require.Contains(t, spec, "authentication", "the listed object is not changed")
		})
	}
}

// docs/specs/object-storage.md criterion 135: the on-demand list of
// CephBucketTopics answers them without the userinfo of their endpoint URIs,
// whole or paged, and the listed object keeps it.
func TestListResourcesDropsBucketTopicUserinfo(t *testing.T) {
	for name, req := range map[string]*pb.ListResourcesRequest{
		"full list": {Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephBucketTopic", Namespace: "app"},
		"one page":  {Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephBucketTopic", Namespace: "app", PageSize: 10},
	} {
		t.Run(name, func(t *testing.T) {
			http := map[string]interface{}{"uri": "http://user:TOP-SECRET@webhook.app.svc:8080/events", "sendCloudEvents": true}
			spec := map[string]interface{}{
				"objectStoreName": "my-store",
				"endpoint":        map[string]interface{}{"http": http},
			}
			list := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{{Object: map[string]interface{}{
				"apiVersion": "ceph.rook.io/v1", "kind": "CephBucketTopic",
				"metadata": map[string]interface{}{"name": "my-topic", "namespace": "app"}, "spec": spec,
			}}}}
			rm := new(MockResourceManager)
			rm.On("ListResources", mock.Anything, mock.Anything, mock.Anything).Return(list, nil).Once()

			result := HandleListResources(context.Background(), "id", rm, req, ReadScope{})

			response := result.GetListResourcesResponse()
			require.Empty(t, response.Error)
			require.NotContains(t, strings.ToLower(response.JsonOutput), "top-secret")
			require.Contains(t, response.JsonOutput, "http://webhook.app.svc:8080/events")
			require.Contains(t, response.JsonOutput, "my-store")
			require.Equal(t, "http://user:TOP-SECRET@webhook.app.svc:8080/events", http["uri"], "the listed object is not changed")
		})
	}
}

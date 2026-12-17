package handlers

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// clusterLister answers a list the way the API server does for the parts an
// existence probe uses: by namespace and by a metadata.name field selector.
type clusterLister struct {
	objects []map[string]interface{}
	calls   []kube.ListOptions
}

func (c *clusterLister) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	c.calls = append(c.calls, opts)
	selector := fields.Everything()
	if opts.FieldSelector != "" {
		parsed, err := fields.ParseSelector(opts.FieldSelector)
		if err != nil {
			return nil, err
		}
		selector = parsed
	}
	list := &unstructured.UnstructuredList{Object: map[string]interface{}{}, Items: []unstructured.Unstructured{}}
	for _, object := range c.objects {
		item := unstructured.Unstructured{Object: object}
		if item.GetKind() != gvk.Kind || (opts.Namespace != "" && item.GetNamespace() != opts.Namespace) {
			continue
		}
		if !selector.Matches(fields.Set{"metadata.name": item.GetName(), "metadata.namespace": item.GetNamespace()}) {
			continue
		}
		list.Items = append(list.Items, *item.DeepCopy())
	}
	return list, nil
}

func configMap(namespace, name string) map[string]interface{} {
	return map[string]interface{}{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]interface{}{"name": name, "namespace": namespace, "uid": "u-" + name, "labels": map[string]interface{}{"team": "payments"}},
		"data":     map[string]interface{}{"DATABASE_PASSWORD": "hunter2"},
	}
}

// probedNames decodes a list answer the way the API's create-only check does
// (wizards.parseWizardObjectNames): the names of the items it holds.
func probedNames(t *testing.T, res *pb.ListResourcesResponse) []string {
	t.Helper()
	require.Empty(t, res.GetError())
	var items []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
	}
	require.NoError(t, json.Unmarshal([]byte(res.GetJsonOutput()), &items))
	names := []string{}
	for _, item := range items {
		names = append(names, item.Metadata.Name)
	}
	return names
}

// Spec: agent-data-scope criterion 16. The API's create-only check of the
// Rook operator bundle, run through this handler with an empty read scope
// (a fresh install: no RADOS connection, no tracked namespace, no claim): a
// plain list of the target namespace's ConfigMaps is refused, as it was for
// every fresh install before the probe, while the probe of each bundle
// ConfigMap (resourcepolicy.ExistenceProbe, what the API sends) finds the one
// that exists and not the one that does not, and ships nothing but its
// identity.
func TestCreateOnlyExistenceCheckWorksOutsideReadScope(t *testing.T) {
	fresh := ReadScope{Command: resourcepolicy.CommandScope{AgentNamespace: "cefiro-storage-agent"}}
	cluster := &clusterLister{objects: []map[string]interface{}{
		configMap("rook-ceph", "rook-ceph-operator-config"),
		configMap("rook-ceph", "kube-root-ca.crt"),
		configMap("payments", "rook-csi-operator-image-set-configmap"),
	}}

	plain := HandleListResources(context.Background(), "c", cluster, &pb.ListResourcesRequest{ApiVersion: "v1", Kind: "ConfigMap", Namespace: "rook-ceph"}, fresh).GetListResourcesResponse()
	assert.True(t, strings.HasPrefix(plain.GetError(), agentwire.ReadScopeRefusal), plain.GetError())
	assert.Empty(t, cluster.calls, "a refused list reads nothing")

	existing := HandleListResources(context.Background(), "c", cluster, resourcepolicy.ExistenceProbe("", "v1", "ConfigMap", "rook-ceph", "rook-ceph-operator-config"), fresh).GetListResourcesResponse()
	assert.Equal(t, []string{"rook-ceph-operator-config"}, probedNames(t, existing))
	assert.JSONEq(t, `[{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"rook-ceph-operator-config","namespace":"rook-ceph"}}]`, existing.GetJsonOutput())

	absent := HandleListResources(context.Background(), "c", cluster, resourcepolicy.ExistenceProbe("", "v1", "ConfigMap", "rook-ceph", "rook-csi-operator-image-set-configmap"), fresh).GetListResourcesResponse()
	assert.Empty(t, probedNames(t, absent), "the same name in another namespace is not this one")

	require.Len(t, cluster.calls, 2)
	for _, call := range cluster.calls {
		assert.Equal(t, "rook-ceph", call.Namespace)
		assert.True(t, strings.HasPrefix(call.FieldSelector, "metadata.name="), call.FieldSelector)
	}
}

// Spec: agent-data-scope criterion 16. A probe of a Pod, ConfigMap or Event
// reads one namespace outside the read scope, before the scope is known too,
// with a metadata.name field selector, and answers each object of that name
// with its apiVersion, kind, name and namespace only: no spec, data,
// labels or UID. An object of another name a listing returns is dropped.
func TestExistenceProbeAnswersIdentityOutsideReadScope(t *testing.T) {
	for _, scope := range []ReadScope{{}, readsIn("rook-ceph")} {
		for _, kind := range []string{"Pod", "ConfigMap", "Event"} {
			rm := new(MockResourceManager)
			found := &unstructured.UnstructuredList{Items: []unstructured.Unstructured{
				{Object: map[string]interface{}{"apiVersion": "v1", "kind": kind, "metadata": map[string]interface{}{"name": "probe-me", "namespace": "payments", "uid": "u1", "labels": map[string]interface{}{"a": "b"}}, "spec": map[string]interface{}{"containers": []interface{}{map[string]interface{}{"env": []interface{}{map[string]interface{}{"name": "TOKEN", "value": "s3cret"}}}}}, "data": map[string]interface{}{"k": "v"}, "message": "m"}},
				{Object: map[string]interface{}{"apiVersion": "v1", "kind": kind, "metadata": map[string]interface{}{"name": "someone-else", "namespace": "payments"}}},
			}}
			rm.On("ListResources", mock.Anything, schema.GroupVersionKind{Version: "v1", Kind: kind}, mock.MatchedBy(func(opts kube.ListOptions) bool {
				return opts.Namespace == "payments" && opts.FieldSelector == "metadata.name=probe-me"
			})).Return(found, nil).Once()
			res := HandleListResources(context.Background(), "c", rm, resourcepolicy.ExistenceProbe("", "v1", kind, "payments", "probe-me"), scope).GetListResourcesResponse()
			require.Empty(t, res.GetError(), kind)
			assert.JSONEq(t, `[{"apiVersion":"v1","kind":"`+kind+`","metadata":{"name":"probe-me","namespace":"payments"}}]`, res.GetJsonOutput(), kind)
			rm.AssertExpectations(t)
		}
	}
}

// Spec: agent-data-scope criterion 16. A probe never names a reserved
// namespace (a Kubernetes system namespace or the agent's own) or every
// namespace: refused with the read scope refusal and no Kubernetes call, for
// any read scope. A name no Kubernetes object can have is refused too.
func TestExistenceProbeRefusedInReservedOrEveryNamespace(t *testing.T) {
	scope := readsIn("rook-ceph", "kube-system", "cefiro-storage-agent")
	for _, namespace := range []string{"", "kube-system", "kube-public", "kube-node-lease", "cefiro-storage-agent"} {
		for _, kind := range []string{"Pod", "ConfigMap", "Event"} {
			rm := new(MockResourceManager)
			res := HandleListResources(context.Background(), "c", rm, resourcepolicy.ExistenceProbe("", "v1", kind, namespace, "x"), scope).GetListResourcesResponse()
			assert.True(t, strings.HasPrefix(res.GetError(), agentwire.ReadScopeRefusal), "%s in %q: %q", kind, namespace, res.GetError())
			rm.AssertNotCalled(t, "ListResources", mock.Anything, mock.Anything, mock.Anything)
		}
	}
	for _, name := range []string{"a/b", "..", ".", "x%y", strings.Repeat("a", 254)} {
		rm := new(MockResourceManager)
		res := HandleListResources(context.Background(), "c", rm, resourcepolicy.ExistenceProbe("", "v1", "ConfigMap", "rook-ceph", name), scope).GetListResourcesResponse()
		assert.Equal(t, "exact_name is not a valid object name", res.GetError(), name)
		rm.AssertNotCalled(t, "ListResources", mock.Anything, mock.Anything, mock.Anything)
	}
}

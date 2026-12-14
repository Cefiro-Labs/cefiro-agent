package kube

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	k8stesting "k8s.io/client-go/testing"
)

var cephClusterGVK = schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"}

// rmWithDiscoveryMiss is a ResourceManager whose mapper reports every kind
// except Namespace as unknown (cached discovery missing the group), backed by
// an apiextensions client holding crds.
func rmWithDiscoveryMiss(t *testing.T, mapperCalls *atomic.Int32, crds ...runtime.Object) (*ResourceManager, *apiextensionsfake.Clientset) {
	t.Helper()
	ext := apiextensionsfake.NewSimpleClientset(crds...)
	kubeSystem := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "Namespace",
		"metadata": map[string]interface{}{"name": "kube-system", "uid": "install-uid"},
	}}
	rm, err := NewResourceManager(
		fake.NewSimpleDynamicClient(scheme.Scheme, kubeSystem),
		kubefake.NewSimpleClientset(),
		ext.ApiextensionsV1(),
		func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
			if gvk.Kind == "Namespace" {
				return &meta.RESTMapping{Resource: schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, Scope: meta.RESTScopeRoot}, nil
			}
			if mapperCalls != nil {
				mapperCalls.Add(1)
			}
			return nil, &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	require.NoError(t, err)
	return rm, ext
}

func cephClusterCRD() *apiextv1.CustomResourceDefinition {
	return &apiextv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "cephclusters.ceph.rook.io"},
		Spec:       apiextv1.CustomResourceDefinitionSpec{Group: "ceph.rook.io", Names: apiextv1.CustomResourceDefinitionNames{Kind: "CephCluster", Plural: "cephclusters"}},
	}
}

func TestConfirmKindAbsent(t *testing.T) {
	t.Run("CRD not found confirms the absence", func(t *testing.T) {
		rm, _ := rmWithDiscoveryMiss(t, nil)
		require.NoError(t, rm.ConfirmKindAbsent(context.Background(), cephClusterGVK))
		require.NoError(t, rm.ConfirmKindAbsent(context.Background(), schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: "VolumeSnapshotClass"}))
	})

	t.Run("an existing CRD refuses the absence and forgets the miss", func(t *testing.T) {
		var calls atomic.Int32
		rm, _ := rmWithDiscoveryMiss(t, &calls, cephClusterCRD())
		_, err := rm.ListResources(context.Background(), cephClusterGVK, ListOptions{})
		var crdErr *CRDNotFoundError
		require.ErrorAs(t, err, &crdErr)

		err = rm.ConfirmKindAbsent(context.Background(), cephClusterGVK)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "cephclusters.ceph.rook.io")

		_, _ = rm.ListResources(context.Background(), cephClusterGVK, ListOptions{})
		assert.EqualValues(t, 2, calls.Load(), "the remembered miss is dropped, so the next lookup asks the mapper again")
	})

	// The quorum read proves cached discovery stale. The Mapper rediscovers a
	// kind its cached discovery does not serve only on its periodic refresh,
	// so the read asks for a rediscovery now, or the next scan would hit the
	// same stale delegate and be partial again.
	t.Run("an Established CRD asks for a rediscovery", func(t *testing.T) {
		crd := cephClusterCRD()
		crd.Status.Conditions = []apiextv1.CustomResourceDefinitionCondition{{Type: apiextv1.Established, Status: apiextv1.ConditionTrue}}
		rm, _ := rmWithDiscoveryMiss(t, nil, crd)
		var resets atomic.Int32
		rm.SetDiscoveryReset(func() { resets.Add(1) })

		require.Error(t, rm.ConfirmKindAbsent(context.Background(), cephClusterGVK))
		assert.EqualValues(t, 1, resets.Load())
	})

	// Discovery serves no kind of a CRD that is not Established (a names
	// conflict, a CRD still being set up): rediscovering would change nothing,
	// and every scan would pay for it again.
	t.Run("a CRD that is not Established does not", func(t *testing.T) {
		rm, _ := rmWithDiscoveryMiss(t, nil, cephClusterCRD())
		var resets atomic.Int32
		rm.SetDiscoveryReset(func() { resets.Add(1) })

		require.Error(t, rm.ConfirmKindAbsent(context.Background(), cephClusterGVK))
		assert.Zero(t, resets.Load())
	})

	t.Run("an unreadable CRD leaves the absence unproven", func(t *testing.T) {
		rm, ext := rmWithDiscoveryMiss(t, nil)
		ext.PrependReactor("get", "customresourcedefinitions", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("apiserver restarting")
		})
		require.Error(t, rm.ConfirmKindAbsent(context.Background(), cephClusterGVK))
	})

	t.Run("a built-in kind is never absent", func(t *testing.T) {
		rm, ext := rmWithDiscoveryMiss(t, nil)
		require.Error(t, rm.ConfirmKindAbsent(context.Background(), schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"}))
		require.Error(t, rm.ConfirmKindAbsent(context.Background(), schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"}))
		// Kubernetes' own dotted groups are served by the apiserver, not CRDs:
		// a CRD read would answer NotFound while StorageClasses exist, and the
		// scan's trailer would let the API sweep them.
		require.Error(t, rm.ConfirmKindAbsent(context.Background(), schema.GroupVersionKind{Group: "storage.k8s.io", Version: "v1", Kind: "StorageClass"}))
		require.Error(t, rm.ConfirmKindAbsent(context.Background(), schema.GroupVersionKind{Group: "rbac.authorization.k8s.io", Version: "v1", Kind: "ClusterRole"}))
		assert.Empty(t, ext.Actions(), "no CRD read for a built-in kind")
	})
}

// censusDecorator wraps a reader's listings, as a caching, rate-limiting or
// metrics decorator would, and has no CRD read of its own: its absence check
// answers confirmErr.
type censusDecorator struct {
	ResourceLister
	confirmErr error
}

func (c censusDecorator) ConfirmKindAbsent(context.Context, schema.GroupVersionKind) error {
	return c.confirmErr
}

// confirmEverything is a reader whose absence check confirms every kind and
// counts the calls: whatever it answers for a built-in kind must not count.
type confirmEverything struct{ calls atomic.Int32 }

func (c *confirmEverything) ConfirmKindAbsent(context.Context, schema.GroupVersionKind) error {
	c.calls.Add(1)
	return nil
}

// ConfirmAbsent is the one decision the full scan, the capacity census and the
// CephCluster watch share. A built-in kind is never absent, even through a
// reader that would confirm anything: its mapping miss is a discovery failure,
// and the reader is not asked. A CRD kind is absent exactly when the reader
// confirms it.
func TestConfirmAbsentRefusesBuiltinGroups(t *testing.T) {
	ctx := context.Background()
	for _, gvk := range []schema.GroupVersionKind{
		{Version: "v1", Kind: "Namespace"},
		{Group: "apps", Version: "v1", Kind: "Deployment"},
		{Group: "storage.k8s.io", Version: "v1", Kind: "StorageClass"},
		{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"},
	} {
		r := &confirmEverything{}
		require.Errorf(t, ConfirmAbsent(ctx, r, gvk), "%s is built in", gvk)
		assert.Zerof(t, r.calls.Load(), "the reader is not asked about %s", gvk)
	}

	r := &confirmEverything{}
	require.NoError(t, ConfirmAbsent(ctx, r, cephClusterGVK))
	assert.EqualValues(t, 1, r.calls.Load())
	refused := errors.New("CRD cephclusters.ceph.rook.io exists")
	require.ErrorIs(t, ConfirmAbsent(ctx, censusDecorator{confirmErr: refused}, cephClusterGVK), refused)
}

func TestIsBuiltinGroup(t *testing.T) {
	for _, group := range []string{"", "apps", "batch", "policy", "storage.k8s.io", "rbac.authorization.k8s.io", "networking.k8s.io", "apiextensions.k8s.io"} {
		assert.Truef(t, IsBuiltinGroup(group), "%q is built in", group)
	}
	// CRD groups, including the CSI snapshot CRDs under storage.k8s.io.
	for _, group := range []string{"ceph.rook.io", "csi.ceph.io", "snapshot.storage.k8s.io", "groupsnapshot.storage.k8s.io", "objectbucket.io"} {
		assert.Falsef(t, IsBuiltinGroup(group), "%q is a CRD group", group)
	}
}

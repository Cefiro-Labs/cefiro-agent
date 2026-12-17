package capacity

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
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
)

// censusLister records the census reads and serves a minimal installation.
type censusLister struct{ reads []kube.Access }

func (c *censusLister) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	c.reads = append(c.reads, kube.ReadAccess(gvk, opts.FieldSelector, false, "list")...)
	if gvk.Kind == "CephCluster" {
		return nil, &kube.CRDNotFoundError{GVK: gvk}
	}
	list := &unstructured.UnstructuredList{}
	if gvk.Kind == "Namespace" {
		list.Items = []unstructured.Unstructured{{Object: map[string]interface{}{"metadata": map[string]interface{}{"name": "kube-system", "uid": "u"}}}}
	}
	return list, nil
}

func (c *censusLister) ConfirmKindAbsent(context.Context, schema.GroupVersionKind) error {
	c.reads = append(c.reads, kube.ConfirmAbsenceAccess)
	return nil
}

// Spec: docs/specs/agent-connection.md, criterion 29. The census access the
// pre-flight reviews covers every read the census makes.
func TestCapacityAccessCoversTheCensusReads(t *testing.T) {
	covered := func(declared []kube.Access, read kube.Access) bool {
		for _, a := range declared {
			if a.Verb == read.Verb && a.Group == read.Group && a.Resource == read.Resource && (a.Name == "" || a.Name == read.Name) {
				return true
			}
		}
		return false
	}
	clusters := &censusLister{}
	_, err := Clusters(context.Background(), clusters)
	require.NoError(t, err)
	require.Len(t, clusters.reads, 3, "namespace, clusters and the CRD confirmation")
	for _, read := range clusters.reads {
		require.True(t, covered(ClustersAccess(), read), "%+v", read)
	}

	// The collector lists the Nodes once per cycle (NodeUIDs) and hands them
	// to each namespace's Storage.
	storage := &censusLister{}
	dump := json.RawMessage(`{"fsid":"f","osds":[{"osd":0}]}`)
	nodeUIDs, err := NodeUIDs(context.Background(), storage)
	require.NoError(t, err)
	_, _ = Storage(context.Background(), storage, "rook-ceph", dump, json.RawMessage(`[]`), time.Now(), nodeUIDs)
	require.Len(t, storage.reads, 5, "nodes, the clusters' census and OSD pods")
	for _, read := range storage.reads {
		require.True(t, covered(StorageAccess(), read), "%+v", read)
	}
}

// rmWithDiscoveryMiss is a kube.ResourceManager whose mapper reports every
// kind except Namespace as unknown (cached discovery missing the group),
// backed by an apiextensions client holding crds and an installation whose
// kube-system Namespace has a UID.
func rmWithDiscoveryMiss(t *testing.T, crds ...runtime.Object) *kube.ResourceManager {
	t.Helper()
	kubeSystem := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "Namespace",
		"metadata": map[string]interface{}{"name": "kube-system", "uid": "install-uid"},
	}}
	rm, err := kube.NewResourceManager(
		fake.NewSimpleDynamicClient(scheme.Scheme, kubeSystem),
		kubefake.NewSimpleClientset(),
		apiextensionsfake.NewSimpleClientset(crds...).ApiextensionsV1(),
		func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
			if gvk.Kind == "Namespace" {
				return &meta.RESTMapping{Resource: schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, Scope: meta.RESTScopeRoot}, nil
			}
			return nil, &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	require.NoError(t, err)
	return rm
}

func cephClusterCRD() *apiextv1.CustomResourceDefinition {
	return &apiextv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "cephclusters.ceph.rook.io"},
		Spec:       apiextv1.CustomResourceDefinitionSpec{Group: "ceph.rook.io", Names: apiextv1.CustomResourceDefinitionNames{Kind: "CephCluster", Plural: "cephclusters"}},
	}
}

// The capacity census reports which Ceph clusters exist. An empty census
// because discovery briefly lost the ceph.rook.io group is a false claim; it
// is refused unless the CRD is confirmed absent.
func TestCapacityClusters_UnconfirmedCRDAbsenceIsAnError(t *testing.T) {
	_, err := Clusters(context.Background(), rmWithDiscoveryMiss(t, cephClusterCRD()))
	require.Error(t, err)

	census, err := Clusters(context.Background(), rmWithDiscoveryMiss(t))
	require.NoError(t, err)
	assert.Empty(t, census.Clusters)
}

// censusDecorator wraps a reader's listings, as a caching, rate-limiting or
// metrics decorator would, and has no CRD read of its own: its absence check
// answers confirmErr.
type censusDecorator struct {
	kube.ResourceLister
	confirmErr error
}

func (c censusDecorator) ConfirmKindAbsent(context.Context, schema.GroupVersionKind) error {
	return c.confirmErr
}

// The API takes an empty census as the truth: it deletes every
// capacity_clusters row of the installation and reconciles entitlements from
// it. A reader that cannot confirm a CRD absence must therefore never turn a
// discovery miss into "no Ceph clusters". The census's read port requires the
// absence check, so a reader without one does not compile, and one whose
// check cannot confirm fails the census.
func TestCapacityCensusFailsClosedWithoutConfirmer(t *testing.T) {
	confirmer := reflect.TypeFor[kube.KindAbsenceConfirmer]()
	for name, fn := range map[string]any{"Clusters": Clusters, "Storage": Storage} {
		reader := reflect.TypeOf(fn).In(1)
		assert.Truef(t, reader.Implements(confirmer), "%s reads through %s, which has no CRD absence check", name, reader)
	}

	_, err := Clusters(context.Background(), censusDecorator{ResourceLister: rmWithDiscoveryMiss(t, cephClusterCRD()), confirmErr: errors.New("no direct CRD read")})
	require.Error(t, err, "an unconfirmed absence is not an empty census")
}

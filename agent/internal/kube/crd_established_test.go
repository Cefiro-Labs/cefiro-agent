package kube

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	kt "k8s.io/client-go/testing"
)

func crdDoc(name string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": name},
	}}
	obj.GetObjectKind().SetGroupVersionKind(schema.GroupVersionKind{
		Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition",
	})
	return obj
}

// rmWithCRDs builds a ResourceManager whose apiextensions client already holds
// the given CRDs.
func rmWithCRDs(t *testing.T, crds ...*apiextv1.CustomResourceDefinition) *ResourceManager {
	t.Helper()
	cs := apiextensionsfake.NewSimpleClientset()
	for _, c := range crds {
		_, err := cs.ApiextensionsV1().CustomResourceDefinitions().Create(context.Background(), c, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	rm, err := NewResourceManager(
		fake.NewSimpleDynamicClient(scheme.Scheme),
		kubefake.NewSimpleClientset(),
		cs.ApiextensionsV1(),
		func(schema.GroupVersionKind) (*meta.RESTMapping, error) { return nil, nil },
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	require.NoError(t, err)
	return rm
}

func establishedCRD(name string) *apiextv1.CustomResourceDefinition {
	return &apiextv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: apiextv1.CustomResourceDefinitionStatus{
			Conditions: []apiextv1.CustomResourceDefinitionCondition{
				{Type: apiextv1.Established, Status: apiextv1.ConditionTrue},
			},
		},
	}
}

// An Established CRD is usable, so the gate must clear immediately rather than
// adding latency to every bundle that ships CRDs.
func TestWaitForCRDsEstablished_ReturnsWhenEstablished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := rmWithCRDs(t, establishedCRD("widgets.example.com"))

		start := time.Now()
		rm.waitForCRDsEstablished(context.Background(), []*unstructured.Unstructured{crdDoc("widgets.example.com")})
		require.Zero(t, time.Since(start), "an Established CRD must not be polled for")
	})
}

// A CRD we cannot read is genuinely absent (Get is a quorum read), so there is
// nothing to wait for — the gate must not burn its whole timeout.
func TestWaitForCRDsEstablished_ReturnsOnNotFound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := rmWithCRDs(t)

		start := time.Now()
		rm.waitForCRDsEstablished(context.Background(), []*unstructured.Unstructured{crdDoc("missing.example.com")})
		require.Zero(t, time.Since(start), "a CRD that does not exist must not be waited for")
	})
}

// A CRD that exists but is not yet Established must hold the gate — that is the
// window the bundle's own CRs would otherwise race.
func TestWaitForCRDsEstablished_BlocksUntilEstablished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		crd := &apiextv1.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: "widgets.example.com"}}
		rm := rmWithCRDs(t, crd)

		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		start := time.Now()
		rm.waitForCRDsEstablished(ctx, []*unstructured.Unstructured{crdDoc("widgets.example.com")})
		if elapsed := time.Since(start); elapsed < 250*time.Millisecond {
			t.Errorf("wait returned after %v; a non-Established CRD must hold the gate", elapsed)
		}
	})
}

// bundleRMWithCRD wires a ResourceManager over a fake apiextensions client
// that already holds crd, and a dynamic client whose CRD writes fail when
// failCRDApply is set.
func bundleRMWithCRD(t *testing.T, crd *apiextv1.CustomResourceDefinition, failCRDApply bool) *ResourceManager {
	t.Helper()
	rm := rmWithCRDs(t, crd)
	client := fake.NewSimpleDynamicClient(scheme.Scheme)
	installApplyFixture(client)
	if failCRDApply {
		client.PrependReactor("patch", "customresourcedefinitions", func(kt.Action) (bool, runtime.Object, error) {
			return true, nil, k8serrors.NewForbidden(schema.GroupResource{Group: "apiextensions.k8s.io", Resource: "customresourcedefinitions"}, "widgets.example.com", errors.New("denied"))
		})
	}
	rm.dynamicClient = client
	rm.restMapper = applyBundleMapper
	return rm
}

func bundleDocs(t *testing.T) []*unstructured.Unstructured {
	t.Helper()
	docs, decodeErrs := decodeManifestDocuments(context.Background(), []byte(`
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.example.com
spec:
  group: example.com
  names:
    kind: Widget
    plural: widgets
  scope: Namespaced
  versions:
  - name: v1
    served: true
    storage: true
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: settings
  namespace: rook-ceph
`))
	require.Empty(t, decodeErrs)
	return docs
}

// A CRD whose apply failed is not waited for: it may exist unestablished (made
// by another actor), and waiting on it would hold the bundle's custom
// resources for the whole crdEstablishTimeout before they fail on their own.
func TestApplyDoesNotWaitForACRDWhoseApplyFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stuck := &apiextv1.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: "widgets.example.com"}}
		rm := bundleRMWithCRD(t, stuck, true)
		docs := bundleDocs(t)

		start := time.Now()
		results, _ := rm.applyManifestDocuments(context.Background(), docs, "", featureApply)
		require.Less(t, time.Since(start), crdEstablishTimeout, "the failed CRD held the apply for its establish budget")
		require.NotEmpty(t, results[0].Error, "the CRD's own error is reported")
		require.Empty(t, results[1].Error, "the rest of the bundle is still applied")
	})
}

// A CRD that applied but never becomes Established ends the wait at the 60 s
// budget and is not fatal: the bundle's other documents are still applied.
func TestApplyGoesOnWhenACRDNeverEstablishes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stuck := &apiextv1.CustomResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: "widgets.example.com"}}
		rm := bundleRMWithCRD(t, stuck, false)
		docs := bundleDocs(t)

		start := time.Now()
		results, _ := rm.applyManifestDocuments(context.Background(), docs, "", featureApply)
		require.GreaterOrEqual(t, time.Since(start), crdEstablishTimeout, "the wait is bounded by, and uses, the establish budget")
		require.Empty(t, results[0].Error)
		require.Empty(t, results[1].Error, "a CRD that never establishes does not stop the other documents")
	})
}

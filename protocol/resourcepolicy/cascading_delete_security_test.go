package resourcepolicy

import (
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestGenericDeletionProtectsCascadingResources(t *testing.T) {
	for _, tc := range []struct{ group, kind string }{
		{"", "Namespace"}, {"apiextensions.k8s.io", "CustomResourceDefinition"},
		{"ceph.rook.io", "CephCluster"}, {"", "PersistentVolume"},
		// CSI configuration has dedicated delete routes with dependency checks.
		{"csi.ceph.io", "Driver"}, {"csi.ceph.io", "OperatorConfig"}, {"csi.ceph.io", "ClientProfile"},
		{"storage.k8s.io", "CSIDriver"},
		// The block pool route holds the object-store check (criterion 264).
		{"ceph.rook.io", "CephBlockPool"}, {"ceph.rook.io", "cephblockpool"}, {"ceph.rook.io", "CEPHBLOCKPOOL"},
		// The class routes hold the typed name and the enabled-policy refusal
		// (api-mutation-routes criteria 74 and 75), in any spelling of the kind.
		{"storage.k8s.io", "StorageClass"}, {"storage.k8s.io", "storageclass"}, {"storage.k8s.io", "STORAGECLASS"},
		{"snapshot.storage.k8s.io", "VolumeSnapshotClass"}, {"snapshot.storage.k8s.io", "volumesnapshotclass"}, {"snapshot.storage.k8s.io", "VOLUMESNAPSHOTCLASS"},
	} {
		if err := ValidateGenericDeletion(tc.group, tc.kind); !errors.Is(err, ErrManagedMutation) {
			t.Errorf("generic deletion admitted %s/%s: %v", tc.group, tc.kind, err)
		}
	}
}

// The workload and Ceph daemon screens delete pods and workloads through the
// generic route; protecting CSI configuration must not close those.
func TestGenericDeletionKeepsWorkloadActions(t *testing.T) {
	for _, tc := range []struct{ group, kind string }{
		{"", "Pod"}, {"apps", "Deployment"}, {"apps", "StatefulSet"}, {"apps", "DaemonSet"},
		// Another group's kind of the same name is not the class.
		{"example.com", "StorageClass"}, {"example.com", "VolumeSnapshotClass"},
	} {
		if err := ValidateGenericDeletion(tc.group, tc.kind); err != nil {
			t.Errorf("generic deletion refused %s/%s: %v", tc.group, tc.kind, err)
		}
	}
}

func TestNamespaceAndCRDSetupRemainsAllowed(t *testing.T) {
	for _, manifest := range []string{
		`{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"rook-ceph"}}`,
		`{"apiVersion":"apiextensions.k8s.io/v1","kind":"CustomResourceDefinition","metadata":{"name":"examples.example.com"}}`,
	} {
		if err := ValidateGenericManifest(manifest); err != nil {
			t.Fatal(err)
		}
	}
}

// The production mapper uses canonical GroupKind; it does not resolve kubectl
// resource aliases or case variants to the protected kind.
func TestProtectedKindsDoNotResolveThroughAliases(t *testing.T) {
	for _, tc := range []struct {
		group, canonical string
		aliases          []string
	}{
		{"", "Namespace", []string{"namespace", "namespaces", "ns", "NAMESPACE"}},
		{"apiextensions.k8s.io", "CustomResourceDefinition", []string{"customresourcedefinition", "customresourcedefinitions", "crd", "CRD"}},
	} {
		gv := schema.GroupVersion{Group: tc.group, Version: "v1"}
		mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
		mapper.Add(gv.WithKind(tc.canonical), meta.RESTScopeRoot)
		for _, alias := range tc.aliases {
			if _, err := mapper.RESTMapping(schema.GroupKind{Group: tc.group, Kind: alias}, "v1"); err == nil {
				t.Fatalf("unexpected protected kind alias: %s", alias)
			}
		}
	}
}

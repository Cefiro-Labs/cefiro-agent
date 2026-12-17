package kube

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/csiownership"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kt "k8s.io/client-go/testing"
)

func TestCSIOwnershipUsesCreateUIDAndVersionWithoutAdoptingReplacements(t *testing.T) { // NOSONAR -- explicit orchestration and fail-closed branches preserve this workflow's invariants.
	for _, scenario := range []string{"owned", "replacement", "concurrent metadata", "missing created UID", "missing driver UID", "partial bundle", "legacy", "ambiguous owner"} {
		t.Run(scenario, func(t *testing.T) {
			driver := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "csi.ceph.io/v1", "kind": "Driver", "metadata": map[string]any{"name": "driver", "namespace": "ns", "uid": "driver-uid", "resourceVersion": "2", "labels": map[string]any{csiownership.InstallationLabel: "installation"}}}}
			account := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": map[string]any{"name": "account", "namespace": "ns", "uid": "account-uid", "resourceVersion": "7", "labels": map[string]any{csiownership.InstallationLabel: "installation"}}}}
			live := account.DeepCopy()
			switch scenario {
			case "replacement":
				live.SetUID("replacement")
			case "concurrent metadata":
				live.SetResourceVersion("8")
			case "missing created UID":
				account.SetUID("")
			case "missing driver UID":
				driver.SetUID("")
			case "legacy":
				account.SetLabels(nil)
				driver.SetLabels(nil)
			}
			mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
				return &meta.RESTMapping{GroupVersionKind: gvk, Resource: schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}, Scope: meta.RESTScopeNamespace}, nil
			}
			rm, client := newTestResourceManager(t, mapper, live)
			created := []*unstructured.Unstructured{driver, account}
			results := []AppliedResource{{Operation: "applied"}, {Operation: "applied"}}
			if scenario == "partial bundle" {
				results[0].Error = "creation failed"
			}
			if scenario == "ambiguous owner" {
				created = append(created, driver.DeepCopy())
				results = append(results, AppliedResource{Operation: "applied"})
			}
			rm.bindCreatedCSIOwnership(context.Background(), created, results)
			actions := client.Actions()
			if scenario == "owned" || scenario == "replacement" || scenario == "concurrent metadata" {
				require.Len(t, actions, 1, "no GET may select a replacement for ownership")
				patch := actions[0].(kt.PatchActionImpl)
				require.Equal(t, "cefiro-csi-ownership", patch.GetPatchOptions().FieldManager)
				require.Contains(t, string(patch.GetPatch()), `"value":"account-uid"`)
				require.Contains(t, string(patch.GetPatch()), `"value":"7"`)
			} else {
				require.Empty(t, actions)
			}
			stored, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}).Namespace("ns").Get(context.Background(), "account", metav1.GetOptions{})
			require.NoError(t, err)
			if scenario == "owned" {
				require.Empty(t, results[1].Error)
				var owner csiownership.Owner
				require.NoError(t, json.Unmarshal([]byte(stored.GetAnnotations()[csiownership.OwnerAnnotation]), &owner))
				require.Equal(t, csiownership.Owner{Namespace: "ns", Name: "driver", UID: "driver-uid"}, owner)
				require.Equal(t, "driver-uid", stored.GetLabels()[csiownership.DriverUIDLabel])
			} else {
				require.Empty(t, stored.GetAnnotations()[csiownership.OwnerAnnotation])
				if scenario != "legacy" {
					require.NotEmpty(t, results[1].Error)
					require.True(t, results[1].Unowned, "created, but not owned")
				}
			}
		})
	}
}

// In a bundle that did not complete, no auxiliary gets ownership, and each one
// the command created for the installation says so on its own result, not
// only the document that failed (docs/specs/kubernetes-writes.md, criterion
// 6): the API must not read a created, unowned auxiliary as applied. A
// document without the installation token, or that is not an auxiliary,
// keeps its result.
func TestPartialCSIBundleAuxiliariesReportOwnershipError(t *testing.T) {
	labels := map[string]any{csiownership.InstallationLabel: "installation"}
	object := func(apiVersion, kind, name string, labels map[string]any) *unstructured.Unstructured {
		metadata := map[string]any{"name": name, "namespace": "ns", "uid": name + "-uid", "resourceVersion": "7"}
		if labels != nil {
			metadata["labels"] = labels
		}
		return &unstructured.Unstructured{Object: map[string]any{"apiVersion": apiVersion, "kind": kind, "metadata": metadata}}
	}
	account := object("v1", "ServiceAccount", "account", labels)
	role := object("rbac.authorization.k8s.io/v1", "Role", "role", labels)
	unlabelled := object("v1", "ServiceAccount", "other", nil)
	configMap := object("v1", "ConfigMap", "settings", labels)
	// The Driver's Create failed, so the command holds no object for it.
	created := []*unstructured.Unstructured{nil, account, role, unlabelled, configMap}
	results := []AppliedResource{{Kind: "Driver", Error: "creation failed"}, {Operation: "applied"}, {Operation: "applied"}, {Operation: "applied"}, {Operation: "applied"}}
	rm, client := newTestResourceManager(t, nil)

	rm.bindCreatedCSIOwnership(context.Background(), created, results)

	require.Empty(t, client.Actions(), "no ownership patch for an incomplete installation")
	require.Equal(t, "creation failed", results[0].Error, "the failed document keeps its own error")
	for _, i := range []int{1, 2} {
		require.Equal(t, "created CSI resource ownership not established: bundle incomplete", results[i].Error, "auxiliary %d", i)
		require.Empty(t, results[i].Operation, "auxiliary %d is not reported applied", i)
		require.True(t, results[i].Unowned, "auxiliary %d exists without ownership", i)
	}
	require.False(t, results[0].Unowned, "the Driver's own write failed")
	for _, i := range []int{3, 4} {
		require.Equal(t, AppliedResource{Operation: "applied"}, results[i], "document %d is not an installation auxiliary", i)
	}
}

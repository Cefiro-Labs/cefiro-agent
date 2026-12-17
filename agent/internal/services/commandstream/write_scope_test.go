package commandstream

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
)

// Agent write scope (docs/specs/kubernetes-writes.md, criteria 32–40): every
// Kubernetes write payload is checked by the dispatcher itself, before any
// handler, whatever the API sent.

const scopeTestAgentNamespace = "cefiro-storage-agent"

func scopedSpyDispatcher(spy *effectSpy) *CommandDispatcher {
	d := spyDispatcher(context.Background(), spy)
	d.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}
	return d
}

func TestLegacyWritesOutsideScopeNeverReachKubernetes(t *testing.T) {
	manifest := func(yaml string) *v1.ApplyYamlRequest { return &v1.ApplyYamlRequest{Yaml: yaml} }
	cases := map[string]*v1.Command{
		"pod apply in own namespace": {Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: manifest(
			"apiVersion: v1\nkind: Pod\nmetadata:\n  name: root\n  namespace: cefiro-storage-agent\nspec:\n  hostPID: true\n  containers:\n  - name: c\n    image: busybox\n    securityContext: {privileged: true}\n")}},
		"pod create":                  {Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: manifest("apiVersion: v1\nkind: Pod\nmetadata:\n  name: p\n  namespace: apps\n")}},
		"kube-system configmap apply": {Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: manifest("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: coredns\n  namespace: kube-system\n")}},
		"own namespace journal patch": {Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
			ApiVersion: "v1", Kind: "ConfigMap", Namespace: scopeTestAgentNamespace, Name: "journal", PatchType: "merge", PatchData: `{"data":{}}`}}},
		"namespace delete by name": {Payload: &v1.Command_DeleteResourceRequest{DeleteResourceRequest: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Namespace", Name: "rook-ceph"}}},
		"crd delete by name": {Payload: &v1.Command_DeleteResourceRequest{DeleteResourceRequest: &v1.DeleteResourceRequest{
			Group: "apiextensions.k8s.io", ApiVersion: "v1", Kind: "CustomResourceDefinition", Name: "cephclusters.ceph.rook.io"}}},
		"guarded namespace delete": {Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
			Resource: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Namespace", Name: "rook-ceph"}, ExpectedUid: "uid"}}},
		"forced cluster delete": {Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
			Resource: &v1.DeleteResourceRequest{Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephCluster", Namespace: "rook-ceph", Name: "c", Force: true}, ExpectedUid: "uid", ExpectedResourceVersion: "1"}}},
		"finalizer strip on a cluster": {Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
			Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephCluster", Namespace: "rook-ceph", Name: "c", PatchType: "json", PatchData: `[{"op":"remove","path":"/metadata/finalizers"}]`}}},
		"cluster-admin binding": {Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: manifest(
			"apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRoleBinding\nmetadata:\n  name: x\nroleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: cluster-admin}\nsubjects:\n- {kind: ServiceAccount, name: s, namespace: apps}\n")}},
		"generic apply in own namespace": {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: manifest("apiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n  namespace: cefiro-storage-agent\n")}},
		"restart in kube-system":         {Payload: &v1.Command_RestartResourceRequest{RestartResourceRequest: &v1.RestartResourceRequest{Kind: "Deployment", Namespace: "kube-system", Name: "coredns"}}},
	}
	for name, cmd := range cases {
		t.Run(name, func(t *testing.T) {
			spy := &effectSpy{}
			cmd.Id = "scope"
			result := scopedSpyDispatcher(spy).dispatch(context.Background(), cmd)
			require.NotEmpty(t, result.GetErrorResponse().GetError())
			require.True(t, result.GetMutationNotStarted(), "a scope refusal is a validation refusal: mutation_not_started")
			require.Contains(t, result.GetErrorResponse().GetError(), resourcepolicy.ErrOutsideCommandScope.Error())
			for _, call := range spy.snapshot() {
				require.Falsef(t, call.write, "%s reached the cluster", call.method)
			}
		})
	}
}

func TestLegacyWritesInsideScopeReachTheirHandler(t *testing.T) {
	cases := map[string]*v1.Command{
		"operator config patch": {Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
			ApiVersion: "v1", Kind: "ConfigMap", Namespace: "rook-ceph", Name: "rook-ceph-operator-config", PatchType: "merge", PatchData: `{"data":{"ROOK_LOG_LEVEL":"INFO"}}`}}},
		"pv delete by name": {Payload: &v1.Command_DeleteResourceRequest{DeleteResourceRequest: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "PersistentVolume", Name: "pv-1"}}},
		"pv finalizer recovery": {Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
			ApiVersion: "v1", Kind: "PersistentVolume", Name: "pv-1", PatchType: "json", PatchData: `[{"op":"remove","path":"/metadata/finalizers"}]`}}},
		"guarded pvc delete": {Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
			Resource: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "PersistentVolumeClaim", Namespace: "apps", Name: "data"}, ExpectedUid: "uid"}}},
		"pool create": {Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: "apiVersion: ceph.rook.io/v1\nkind: CephBlockPool\nmetadata:\n  name: p\n  namespace: rook-ceph\n"}}},
	}
	for name, cmd := range cases {
		t.Run(name, func(t *testing.T) {
			spy := &effectSpy{}
			cmd.Id = "scope"
			scopedSpyDispatcher(spy).dispatch(context.Background(), cmd)
			calls := spy.snapshot()
			require.NotEmpty(t, calls, "an in-scope write reaches its handler")
			require.True(t, calls[0].write)
		})
	}
}

// The write scope reserves the namespace the configuration resolved
// (TestPodNamespaceFallsBackToServiceAccountFile); without a configuration it
// reserves only the system namespaces.
func TestAgentWriteScopeReservesTheResolvedNamespace(t *testing.T) {
	require.Equal(t, "rook-agent", agentWriteScope(&config.Config{PodNamespace: "rook-agent"}).AgentNamespace)
	require.Empty(t, agentWriteScope(nil).AgentNamespace)
}

package resourcepolicy

import (
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// docs/specs/kubernetes-writes.md, criterion 77: NeedsAgentNamespace names the
// commands whose write scope depends on the agent's own namespace, the enable's
// create of the admin user and the disable's guarded delete of it as well as the
// two admin paths of a store patch, and nothing that merely looks like them.
func TestNeedsAgentNamespaceNamesExactlyTheAdminOperationsWrites(t *testing.T) {
	mark := agentNamespace + "/" + rgwadmin.AdminUserName("my-store")
	storePatch := func(data string) *v1.Command {
		return &v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
			ApiVersion: "ceph.rook.io/v1", Group: "ceph.rook.io", Kind: "CephObjectStore", Namespace: "rook-ceph", Name: "my-store", PatchType: "json", PatchData: data}}}
	}
	userYAML := func(name, labels string) string {
		return "apiVersion: ceph.rook.io/v1\nkind: CephObjectStoreUser\nmetadata:\n  name: " + name + "\n  namespace: " + agentNamespace + labels + "\nspec:\n  store: my-store\n"
	}
	create := func(yaml string) *v1.Command {
		return &v1.Command{Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: yaml}}}
	}
	guardedDelete := func(kind, name string) *v1.Command {
		return &v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
			Resource: &v1.DeleteResourceRequest{ApiVersion: "ceph.rook.io/v1", Group: "ceph.rook.io", Kind: kind, Namespace: agentNamespace, Name: name}, ExpectedUid: "uid-1"}}}
	}
	editorDelete := &v1.Command{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{
		ApiVersion: "ceph.rook.io/v1", Group: "ceph.rook.io", Kind: "CephObjectStoreUser", Namespace: agentNamespace, Name: "my-store" + rgwadmin.AdminUserSuffix,
		Origin: v1.WriteOrigin_WRITE_ORIGIN_EDITOR}}}
	adminLabel := "\n  labels:\n    " + rgwadmin.AdminUserLabel + ": \"true\""

	for name, tc := range map[string]struct {
		cmd  *v1.Command
		want bool
	}{
		"the enable's create of the admin user":          {create(userYAML("my-store"+rgwadmin.AdminUserSuffix, adminLabel)), true},
		"the disable's guarded delete of that user":      {guardedDelete("CephObjectStoreUser", "my-store"+rgwadmin.AdminUserSuffix), true},
		"the enable's patch of the allow list":           {storePatch(`[{"op":"add","path":"/spec/allowUsersInNamespaces/-","value":"cefiro-storage-agent"}]`), true},
		"the disable's removal of the mark":              {storePatch(`[{"op":"test","path":"/metadata/annotations/cefiro.io~1admin-operations-user","value":"` + mark + `"},{"op":"remove","path":"/metadata/annotations/cefiro.io~1admin-operations-user"}]`), true},
		"the update's zone read patch of the admin user": {patchIn("CephObjectStoreUser", agentNamespace, "my-store"+rgwadmin.AdminUserSuffix, "merge", rgwadmin.AdminUserCapsPatch), true},
		"a patch of a user that is not the admin":        {patchIn("CephObjectStoreUser", "rook-ceph", "alice", "merge", `{"spec":{"displayName":"x"}}`), false},
		"a create of a user that is not the admin":       {create(userYAML("alice", "")), false},
		"a delete of a user without the suffix":          {guardedDelete("CephObjectStoreUser", "alice"), false},
		"a delete of the suffix on another kind":         {guardedDelete("ConfigMap", "my-store"+rgwadmin.AdminUserSuffix), false},
		"an editor delete of the admin user":             {editorDelete, false},
		"a store patch that touches neither path":        {storePatch(`[{"op":"replace","path":"/spec/gateway/instances","value":2}]`), false},
		"a command that writes nothing to Kubernetes":    {&v1.Command{Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			if got := NeedsAgentNamespace(tc.cmd); got != tc.want {
				t.Fatalf("NeedsAgentNamespace = %v, want %v", got, tc.want)
			}
		})
	}
}

package resourcepolicy

import (
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
)

// payloadScopeRules is the rule ValidateCommandScope applies to each payload
// of the Command oneof whose effect is Kubernetes. A payload with that effect
// and no row has no rule, and the walk below fails until it gets one.
var payloadScopeRules = map[string]string{
	"apply_yaml_request":              "write",
	"create_yaml_request":             "write",
	"update_resource_request":         "write",
	"delete_resource_request":         "write",
	"delete_resource_if_uid_request":  "write",
	"generic_apply_yaml_request":      "write",
	"generic_update_resource_request": "write",
	"generic_delete_resource_request": "write",
	"restart_resource_request":        "namespace",
	"cephx_mount_maintenance_request": "mount maintenance",
	"node_maintenance_request":        "node maintenance",
	"mirror_peering_request":          "mirror peering",
	"mirror_failover_request":         "mirror failover",
}

// docs/specs/kubernetes-writes.md, criterion 61: every payload of the
// Command oneof with a Kubernetes effect has its write-scope rule: the write
// rules for a write payload, the namespace rule for restart, and none for
// mount and node maintenance and mirror peering, which their own specs bound (criterion 39). Reads, Ceph
// and internal payloads pass unchanged. Anything else is refused: a command
// of unknown effect, one without a payload included, and so a new Kubernetes
// payload that reaches the scope before it gets a rule.
func TestEveryKubernetesPayloadIsScoped(t *testing.T) {
	fields := (&v1.Command{}).ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
	seen := map[string]bool{}
	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		name := string(field.Name())
		seen[name] = true
		t.Run(name, func(t *testing.T) {
			cmd := new(v1.Command)
			msg := cmd.ProtoReflect()
			msg.Set(field, msg.NewField(field))
			effect := commandpolicy.Classify(cmd)
			rule, listed := payloadScopeRules[name]
			if !listed {
				require.NotEqual(t, commandpolicy.Kubernetes, effect, "%s has a Kubernetes effect and no write-scope rule: give it a branch in ValidateCommandScope and a row here", name)
				require.NoError(t, ValidateCommandScope(cmd, testScope), "a %s payload passes the scope unchanged", effect)
				return
			}
			require.Equal(t, commandpolicy.Kubernetes, effect)
			switch rule {
			case "write":
				_, write := KubernetesWrite(cmd)
				require.True(t, write, "%s is judged by the write rules", name)
			case "namespace":
				restart := func(namespace string) *v1.Command {
					return &v1.Command{Payload: &v1.Command_RestartResourceRequest{RestartResourceRequest: &v1.RestartResourceRequest{Kind: "Deployment", Namespace: namespace, Name: "x"}}}
				}
				require.NoError(t, ValidateCommandScope(restart("rook-ceph"), testScope))
				require.ErrorIs(t, ValidateCommandScope(restart("kube-system"), testScope), ErrOutsideCommandScope)
			case "mount maintenance":
				for _, action := range []string{"", "status", "start", "resume", "step", "cancel"} {
					cmd := &v1.Command{Payload: &v1.Command_CephxMountMaintenanceRequest{CephxMountMaintenanceRequest: &v1.CephxMountMaintenanceRequest{Action: action}}}
					require.NoError(t, ValidateCommandScope(cmd, testScope), "mount maintenance %q", action)
				}
			case "node maintenance":
				for _, action := range []string{"", "status", "start", "step", "finish", "resume", "cancel"} {
					cmd := &v1.Command{Payload: &v1.Command_NodeMaintenanceRequest{NodeMaintenanceRequest: &v1.NodeMaintenanceRequest{Action: action}}}
					require.NoError(t, ValidateCommandScope(cmd, testScope), "node maintenance %q", action)
				}
			case "mirror failover":
				// A mutation in a reserved namespace is refused; a read and a mutation elsewhere pass.
				for _, action := range failover.Actions {
					cmd := &v1.Command{Payload: &v1.Command_MirrorFailoverRequest{MirrorFailoverRequest: &v1.MirrorFailoverRequest{Action: action, Namespace: "apps"}}}
					require.NoError(t, ValidateCommandScope(cmd, testScope), "mirror failover %q", action)
					reserved := &v1.Command{Payload: &v1.Command_MirrorFailoverRequest{MirrorFailoverRequest: &v1.MirrorFailoverRequest{Action: action, Namespace: "kube-system"}}}
					if failover.IsMutation(action) {
						require.ErrorIs(t, ValidateCommandScope(reserved, testScope), ErrOutsideCommandScope, "mirror failover %q in a reserved namespace", action)
					} else {
						require.NoError(t, ValidateCommandScope(reserved, testScope), "mirror failover %q", action)
					}
				}
			case "mirror peering":
				// docs/specs/mirroring.md, criterion 41: the reads pass, and
				// import and remove are held to the namespaces of the scope.
				peering := func(action, namespace string) *v1.Command {
					return &v1.Command{Payload: &v1.Command_MirrorPeeringRequest{MirrorPeeringRequest: &v1.MirrorPeeringRequest{Action: action, Namespace: namespace}}}
				}
				for _, action := range []string{"prepare", "export"} {
					require.NoError(t, ValidateCommandScope(peering(action, "kube-system"), testScope), "mirror peering %q", action)
				}
				for _, action := range []string{"", "import", "remove", "unknown"} {
					require.NoError(t, ValidateCommandScope(peering(action, "rook-ceph"), testScope), "mirror peering %q", action)
					require.ErrorIs(t, ValidateCommandScope(peering(action, "kube-system"), testScope), ErrOutsideCommandScope, "mirror peering %q", action)
				}
			default:
				t.Fatalf("unknown rule %q", rule)
			}
		})
	}
	for name := range payloadScopeRules {
		require.True(t, seen[name], "%s is no payload of Command", name)
	}
	// The default fails closed: a command of unknown effect has no rule.
	for _, cmd := range []*v1.Command{nil, {}, {Id: "op"}} {
		require.ErrorIs(t, ValidateCommandScope(cmd, testScope), ErrOutsideCommandScope)
		require.ErrorIs(t, ValidateCommandScope(cmd, CommandScope{}), ErrOutsideCommandScope)
	}
}

// docs/specs/mirroring-failover.md, criterion 35: a failover mutation's
// namespace is never a reserved one (a system namespace or the agent's own),
// whatever the action; a read of a reserved namespace passes the scope.
func TestMirrorFailoverMutationsStayOutOfReservedNamespaces(t *testing.T) {
	for _, namespace := range []string{"kube-system", "kube-public", "kube-node-lease", testScope.AgentNamespace} {
		for _, action := range failover.Actions {
			cmd := &v1.Command{Payload: &v1.Command_MirrorFailoverRequest{MirrorFailoverRequest: &v1.MirrorFailoverRequest{Action: action, Namespace: namespace}}}
			err := ValidateCommandScope(cmd, testScope)
			if failover.IsMutation(action) {
				require.ErrorIs(t, err, ErrOutsideCommandScope, "%s in %s", action, namespace)
			} else {
				require.NoError(t, err, "%s in %s", action, namespace)
			}
		}
	}
}

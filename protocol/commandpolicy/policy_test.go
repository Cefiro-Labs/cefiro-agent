package commandpolicy

import (
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
)

func TestEveryWirePayloadHasAnEffect(t *testing.T) {
	cmd := new(v1.Command)
	fields := cmd.ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		t.Run(string(field.Name()), func(t *testing.T) {
			command := new(v1.Command)
			msg := command.ProtoReflect()
			msg.Set(field, msg.NewField(field))
			require.NotEqual(t, Unknown, Classify(command), "new commands must declare their effect")
		})
	}
	require.Equal(t, Unknown, Classify(nil))
}

func TestCephxInspectionIsReadOnlyWithoutRelaxingNativeMutations(t *testing.T) {
	for _, tc := range []struct {
		op     string
		effect Effect
	}{{"cephx_inspect", Read}, {"crash_ls", Read}, {"osd_safe_to_destroy", Read}, {"osd_out", Ceph}, {"osd_purge", Ceph}, {"unknown", Ceph},
		{"rgw_user_list", Read}, {"rgw_bucket_stats", Read}, {"rgw_bucket_traffic", Read}, {"rgw_user_quota_get", Read}, {"rgw_user_info", Read}, {"rgw_key_create", Ceph}, {"rgw_user_remove", Ceph}} {
		cmd := &v1.Command{Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Operation: tc.op}}}
		require.Equal(t, tc.effect, Classify(cmd))
	}
}

// docs/specs/mirroring.md, criterion 41: prepare and export are reads; import,
// remove and any unknown action, the empty one included, are Kubernetes effects.
func TestMirrorPeeringActionsAreReadsOrKubernetesMutationsAndAnUnknownOneIsAMutation(t *testing.T) {
	for _, tc := range []struct {
		action string
		effect Effect
	}{{"prepare", Read}, {"export", Read}, {"import", Kubernetes}, {"remove", Kubernetes}, {"", Kubernetes}, {"reset", Kubernetes}} {
		cmd := &v1.Command{Payload: &v1.Command_MirrorPeeringRequest{MirrorPeeringRequest: &v1.MirrorPeeringRequest{Action: tc.action}}}
		require.Equal(t, tc.effect, Classify(cmd), tc.action)
	}
}

// docs/specs/mirroring-failover.md, criterion 35: consumers and image_state are
// reads; every other action, and an unknown or empty one, is a Kubernetes
// effect, so a new action fails closed.
func TestMirrorFailoverActionsAreReadsOrKubernetesMutationsAndAnUnknownOneIsAMutation(t *testing.T) {
	want := map[string]Effect{
		failover.ActionConsumers: Read, failover.ActionImageState: Read,
		failover.ActionProtect: Kubernetes, failover.ActionUnprotect: Kubernetes, failover.ActionSetState: Kubernetes,
		failover.ActionRecoverClaims: Kubernetes, failover.ActionFence: Kubernetes, failover.ActionUnfence: Kubernetes,
		"": Kubernetes, "reset": Kubernetes,
	}
	for _, action := range failover.Actions {
		require.Contains(t, want, action, "a new failover action needs its class here")
	}
	for action, effect := range want {
		cmd := &v1.Command{Payload: &v1.Command_MirrorFailoverRequest{MirrorFailoverRequest: &v1.MirrorFailoverRequest{Action: action}}}
		require.Equal(t, effect, Classify(cmd), action)
	}
}

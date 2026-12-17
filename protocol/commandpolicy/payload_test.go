package commandpolicy

import (
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
)

// Spec: docs/specs/agent-commands.md, criterion 19. Every Command payload has
// its own name, never "unknown", taken from the oneof field it sets; a
// payload added to the oneof is named without a table to extend. Driven off
// the proto descriptor, so no payload can be left out.
func TestPayloadTypeCoversEveryCommandOneof(t *testing.T) {
	oneof := (&v1.Command{}).ProtoReflect().Descriptor().Oneofs().ByName("payload")
	require.NotNil(t, oneof, "Command has no payload oneof")
	seen := map[string]string{}
	for i := 0; i < oneof.Fields().Len(); i++ {
		field := oneof.Fields().Get(i)
		cmd := &v1.Command{}
		cmd.ProtoReflect().Mutable(field) // select this oneof case
		label := PayloadType(cmd)
		require.NotEqual(t, "unknown", label, field.Name())
		require.Equal(t, strings.TrimSuffix(string(field.Name()), "_request"), label)
		prev, dup := seen[label]
		require.False(t, dup, "payloads %s and %s share the label %q", prev, field.Name(), label)
		seen[label] = string(field.Name())
	}
	require.Equal(t, "unknown", PayloadType(&v1.Command{}))
	require.Equal(t, "unknown", PayloadType(nil))
}

// Spec: docs/specs/agent-commands.md, criterion 19. The names are the API's
// labels byte for byte: agent_command_reservations.command_type and the audit
// log persist them, and the management-policy triggers match
// 'ceph_admin_command' and 'set_scrape_config'. The table has a row for every
// payload of the oneof, so a payload added later must be named here too.
// Commands are built as the code builds them: the payload wrapper with no
// request inside.
func TestPayloadTypeMatchesPersistedAPILabels(t *testing.T) {
	golden := []struct {
		cmd  *v1.Command
		want string
	}{
		{&v1.Command{Payload: &v1.Command_GenericApplyYamlRequest{}}, "generic_apply_yaml"},
		{&v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{}}, "generic_update_resource"},
		{&v1.Command{Payload: &v1.Command_GenericDeleteResourceRequest{}}, "generic_delete_resource"},
		{&v1.Command{Payload: &v1.Command_ListResourcesRequest{}}, "list_resources"},
		{&v1.Command{Payload: &v1.Command_NamespaceOptionsRequest{}}, "namespace_options"},
		{&v1.Command{Payload: &v1.Command_VolumeReclaimPolicyRequest{}}, "volume_reclaim_policy"},
		{&v1.Command{Payload: &v1.Command_ApplyYamlRequest{}}, "apply_yaml"},
		{&v1.Command{Payload: &v1.Command_CreateYamlRequest{}}, "create_yaml"},
		{&v1.Command{Payload: &v1.Command_CapabilitiesRequest{}}, "capabilities"},
		{&v1.Command{Payload: &v1.Command_ListResourcePageRequest{}}, "list_resource_page"},
		{&v1.Command{Payload: &v1.Command_SetScrapeConfigRequest{}}, "set_scrape_config"},
		{&v1.Command{Payload: &v1.Command_DeleteResourceRequest{}}, "delete_resource"},
		{&v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{}}, "delete_resource_if_uid"},
		{&v1.Command{Payload: &v1.Command_UpdateResourceRequest{}}, "update_resource"},
		{&v1.Command{Payload: &v1.Command_RestartResourceRequest{}}, "restart_resource"},
		{&v1.Command{Payload: &v1.Command_GetLogsRequest{}}, "get_logs"},
		{&v1.Command{Payload: &v1.Command_PingRequest{}}, "ping"},
		{&v1.Command{Payload: &v1.Command_ShutdownNotification{}}, "shutdown_notification"},
		{&v1.Command{Payload: &v1.Command_CephAdminCommandRequest{}}, "ceph_admin_command"},
		{&v1.Command{Payload: &v1.Command_CephxMountMaintenanceRequest{}}, "cephx_mount_maintenance"},
		{&v1.Command{Payload: &v1.Command_NodeMaintenanceRequest{}}, "node_maintenance"},
		{&v1.Command{Payload: &v1.Command_MirrorPeeringRequest{}}, "mirror_peering"},
		{&v1.Command{Payload: &v1.Command_MirrorFailoverRequest{}}, "mirror_failover"},
		{&v1.Command{Payload: &v1.Command_TelemetryExportRequest{}}, "telemetry_export"},
	}
	covered := map[string]bool{}
	for _, row := range golden {
		require.Equal(t, row.want, PayloadType(row.cmd), "%T", row.cmd.Payload)
		field := row.cmd.ProtoReflect().WhichOneof(payloadOneof)
		require.NotNil(t, field, "%T", row.cmd.Payload)
		covered[string(field.Name())] = true
	}
	require.Len(t, covered, payloadOneof.Fields().Len(), "every payload of the oneof has a golden row")
}

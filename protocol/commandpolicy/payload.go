package commandpolicy

import (
	"strings"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// unknownPayload is PayloadType's name for a command that sets no payload.
const unknownPayload = "unknown"

// payloadOneof is the Command.payload oneof.
var payloadOneof = (&v1.Command{}).ProtoReflect().Descriptor().Oneofs().ByName("payload")

// PayloadType names a command's payload: the Command.payload oneof field it
// sets, without the "_request" suffix (ceph_admin_command_request is
// "ceph_admin_command", shutdown_notification stays), or "unknown" when
// it sets none. It is the one payload vocabulary of the API and the agent
// (docs/specs/agent-commands.md, criterion 19): the API persists it in
// agent_command_reservations.command_type, whose triggers match it, and in
// the audit log, and labels its command spans and metrics with it; the agent
// labels its command metrics, spans and logs with it. A payload added to the
// oneof is named by its field, with no table to extend.
func PayloadType(cmd *v1.Command) string {
	if cmd == nil {
		return unknownPayload
	}
	field := cmd.ProtoReflect().WhichOneof(payloadOneof)
	if field == nil {
		return unknownPayload
	}
	return strings.TrimSuffix(string(field.Name()), "_request")
}

package commandstream

import (
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Spec: agent-commands criterion 19. A result payload reports a failure in a
// string field named error or error_code, and commandResultFailed (the metric
// outcome, the span status and the ledger's wording) must read every one. The
// test walks the CommandResult payload oneof, so a new payload with such a
// field fails here until commandResultFailed covers it.
func TestEveryResultErrorFieldMarksFailure(t *testing.T) {
	payloads := (&v1.CommandResult{}).ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
	checked := 0
	for i := 0; i < payloads.Len(); i++ {
		payload := payloads.Get(i)
		fields := payload.Message().Fields()
		for j := 0; j < fields.Len(); j++ {
			field := fields.Get(j)
			if field.Kind() != protoreflect.StringKind || field.IsList() || (field.Name() != "error" && field.Name() != "error_code") {
				continue
			}
			result := &v1.CommandResult{CommandId: "failed"}
			value := result.ProtoReflect().NewField(payload)
			value.Message().Set(field, protoreflect.ValueOfString("FAILED"))
			result.ProtoReflect().Set(payload, value)
			require.True(t, commandResultFailed(result), "%s.%s", payload.Name(), field.Name())
			require.Equal(t, "error", commandOutcome(result), "%s.%s", payload.Name(), field.Name())

			ok := &v1.CommandResult{CommandId: "ok"}
			ok.ProtoReflect().Set(payload, ok.ProtoReflect().NewField(payload))
			if payload.Name() != "error_response" {
				require.False(t, commandResultFailed(ok), "%s without an error", payload.Name())
			}
			checked++
		}
	}
	require.GreaterOrEqual(t, checked, 10, "the walk found the error fields")
}

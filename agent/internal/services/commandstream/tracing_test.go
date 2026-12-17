package commandstream

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetry"
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"log/slog"
	"testing"
)

func TestCommandTraceCrossesProtobufWithoutPayloadInSpans(t *testing.T) {
	previous := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { otel.SetTracerProvider(previous); _ = provider.Shutdown(context.Background()) })
	ctx, parent := provider.Tracer("test").Start(context.Background(), "api.dispatch")
	command := &v1.Command{Id: "private-command-id", Traceparent: telemetry.CommandTraceparent(ctx),
		Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{}}}
	wire, err := proto.Marshal(command)
	require.NoError(t, err)
	decoded := &v1.Command{}
	require.NoError(t, proto.Unmarshal(wire, decoded))
	dispatcher := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	result := dispatcher.Dispatch(decoded)
	require.True(t, commandResultFailed(result), "an empty manifest fails")
	parent.End()
	var execution sdktrace.ReadOnlySpan
	for _, span := range recorder.Ended() {
		if span.Name() == "agent.execute" {
			execution = span
		}
		require.NotContains(t, fmt.Sprint(span.Attributes(), span.Events(), span.Status()), "private-command-id")
	}
	require.NotNil(t, execution)
	require.Equal(t, parent.SpanContext().TraceID(), execution.SpanContext().TraceID())
	require.Equal(t, parent.SpanContext().SpanID(), execution.Parent().SpanID())
	require.True(t, execution.Parent().IsRemote())
	require.Equal(t, trace.SpanKindServer, execution.SpanKind())
	require.Equal(t, codes.Error, execution.Status().Code)
}

func TestMalformedTraceparentDoesNotRejectLegacyCommand(t *testing.T) {
	previous := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { otel.SetTracerProvider(previous); _ = provider.Shutdown(context.Background()) })
	dispatcher := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	for _, parent := range []string{"", "invalid"} {
		result := dispatcher.Dispatch(&v1.Command{Traceparent: parent, Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}})
		require.NotNil(t, result.GetCapabilitiesResponse())
	}
	spans := recorder.Ended()
	require.Len(t, spans, 2)
	for _, span := range spans {
		require.False(t, span.Parent().IsValid(), "a command with no usable parent starts a new trace")
	}
}

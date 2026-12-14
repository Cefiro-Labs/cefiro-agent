package telemetry

import (
	"context"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"
	"strings"
	"testing"
)

func TestCommandContextDropsBaggageAndMalformedParents(t *testing.T) {
	member, err := baggage.NewMember("private", "secret-value")
	require.NoError(t, err)
	bag, err := baggage.New(member)
	require.NoError(t, err)
	ctx := baggage.ContextWithBaggage(context.Background(), bag)
	require.Empty(t, CommandTraceparent(ctx))
	for _, value := range []string{"invalid", strings.Repeat("x", 129), ""} {
		require.False(t, trace.SpanContextFromContext(CommandContext(context.Background(), value)).IsValid())
	}
	// A longer header of a later version parses, so only the length cap drops it.
	const future = "01-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
	require.True(t, trace.SpanContextFromContext(CommandContext(context.Background(), future+"-"+strings.Repeat("x", 60))).IsValid())
	require.False(t, trace.SpanContextFromContext(CommandContext(context.Background(), future+"-"+strings.Repeat("x", 80))).IsValid())
}

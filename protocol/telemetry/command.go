package telemetry

import (
	"context"
	"go.opentelemetry.io/otel/propagation"
)

// CommandTraceparent deliberately excludes tracestate and baggage. The
// command envelope carries correlation identifiers, never request metadata.
func CommandTraceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}
func CommandContext(ctx context.Context, parent string) context.Context {
	if len(parent) > 128 {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
}

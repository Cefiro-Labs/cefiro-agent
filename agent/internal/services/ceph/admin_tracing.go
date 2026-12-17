package ceph

import (
	"context"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Names are internal constants. Do not add namespaces, arguments, command
// output, connection material or native error messages to these spans.
func startCephSpan(ctx context.Context, name string) (context.Context, func(error)) {
	ctx, span := otel.Tracer("cefiro.storage.agent.ceph").Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient))
	return ctx, func(err error) {
		if err != nil {
			span.SetStatus(codes.Error, "Ceph operation failed")
		}
		span.End()
	}
}

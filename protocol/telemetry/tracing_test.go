package telemetry

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	collecttrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestAgentExporterUsesAgentServiceIdentity(t *testing.T) {
	previous, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() { otel.SetTracerProvider(previous); otel.SetTextMapPropagator(propagator) })
	received := make(chan *collecttrace.ExportTraceServiceRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			w.WriteHeader(400)
			return
		}
		request := &collecttrace.ExportTraceServiceRequest{}
		if proto.Unmarshal(payload, request) != nil {
			w.WriteHeader(400)
			return
		}
		received <- request
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(200)
	}))
	defer server.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", server.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", server.URL+"/v1/traces")
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "")
	t.Setenv("OTEL_EXPORTER_OTLP_COMPRESSION", "none")
	shutdown, err := ConfigureTracing(context.Background(), "cefiro-storage-agent", "test-version")
	require.NoError(t, err)
	parent := CommandContext(context.Background(), "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")
	_, span := otel.Tracer("test").Start(parent, "agent.execute")
	span.End()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, shutdown(ctx))
	select {
	case data := <-received:
		require.NotEmpty(t, data.ResourceSpans)
		attributes := map[string]string{}
		for _, a := range data.ResourceSpans[0].Resource.Attributes {
			attributes[a.Key] = a.Value.GetStringValue()
		}
		require.Equal(t, "cefiro-storage-agent", attributes["service.name"])
		require.Equal(t, "test-version", attributes["service.version"])
	case <-ctx.Done():
		t.Fatal("missing OTLP export")
	}
}

// With no OTLP endpoint there is no exporter: the global provider stays what it
// was and the shutdown returned is a no-op, while propagation still works.
func TestNoEndpointInstallsNoExporter(t *testing.T) {
	previous, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() { otel.SetTracerProvider(previous); otel.SetTextMapPropagator(propagator) })
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	shutdown, err := ConfigureTracing(context.Background(), "cefiro-storage-agent", "test-version")
	require.NoError(t, err)
	require.NoError(t, shutdown(context.Background()))
	require.Same(t, previous, otel.GetTracerProvider())
	require.Contains(t, otel.GetTextMapPropagator().Fields(), "traceparent")
}

// Roots are sampled at 10% whatever OTEL_TRACES_SAMPLER says; a parent's
// decision wins in both directions.
func TestSamplingDefaultsToTenPercentUnderParentDecisionAndHonoursSamplerEnv(t *testing.T) {
	previous, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() { otel.SetTracerProvider(previous); otel.SetTextMapPropagator(propagator) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer server.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", server.URL)
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	sampledRoots := func(sampler string) int {
		t.Setenv("OTEL_TRACES_SAMPLER", sampler)
		shutdown, err := ConfigureTracing(context.Background(), "cefiro-storage-agent", "test-version")
		require.NoError(t, err)
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdown(ctx)
		}()
		tracer := otel.Tracer("test")
		sampled := 0
		for i := 0; i < 4000; i++ {
			_, span := tracer.Start(context.Background(), "root")
			if span.SpanContext().IsSampled() {
				sampled++
			}
			span.End()
		}
		if sampler == "" {
			for i := 0; i < 50; i++ {
				_, on := tracer.Start(CommandContext(context.Background(), "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"), "child")
				require.True(t, on.SpanContext().IsSampled())
				on.End()
				_, off := tracer.Start(CommandContext(context.Background(), "00-0123456789abcdef0123456789abcdef-0123456789abcdef-00"), "child")
				require.False(t, off.SpanContext().IsSampled())
				off.End()
			}
		}
		return sampled
	}
	// 10% of 4000 is 400 with a standard deviation near 19: the bounds sit past 5 sigma.
	sampled := sampledRoots("")
	require.Greater(t, sampled, 300)
	require.Less(t, sampled, 500)
	require.Equal(t, 4000, sampledRoots("always_on"), "OTEL_TRACES_SAMPLER chooses the sampler when set")
	require.Zero(t, sampledRoots("always_off"))
}

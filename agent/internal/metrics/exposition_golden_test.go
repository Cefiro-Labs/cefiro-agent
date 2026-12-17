package metrics_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/stretchr/testify/require"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/specgolden"
)

// agentExposition is the text format /metrics serves for the families the
// collector and the error handler own: HELP, TYPE, label names and values,
// histogram bucket bounds, _sum and _count, after one call of every Record*
// method, HandleError and HandlePanic. The OTel-era scope labels and the
// target_info / otel_scope_info families are normalised away, so the text is
// the same before and after the metrics left the OpenTelemetry SDK. (The
// normalisation is a no-op now: the labels and families are gone.)
func agentExposition(t *testing.T) []byte {
	t.Helper()
	reg := prometheus.NewRegistry()
	collector, handler := newExpositionSubjects(t, reg)
	ctx := context.Background()
	recordEveryCollectorMethod(t, collector)
	handler.HandleError(ctx, io.ErrUnexpectedEOF, agenterrors.SeverityMedium, agenterrors.ErrorTypeInternal, "c", "o")
	handler.HandlePanic(ctx, "boom", "c", "o")

	gathered, err := reg.Gather()
	require.NoError(t, err)
	var out bytes.Buffer
	enc := expfmt.NewEncoder(&out, expfmt.NewFormat(expfmt.TypeTextPlain))
	for _, f := range gathered {
		if !strings.HasPrefix(f.GetName(), "cefiro_storage_agent_") {
			continue
		}
		for _, m := range f.GetMetric() {
			m.Label = withoutScopeLabels(m.GetLabel())
		}
		require.NoError(t, enc.Encode(f))
	}
	return out.Bytes()
}

func withoutScopeLabels(in []*dto.LabelPair) []*dto.LabelPair {
	out := make([]*dto.LabelPair, 0, len(in))
	for _, l := range in {
		if !strings.HasPrefix(l.GetName(), "otel_scope_") {
			out = append(out, l)
		}
	}
	return out
}

// newExpositionSubjects builds the collector on reg and the error handler,
// whose counters are package-level: they are registered on reg as well, from a
// zero count, so the registry serves exactly what the test records.
func newExpositionSubjects(t *testing.T, reg *prometheus.Registry) (*metrics.Collector, *agenterrors.ErrorHandler) {
	t.Helper()
	collector, err := metrics.NewCollector(reg)
	require.NoError(t, err)
	metrics.ErrorsTotal.Reset()
	metrics.PanicsTotal.Reset()
	reg.MustRegister(metrics.ErrorsTotal, metrics.PanicsTotal)
	return collector, agenterrors.NewErrorHandler(slog.New(slog.NewTextHandler(io.Discard, nil)))
}

// Spec: docs/specs/agent-metrics.md criteria 1 and 2. The exact text of every
// cefiro_storage_agent_* family the collector and the error handler serve, one line per
// entry, is testdata/exposition.json; a renamed family or label, another
// histogram bucket or another help text fails here until the golden is
// rewritten on purpose (specgolden's -update).
func TestAgentMetricExpositionGolden(t *testing.T) {
	specgolden.Check(t, "exposition.json", strings.Split(strings.TrimRight(string(agentExposition(t)), "\n"), "\n"))
}

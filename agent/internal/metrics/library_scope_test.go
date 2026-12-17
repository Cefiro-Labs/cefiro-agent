package metrics_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
)

// Spec: docs/specs/agent-metrics.md criterion 13. The agent's metrics are
// client_golang collectors; no production file imports the OpenTelemetry
// metrics SDK, its Prometheus exporter or the metric API. So nothing installs
// a global meter provider, a library's own OpenTelemetry instrumentation (the
// embedded scrape manager's otelhttp client adds one attribute set per scraped
// address, never evicted) binds to the no-op one, and /metrics serves no
// family of it.
func TestNoProductionFileUsesTheOpenTelemetryMetricsSDK(t *testing.T) {
	forbidden := []string{
		"go.opentelemetry.io/otel/sdk/metric",
		"go.opentelemetry.io/otel/exporters/prometheus",
		"go.opentelemetry.io/otel/metric",
	}
	root := filepath.Join("..", "..") // the agent module
	fset := token.NewFileSet()
	files := 0
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if name := entry.Name(); path != root && (name == "testdata" || name == "vendor" || strings.HasPrefix(name, ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		files++
		for _, spec := range file.Imports {
			imported, err := strconv.Unquote(spec.Path.Value)
			require.NoError(t, err)
			for _, bad := range forbidden {
				assert.False(t, imported == bad || strings.HasPrefix(imported, bad+"/"), "%s imports %s: agent metrics are client_golang collectors", path, imported)
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, files, 100, "the walk found too few files; is the root still the agent module?")
}

func TestCollectorInstallsNoMeterProvider(t *testing.T) {
	before := reflect.TypeOf(otel.GetMeterProvider())
	metricstest.New(t)
	require.Equal(t, before, reflect.TypeOf(otel.GetMeterProvider()), "NewCollector replaced the global meter provider")
	assert.NotContains(t, before.String(), "sdk", "the global meter provider is an SDK provider")

	for _, f := range metricstest.Default(t).Gather() {
		assert.False(t, strings.HasPrefix(f.GetName(), "http_client_"), "/metrics serves the library family %s", f.GetName())
	}
}

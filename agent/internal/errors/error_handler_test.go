package errors

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
)

// The structured logger renames slog's time field to "timestamp"; HandleError
// must not also emit a "timestamp" attr, or every error log carries two
// "timestamp" keys (malformed JSON that breaks log aggregators). Likewise the
// base logger must not bake in "component" while every log site adds its own.
// It logs through the agent's own handler, not a copy of its ReplaceAttr.
func TestLogError_NoDuplicateJSONKeys(t *testing.T) {
	var buf bytes.Buffer
	h := logging.NewHandler(&buf, slog.LevelInfo)
	eh := NewErrorHandler(slog.New(h))

	eh.HandleError(context.Background(), errors.New("boom"), SeverityHigh, ErrorTypeInternal, "comp", "op")

	out := buf.String()
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		for _, key := range []string{`"timestamp":`, `"component":`} {
			if got := strings.Count(line, key); got > 1 {
				t.Fatalf("a log line has %d %s keys (duplicate JSON key):\n%s", got, key, line)
			}
		}
		// The single component must be the error source ("comp"), not "error_handler".
		if strings.Contains(line, `"component":"error_handler"`) {
			t.Fatalf("log line should carry the source component, not error_handler:\n%s", line)
		}
	}
	if !strings.Contains(out, `"component":"comp"`) {
		t.Fatalf("expected the source component \"comp\":\n%s", out)
	}
}

// HandleError's record carries the error's own keys and, only when ctx has a
// deadline, that deadline. Every record without one used to carry
// deadline="", and an error_timestamp that repeated the record's own time.
func TestHandleErrorLogsDeadlineOnlyWhenSet(t *testing.T) {
	var buf bytes.Buffer
	eh := NewErrorHandler(slog.New(logging.NewHandler(&buf, slog.LevelInfo)))

	deadline := time.Now().Add(time.Hour)
	withDeadline, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	eh.HandleError(context.Background(), errors.New("no deadline"), SeverityMedium, ErrorTypeNetwork, "comp", "op")
	eh.HandleError(withDeadline, errors.New("with deadline"), SeverityHigh, ErrorTypeNetwork, "comp", "op")

	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record), line)
		records = append(records, record)
	}
	require.Len(t, records, 2, "one record per error")
	for _, record := range records {
		for _, key := range []string{"error", "type", "severity", "component", "operation"} {
			assert.Contains(t, record, key)
		}
		assert.NotContains(t, record, "error_timestamp", "the record's own timestamp is when the error was handled")
	}
	assert.NotContains(t, records[0], "deadline", "a context without a deadline logs none")
	assert.Equal(t, deadline.Format(time.RFC3339), records[1]["deadline"])
	assert.Contains(t, records[1], "stack_trace", "high severity logs the stack")
	assert.NotContains(t, records[0], "stack_trace", "medium severity does not")
}

// Spec: docs/specs/agent-metrics.md criterion 4. The severity and type
// strings are the label values of cefiro_storage_agent_errors_total; a value outside
// the enumeration is labelled "unknown".
func TestHandleErrorLabelValues(t *testing.T) {
	g := metricstest.Default(t)
	eh := NewErrorHandler(slog.New(slog.DiscardHandler))
	for _, tc := range []struct {
		severity ErrorSeverity
		typ      ErrorType
		sev, ty  string
	}{
		{SeverityMedium, ErrorTypeNetwork, "medium", "network"},
		{SeverityHigh, ErrorTypeKubernetes, "high", "kubernetes"},
		{SeverityCritical, ErrorTypeInternal, "critical", "internal"},
		{ErrorSeverity(999), ErrorType(999), "unknown", "unknown"},
	} {
		before := g.Counter("cefiro_storage_agent_errors_total", "component", "label_values", "operation", tc.sev, "type", tc.ty, "severity", tc.sev)
		eh.HandleError(context.Background(), errors.New("x"), tc.severity, tc.typ, "label_values", tc.sev)
		assert.Equal(t, before+1, g.Counter("cefiro_storage_agent_errors_total", "component", "label_values", "operation", tc.sev, "type", tc.ty, "severity", tc.sev))
	}
}

func TestErrorHandler_HandleError(t *testing.T) {
	var buf bytes.Buffer
	eh := NewErrorHandler(slog.New(slog.NewJSONHandler(&buf, nil)))

	t.Run("a nil error logs nothing", func(t *testing.T) {
		buf.Reset()
		eh.HandleError(context.Background(), nil, SeverityMedium, ErrorTypeInternal, "test", "test")
		assert.Empty(t, buf.String())
	})

	t.Run("one record with the error and its labels", func(t *testing.T) {
		buf.Reset()
		eh.HandleError(context.Background(), errors.New("test error"), SeverityHigh, ErrorTypeNetwork, "test-component", "test-operation")
		var record map[string]any
		require.NoError(t, json.Unmarshal(buf.Bytes(), &record), buf.String())
		for key, want := range map[string]string{"msg": "High severity error", "error": "test error", "type": "network", "severity": "high", "component": "test-component", "operation": "test-operation"} {
			assert.Equal(t, want, record[key], key)
		}
		assert.NotEmpty(t, record["stack_trace"])
	})

	t.Run("the stack is capped at maxStackDepth frames", func(t *testing.T) {
		buf.Reset()
		// Called maxStackDepth+10 frames deep, so the cap is what stops it.
		var deep func(n int)
		deep = func(n int) {
			if n == 0 {
				eh.HandleError(context.Background(), errors.New("deep"), SeverityHigh, ErrorTypeInternal, "comp", "op")
				return
			}
			deep(n - 1)
		}
		deep(maxStackDepth + 10)
		var record map[string]any
		require.NoError(t, json.Unmarshal(buf.Bytes(), &record), buf.String())
		stack, _ := record["stack_trace"].(string)
		// Two lines per frame ("func\n\tfile:line\n"), and the first frame is
		// HandleError's caller.
		assert.Equal(t, 2*maxStackDepth, strings.Count(stack, "\n"))
		assert.True(t, strings.HasPrefix(stack, "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors.TestErrorHandler_HandleError."), stack)
	})
}

// Spec: docs/specs/agent-metrics.md criterion 4. One handled error is one
// series in one family; type and severity are labels, not extra counters.
func TestHandleErrorRecordsOneErrorSeries(t *testing.T) {
	g := metricstest.Default(t)
	labels := []string{"component", "one_series_test", "operation", "o", "type", ErrorTypeKubernetes.String(), "severity", SeverityHigh.String()}
	before := g.Counter("cefiro_storage_agent_errors_total", labels...)
	panicsBefore := g.Counter("cefiro_storage_agent_panics_total")
	eh := NewErrorHandler(slog.New(slog.NewTextHandler(io.Discard, nil)))

	eh.HandleError(context.Background(), errors.New("denied"), SeverityHigh, ErrorTypeKubernetes, "one_series_test", "o")

	series := g.Series("cefiro_storage_agent_errors_total", "component", "one_series_test")
	require.Len(t, series, 1, "one series for the one error")
	assert.Equal(t, before+1, series[0].Value)
	assert.Equal(t, before+1, g.Counter("cefiro_storage_agent_errors_total", labels...), "type and severity are labels")
	assert.Equal(t, panicsBefore, g.Counter("cefiro_storage_agent_panics_total"), "an error is not a panic")
}

// panicNow is a named frame the recorded stack must contain.
func panicNow() { panic("handler exploded") }

// Spec: docs/specs/agent-metrics.md criterion 10. A recovered panic is logged
// once, with the stack of the panicking goroutine, and counted once, in
// cefiro_storage_agent_panics_total only: it used to add a cefiro_storage_agent_errors_total
// too, one event under two names. RecoverPanic is HandlePanic deferred
// directly; it used to log every panic twice.
func TestHandlePanicLogsOnceAndCounts(t *testing.T) {
	for _, via := range []string{"HandlePanic", "RecoverPanic"} {
		t.Run(via, func(t *testing.T) {
			var buf bytes.Buffer
			g := metricstest.Default(t)
			panicsBefore := g.Counter("cefiro_storage_agent_panics_total", "component", "comp", "operation", "op")
			errorsBefore := g.Counter("cefiro_storage_agent_errors_total", "component", "comp", "operation", "op")
			eh := NewErrorHandler(slog.New(slog.NewJSONHandler(&buf, nil)))
			ctx := context.Background()

			func() {
				if via == "RecoverPanic" {
					defer eh.RecoverPanic(ctx, "comp", "op")
				} else {
					defer func() { eh.HandlePanic(ctx, recover(), "comp", "op") }()
				}
				panicNow()
			}()

			lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
			require.Len(t, lines, 1, "one log line per panic")
			assert.Contains(t, lines[0], `"msg":"Panic recovered"`)
			assert.Contains(t, lines[0], `"error":"panic: handler exploded"`)
			assert.Contains(t, lines[0], "panicNow", "the stack is captured while the panicking frames are still on it")

			assert.Equal(t, panicsBefore+1, g.Counter("cefiro_storage_agent_panics_total", "component", "comp", "operation", "op"), "a panic is counted once, under its own family")
			assert.Equal(t, errorsBefore, g.Counter("cefiro_storage_agent_errors_total", "component", "comp", "operation", "op"), "and adds nothing to the error family")
		})
	}

	t.Run("a string panic", func(t *testing.T) {
		var buf bytes.Buffer
		eh := NewErrorHandler(slog.New(slog.NewJSONHandler(&buf, nil)))
		func() {
			defer eh.RecoverPanic(context.Background(), "panic-comp", "string-panic")
			panic("plain string panic")
		}()
		assert.Contains(t, buf.String(), `"error":"panic: plain string panic"`)
		assert.Contains(t, buf.String(), "stack_trace")
	})

	t.Run("no panic", func(t *testing.T) {
		var buf bytes.Buffer
		eh := NewErrorHandler(slog.New(slog.NewTextHandler(&buf, nil)))
		eh.HandlePanic(context.Background(), nil, "comp", "op")
		assert.Empty(t, buf.String())
	})

	t.Run("nil handler", func(t *testing.T) {
		var buf bytes.Buffer
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
		t.Cleanup(func() { slog.SetDefault(previous) })
		var eh *ErrorHandler
		require.NotPanics(t, func() {
			func() {
				defer func() { eh.HandlePanic(context.Background(), recover(), "comp", "op") }()
				panic(io.ErrUnexpectedEOF)
			}()
		})
		assert.Contains(t, buf.String(), `"msg":"Panic recovered"`)
		assert.Contains(t, buf.String(), io.ErrUnexpectedEOF.Error())
	})
}

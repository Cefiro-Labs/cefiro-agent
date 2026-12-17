package metrics

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
)

// Spec: docs/specs/agent-metrics.md criterion 6.
func TestCountDropBoundsLabels(t *testing.T) {
	for _, tc := range []struct {
		subsystem, reason         string
		wantSubsystem, wantReason string
	}{
		{DropScraper, "telemetry_queue_full", DropScraper, "telemetry_queue_full"},
		{DropScraper, "pod-name-7f9c", DropScraper, dropOther},
		{"kubelet", "timeout", dropOther, dropOther},
		{"", "", dropOther, dropOther},
	} {
		before := testutil.ToFloat64(dataDropped.WithLabelValues(tc.wantSubsystem, tc.wantReason))
		CountDrop(tc.subsystem, tc.reason)
		assert.Equal(t, before+1, testutil.ToFloat64(dataDropped.WithLabelValues(tc.wantSubsystem, tc.wantReason)), "%s/%s", tc.subsystem, tc.reason)
	}
	assert.Equal(t, 0.0, testutil.ToFloat64(dataDropped.WithLabelValues(DropScraper, "pod-name-7f9c")), "an undeclared reason never becomes a series")
}

// Every declared label value must be a bounded snake-case literal, and the
// vocabulary has no duplicates (the spec's Drop sites table lists each pair once).
func TestDropVocabularyIsSnakeCase(t *testing.T) {
	for subsystem, reasons := range dropReasons {
		assert.Regexp(t, `^[a-z][a-z0-9_]*$`, subsystem)
		seen := map[string]bool{}
		for _, r := range reasons {
			assert.Regexp(t, `^[a-z][a-z0-9_]*$`, r)
			assert.False(t, seen[r], "%s/%s declared twice", subsystem, r)
			seen[r] = true
		}
	}
}

// Spec: docs/specs/agent-metrics.md criterion 7. LogDrop counts every drop,
// warns at most once a minute for each subsystem and reason, with the suffix
// that says further drops are counted, and logs the rest at Debug.
func TestCountDropLogsAtMostOncePerInterval(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	dropNow = func() time.Time { return now }
	t.Cleanup(func() { dropNow = time.Now })
	dropLogMu.Lock()
	clear(dropLogLast)
	dropLogMu.Unlock()

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	lines := func() []string {
		defer logs.Reset()
		return strings.Split(strings.TrimSpace(logs.String()), "\n")
	}
	const warned = `level=WARN msg="queue full; further drops are counted in cefiro_storage_agent_data_dropped_total and warned at most once a minute" n=1`
	const debug = `level=DEBUG msg="queue full" n=1`

	counter := dataDropped.WithLabelValues(DropTelemetry, "queue_full")
	before := testutil.ToFloat64(counter)

	LogDrop(logger, DropTelemetry, "queue_full", "queue full", "n", 1)
	assert.Contains(t, lines()[0], warned, "first drop warns")
	LogDrop(logger, DropTelemetry, "queue_full", "queue full", "n", 1)
	assert.Contains(t, lines()[0], debug, "a repeat inside the interval logs at Debug")
	LogDrop(logger, DropTelemetry, "send_failed", "send failed")
	assert.Contains(t, lines()[0], "level=WARN", "another reason has its own budget")
	now = now.Add(dropLogInterval - time.Nanosecond)
	LogDrop(logger, DropTelemetry, "queue_full", "queue full", "n", 1)
	assert.Contains(t, lines()[0], debug)
	now = now.Add(time.Nanosecond)
	LogDrop(logger, DropTelemetry, "queue_full", "queue full", "n", 1)
	assert.Contains(t, lines()[0], warned, "warns again once the interval passed")

	assert.Equal(t, before+4, testutil.ToFloat64(counter), "every drop is counted, warned or not")
}

// CountDrop only counts: it spends no log budget, so a site that counts
// without logging cannot silence the next LogDrop of the same pair.
func TestCountDropSpendsNoLogBudget(t *testing.T) {
	dropLogMu.Lock()
	clear(dropLogLast)
	dropLogMu.Unlock()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	CountDrop(DropScraper, "queue_full")
	LogDrop(logger, DropScraper, "queue_full", "scrape dropped")
	assert.Contains(t, logs.String(), "level=WARN")
}

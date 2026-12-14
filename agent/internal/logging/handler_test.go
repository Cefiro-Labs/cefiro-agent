package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// topLevelKeys lists a JSON object's top-level keys in order, duplicates
// included (decoding into a map would hide them).
func topLevelKeys(t *testing.T, line string) []string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(line))
	tok, err := dec.Token()
	require.NoError(t, err)
	require.Equal(t, json.Delim('{'), tok)
	var keys []string
	for dec.More() {
		tok, err := dec.Token()
		require.NoError(t, err)
		keys = append(keys, tok.(string))
		var value json.RawMessage
		require.NoError(t, dec.Decode(&value))
	}
	return keys
}

// The handler emits the record's own time as "timestamp", which makes that a
// reserved top-level key. A caller attribute of the same name (the heartbeat's
// debug line had one) used to produce a second "timestamp" key: encoding/json
// keeps the last, so the record sorted by the caller's time, and strict
// parsers reject the document. The caller's attribute is renamed
// "attr_timestamp"; one inside a group, and a non-time "time", are kept.
func TestLoggerRenamesCallerTimestamp(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(NewHandler(&buf, slog.LevelDebug))
	before := time.Now()
	logger.Debug("heartbeat", "timestamp", time.Unix(1, 0).UTC(), "time", "not a time", slog.Group("g", "timestamp", "nested"))
	logger.With("timestamp", "bound").Info("with")
	after := time.Now()

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	require.Len(t, lines, 2)
	for _, line := range lines {
		keys := topLevelKeys(t, line)
		n := 0
		for _, k := range keys {
			if k == "timestamp" {
				n++
			}
		}
		require.Equal(t, 1, n, "exactly one top-level timestamp key: %s", line)
	}

	var first map[string]any
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &first))
	logged, err := time.Parse(time.RFC3339Nano, first["timestamp"].(string))
	require.NoError(t, err)
	assert.False(t, logged.Before(before.Truncate(time.Microsecond)) || logged.After(after), "timestamp is the record's own time, %v", logged)
	assert.Equal(t, "1970-01-01T00:00:01Z", first["attr_timestamp"])
	assert.Equal(t, "not a time", first["time"])
	assert.Equal(t, map[string]any{"timestamp": "nested"}, first["g"])

	var second map[string]any
	require.NoError(t, json.Unmarshal([]byte(lines[1]), &second))
	assert.Equal(t, "bound", second["attr_timestamp"])
}

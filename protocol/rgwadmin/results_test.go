package rgwadmin_test

import (
	"encoding/json"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The byte limits of a rate limit reach a browser as decimal strings: above 2^53 a JSON number loses digits there
// (audit 2026-11-19, UI-21). The agent's wire stays numbers, so an API older than the string form still decodes a
// newer agent's result. Both forms decode into the view.
func TestRateLimitByteLimitsTravelAsStringsToTheBrowserOnly(t *testing.T) {
	limit := rgwadmin.RateLimit{Enabled: true, MaxReadOps: 7, MaxWriteOps: 8, MaxReadBytes: 1 << 62, MaxWriteBytes: 9007199254740993}

	wire, err := json.Marshal(limit)
	require.NoError(t, err)
	assert.JSONEq(t, `{"enabled":true,"max_read_ops":7,"max_write_ops":8,"max_read_bytes":4611686018427387904,"max_write_bytes":9007199254740993}`, string(wire))
	var back rgwadmin.RateLimit
	require.NoError(t, json.Unmarshal(wire, &back))
	assert.Equal(t, limit, back)

	raw, err := json.Marshal(limit.View())
	require.NoError(t, err)
	assert.JSONEq(t, `{"enabled":true,"max_read_ops":7,"max_write_ops":8,"max_read_bytes":"4611686018427387904","max_write_bytes":"9007199254740993"}`, string(raw))

	var view rgwadmin.RateLimitView
	require.NoError(t, json.Unmarshal(raw, &view))
	assert.Equal(t, *limit.View(), view)
	var legacy rgwadmin.RateLimitView
	require.NoError(t, json.Unmarshal(wire, &legacy))
	assert.Equal(t, rgwadmin.ByteLimit(1<<62), legacy.MaxReadBytes)
	assert.Error(t, json.Unmarshal([]byte(`{"max_read_bytes":"abc"}`), &legacy))
}

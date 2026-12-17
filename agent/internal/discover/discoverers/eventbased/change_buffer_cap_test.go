package eventbased

import (
	"bytes"
	"log/slog"
	"strconv"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/assert"
)

// Spec: docs/specs/agent-connection.md, criterion 4 and the
// discovery.change_buffer_size row. The discoverer keeps at most 8 change
// slots, whatever the setting: eight full-scan batches already hold about
// 32 MiB. A larger value still sizes the report queue and the Ceph collector,
// so it is accepted, not refused; the cap used to apply without a word, and
// is now logged once, when the discoverer is built. A value within the cap
// logs nothing.
func TestChangeBufferCapIsLoggedOnce(t *testing.T) {
	for _, tc := range []struct {
		configured, slots int
		logged            bool
	}{
		{0, 8, false},
		{4, 4, false},
		{8, 8, false},
		{9, 8, true},
		{64, 8, true},
	} {
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, nil))
		d := NewEventBasedCephDiscoverer(&fakeObserver{}, logger, config.DiscoveryConfig{ChangeBufferSize: tc.configured})

		assert.Equal(t, tc.slots, cap(d.changeChannel), "configured %d", tc.configured)
		capped := strings.Count(logs.String(), "AGENT_DISCOVERY_CHANGE_BUFFER_SIZE")
		if !tc.logged {
			assert.Zero(t, capped, "configured %d: %s", tc.configured, logs.String())
			continue
		}
		assert.Equal(t, 1, capped, "configured %d: %s", tc.configured, logs.String())
		assert.Equal(t, 1, strings.Count(logs.String(), "level=WARN"), logs.String())
		assert.Contains(t, logs.String(), "configured="+strconv.Itoa(tc.configured))
		assert.Contains(t, logs.String(), "discoverer_slots=8")
	}
}

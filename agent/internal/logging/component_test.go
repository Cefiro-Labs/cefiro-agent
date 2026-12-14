package logging

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestComponent(t *testing.T) {
	t.Run("nil logger uses default with component", func(t *testing.T) {
		var buf bytes.Buffer
		previous := slog.Default()
		t.Cleanup(func() { slog.SetDefault(previous) })
		slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
		Component(nil, "kube").Info("hello")
		assert.Contains(t, buf.String(), `"component":"kube"`)
	})

	// The base attributes live on the logger New returns, so Component must
	// only add "component": re-applying them produced duplicate JSON keys.
	t.Run("adds component without duplicating base attrs", func(t *testing.T) {
		var buf bytes.Buffer
		l := Component(New(&buf, "INFO", "agent", "1.0"), "token_manager")
		require.NotNil(t, l)
		l.Info("hello")
		out := buf.String()
		assert.Contains(t, out, `"service":"agent"`)
		assert.Contains(t, out, `"component":"token_manager"`)
		assert.Equal(t, 1, strings.Count(out, `"service"`), "duplicate service key: %s", out)
		assert.Equal(t, 1, strings.Count(out, `"version"`), "duplicate version key: %s", out)
	})
}

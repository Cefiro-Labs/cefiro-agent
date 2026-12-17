package logging

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/klog/v2"
)

// client-go reports reflector and informer failures through klog; they reach
// the agent's JSON log as component "client-go", with the record's base
// attributes, instead of klog's text lines on stderr.
func TestRouteKlogWritesClientGoMessagesAsJSON(t *testing.T) {
	var buf bytes.Buffer
	RouteKlog(New(&buf, "INFO", "cefiro-storage-agent", "1.2.3"))
	t.Cleanup(klog.ClearLogger)

	klog.ErrorS(errors.New("watch closed"), "Failed to watch", "reflector", "pods")
	klog.Flush()

	line := strings.TrimSpace(buf.String())
	require.NotEmpty(t, line, "klog wrote nothing to the agent's logger")
	var record map[string]any
	require.NoError(t, json.Unmarshal([]byte(line), &record), line)
	require.Equal(t, "client-go", record["component"])
	require.Equal(t, "cefiro-storage-agent", record["service"])
	require.Equal(t, "Failed to watch", record["msg"])
	require.Equal(t, "ERROR", record["level"])
	require.Equal(t, "pods", record["reflector"])
}

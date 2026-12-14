package config

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pointServiceAccountNamespaceAt makes file the service-account namespace
// file for one test.
func pointServiceAccountNamespaceAt(t *testing.T, file string) {
	t.Helper()
	previous := serviceAccountNamespaceFile
	serviceAccountNamespaceFile = file
	t.Cleanup(func() { serviceAccountNamespaceFile = previous })
}

// Spec: kubernetes-writes.md criterion 34; mount-maintenance.md. The agent's
// own namespace is resolved once, in the configuration: AGENT_POD_NAMESPACE,
// else the mounted service-account namespace, else empty with one startup
// warning. The write scope, the kubelet reader's token and mount maintenance
// all read the result; mount maintenance used to see only the variable, so
// outside the chart it refused while the write scope reserved the namespace.
func TestPodNamespaceFallsBackToServiceAccountFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "namespace")
	require.NoError(t, os.WriteFile(file, []byte("from-file\n"), 0o600))
	pointServiceAccountNamespaceAt(t, file)
	setTestCredentials(t)

	t.Setenv("AGENT_POD_NAMESPACE", " configured ")
	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, "configured", cfg.PodNamespace, "the variable wins")

	t.Setenv("AGENT_POD_NAMESPACE", "")
	cfg, err = LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, "from-file", cfg.PodNamespace, "else the service-account file")

	var logs bytes.Buffer
	cfg.WarnUnknownNamespace(slog.New(slog.NewJSONHandler(&logs, nil)))
	assert.Empty(t, logs.String())

	pointServiceAccountNamespaceAt(t, filepath.Join(t.TempDir(), "missing"))
	cfg, err = LoadConfig()
	require.NoError(t, err)
	assert.Empty(t, cfg.PodNamespace, "neither: unknown")
	cfg.WarnUnknownNamespace(slog.New(slog.NewJSONHandler(&logs, nil)))
	assert.Contains(t, logs.String(), `"level":"WARN"`)
	assert.Contains(t, logs.String(), "AGENT_POD_NAMESPACE")
}

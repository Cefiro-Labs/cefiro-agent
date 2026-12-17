package logtail

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
)

// Spec: docs/specs/agent-log-access.md criterion 20. The operator's fields
// (component, namespace, reason) sit at the top level of the JSON record: a
// logger group would nest them under "logtail" and queries on them would miss
// every record.
func TestLogRecordsCarryTheirFieldsAtTheTopLevel(t *testing.T) {
	var out bytes.Buffer
	s := NewService(slog.New(slog.NewJSONHandler(&out, nil)), config.LogsConfig{PollInterval: time.Hour},
		fake.NewSimpleClientset(), func() []string { return nil }, &fakeAgentCommandClient{})
	t.Cleanup(s.pods.stop)

	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "pods/log"}, "mon", errors.New("denied"))
	s.logReadFailure(logSource{namespace: "rook-ceph", key: "rook-ceph/mon/mon"}, forbidden, false)

	var rec map[string]any
	require.NoError(t, json.Unmarshal(out.Bytes(), &rec))
	assert.Equal(t, "logtail", rec["component"])
	assert.Equal(t, "rook-ceph", rec["namespace"])
	assert.Equal(t, "forbidden", rec["reason"])
	assert.NotContains(t, rec, "logtail", "no attribute is nested in a group")
}

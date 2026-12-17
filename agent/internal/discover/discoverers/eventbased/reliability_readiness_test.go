package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"context"
	"github.com/stretchr/testify/require"
	"io"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"log/slog"
	"testing"
)

func TestDriverHealthCannotHideFailedOrMissingPlugin(t *testing.T) {
	require.Equal(t, "Degraded", csiDriverHealth(map[string][2]int{"x-ctrlplugin": {4, 1}, "x-nodeplugin": {0, 3}}, "x"))
	require.Equal(t, "", csiDriverHealth(map[string][2]int{"x-ctrlplugin": {1, 1}}, "x"), "a driver whose node plugin is missing has no verdict")
}
func TestCSIReadinessDoesNotReusePriorGenerationOrInventDesired(t *testing.T) {
	for _, tc := range []struct {
		name    string
		obj     map[string]interface{}
		desired int
		health  string
	}{
		{"explicit zero", map[string]interface{}{"spec": map[string]interface{}{"replicas": int64(0)}, "status": map[string]interface{}{"replicas": int64(3), "readyReplicas": int64(3)}}, 0, "Degraded"},
		{"spec replicas", map[string]interface{}{"spec": map[string]interface{}{"replicas": float64(3)}}, 3, ""},
		{"int replicas", map[string]interface{}{"spec": map[string]interface{}{"replicas": 2}}, 2, ""},
		{"no observation", map[string]interface{}{}, -1, ""},
		{"previous generation", map[string]interface{}{"metadata": map[string]interface{}{"generation": int64(2)}, "spec": map[string]interface{}{"replicas": int64(1)}, "status": map[string]interface{}{"observedGeneration": int64(1), "readyReplicas": int64(1)}}, 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.desired, workloadReadiness(tc.obj, false)[1])
			obj := unstructured.Unstructured{Object: tc.obj}
			obj.SetName("x-ctrlplugin")
			obj.SetNamespace("storage")
			rm := &fakeObserver{items: map[string][]unstructured.Unstructured{"Deployment": {obj}, "DaemonSet": {csiDaemonSet("x-nodeplugin", 1, 1)}}}
			rm.items["DaemonSet"][0].SetNamespace("storage")
			d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
			readiness, err := d.csiWorkloadReadiness("storage", newWorkloadIndex(context.Background(), d, nil))
			require.NoError(t, err)
			require.Equal(t, tc.health, csiDriverHealth(readiness, "x"))
		})
	}
}

// Spec: scan-cycle-stale-cleanup criterion 17. Every kind the scan lists, a
// kind added later included, makes the scan partial when it is Forbidden.
func TestForbiddenResourceKindsNeverAuthorizeCleanup(t *testing.T) {
	for _, scanned := range scannedKinds {
		kind := scanned.Kind
		t.Run(kind, func(t *testing.T) {
			rm := fakeRMForbiddenKind(kind)
			d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
			ctx, cancel := context.WithCancel(context.Background())
			defer func() { cancel(); d.wg.Wait() }()
			require.True(t, scanOnce(t, ctx, d, func(batch *core.ChangeSet) error {
				require.False(t, batch.Metadata.IsFinalBatch, "Forbidden %s cannot authorize deletion", kind)
				return nil
			}))
		})
	}
}

package eventbased

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// rollupKeys is the _cefiro rollup each kind carries (scan-cycle criterion 29).
var rollupKeys = map[string]string{
	"CSIOperator":    "csi",
	"CSIDriver":      "health",
	"CephConnection": "cluster_namespace",
	"ClientProfile":  "cluster_namespace",
}

// rollupCluster is a cluster with a ceph-csi operator, one managed Driver and
// a CephConnection with its ClientProfile. withInputs adds what the rollups
// are computed from: the driver's plugin workloads and the Rook cluster's
// monitor endpoints the connection's monitors match.
func rollupCluster(withInputs bool) *fakeObserver {
	rm := fakeRMCSI(false)
	rm.items["Deployment"] = []unstructured.Unstructured{csiDeployment("ceph-csi-controller-manager", 1, 1, 1, "")}
	rm.items["Driver"] = []unstructured.Unstructured{{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "rook-ceph.rbd.csi.ceph.com", "namespace": "rook-ceph", "resourceVersion": "1"},
	}}}
	if withInputs {
		rm.items["Deployment"] = append(rm.items["Deployment"], csiDeployment("rook-ceph.rbd.csi.ceph.com-ctrlplugin", 1, 1, 1, ""))
		rm.items["DaemonSet"] = []unstructured.Unstructured{csiDaemonSet("rook-ceph.rbd.csi.ceph.com-nodeplugin", 3, 3)}
	} else {
		delete(rm.items, "ConfigMap")
	}
	return rm
}

// Spec: scan-cycle-stale-cleanup criterion 29. The API merges _cefiro
// shallowly, so an omitted key keeps its last value on a fresh row. Every row
// of a kind with a rollup carries its key on every scan: with the inputs read
// and resolved, with the inputs absent ("" for an unresolved connection or a
// driver without both plugins), and with the CSI fleet's listing failing (""
// on the operator; the drivers' source then fails and reports no row).
func TestCefiroRollupsAreAlwaysWritten(t *testing.T) {
	unread := rollupCluster(true)
	unread.listErr = map[string]error{"DaemonSet": errors.New("apiserver timeout")}
	for _, tc := range []struct {
		name string
		rm   *fakeObserver
		want map[string]string // kind -> expected rollup value (the status for csi)
	}{
		{"read and resolved", rollupCluster(true), map[string]string{"CSIOperator": "Healthy", "CSIDriver": "Healthy", "CephConnection": "rook-a", "ClientProfile": "rook-a"}},
		{"inputs absent", rollupCluster(false), map[string]string{"CSIOperator": "None", "CSIDriver": "", "CephConnection": "", "ClientProfile": ""}},
		{"fleet unread", unread, map[string]string{"CSIOperator": "", "CephConnection": "rook-a", "ClientProfile": "rook-a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := NewEventBasedCephDiscoverer(tc.rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{FullScanInterval: time.Minute})
			ctx, cancel := context.WithCancel(context.Background())
			defer func() {
				cancel()
				d.wg.Wait()
			}()
			got := map[string]string{}
			scanOnce(t, ctx, d, func(cs *core.ChangeSet) error {
				for _, c := range cs.Updated {
					data := changeData(t, c)
					mon, ok := data["_cefiro"].(map[string]interface{})
					require.True(t, ok, "%s %s carries no _cefiro", c.Identifier.Kind, c.Identifier.Name)
					require.Contains(t, mon, "helm_managed")
					key, rolled := rollupKeys[c.Identifier.Kind]
					if !rolled {
						continue
					}
					require.Contains(t, mon, key, "%s %s omits _cefiro.%s", c.Identifier.Kind, c.Identifier.Name, key)
					value := mon[key]
					if csi, ok := value.(map[string]interface{}); ok {
						require.Contains(t, csi, "status", "%s omits _cefiro.csi.status", c.Identifier.Name)
						value = csi["status"]
					}
					got[c.Identifier.Kind], _ = value.(string)
				}
				return nil
			})
			require.Equal(t, tc.want, got)
		})
	}
}

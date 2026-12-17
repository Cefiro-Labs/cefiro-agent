package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// fakeRMCSI serves the three list calls scanCSIProfiles makes: CephConnection,
// ClientProfile, and the rook-ceph-mon-endpoints ConfigMaps. Without the
// csi.ceph.io CRDs (crdMissing) both CSI kinds are unknown.
func fakeRMCSI(crdMissing bool) *fakeObserver {
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"CephConnection": {{Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "prod-conn", "namespace": "ceph-csi-op", "resourceVersion": "1"},
			// msgr2 port on purpose: the mon-endpoints CM lists msgr1, matching is host-only.
			"spec": map[string]interface{}{"monitors": []interface{}{"10.0.0.9:3300", "10.0.0.1:3300"}},
		}}},
		"ClientProfile": {{Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "prod-profile", "namespace": "ceph-csi-op", "resourceVersion": "1"},
			"spec":     map[string]interface{}{"cephConnectionRef": map[string]interface{}{"name": "prod-conn"}},
		}}},
		"ConfigMap": {{Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "rook-ceph-mon-endpoints", "namespace": "rook-a", "resourceVersion": "1"},
			"data":     map[string]interface{}{"data": "a=10.0.0.1:6789,b=10.0.0.2:6789"},
		}}},
	}}
	if crdMissing {
		rm.noCRD = map[string]bool{"CephConnection": true, "ClientProfile": true}
	}
	return rm
}

func runCSIScan(t *testing.T, rm kube.ResourceObserver) []core.ResourceChange {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: time.Minute})

	var changes []core.ResourceChange
	batcher := &fullScanBatcher{scanTime: time.Now(), emit: func(cs *core.ChangeSet) error {
		changes = append(changes, cs.Updated...)
		return nil
	}}
	if err := d.scanCSIProfiles(context.Background(), nil, batcher); err != nil {
		t.Fatalf("scanCSIProfiles: %v", err)
	}
	if err := batcher.flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return changes
}

// TestScanCSIProfiles_ResolvesClusterNamespace verifies the CephConnection is
// matched to the Rook cluster whose mon-endpoints CM shares a monitor host, and
// that the ClientProfile inherits the resolution through its cephConnectionRef.
func TestScanCSIProfiles_ResolvesClusterNamespace(t *testing.T) {
	changes := runCSIScan(t, fakeRMCSI(false))
	if len(changes) != 2 {
		t.Fatalf("expected 2 changes (connection + profile), got %d", len(changes))
	}
	for _, c := range changes {
		data := changeData(t, c)
		mon, _ := data["_cefiro"].(map[string]interface{})
		if mon == nil {
			t.Fatalf("%s %s: missing _cefiro block", c.Identifier.Kind, c.Identifier.Name)
		}
		if got := mon["cluster_namespace"]; got != "rook-a" {
			t.Errorf("%s %s: cluster_namespace = %v, want rook-a", c.Identifier.Kind, c.Identifier.Name, got)
		}
	}
}

// TestScanCSIProfiles_CRDNotInstalled verifies clusters without the
// ceph-csi-operator are a silent no-op, not a scan abort.
func TestScanCSIProfiles_CRDNotInstalled(t *testing.T) {
	if changes := runCSIScan(t, fakeRMCSI(true)); len(changes) != 0 {
		t.Fatalf("expected no changes without the csi.ceph.io CRDs, got %d", len(changes))
	}
}

func TestAddrHost(t *testing.T) {
	cases := map[string]string{
		"10.0.0.1:6789":   "10.0.0.1",
		"10.0.0.1":        "10.0.0.1",
		"[fd00::1]:3300":  "fd00::1",
		"mon-a.ceph:6789": "mon-a.ceph",
	}
	for in, want := range cases {
		if got := addrHost(in); got != want {
			t.Errorf("addrHost(%q) = %q, want %q", in, got, want)
		}
	}
}

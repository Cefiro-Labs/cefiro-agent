package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestAuditEventsSameTimestampStarve(t *testing.T) {
	rm := &fakeObserver{}
	items := make([]unstructured.Unstructured, 501)
	for i := range items {
		items[i] = k8sEvent(fmt.Sprintf("event-%03d", i), "2026-09-05T12:00:00Z")
	}
	rm.set("Event", items...)
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{ChangeBufferSize: 4})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	seen := map[string]bool{}
	for i := 0; i < 3; i++ {
		d.scanEvents(context.Background())
		for _, n := range drainEventNames(t, d) {
			seen[n] = true
		}
	}
	if len(seen) != 501 {
		t.Fatalf("only %d/501 events delivered after three scans at identical timestamp", len(seen))
	}
}
func TestAuditStorageScopeCollision(t *testing.T) {
	obj := map[string]interface{}{"involvedObject": map[string]interface{}{"kind": "VolumeSnapshot", "name": "same"}}
	allowed := map[string]string{"PersistentVolumeClaim/same": ""} // only the Ceph PVC named same belongs to this allowlist
	if isStorageEvent(obj, allowed) {
		t.Fatal("unrelated VolumeSnapshot accepted solely because a Ceph PVC shares its name")
	}
}

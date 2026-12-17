package eventbased

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"context"
	"github.com/stretchr/testify/require"
	"io"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"log/slog"
	"testing"
	"time"
)

func TestNotificationsRemainBoundToTheirDiscoverer(t *testing.T) {
	cfg := config.DiscoveryConfig{ChangeBufferSize: 64, FullScanInterval: time.Hour}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	first := NewEventBasedCephDiscoverer(&fakeObserver{}, logger, cfg)
	second := NewEventBasedCephDiscoverer(&fakeObserver{}, logger, cfg)
	require.NoError(t, first.Start(context.Background()))
	defer first.Stop()
	require.NoError(t, second.Start(context.Background()))
	defer second.Stop()
	// Clear initial snapshots; no resources exist in this fixture.
	for len(first.changeChannel) > 0 {
		<-first.changeChannel
	}
	for len(second.changeChannel) > 0 {
		<-second.changeChannel
	}
	obj := &unstructured.Unstructured{Object: map[string]interface{}{"metadata": map[string]interface{}{"name": "patched", "namespace": "rook-ceph"}}}
	require.True(t, first.NotifyResourcePatched(schema.GroupVersionKind{Kind: "CephBlockPool"}, obj))
	// The first instance may still emit startup sets after the drain above
	// (a scan a watcher queued, its trailer), so wait for the notification
	// itself instead of taking the next set to be it.
	deadline := time.After(time.Second)
	for received := false; !received; {
		select {
		case cs := <-first.GetChanges():
			received = len(cs.Updated) == 1 && cs.Updated[0].Identifier.Name == "patched"
		case <-deadline:
			t.Fatal("first instance lost notification")
		}
	}
	// The second instance may still emit its own startup batches, so assert
	// only that the first instance's notification never reached it.
	for drained := false; !drained; {
		select {
		case cs := <-second.changeChannel:
			for _, change := range cs.Updated {
				require.NotEqual(t, "patched", change.Identifier.Name, "first instance's notification reached the second")
			}
		default:
			drained = true
		}
	}
	first.Stop()
	require.False(t, first.NotifyResourcePatched(schema.GroupVersionKind{}, obj))
	require.False(t, first.TriggerRequestedFullScan())
	require.True(t, second.NotifyResourcePatched(schema.GroupVersionKind{Kind: "CephBlockPool"}, obj))
}

package logtail

import (
	"context"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/kubernetes/fake"
)

// While shipping keeps failing, sources of pods that left a listed namespace
// are still forgotten, and the live container keeps its committed cursor.
func TestTick_ShipFailureStillPrunesVanishedPods(t *testing.T) {
	client := &fakeAgentCommandClient{shipErr: status.Error(codes.Unavailable, "api restarting")}
	s := newTestService(t, fake.NewSimpleClientset(cephPod()), client)
	live := "rook-ceph/rook-ceph-mon-a/mon"
	gone := "rook-ceph/long-gone-pod/mon"
	cursor := watermark{ts: time.Now().Add(-time.Minute)}
	setWatermark(s, live, cursor)
	setWatermark(s, gone, watermark{ts: time.Now()})
	s.readLogs = func(_ context.Context, ns, pod, container string, from watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		next := watermark{ts: from.ts.Add(time.Second), lineAtTS: 1}
		return []*pb.LogEntry{{Namespace: ns, Pod: pod, Container: container, TimestampNanos: next.ts.UnixNano(), Line: "x"}}, next, 1, time.Time{}, nil
	}

	s.tick(context.Background())
	s.tick(context.Background())

	require.GreaterOrEqual(t, client.shipN, 2, "the ship failed on every tick")
	_, stillThere := watermarkOf(s, gone)
	require.False(t, stillThere, "a vanished pod's source must not outlive the failing ticks")
	require.Equal(t, cursor, committed(s, live), "the live container's cursor does not advance past unshipped lines")
}

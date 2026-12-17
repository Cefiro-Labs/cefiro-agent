package logtail

import (
	"context"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/kubernetes/fake"
)

// TestEntriesAreOfferedToTheExporterOnceWhenTheReaderAdvances: a batch whose ShipLogs failed is not offered, the
// same entries read again and shipped are offered once, and a batch the subscription's capacity policy refused
// for good is offered too, since the reader advances past it (docs/specs/telemetry-export.md, criterion 26).
func TestEntriesAreOfferedToTheExporterOnceWhenTheReaderAdvances(t *testing.T) {
	client := &fakeAgentCommandClient{shipErr: status.Error(codes.Unavailable, "api restarting")}
	s := newTestService(t, fake.NewSimpleClientset(cephPod()), client)
	var offered []string
	s.SetExport(func(entries []*pb.LogEntry) {
		for _, e := range entries {
			offered = append(offered, e.GetLine())
		}
	})
	base := time.Now()
	s.readLogs = func(_ context.Context, ns, pod, container string, from watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		// One line per position of the reader: the same line until the watermark moves past it.
		line, ts := "first", base
		if !from.ts.Before(base) {
			ts = from.ts.Add(time.Second)
			line = "after " + from.ts.Sub(base).String()
		}
		return []*pb.LogEntry{{Namespace: ns, Pod: pod, Container: container, TimestampNanos: ts.UnixNano(), Line: line}},
			watermark{ts: ts, lineAtTS: 1}, 1, time.Time{}, nil
	}

	s.tick(context.Background())
	s.tick(context.Background())
	require.Equal(t, 2, client.shipN)
	require.Empty(t, offered, "a batch Cefiro did not take is not offered: it will be read again")

	client.shipErr = nil
	s.tick(context.Background())
	require.Equal(t, []string{"first"}, offered, "offered once, when it was shipped")

	s.tick(context.Background())
	require.Equal(t, []string{"first", "after 0s"}, offered)

	client.shipErr = agentwire.CapacityPolicyRejectedError()
	s.tick(context.Background())
	require.Equal(t, []string{"first", "after 0s", "after 1s"}, offered, "a batch refused for good is past the reader too")

	// Without an exporter nothing changes for the shipping.
	s.SetExport(nil)
	client.shipErr = nil
	s.pausedUntil = time.Time{}
	s.tick(context.Background())
	require.Len(t, offered, 3)
}

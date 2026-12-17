package reporting

import (
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"
	"context"
	"google.golang.org/protobuf/types/known/structpb"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// A set larger than the largest transfer cannot be sent, so its resources
// degrade health until a set of the same resource fits again.
func TestOversizedResourceDegradesUntilSameResourceRecovers(t *testing.T) {
	qp := NewQueueProcessor(4, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, nil)
	mk := func(kind, payload string) *pb.ChangeSet {
		return &pb.ChangeSet{Added: []*pb.ResourceChange{{Identifier: &pb.ResourceIdentifier{Kind: kind, Namespace: "rook"}, Data: &structpb.Struct{Fields: map[string]*structpb.Value{"value": structpb.NewStringValue(payload)}}}}}
	}
	qp.recordOversizedResources(mk("dump", "x"), changewire.MaxTransferBytes+1)
	if !qp.HasOversizedResources() {
		t.Fatal("oversize must be visible to health")
	}
	_ = qp.EnqueueChangeSet(context.Background(), mk("other", "ok"), time.Millisecond)
	if !qp.HasOversizedResources() {
		t.Fatal("an unrelated small message cleared the degraded resource")
	}
	_ = qp.EnqueueChangeSet(context.Background(), mk("dump", "ok"), time.Millisecond)
	if qp.HasOversizedResources() {
		t.Fatal("recovered resource remained degraded")
	}
	// A set over the message limit travels in fragments: it is not oversized.
	qp.maxBytes = 128
	_ = qp.EnqueueChangeSet(context.Background(), mk("dump", strings.Repeat("x", 256)), time.Millisecond)
	if qp.HasOversizedResources() {
		t.Fatal("a set over the message limit but within a transfer degraded health")
	}
}

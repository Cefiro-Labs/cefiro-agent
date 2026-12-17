package logtail

import (
	"context"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/kubernetes/fake"
)

// Spec: docs/specs/agent-metrics.md criterion 5: a batch the subscription
// excludes is acknowledged without storage, so its entries are lost and
// counted; any other ship error is retried and is not a drop.
func TestCapacityPolicyRejectionIsCounted(t *testing.T) {
	counter := metrics.DropCounter(metrics.DropLogtail, "capacity_policy_rejected")
	entries := []*pb.LogEntry{{Line: "x"}}

	client := &fakeAgentCommandClient{shipErr: agentwire.CapacityPolicyRejectedError()}
	s := newTestService(t, fake.NewSimpleClientset(), client)
	before := testutil.ToFloat64(counter)
	require.NoError(t, s.ship(context.Background(), entries))
	require.Equal(t, before+1, testutil.ToFloat64(counter))

	client.shipErr = status.Error(codes.Unavailable, "api restarting")
	require.Error(t, s.ship(context.Background(), entries))
	require.Equal(t, before+1, testutil.ToFloat64(counter), "a retried batch is not dropped")
}

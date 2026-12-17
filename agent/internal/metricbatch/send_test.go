package metricbatch

import (
	"errors"
	"strings"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestSendBoundsEncodedBytesAndPreservesOrder(t *testing.T) {
	a := &pb.TimeSeries{Labels: []*pb.Label{{Name: "a", Value: strings.Repeat("x", 8<<20)}}}
	b := &pb.TimeSeries{Labels: []*pb.Label{{Name: "b", Value: strings.Repeat("y", 8<<20)}}}
	var received []*pb.TimeSeries
	calls := 0
	require.NoError(t, Send([]*pb.TimeSeries{a, b}, 500, func(r *pb.CommandResult) error {
		calls++
		encoded, err := proto.Marshal(r)
		require.NoError(t, err)
		require.LessOrEqual(t, len(encoded), MaxMessageBytes)
		received = append(received, r.GetScrapedMetrics().Timeseries...)
		return nil
	}))
	require.Equal(t, 2, calls)
	require.Equal(t, []*pb.TimeSeries{a, b}, received)
}

func TestSendStopsOnFailureAndOversizedSeries(t *testing.T) {
	sentinel := errors.New("stream detached")
	calls := 0
	require.ErrorIs(t, Send([]*pb.TimeSeries{{}, {}, {}}, 1, func(*pb.CommandResult) error { calls++; return sentinel }), sentinel)
	require.Equal(t, 1, calls)
	huge := &pb.TimeSeries{Labels: []*pb.Label{{Value: strings.Repeat("x", MaxMessageBytes)}}}
	require.ErrorContains(t, Send([]*pb.TimeSeries{huge}, 0, func(*pb.CommandResult) error { t.Fatal("oversized message sent"); return nil }), "wire budget")
}

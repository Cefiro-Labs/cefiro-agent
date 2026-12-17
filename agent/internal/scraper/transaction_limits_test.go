package scraper

import (
	"context"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
)

func TestScrapeTransactionRejectedAppendDoesNotReserveBytes(t *testing.T) {
	for _, tc := range []string{"closed", "cancelled", "sample limit", "transaction bytes", "shared bytes"} {
		t.Run(tc, func(t *testing.T) {
			// A storage boundary without its background flusher makes queue capacity
			// deterministic; transactions still use the real shared reservation.
			s := &GrpcStorage{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			a := &transaction{GrpcStorage: s, ctx: ctx}
			switch tc {
			case "closed":
				a.closed = true
			case "cancelled":
				cancel()
			case "sample limit":
				a.pending = make([]*pb.TimeSeries, specTransactionSamples)
			case "transaction bytes":
				a.bytes = 8 << 20
			case "shared bytes":
				s.pendingBytes.Store(specInflightBytes)
			}
			pending, bytes, shared := len(a.pending), a.bytes, s.pendingBytes.Load()
			_, err := a.Append(0, labels.FromStrings("__name__", "up"), 1, 1)
			require.Error(t, err)
			require.Len(t, a.pending, pending)
			require.Equal(t, bytes, a.bytes)
			require.Equal(t, shared, s.pendingBytes.Load())
		})
	}
}

func TestScrapeTransactionFailedCommitReleasesOnlyItsReservation(t *testing.T) {
	for _, tc := range []string{"cancelled", "stopped", "queue samples", "queue bytes"} {
		t.Run(tc, func(t *testing.T) {
			s := &GrpcStorage{stopCh: make(chan struct{}), flushCh: make(chan struct{}, 1), maxBatchSize: 100000}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			a := &transaction{GrpcStorage: s, ctx: ctx}
			other := &transaction{GrpcStorage: s, ctx: context.Background()}
			_, err := other.Append(0, labels.FromStrings("__name__", "other"), 2, 2)
			require.NoError(t, err)
			_, err = a.Append(0, labels.FromStrings("__name__", "up"), 1, 1)
			require.NoError(t, err)
			switch tc {
			case "cancelled":
				cancel()
			case "stopped":
				close(s.stopCh)
			case "queue samples":
				s.batch = make([]*pb.TimeSeries, specTransactionSamples)
			case "queue bytes":
				s.batchBytes = 16 << 20
			}
			count, bytes := len(s.batch), s.batchBytes
			require.Error(t, a.Commit())
			require.Empty(t, a.pending)
			require.Zero(t, a.bytes)
			require.EqualValues(t, other.bytes, s.pendingBytes.Load())
			require.Len(t, s.batch, count)
			require.Equal(t, bytes, s.batchBytes)
			require.ErrorContains(t, a.Commit(), "closed")
			require.NoError(t, a.Rollback())
			require.EqualValues(t, other.bytes, s.pendingBytes.Load())
			require.NoError(t, other.Rollback())
			require.Zero(t, s.pendingBytes.Load())
		})
	}
}

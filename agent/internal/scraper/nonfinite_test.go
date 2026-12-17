package scraper

import (
	"context"
	"io"
	"log/slog"
	"math"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestScrapePreservesNonFiniteSamplesOnWire(t *testing.T) {
	store := startedStorage(slog.New(slog.NewTextHandler(io.Discard, nil)), func(s *GrpcStorage) { s.flushInterval = time.Hour })
	defer store.Stop()
	var wire []byte
	store.SetResultSender(func(result *pb.CommandResult) error { var err error; wire, err = proto.Marshal(result); return err })
	samples := []float64{0, 2.5, math.NaN(), math.Inf(1), math.Inf(-1), math.Float64frombits(value.StaleNaN)}
	app := store.Appender(context.Background())
	for i, sample := range samples {
		_, err := app.Append(0, labels.FromStrings("__name__", "metric"), int64(i+1), sample)
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())
	store.Stop()
	var decoded pb.CommandResult
	require.NoError(t, proto.Unmarshal(wire, &decoded))
	series := decoded.GetScrapedMetrics().GetTimeseries()
	require.Len(t, series, len(samples))
	for i, s := range series {
		require.Equal(t, math.Float64bits(samples[i]), math.Float64bits(s.Samples[0].Value), "preserve stale-marker and non-finite bits")
	}
}

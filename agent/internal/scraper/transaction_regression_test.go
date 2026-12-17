package scraper

import (
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"github.com/prometheus/prometheus/model/labels"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestIndependentScrapeCommitAndRollback(t *testing.T) {
	s := startedStorage(slog.New(slog.NewTextHandler(io.Discard, nil)), func(s *GrpcStorage) { s.flushInterval = time.Hour })
	a, b := s.Appender(context.Background()), s.Appender(context.Background())
	_, _ = a.Append(0, labels.FromStrings("__name__", "committed"), 1, 1)
	_, _ = b.Append(0, labels.FromStrings("__name__", "rolled_back"), 1, 1)
	if err := b.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	var names []string
	s.SetResultSender(func(r *pb.CommandResult) error {
		for _, series := range r.GetScrapedMetrics().GetTimeseries() {
			names = append(names, series.Labels[0].Value)
		}
		return nil
	})
	s.Stop()
	if len(names) != 1 || names[0] != "committed" {
		t.Fatalf("transaction isolation failed: %v", names)
	}
}

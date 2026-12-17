package scraper

import (
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

// Kubelet spec criterion 55: a stop whose storage is still flushing to a
// blocked telemetry sender outlives the caller's wait, and until it finishes a
// new Run starts nothing; once the sender returns the stop completes.
func TestStopContextDoesNotAdmitNewRunWhileTelemetrySenderIsBlocked(t *testing.T) {
	synctest.Test(t, testStopContextDoesNotAdmitNewRunWhileTelemetrySenderIsBlocked)
}

func testStopContextDoesNotAdmitNewRunWhileTelemetrySenderIsBlocked(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	storage := startedStorage(logger, func(s *GrpcStorage) { s.maxBatchSize = 1 })
	entered, release := make(chan struct{}, 1), make(chan struct{})
	storage.SetResultSender(func(*pb.CommandResult) error { entered <- struct{}{}; <-release; return nil })
	app := storage.Appender(context.Background())
	_, err := app.Append(0, labels.FromStrings("__name__", "probe"), 1, 1)
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	<-entered
	m := NewManager(logger)
	m.storage = storage
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, m.StopContext(ctx), context.DeadlineExceeded)
	runCtx, runCancel := context.WithCancel(context.Background())
	defer runCancel()
	returned := make(chan struct{})
	go func() { m.Run(runCtx); close(returned) }()
	select {
	case <-returned:
	case <-time.After(time.Second):
		runCancel()
		close(release)
		t.Fatal("new Run entered while previous storage was stopping")
	}
	close(release)
	doneCtx, doneCancel := context.WithTimeout(context.Background(), time.Second)
	defer doneCancel()
	require.NoError(t, m.StopContext(doneCtx))
}

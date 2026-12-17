package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
)

// The discoverer is single-use: after Stop() tears down its channels and tickers
// (which Start does not recreate), a second Start must fail loudly rather than
// silently run goroutines on a cancelled run context and panic-send on a closed
// changeChannel.
func TestDiscovererRejectsRestartAfterStop(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, logger, config.DiscoveryConfig{
		FullScanInterval:  time.Minute,
		WatchInitialDelay: 5 * time.Millisecond,
		WatchMaxDelay:     50 * time.Millisecond,
		EventSendTimeout:  50 * time.Millisecond,
	})

	if err := d.Start(context.Background()); err != nil {
		t.Fatalf("first Start failed: %v", err)
	}
	d.Stop()

	if err := d.Start(context.Background()); err == nil {
		t.Fatal("Start after Stop must return an error (single-use contract)")
	}
}

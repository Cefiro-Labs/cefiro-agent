package eventbased

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
)

// A full-scan source failure — whether a core kind or the Rook operator scan (a
// Deployment listing) — must NOT crash the agent: the scan continues best-effort
// (returning no error so the reporting service keeps running) but suppresses the
// IsFinalBatch=true completion signal, so the API never treats the partial scan
// as authoritative and never stale-cleans the unreported (but live) resources.
func TestStreamingFullScan_ErrorSuppressesFinalBatch(t *testing.T) {
	for _, failKind := range []string{"CephFilesystem", "Deployment"} {
		t.Run(failKind, func(t *testing.T) {
			logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
			rm := pvcRM(3)
			rm.listErr = map[string]error{failKind: fmt.Errorf("simulated list failure for %s", failKind)}
			cfg := config.DiscoveryConfig{
				FullScanInterval:  time.Minute,
				WatchInitialDelay: 5 * time.Millisecond,
				WatchMaxDelay:     50 * time.Millisecond,
				EventSendTimeout:  time.Second,
				ChangeBufferSize:  16,
			}
			d := NewEventBasedCephDiscoverer(rm, logger, cfg)

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			// A source-read failure is a recoverable partial scan, NOT a fatal error:
			// the agent must keep running rather than crash-loop.
			partialBefore := fullScans(t, "partial")
			if err := d.streamingFullScan(ctx, false); err != nil {
				t.Fatalf("a %s listing failure must be a partial scan, not a hard error: %v", failKind, err)
			}

			if got := fullScans(t, "partial") - partialBefore; got != 1 {
				t.Fatalf("the scan is observed as partial once, got %v", got)
			}

			// What was read is still sent, and none of it may be the completion signal.
			data := 0
			for {
				select {
				case cs := <-d.changeChannel:
					if cs != nil && cs.Metadata.IsFinalBatch {
						t.Fatal("IsFinalBatch=true must NOT be emitted after a partial full scan (would trigger wrongful API stale-cleanup)")
					}
					if cs != nil && len(cs.Updated) > 0 {
						data++
					}
				default:
					if data == 0 {
						t.Fatal("the objects the scan did read must still be sent")
					}
					return
				}
			}
		})
	}
}

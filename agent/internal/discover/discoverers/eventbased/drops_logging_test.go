package eventbased

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
)

// agent-metrics criterion 7: a change buffer that stays full warns about the
// drops it causes at most once a minute, however many watch events it drops;
// each is still counted and logged below Warn.
func TestSendEventDropsWarnAtMostOncePerInterval(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	d := NewEventBasedCephDiscoverer(&fakeObserver{}, logger, config.DiscoveryConfig{ChangeBufferSize: 1, EventSendTimeout: time.Millisecond})
	d.changeChannel <- &core.ChangeSet{} // the buffer is full and nobody reads it
	for i := 0; i < 5; i++ {
		if d.sendEvent(context.Background(), &core.ChangeSet{}, "added", "change", "watch") {
			t.Fatal("a send into a full buffer must report false")
		}
	}
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	var failed, warned int
	for _, l := range lines {
		if strings.Contains(l, "Failed to send change event") {
			failed++
			if strings.Contains(l, "level=WARN") {
				warned++
			}
		}
	}
	if failed != 5 || warned > 1 {
		t.Fatalf("5 drops logged %d times, %d of them at Warn; want 5 and at most 1:\n%s", failed, warned, logs.String())
	}
}

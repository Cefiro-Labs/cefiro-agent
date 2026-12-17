package reporting

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: scan-cycle-stale-cleanup criterion 16. The listener gives a full-scan
// batch's bytes back once it no longer keeps the set, whatever becomes of it:
// queued, dropped at the reporting queue, or lost to a failed or panicking
// conversion. A set it kept holding would stop every later scan at the
// budget, and every scan would be partial.
func TestListenerReleasesEveryFullScanSet(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	failing := convertFunc(func(*core.ChangeSet) (*v1.ChangeSet, error) { return nil, assert.AnError })
	panicking := convertFunc(func(*core.ChangeSet) (*v1.ChangeSet, error) { panic("bad set") })
	for name, tc := range map[string]struct {
		converter  changeSetConverter
		queueFull  bool
		wantQueued int
	}{
		"queued":                         {converter: NewConverters(logger), wantQueued: 1},
		"dropped at the reporting queue": {converter: NewConverters(logger), queueFull: true},
		"failed conversion":              {converter: failing},
		"panicking conversion":           {converter: panicking},
	} {
		t.Run(name, func(t *testing.T) {
			budget := core.NewByteBudget(100)
			cs := discoverScanBatch(time.Now(), "a")
			require.NoError(t, budget.Hold(t.Context(), cs, 100))
			qp := testQueueProcessor(4)
			if tc.queueFull {
				qp.queuedBytes.Store(int64(queueByteBudget))
			}

			NewListeners(logger, nil).reportChange(t.Context(), cs, tc.converter, qp, nil)

			assert.Len(t, qp.changesQueue, tc.wantQueued)
			done, cancel := context.WithCancel(t.Context())
			cancel()
			require.NoError(t, budget.Hold(done, &core.ChangeSet{}, 100), "the listener gave the set's bytes back")
		})
	}
}

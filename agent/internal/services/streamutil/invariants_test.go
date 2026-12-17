package streamutil

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrSuperseded marks an operation of a retired stream. streamutil owns the
// invariant that such a failure never tears down the replacement: it is not a
// stream error, NoteDown and RecordOpenFailure ignore it, so a consumer that
// reports it anyway changes neither the recorded down reason nor the
// activation of the replacement in flight.
func TestSupersededSendNeitherChangesLastDownErrNorInvalidatesActivation(t *testing.T) {
	synctest.Test(t, testSupersededSendNeitherChangesLastDownErrNorInvalidatesActivation)
}

func testSupersededSendNeitherChangesLastDownErrNorInvalidatesActivation(t *testing.T) {
	r := testReconnector(t)
	outage := status.Error(codes.Unavailable, "API restarting")
	superseded := fmt.Errorf("stream send failed: %w", ErrSuperseded)
	require.False(t, IsStreamError(superseded), "a retired stream needs no reconnect")
	require.True(t, IsSuperseded(superseded))
	require.False(t, IsSuperseded(fmt.Errorf("panic in stream send: %v", "nil message")), "an unclassified failure is not superseded")
	require.False(t, IsSuperseded(nil))

	opens, ups, downs := 0, 0, 0
	r.Reestablish = func(context.Context) error {
		opens++
		if opens == 1 {
			// The retired stream's last send fails while its replacement opens.
			r.RecordOpenFailure(superseded)
			r.NoteDown(superseded)
		}
		return nil
	}
	r.OnUp = func() { ups++ }
	r.NoteDown(outage)
	var ran bool
	paused := waited(func() { ran = r.Trigger(t.Context(), func() { downs++ }) })
	require.True(t, ran)

	assert.Equal(t, 1, opens, "the first replacement must activate")
	assert.Equal(t, 1, ups)
	assert.Equal(t, 1, downs, "the replacement must not be torn down")
	assert.Zero(t, paused, "no failed round, no cooldown")
	assert.Equal(t, outage, r.LastDownErr(), "the real down reason survives")
	assert.False(t, r.IsReconnecting())
}

// Spec: agent-connection Invariants, every reconnect wait is finite and
// positive, also for a Reconnector built by hand. The cooldown step before
// jitter is positive and never shrinks as short-lived failures accumulate; a
// zero or negative Cooldown means DefaultCooldown, and a Cooldown above the
// five-minute escalation ceiling is never cut down to it.
func FuzzReconnectorWaitIsPositiveAndNonDecreasing(f *testing.F) {
	f.Add(int64(0), uint8(0))
	f.Add(int64(-time.Second), uint8(4))
	f.Add(int64(10*time.Second), uint8(10))
	f.Add(int64(time.Minute), uint8(10))
	f.Add(int64(10*time.Minute), uint8(3))
	f.Add(int64(1), uint8(12))
	f.Add(int64(math.MaxInt64), uint8(10))
	f.Fuzz(func(t *testing.T, cooldown int64, failures uint8) {
		r := &Reconnector{Logger: slog.New(slog.DiscardHandler), Name: "fuzz", Cooldown: time.Duration(cooldown)}
		previous := time.Duration(0)
		for n := range int(failures%16) + 1 {
			r.mu.Lock()
			r.unstableFailures = n
			r.mu.Unlock()
			step := r.cooldownStep()
			if step <= 0 {
				t.Fatalf("Cooldown %v, %d failures: wait %v is not positive", r.Cooldown, n, step)
			}
			if step < previous {
				t.Fatalf("Cooldown %v: wait shrank from %v to %v at %d failures", r.Cooldown, previous, step, n)
			}
			if r.Cooldown > 0 && n <= 1 && step != r.Cooldown {
				t.Fatalf("Cooldown %v: first wait %v", r.Cooldown, step)
			}
			if jittered := retry.FullJitter(step); jittered <= 0 || jittered > step {
				t.Fatalf("full jitter of %v gave %v", step, jittered)
			}
			previous = step
		}
	})
}

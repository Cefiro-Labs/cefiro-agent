package background

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// WaitDone returns once done closes, within ctx; past ctx it returns ctx's
// error. A done already closed wins over a ctx already ended, every time:
// a single select would pick between the two at random.
func TestWaitDonePrefersAFinishedOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spent, cancel := context.WithCancel(context.Background())
		cancel()
		closed := make(chan struct{})
		close(closed)
		for range 100 {
			require.NoError(t, WaitDone(spent, closed), "a finished owner is finished, whatever the budget")
		}

		open := make(chan struct{})
		require.ErrorIs(t, WaitDone(spent, open), context.Canceled)

		ctx, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		go func() {
			time.Sleep(time.Second)
			close(open)
		}()
		start := time.Now()
		require.NoError(t, WaitDone(ctx, open))
		require.Equal(t, time.Second, time.Since(start), "it waits for the owner, not for the budget")

		late := make(chan struct{})
		short, stopShort := context.WithTimeout(context.Background(), time.Second)
		defer stopShort()
		require.ErrorIs(t, WaitDone(short, late), context.DeadlineExceeded)
	})
}

package chanutil

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSendWithinDelivers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := make(chan int)
		go func() { time.Sleep(time.Second); <-ch }()
		start := time.Now()
		require.NoError(t, SendWithin(t.Context(), ch, 7, time.Minute))
		require.Equal(t, time.Second, time.Since(start), "a send waits for the receiver, not the timeout")

		buffered := make(chan int, 1)
		require.NoError(t, SendWithin(context.Background(), buffered, 9, 0))
		require.Equal(t, 9, <-buffered)
	})
}

func TestSendWithinTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := SendWithin(t.Context(), make(chan int), 1, 5*time.Second)
		require.ErrorIs(t, err, ErrTimeout)
		require.Equal(t, 5*time.Second, time.Since(start))
	})
}

func TestSendWithinReturnsTheContextError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		// No timeout of its own: only the context bounds the send.
		err := SendWithin(ctx, make(chan int), 1, 0)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotErrorIs(t, err, ErrTimeout)

		cancelled, cancelNow := context.WithCancel(t.Context())
		cancelNow()
		require.ErrorIs(t, SendWithin(cancelled, make(chan int), 1, time.Minute), context.Canceled)
	})
}

// A channel with room accepts the value however short the timeout: when the
// sender is descheduled between starting the timer and reaching the select (a
// loaded runner, a CPU-throttled container), the timer has already fired and
// both cases are ready, and a select picks one of them at random. A 1ns
// timeout has always fired by then, so this drops about half the sends unless
// the send wins. It runs in real time: a synctest bubble's clock never
// advances while the sender runs, so it could not stall it.
func TestSendWithinDeliversToAChannelWithRoomWhateverTheTimeout(t *testing.T) {
	for i := range 1000 {
		ch := make(chan int, 1)
		require.NoError(t, SendWithin(context.Background(), ch, i, time.Nanosecond), "send %d", i)
		require.Equal(t, i, <-ch)
	}
}

// A full buffer still times out, and the value is not queued behind the
// occupant.
func TestSendWithinTimesOutOnAFullBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ch := make(chan int, 1)
		ch <- 1
		start := time.Now()
		err := SendWithin(t.Context(), ch, 2, 5*time.Second)
		require.ErrorIs(t, err, ErrTimeout)
		require.Equal(t, 5*time.Second, time.Since(start))
		require.Len(t, ch, 1)
		require.Equal(t, 1, <-ch)
	})
}

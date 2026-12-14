package background

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// A closed group admits nothing more, neither a goroutine nor a synchronous
// unit, and its Wait still waits for what it admitted before: within the
// caller's budget, and again on a later Wait.
func TestGroupRefusesAdmissionAfterClose(t *testing.T) {
	t.Run("a wait on an empty group returns and closes it", func(t *testing.T) {
		var empty Group
		require.NoError(t, empty.Wait(context.Background()))
		require.False(t, empty.Admit())
	})
	synctest.Test(t, func(t *testing.T) {
		var g Group
		release := make(chan struct{})
		var finished atomic.Bool
		require.True(t, g.Go(func() { <-release; finished.Store(true) }))
		require.True(t, g.Admit(), "a synchronous unit is admitted while the group is open")

		g.Close()
		require.False(t, g.Go(func() { t.Error("a closed group started work") }))
		require.False(t, g.Admit())

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		err := g.Wait(ctx)
		require.ErrorIs(t, err, ErrStillStopping)
		require.ErrorIs(t, err, context.DeadlineExceeded)

		close(release)
		g.Done()
		require.NoError(t, g.Wait(context.Background()))
		require.True(t, finished.Load(), "Wait returned before an admitted goroutine ended")
		require.False(t, g.Go(func() { t.Error("a drained group started work") }))
	})
}

// Run with -race. Producers keep admitting while Wait runs: no admission
// races the WaitGroup's Wait ("sync: WaitGroup misuse", or a report under
// -race), and every unit admitted has ended when Wait returns; none is
// admitted after it.
func TestGroupWaitDoesNotRaceAdd(t *testing.T) {
	for range 200 {
		var g Group
		var admitted, ran atomic.Int64
		var producers sync.WaitGroup
		start := make(chan struct{})
		for range 8 {
			producers.Go(func() {
				<-start
				for range 1000 {
					if !g.Go(func() { ran.Add(1) }) {
						return
					}
					admitted.Add(1)
					if !g.Admit() {
						return
					}
					admitted.Add(1)
					ran.Add(1)
					g.Done()
				}
			})
		}
		close(start)
		require.NoError(t, g.Wait(context.Background()))
		atWait := ran.Load()
		producers.Wait()
		require.Equal(t, atWait, ran.Load(), "an admitted unit ran after Wait returned")
		require.Equal(t, admitted.Load(), ran.Load(), "every admitted unit ran")
	}
}

package core

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Spec: scan-cycle-stale-cleanup criterion 16. A set waits until its bytes
// fit, keeps them until its consumer releases it, and a set larger than the
// whole budget takes all of it and travels alone.
func TestByteBudgetHoldsUntilReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewByteBudget(100)
		first, second := &ChangeSet{}, &ChangeSet{}
		require.NoError(t, b.Hold(t.Context(), first, 60))
		require.NoError(t, b.Hold(t.Context(), second, 40))
		assert.EqualValues(t, 100, b.usedBytes())

		third := &ChangeSet{}
		held := make(chan error, 1)
		go func() { held <- b.Hold(t.Context(), third, 50) }()
		synctest.Wait()
		require.Empty(t, held, "50 more bytes do not fit while 100 are held")

		second.Release()
		synctest.Wait()
		require.Empty(t, held, "40 bytes back are still not 50")
		first.Release()
		require.NoError(t, <-held)
		assert.EqualValues(t, 50, b.usedBytes())

		first.Release() // already released: nothing more comes back
		assert.EqualValues(t, 50, b.usedBytes())

		oversized := &ChangeSet{}
		go func() { held <- b.Hold(t.Context(), oversized, 1000) }()
		synctest.Wait()
		require.Empty(t, held, "a set over the budget waits until every other set was released")
		third.Release()
		require.NoError(t, <-held)
		assert.EqualValues(t, 100, b.usedBytes(), "and then takes the whole budget")
		oversized.Release()
		assert.Zero(t, b.usedBytes())
	})
}

// A wait for room ends with the scan's deadline, or as canceled with the
// producer's stop, which the scan's emit handles like a stop at the buffer
// (chanutil.SendWithin), and takes nothing.
func TestByteBudgetWaitEndsLikeASend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewByteBudget(10)
		full := &ChangeSet{}
		require.NoError(t, b.Hold(t.Context(), full, 10))

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		start := time.Now()
		waiting := &ChangeSet{}
		require.ErrorIs(t, b.Hold(ctx, waiting, 1), context.DeadlineExceeded)
		assert.Equal(t, time.Minute, time.Since(start))

		waiting.Release()
		assert.EqualValues(t, 10, b.usedBytes(), "a set whose wait ended holds nothing")
	})
}

// usedBytes is the bytes that sets hold now.
func (b *ByteBudget) usedBytes() int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

// A set with nothing to hold, and a nil budget, never wait.
func TestByteBudgetWithNothingToHoldDoesNotWait(t *testing.T) {
	b := NewByteBudget(1)
	require.NoError(t, b.Hold(context.Background(), &ChangeSet{}, 1))
	trailer := &ChangeSet{Metadata: ChangeMetadata{IsFinalBatch: true}}
	require.NoError(t, b.Hold(context.Background(), trailer, 0))
	trailer.Release()
	assert.EqualValues(t, 1, b.usedBytes())

	var none *ByteBudget
	require.NoError(t, none.Hold(context.Background(), &ChangeSet{}, 1<<40))
	assert.Zero(t, none.usedBytes())
	(*ChangeSet)(nil).Release()
}

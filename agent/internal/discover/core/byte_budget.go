package core

import (
	"context"
	"sync"
)

// ByteBudget bounds the bytes that change sets keep while they wait between
// their producer and their consumer: the producer holds a set's bytes before
// it hands the set on (Hold), and the consumer gives them back once it no
// longer keeps the set (ChangeSet.Release). A nil budget bounds nothing.
type ByteBudget struct {
	limit int64

	mu   sync.Mutex
	used int64
	// freed is closed, and replaced, whenever bytes are given back, waking
	// every Hold that waits for room.
	freed chan struct{}
}

// NewByteBudget returns a budget of limit bytes.
func NewByteBudget(limit int64) *ByteBudget {
	return &ByteBudget{limit: limit, freed: make(chan struct{})}
}

// Hold waits until n more bytes fit the budget and charges them to cs, which
// keeps them until its consumer calls Release. A set larger than the whole
// budget takes all of it: it waits until every other set was released, then
// travels alone. It returns ctx's error when ctx ends first. A set that holds nothing (n <= 0, or a
// nil budget) does not wait.
func (b *ByteBudget) Hold(ctx context.Context, cs *ChangeSet, n int64) error {
	if b == nil || cs == nil || n <= 0 {
		return nil
	}
	n = min(n, b.limit)
	for {
		b.mu.Lock()
		if b.used+n <= b.limit {
			b.used += n
			b.mu.Unlock()
			cs.budget, cs.held = b, n
			return nil
		}
		freed := b.freed
		b.mu.Unlock()
		select {
		case <-freed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (b *ByteBudget) release(n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used -= n
	close(b.freed)
	b.freed = make(chan struct{})
}

// Release gives back the bytes cs holds of its producer's budget. The
// consumer calls it once it no longer keeps the set. A set that holds
// nothing (a watch event, or one already released) is left alone.
func (cs *ChangeSet) Release() {
	if cs == nil || cs.budget == nil {
		return
	}
	b, n := cs.budget, cs.held
	cs.budget, cs.held = nil, 0
	b.release(n)
}

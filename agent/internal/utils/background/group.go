package background

import (
	"context"
	"fmt"
	"sync"
)

// Group counts a service's goroutines and synchronous work units, and refuses
// new ones once it is closed: a service's stop closes admission, then waits for
// what it admitted.
//
// A bare sync.WaitGroup is not enough. WaitGroup forbids an Add that takes the
// counter up from zero from racing a Wait, and a service reaches exactly that:
// its stop cancels the context and waits, but a reconnect loop already in
// flight still runs to completion and starts a tracked goroutine. Cancelling
// first only narrows the window, since any context check before Add is
// check-then-act. Group serialises "may I start?" against "no more starts".
//
// The zero value is open and ready to use.
type Group struct {
	mu      sync.Mutex
	closed  bool
	wg      sync.WaitGroup
	drained chan struct{} // closed once every admitted unit is done; set by the first Wait
}

// Admit counts one unit of work and reports true, or reports false once the
// group is closed. The caller calls Done when an admitted unit ends.
func (g *Group) Admit() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.wg.Add(1)
	return true
}

// Done ends one admitted unit.
func (g *Group) Done() { g.wg.Done() }

// Go runs fn in a goroutine counted by the group and reports true, or starts
// nothing and reports false once the group is closed.
func (g *Group) Go(fn func()) bool {
	if !g.Admit() {
		return false
	}
	go func() {
		defer g.wg.Done()
		fn()
	}()
	return true
}

// Close stops admitting work. It does not wait; Wait does.
func (g *Group) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
}

// Wait closes the group, then waits within ctx for every admitted unit to be
// done. It returns ErrStillStopping wrapping ctx's error when ctx ends first;
// the units stay counted, and a later Wait joins the same drain.
func (g *Group) Wait(ctx context.Context) error {
	g.mu.Lock()
	g.closed = true
	if g.drained == nil {
		drained := make(chan struct{})
		g.drained = drained
		// Started after closing admission: no Add can race this Wait.
		go func() {
			g.wg.Wait()
			close(drained)
		}()
	}
	drained := g.drained
	g.mu.Unlock()
	if err := WaitDone(ctx, drained); err != nil {
		return fmt.Errorf("%w: %w", ErrStillStopping, err)
	}
	return nil
}

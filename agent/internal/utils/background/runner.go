package background

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var (
	// ErrAlreadyRunning refuses a Start while the previous run is live.
	ErrAlreadyRunning = errors.New("already running")
	// ErrStillStopping refuses a Start while a stopped run has not returned:
	// two runs never overlap.
	ErrStillStopping = errors.New("still stopping")
)

// Runner owns one background goroutine: the "cancel + done channel + bounded
// Stop + no double start" pattern. Start runs fn on a cancellable child of
// ctx; Stop cancels it and waits within the caller's budget. A run that
// outlives that budget stays owned: a later Stop or Wait joins the same run,
// and Start refuses until it returned. After fn returned, Start may run again.
//
// fn's error is kept per run and returned by Stop and Wait: a caller waiting
// for one run gets that run's error, even after Start began the next one.
// Runner does not recover panics; an fn that must survive one recovers it
// itself.
//
// The zero value is ready to use.
type Runner struct {
	mu  sync.Mutex
	cur *run // nil before the first Start
}

// run is one execution of fn.
type run struct {
	cancel  context.CancelFunc
	done    chan struct{} // closed when fn returns
	err     error         // fn's result, written before done is closed
	stopped bool          // Stop cancelled this run; guarded by Runner.mu
}

// Start runs fn in a new goroutine unless a run is live (ErrAlreadyRunning),
// a stopped run has not returned yet (ErrStillStopping), or ctx is done.
func (r *Runner) Start(ctx context.Context, fn func(context.Context) error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cur != nil {
		select {
		case <-r.cur.done:
		default:
			if r.cur.stopped {
				return ErrStillStopping
			}
			return ErrAlreadyRunning
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	cur := &run{cancel: cancel, done: make(chan struct{})}
	r.cur = cur
	go func() {
		cur.err = fn(runCtx)
		cancel()
		close(cur.done)
	}()
	return nil
}

// Stop cancels the current run and waits for it within ctx. It returns fn's
// error, nil when nothing ever ran, or ctx's error (wrapped) when the run
// outlived the budget.
func (r *Runner) Stop(ctx context.Context) error {
	r.mu.Lock()
	cur := r.cur
	if cur != nil {
		cur.stopped = true
		cur.cancel()
	}
	r.mu.Unlock()
	return cur.wait(ctx)
}

// Wait waits for the current run to return without cancelling it, with the
// same results as Stop.
func (r *Runner) Wait(ctx context.Context) error {
	r.mu.Lock()
	cur := r.cur
	r.mu.Unlock()
	return cur.wait(ctx)
}

// wait returns the run's error once it returned, nil for no run, or ctx's
// error (wrapped) when the run outlives ctx.
func (cur *run) wait(ctx context.Context) error {
	if cur == nil {
		return nil
	}
	if err := WaitDone(ctx, cur.done); err != nil {
		return fmt.Errorf("%w: %w", ErrStillStopping, err)
	}
	return cur.err
}

// Running reports whether a run has started and not returned yet, including
// a stopped run that is still draining.
func (r *Runner) Running() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cur == nil {
		return false
	}
	select {
	case <-r.cur.done:
		return false
	default:
		return true
	}
}

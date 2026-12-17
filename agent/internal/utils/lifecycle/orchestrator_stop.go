package lifecycle

import (
	"context"
	"fmt"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
)

// componentStop is the one owner of a stop attempt: the orchestrator's
// component stops and the shutdown phases both run through it. It keeps the
// callback running after a wait times out and preserves its result; closing
// done publishes err to every later waiter. A stop that ignores its ctx is
// bounded the same way.
type componentStop struct {
	done chan struct{}
	err  error
}

// beginComponentStop runs stop(ctx) in its own goroutine. A panic becomes the
// attempt's error and counts in cefiro_storage_agent_panics_total under
// {component="lifecycle", operation}.
func beginComponentStop(ctx context.Context, operation string, stop func(context.Context) error) *componentStop {
	run := &componentStop{done: make(chan struct{})}
	go func() {
		defer close(run.done)
		defer func() {
			if recovered := recover(); recovered != nil {
				metrics.CountPanic("lifecycle", operation)
				run.err = fmt.Errorf("panic during stop: %v", recovered)
			}
		}()
		run.err = stop(ctx)
	}()
	return run
}

// wait returns the attempt's result, or ctx's error when ctx ends first. A
// result that is already there wins over an expired ctx. A timeout is an
// incomplete stop, never proof that the attempt has finished.
func (run *componentStop) wait(ctx context.Context) error {
	if err := background.WaitDone(ctx, run.done); err != nil {
		return err
	}
	return run.err
}

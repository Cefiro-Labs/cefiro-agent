package lifecycle

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Component defines a uniform lifecycle for long-running parts of the agent.
// The Orchestrator calls Start once and, after a successful Start, Stop once;
// a component needs no restart guard or stop retention of its own.
type Component interface {
	Name() string
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

// Orchestrator owns one start/stop cycle, with ordered startup and reverse
// shutdown. A new process lifecycle requires a new Orchestrator. It is the one
// owner of each component's stop: a stop that outlives its share keeps
// running, a later StopAll joins it and gets its result, and, since the
// Orchestrator accepts one start cycle, no start ever overlaps it.
type Orchestrator struct {
	logger         *slog.Logger
	components     []Component
	started        []Component
	mu             sync.Mutex
	startAttempted bool
	closed         bool
	stopRuns       []*componentStop
}

func NewOrchestrator(logger *slog.Logger) *Orchestrator {
	return &Orchestrator{logger: logging.Component(logger, "orchestrator")}
}

// Register adds a component before StartAll is invoked.
func (o *Orchestrator) Register(c Component) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.components = append(o.components, c)
}

// Components returns the names of the registered components, in registration
// (start) order.
func (o *Orchestrator) Components() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	names := make([]string, 0, len(o.components))
	for _, c := range o.components {
		names = append(names, c.Name())
	}
	return names
}

// StartAll starts components sequentially and stops at the first failure.
//
// It stops nothing itself: the components already started are stopped by
// the owner's StopAll, which the agent's one ordered shutdown always runs,
// with the whole shutdown budget. A rollback here would run with ctx, which
// a signal during startup has already cancelled: every stop would return
// "still stopping" at once, and StopAll would replay those results without
// waiting for the stops still in progress.
func (o *Orchestrator) StartAll(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.startAttempted || o.closed {
		return errors.New("orchestrator accepts only one start cycle")
	}
	o.startAttempted = true
	for _, c := range o.components {
		if err := c.Start(ctx); err != nil {
			o.logger.Error("component start failed", "name", c.Name(), "error", err)
			return err
		}
		o.started = append(o.started, c)
		o.stopRuns = append(o.stopRuns, nil)
		o.logger.Info("component started", "name", c.Name())
	}
	return nil
}

// StopAll stops started components in reverse order.
//
// Each component gets its OWN slice of the remaining budget rather than racing
// the whole shutdown deadline. With a single shared deadline the first component
// that hung consumed all of it, and every component after it fell straight
// through the ctx.Done() branch without waiting — their Stop goroutines left
// running and the caller (Agent.Shutdown) continuing with an already-expired
// context, which turns the Ceph stack's stop into a no-op.
func (o *Orchestrator) StopAll(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.stopAllLocked(ctx)
}

func (o *Orchestrator) stopAllLocked(ctx context.Context) error {
	o.closed = true
	var errs []error
	for i := len(o.started) - 1; i >= 0; i-- {
		c := o.started[i]
		o.logger.Info("stopping component", "name", c.Name())

		compCtx, compCancel := perComponentContext(ctx, i+1)

		start := time.Now()
		// Retain the actual attempt when a caller exhausts its wait budget.
		// Later StopAll calls join it, without invoking Stop a second time.
		if o.stopRuns[i] == nil {
			o.stopRuns[i] = beginComponentStop(compCtx, "component_stop", c.Stop)
		}
		err := o.stopRuns[i].wait(compCtx)
		dur := time.Since(start)
		if err != nil {
			errs = append(errs, fmt.Errorf("stop %s: %w", c.Name(), err))
			o.logger.Error("component stop incomplete", "name", c.Name(), "error", err, "duration", dur)
		} else {
			o.logger.Info("component stopped", "name", c.Name(), "duration", dur)
		}

		compCancel()
	}
	return errors.Join(errs...)
}

// perComponentContext derives a context carrying an equal share of ctx's
// remaining time for one of `pending` components still to stop. A ctx without a
// deadline (or already past it) is passed through unchanged — there is nothing
// to divide.
func perComponentContext(ctx context.Context, pending int) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok || pending <= 1 {
		return context.WithCancel(ctx)
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, remaining/time.Duration(pending))
}

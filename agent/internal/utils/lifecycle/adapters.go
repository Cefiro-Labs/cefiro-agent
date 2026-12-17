package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
)

// The adapters in this file hold no restart guard and no stop attempt of
// their own: the Orchestrator calls Start once, Stop once after a successful
// Start, and owns a stop that outlives its caller's budget. Their stops ignore
// the caller's budget for that reason and keep their own bound, if any.

// FuncComponent adapts synchronous start/stop functions. The start function must
// admit its background work before returning; stop must join those owners.
type FuncComponent struct {
	name    string
	startFn func(ctx context.Context)
	stopFn  func()
	cancel  context.CancelFunc
}

func NewFuncComponent(name string, startFn func(ctx context.Context), stopFn func()) *FuncComponent {
	return &FuncComponent{name: name, startFn: startFn, stopFn: stopFn}
}
func (c *FuncComponent) Name() string { return c.name }
func (c *FuncComponent) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	c.startFn(runCtx)
	return nil
}
func (c *FuncComponent) Stop(context.Context) error {
	c.cancel()
	c.stopFn()
	return nil
}

// LoopComponent makes a loop a component: Start runs it in its own goroutine
// on a child of the start context, and Stop cancels it, waits for it to
// return and then runs the cleanup once. The loop returns when its context
// ends. A panic in it is counted in cefiro_storage_agent_panics_total as
// {component="lifecycle", operation="<name>_run"} and becomes Stop's error.
type LoopComponent struct {
	name    string
	run     func(context.Context) error
	cleanup func(context.Context) error
	runner  background.Runner
}

// NewLoopComponent registers run as the component name. cleanup, when not
// nil, releases what run used; it runs only after run returned.
func NewLoopComponent(name string, run func(context.Context) error, cleanup func(context.Context) error) *LoopComponent {
	return &LoopComponent{name: name, run: run, cleanup: cleanup}
}
func (c *LoopComponent) Name() string { return c.name }
func (c *LoopComponent) Start(ctx context.Context) error {
	return c.runner.Start(ctx, func(runCtx context.Context) (err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				metrics.CountPanic("lifecycle", c.name+"_run")
				err = fmt.Errorf("%s run panic: %v", c.name, recovered)
			}
		}()
		return c.run(runCtx)
	})
}

// Stop joins the loop, then runs the cleanup until it finished.
//
// The join and the cleanup are not bounded by the caller's budget (the
// Orchestrator owns a stop that outlives it), so they run on a copy of ctx
// that keeps its values but is never cancelled.
func (c *LoopComponent) Stop(ctx context.Context) error {
	detached := context.WithoutCancel(ctx)
	err := c.runner.Stop(detached)
	if c.cleanup != nil {
		err = errors.Join(err, c.cleanup(detached))
	}
	return err
}

// server is the lifecycle port of an HTTP server (httpserver.DiagnosticServer
// and httpserver.MetricsServer): Start binds its listener before it returns,
// so a bind failure fails the start, and Stop shuts it down within its
// context.
type server interface {
	Start() error
	Stop(context.Context) error
}

// ServerComponent adapts an HTTP server to Component.
type ServerComponent struct {
	name   string
	server server
}

func NewServerComponent(name string, server server) *ServerComponent {
	return &ServerComponent{name: name, server: server}
}
func (c *ServerComponent) Name() string { return c.name }
func (c *ServerComponent) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.server.Start()
}

// Stop gives the server serverStopBudget, so an HTTP client that never
// finishes cannot keep the stop open.
//
// The budget runs on a copy of ctx that is never cancelled: the stop is owned
// by the Orchestrator and keeps its own bound.
func (c *ServerComponent) Stop(ctx context.Context) error {
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), serverStopBudget)
	defer cancel()
	return c.server.Stop(stopCtx)
}

// serverStopBudget bounds a server's graceful shutdown; past it, the server
// closes the connections still open.
const serverStopBudget = 10 * time.Second

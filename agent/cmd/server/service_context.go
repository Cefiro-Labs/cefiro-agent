package main

import "context"

// serviceContext is the lifetime of the agent's one run: Run, every service,
// orchestrated component and start retry run under it, and cancelling it is
// the run's one cancel (endRun, Shutdown). It is rooted in
// context.Background(), not in Run's caller: a signal reaches it through
// endRun, after both API streams ended, and an exit requested or a Shutdown
// begun before Run has already cancelled it when Run starts. The zero Agent
// has one ready, like background.Runner.
func (a *Agent) serviceContext() context.Context {
	a.serviceOnce.Do(func() { a.serviceCtx, a.serviceCancel = context.WithCancel(context.Background()) })
	return a.serviceCtx
}

// cancelServices cancels the service context: every service, orchestrated
// component and start retry, at once.
func (a *Agent) cancelServices() {
	a.serviceContext()
	a.serviceCancel()
}

// endRun ends the run, once: both API streams first, with the half-close
// the API answers (endAPIStreams; cancelling first would reset them, and the
// API keeps the identity lease of an agent that reset its streams), then the
// service context, which ends Run. A signal (Run's caller's context ending)
// and every exit the agent requests end the run through it; a later call
// waits for the first.
func (a *Agent) endRun() {
	a.endRunOnce.Do(func() {
		a.endAPIStreams(context.Background())
		a.cancelServices()
	})
}

// beginServiceStart fences both synchronous startup and background retries
// against Shutdown. The returned lifetime is the service context: it remains
// valid after startup succeeds; the service, not the startup call, owns its
// background work.
func (a *Agent) beginServiceStart() (context.Context, func(), bool) {
	ctx := a.serviceContext()
	a.shutdownMu.Lock()
	defer a.shutdownMu.Unlock()
	if a.shuttingDown || ctx.Err() != nil || !a.starts.Admit() {
		return ctx, nil, false
	}
	return ctx, a.starts.Done, true
}

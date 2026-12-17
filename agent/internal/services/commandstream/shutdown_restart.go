package commandstream

import (
	"log/slog"
	"sync"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// maxShutdownGracePeriod caps the grace period a ShutdownNotification can ask
// for. The value is server-controlled and this goroutine holds the process open
// for it, so it is bounded by the agent's own shutdown timeout default (30s).
const maxShutdownGracePeriod = 30 * time.Second

// shutdownRestart turns an API shutdown notification into the agent's ordered
// restart once the notification's grace period has passed, unless the run
// ends or an API replica accepts a command stream again meanwhile. The
// dispatcher hands it each notification, the stream manager each accepted
// stream generation.
type shutdownRestart struct {
	logger *slog.Logger
	run    *runContext
	// restart terminates the agent in response to a server
	// ShutdownNotification. It is the agent's ordered-restart primitive
	// (graceful Shutdown of all components, then process exit with its
	// exit_reason); NewService requires it and sets it before Start.
	restart func(reason string)

	// accepted is closed and replaced each time a CommandStream generation is
	// accepted by an API replica. A pending restart watches it: once the agent
	// is connected again there is nothing to fix.
	mu       sync.Mutex
	accepted chan struct{}
}

// noteStreamAccepted records that a new CommandStream generation was accepted.
func (r *shutdownRestart) noteStreamAccepted() {
	r.mu.Lock()
	if r.accepted != nil {
		close(r.accepted)
	}
	r.accepted = make(chan struct{})
	r.mu.Unlock()
}

// acceptedSignal is closed by the next accepted CommandStream generation.
func (r *shutdownRestart) acceptedSignal() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.accepted == nil {
		r.accepted = make(chan struct{})
	}
	return r.accepted
}

// schedule restarts the agent once the notification's grace period has
// passed, off the caller's goroutine.
func (r *shutdownRestart) schedule(req *v1.ShutdownNotification) {
	// Capture this generation before publishing asynchronous shutdown work.
	runCtx := r.run.get()
	// The notification came on the current stream; a later accepted stream
	// (another replica, or this one restarted) makes the restart pointless.
	reconnected := r.acceptedSignal()
	// Kept outside the drain group: the callback initiates that same drain.
	go func() {
		r.logger.Info("Starting graceful shutdown process", "grace_period", req.GracePeriodSeconds)

		// Wait for the grace period to allow acknowledgment to be sent. The value
		// comes from the server, so clamp it: a negative one must not underflow and
		// an oversized one must not park this goroutine for hours. And wait on the
		// run context too — a local SIGTERM during the grace period means the agent
		// is already going down and there is nothing left to shut down.
		gracePeriod := time.Duration(req.GracePeriodSeconds) * time.Second
		if gracePeriod > maxShutdownGracePeriod {
			r.logger.Warn("Clamping server-supplied shutdown grace period",
				"requested", gracePeriod, "max", maxShutdownGracePeriod)
			gracePeriod = maxShutdownGracePeriod
		}
		if gracePeriod > 0 {
			r.logger.Info("Waiting for grace period before shutdown", "duration", gracePeriod)
			timer := time.NewTimer(gracePeriod)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-runCtx.Done():
				r.logger.Info("Shutdown grace period aborted: agent context already cancelled")
				return
			case <-reconnected:
				r.logger.Info("Shutdown restart cancelled: the command stream was accepted again during the grace period")
				return
			}
		}

		if runCtx.Err() != nil {
			return
		}
		// The agent's unified restart primitive cancels the run loop so Run()
		// returns, Shutdown tears down all components gracefully, and only then
		// does the process exit with its exit_reason (Kubernetes restartPolicy:
		// Always recreates the pod).
		if r.restart == nil {
			// Only a dispatcher built outside NewService has none. Exiting here
			// would skip the ordered shutdown and its exit_reason, so the agent
			// keeps running; the API reconnects it.
			r.logger.Error("No shutdown callback configured; the agent keeps running", "reason", req.Reason)
			return
		}
		r.logger.Info("Grace period elapsed, terminating agent process for restart")
		// The agent's exit reason already says the API asked; the detail is
		// the API's own reason.
		r.restart(req.Reason)
	}()
}

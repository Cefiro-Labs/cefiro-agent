package background

import (
	"context"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
)

// Every runs tick once per interval until ctx ends, and once at the start
// when immediate is set. A tick that panics is recovered by Recover: logged
// with its stack, counted in cefiro_storage_agent_panics_total{component,operation},
// and the next tick runs on the usual cadence. tick gets ctx and should
// return once ctx ends. interval must be positive (time.NewTicker).
func Every(ctx context.Context, interval time.Duration, immediate bool, logger *slog.Logger, component, operation string, tick func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	if immediate {
		Recover(logger, component, operation, func() { tick(ctx) })
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			Recover(logger, component, operation, func() { tick(ctx) })
		}
	}
}

// Recover runs fn and recovers a panic in it: one Error line "Panic recovered"
// with the stack, and one cefiro_storage_agent_panics_total{component,operation}
// (docs/specs/agent-metrics.md criteria 10 and 12). It reports whether fn
// panicked. A loop with channels besides its ticker wraps each iteration's
// work in it; a plain ticker loop uses Every.
func Recover(logger *slog.Logger, component, operation string, fn func()) (panicked bool) {
	return RecoverValue(logger, component, operation, fn) != nil
}

// RecoverValue is Recover for a caller that reports the panic itself (a loop
// whose panic becomes its error): it returns the recovered value, nil when fn
// returned. A panic(nil) arrives as *runtime.PanicNilError, never nil.
func RecoverValue(logger *slog.Logger, component, operation string, fn func()) (recovered any) {
	if logger == nil {
		logger = slog.Default()
	}
	defer func() {
		if recovered = recover(); recovered != nil {
			metrics.CountPanic(component, operation)
			logger.Error("Panic recovered", "component", component, "operation", operation,
				"panic", recovered, "stack_trace", string(debug.Stack()))
		}
	}()
	fn()
	return nil
}

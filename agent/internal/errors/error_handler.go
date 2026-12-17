package errors

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
)

// ErrorSeverity defines the severity level of an error
type ErrorSeverity int

const (
	SeverityMedium ErrorSeverity = iota
	SeverityHigh
	SeverityCritical
)

func (s ErrorSeverity) String() string {
	switch s {
	case SeverityMedium:
		return "medium"
	case SeverityHigh:
		return "high"
	case SeverityCritical:
		return "critical"
	default:
		return "unknown"
	}
}

// ErrorType categorizes different types of errors
type ErrorType int

const (
	ErrorTypeNetwork ErrorType = iota
	ErrorTypeKubernetes
	ErrorTypeInternal
)

func (t ErrorType) String() string {
	switch t {
	case ErrorTypeNetwork:
		return "network"
	case ErrorTypeKubernetes:
		return "kubernetes"
	case ErrorTypeInternal:
		return "internal"
	default:
		return "unknown"
	}
}

// ErrorHandler provides centralized error handling with metrics and recovery
type ErrorHandler struct {
	logger *slog.Logger
}

// maxStackDepth caps the number of frames captured for high+ severity errors.
const maxStackDepth = 15

// NewErrorHandler creates a new centralized error handler. logger is the
// agent's logger; it must not be nil.
//
// Do NOT bake component="error_handler" into the base logger: every log site
// below already adds the meaningful component=<source> (the caller's), so a
// baked-in component produced a duplicate "component" JSON key in every error
// log (malformed JSON that breaks aggregators). The per-error source component
// is the useful one; keep only that.
func NewErrorHandler(logger *slog.Logger) *ErrorHandler {
	return &ErrorHandler{logger: logger}
}

// HandleError logs err once and adds one to cefiro_storage_agent_errors_total. One
// series per error: the family carries type and severity, so no second family
// counts the same event. A nil err does nothing.
func (eh *ErrorHandler) HandleError(ctx context.Context, err error, severity ErrorSeverity, errorType ErrorType, component, operation string) {
	if err == nil {
		return
	}
	eh.log(ctx, "", err, severity, errorType, component, operation)
	metrics.CountError(component, operation, errorType.String(), severity.String())
}

// HandlePanic records a recovered panic: one Error line "Panic recovered" with
// the stack and one cefiro_storage_agent_panics_total, the panic's only family (it adds
// nothing to cefiro_storage_agent_errors_total, so no panic is counted under two
// names). It is the agent's one panic path where an ErrorHandler is at hand;
// other packages call metrics.CountPanic. Call it from
// the deferred function that called recover(): the stack is captured there, so
// it still holds the panicking frames. A nil recovered does nothing. A nil
// handler still counts the panic and logs it on slog's default logger.
func (eh *ErrorHandler) HandlePanic(ctx context.Context, recovered any, component, operation string) { //nolint:contextcheck // a caller that passed a nil context gets the background one below: nothing to inherit
	if recovered == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	err, ok := recovered.(error)
	if !ok {
		err = fmt.Errorf("panic: %v", recovered)
	}
	if eh == nil {
		metrics.CountPanic(component, operation)
		slog.Default().Error("Panic recovered", "error", err, "component", component, "operation", operation, "stack_trace", string(debug.Stack()))
		return
	}
	eh.log(ctx, "Panic recovered", err, SeverityCritical, ErrorTypeInternal, component, operation)
	metrics.CountPanic(component, operation)
}

// RecoverPanic recovers a panic and records it through HandlePanic. Defer it
// directly (`defer eh.RecoverPanic(...)`): wrapped in another deferred
// function, its recover() returns nil.
func (eh *ErrorHandler) RecoverPanic(ctx context.Context, component, operation string) {
	eh.HandlePanic(ctx, recover(), component, operation)
}

// log writes the one record HandleError and HandlePanic make; msg replaces the
// severity's default message when set. The record's own time is when the
// error was handled. It names ctx's deadline only when ctx has one, and from
// High severity up it carries the stack of HandleError's or HandlePanic's
// caller: Medium is the reconnect-storm path, and a stack walk there was
// thrown away.
func (eh *ErrorHandler) log(ctx context.Context, msg string, err error, severity ErrorSeverity, errorType ErrorType, component, operation string) {
	logArgs := []any{
		"error", err,
		"type", errorType.String(),
		"severity", severity.String(),
		"component", component,
		"operation", operation,
	}
	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			logArgs = append(logArgs, "deadline", deadline.Format(time.RFC3339))
		}
	}
	if severity >= SeverityHigh {
		if stack := captureStackTrace(); stack != "" {
			logArgs = append(logArgs, "stack_trace", stack)
		}
	}

	switch {
	case msg != "":
		eh.logger.Error(msg, logArgs...)
	case severity == SeverityMedium:
		eh.logger.Warn("Medium severity error", logArgs...)
	case severity == SeverityHigh:
		eh.logger.Error("High severity error", logArgs...)
	case severity == SeverityCritical:
		eh.logger.Error("Critical error", logArgs...)
	}
}

// captureStackTrace records at most maxStackDepth frames of the calling
// goroutine. It uses runtime.Callers rather than runtime.Stack because that is
// the stdlib API that takes a frame count: the old 4KB runtime.Stack buffer
// ignored maxStackDepth entirely and silently truncated mid-line (runtime.Stack
// gives no truncation signal), which loses the root frame in exactly the deep
// panic where it matters.
func captureStackTrace() string {
	pcs := make([]uintptr, maxStackDepth)
	n := runtime.Callers(4, pcs) // skip runtime.Callers, captureStackTrace, log, HandleError/HandlePanic
	if n == 0 {
		return ""
	}
	frames := runtime.CallersFrames(pcs[:n])
	var b strings.Builder
	for {
		f, more := frames.Next()
		fmt.Fprintf(&b, "%s\n\t%s:%d\n", f.Function, f.File, f.Line)
		if !more {
			break
		}
	}
	return b.String()
}

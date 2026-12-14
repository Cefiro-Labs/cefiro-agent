package logging

import (
	"io"
	"log/slog"
	"strings"
	"time"

	"k8s.io/klog/v2"
)

// New returns the agent's logger: JSON records on w (the agent passes stdout)
// at level, each carrying the service and the version. level is a validated
// AGENT_LOG_LEVEL; an unknown one logs at INFO.
func New(w io.Writer, level string, serviceName string, version string) *slog.Logger {
	logLevel, ok := ParseLevel(level)
	if !ok {
		logLevel = slog.LevelInfo
	}
	// Base attributes are bound to the logger itself, the one callers
	// propagate and hand to slog.SetDefault, so every record carries them.
	args := []any{"service", serviceName, "version", version}
	// slog already serializes writes: commonHandler.handle takes the handler's
	// shared *sync.Mutex around w.Write, so records never interleave.
	return slog.New(NewHandler(w, logLevel)).With(args...)
}

// ParseLevel maps an AGENT_LOG_LEVEL value, in any case, to its slog level.
// ok is false for any other value: the configuration refuses it at startup.
func ParseLevel(level string) (slog.Level, bool) {
	switch strings.ToUpper(level) {
	case "DEBUG":
		return slog.LevelDebug, true
	case "INFO":
		return slog.LevelInfo, true
	case "WARN":
		return slog.LevelWarn, true
	case "ERROR":
		return slog.LevelError, true
	}
	return slog.LevelInfo, false
}

// NewHandler returns the agent's JSON log handler writing to w at level. The
// record's own time is emitted as "timestamp" (RFC3339Nano), so that top-level
// key is reserved: a caller attribute named "timestamp" is emitted as
// "attr_timestamp" instead of as a second "timestamp" key.
func NewHandler(w io.Writer, level slog.Level) slog.Handler {
	return slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) > 0 {
				return a
			}
			switch {
			// Emit the log's own timestamp with sub-second precision (RFC3339Nano):
			// the agent runs many concurrent goroutines/streams, so second-granularity
			// timestamps make events in the same second unorderable, which hampers
			// correlating races/reconnects. Nano is still valid RFC3339 for any parser.
			// Only rewrite the record's built-in time attr (top-level, KindTime):
			// ReplaceAttr also runs on user-supplied attrs, and a caller logging a
			// plain attr keyed "time" would otherwise panic in Value.Time().
			case a.Key == slog.TimeKey && a.Value.Kind() == slog.KindTime:
				return slog.String("timestamp", a.Value.Time().Format(time.RFC3339Nano))
			// A caller's own "timestamp" would duplicate the key above: JSON
			// parsers keep the last one (the record then sorts by the caller's
			// time) and strict ones reject the line. slog does not run
			// ReplaceAttr again on the attribute the case above returns, so the
			// built-in time is never renamed here.
			case a.Key == "timestamp":
				return slog.Attr{Key: "attr_timestamp", Value: a.Value}
			}
			return a
		},
	})
}

// Component returns a child logger tagged with a "component" attribute. It
// adds only that attribute: New already bound the base attributes, and adding
// them again would emit duplicate service/version JSON keys.
func Component(logger *slog.Logger, component string) *slog.Logger {
	if logger == nil {
		return slog.Default().With("component", component)
	}
	return logger.With("component", component)
}

// RouteKlog sends what client-go and the other Kubernetes libraries log
// through klog (reflector and informer errors, among others) to logger, as
// component "client-go", instead of klog's own text lines on stderr. klog's
// verbosity still decides which of its messages are written.
func RouteKlog(logger *slog.Logger) {
	klog.SetSlogLogger(Component(logger, "client-go"))
}

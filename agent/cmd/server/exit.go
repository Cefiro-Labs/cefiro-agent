package main

import (
	"context"
	stderrors "errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strings"
	"unicode/utf8"
)

// Exit codes (docs/specs/agent-self-termination.md). Kubernetes restarts the
// container after every one of them (restartPolicy: Always); the code and the
// termination message say why it ended.
const (
	// exitCodeOK: SIGTERM or SIGINT, and the ordered shutdown finished in time.
	exitCodeOK = 0
	// exitCodeFailure: a condition the agent cannot clear while running (the
	// pod must re-read its configuration, Secret or certificates, or an
	// operator must fix something), or an ordered shutdown that did not finish.
	exitCodeFailure = 1
	// exitCodeRestart: an ordered restart the agent decided itself (connection
	// monitor reboot, API shutdown notification, leaked handler fence),
	// shutdown completed. Distinct from 0 so it is never mistaken for a SIGTERM.
	exitCodeRestart = 3
)

// exitReason is the stable exit_reason log attribute and the first word of
// the termination message.
type exitReason string

const (
	exitConfigInvalid           exitReason = "config_invalid"
	exitStartupFailed           exitReason = "startup_failed"
	exitPreflightFailed         exitReason = "preflight_failed"
	exitAPIDialPermanent        exitReason = "api_dial_permanent"
	exitAPITLSFailure           exitReason = "api_tls_failure"
	exitCredentialsRejected     exitReason = "credentials_rejected"
	exitKubernetesUnreachable   exitReason = "kubernetes_unreachable"
	exitRunFailed               exitReason = "run_failed"
	exitShutdownIncomplete      exitReason = "shutdown_incomplete"
	exitSignal                  exitReason = "signal"
	exitAPIShutdownNotification exitReason = "api_shutdown_notification"
	exitConnectionMonitorReboot exitReason = "connection_monitor_reboot"
	exitHandlerFenceLeaked      exitReason = "handler_fence_leaked"
)

// errAPIDialPermanent marks a dial that failed in a way redialling cannot
// repair (certificate, TLS alert, credentials).
var errAPIDialPermanent = stderrors.New("non-recoverable API dial failure")

// terminationMessageLimit is the kubelet's cap on a termination message.
const terminationMessageLimit = 4096

// exitOutcome is how and why the process ends.
type exitOutcome struct {
	code   int
	reason exitReason
	detail string
}

// message is the termination message: valid UTF-8 within the kubelet's
// limit. A detail can quote bytes a server sent (an OAuth error body, a gRPC
// connection error), so invalid bytes are replaced first, then the message is
// cut at the last whole character that fits.
func (o exitOutcome) message() string {
	msg := string(o.reason)
	if o.detail != "" {
		msg += ": " + o.detail
	}
	msg = strings.ToValidUTF8(msg, string(utf8.RuneError))
	if len(msg) <= terminationMessageLimit {
		return msg
	}
	cut := terminationMessageLimit
	for !utf8.RuneStart(msg[cut]) {
		cut--
	}
	return msg[:cut]
}

// finish logs the outcome, writes the termination message and returns the
// exit code. Every exit after the configuration loaded goes through it.
func (o exitOutcome) finish(logger *slog.Logger, terminationLogPath string) int {
	attrs := []any{"exit_reason", string(o.reason), "exit_code", o.code}
	if o.detail != "" {
		attrs = append(attrs, "detail", o.detail)
	}
	switch o.code {
	case exitCodeOK:
		logger.Info("Agent shut down gracefully", attrs...)
	case exitCodeRestart:
		logger.Warn("Agent restarting after an ordered shutdown; exiting so Kubernetes restarts the pod", attrs...)
	default:
		logger.Error("Agent exiting after an unrecoverable condition", attrs...)
	}
	if err := writeTerminationMessage(terminationLogPath, o.message()); err != nil && !stderrors.Is(err, fs.ErrNotExist) {
		logger.Warn("Could not write the termination message", "path", terminationLogPath, "error", err)
	}
	return o.code
}

// writeTerminationMessage replaces the content of path with msg. It never
// creates the file: the kubelet creates it in a container, and outside one
// (tests, a binary run by hand) nothing is written.
func writeTerminationMessage(path, msg string) error {
	if path == "" {
		return nil
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, werr := f.WriteString(msg)
	return stderrors.Join(werr, f.Close())
}

// classifyExit decides the outcome once Run returned and the ordered shutdown
// ran (once). Precedence: a requested failure, a run failure, an incomplete
// shutdown, a requested restart, then a signal.
func classifyExit(request *exitOutcome, runErr, shutdownErr error) exitOutcome {
	switch {
	case request != nil && request.code == exitCodeFailure:
		return *request
	case runErr != nil && !stderrors.Is(runErr, context.Canceled):
		reason := exitRunFailed
		if stderrors.Is(runErr, errAPIDialPermanent) {
			reason = exitAPIDialPermanent
		}
		return exitOutcome{code: exitCodeFailure, reason: reason, detail: runErr.Error()}
	case shutdownErr != nil:
		trigger := exitSignal
		if request != nil {
			trigger = request.reason
		}
		return exitOutcome{code: exitCodeFailure, reason: exitShutdownIncomplete, detail: fmt.Sprintf("after %s: %v", trigger, shutdownErr)}
	case request != nil:
		return *request
	default:
		return exitOutcome{code: exitCodeOK, reason: exitSignal, detail: "ordered shutdown completed"}
	}
}

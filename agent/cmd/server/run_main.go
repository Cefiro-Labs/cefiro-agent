package main

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetry"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/httpserver"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// mainDependencies contains process boundaries owned by one invocation.
type mainDependencies struct {
	mainNotifyContext    func(context.Context, ...os.Signal) (context.Context, context.CancelFunc)
	mainLoadConfig       func() (*config.Config, error)
	mainGetK8sRestConfig func(*slog.Logger) (*rest.Config, error)
	mainNewK8sClient     func(*rest.Config) (kubernetes.Interface, error)
	mainNewTokenManager  func(*slog.Logger, config.APIConfig) auth.TokenManagerInterface
	mainRunPreFlight     func(context.Context, *slog.Logger, kubernetes.Interface, auth.TokenManagerInterface, *config.Config) error
	mainNewAgent         func(*config.Config, *slog.Logger, auth.TokenManagerInterface, *rest.Config, kubernetes.Interface) (*Agent, error)
	mainRunAgent         func(*Agent, context.Context) error
	mainExit             func(int)
	// mainLogOutput receives every log record of the run.
	mainLogOutput io.Writer
	// mainDefaultTerminationLogPath receives the termination message of an
	// invalid configuration, whose own termination_log_path is unknown.
	mainDefaultTerminationLogPath string
}

func defaultMainDependencies() *mainDependencies {
	return &mainDependencies{
		mainNotifyContext:    signal.NotifyContext,
		mainLoadConfig:       config.LoadConfig,
		mainGetK8sRestConfig: k8s.GetK8sRestConfig,
		mainNewK8sClient:     func(cfg *rest.Config) (kubernetes.Interface, error) { return kubernetes.NewForConfig(cfg) },
		mainNewTokenManager: func(logger *slog.Logger, cfg config.APIConfig) auth.TokenManagerInterface {
			return auth.NewTokenManager(logger, cfg)
		},
		mainRunPreFlight: runPreFlight,
		mainNewAgent:     NewAgent,
		mainRunAgent:     func(a *Agent, ctx context.Context) error { return a.Run(ctx) },
		mainExit:         os.Exit,

		mainLogOutput:                 os.Stdout,
		mainDefaultTerminationLogPath: config.DefaultTerminationLogPath,
	}
}

// runMainWithDependencies contains the agent entry logic. main() delegates here so tests can
// exercise startup/shutdown paths without os.Exit.
func runMainWithDependencies(deps *mainDependencies) int {
	ctx, stop := deps.mainNotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := deps.mainLoadConfig()
	if err != nil {
		tempLogger := slog.New(slog.NewTextHandler(deps.mainLogOutput, &slog.HandlerOptions{Level: slog.LevelInfo}))
		tempLogger.Error("Failed to load and validate configuration", "error", err)
		// The configured path is unknown here; the kubelet's default is used.
		return exitOutcome{code: exitCodeFailure, reason: exitConfigInvalid, detail: err.Error()}.finish(tempLogger, deps.mainDefaultTerminationLogPath)
	}

	logger := logging.New(deps.mainLogOutput, cfg.LogLevel, "cefiro-storage-agent", AppVersion)
	slog.SetDefault(logger)
	logging.RouteKlog(logger)
	startupFailed := func(msg string, err error) int {
		logger.Error(msg, "error", err)
		return exitOutcome{code: exitCodeFailure, reason: exitStartupFailed, detail: msg + ": " + err.Error()}.finish(logger, cfg.TerminationLogPath)
	}
	shutdownTracing, err := telemetry.ConfigureTracing(ctx, "cefiro-storage-agent", AppVersion+"@"+gitSHA)
	if err != nil {
		return startupFailed("Failed to configure trace exporter", err)
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTracing(flushCtx); err != nil {
			logger.Warn("Failed to flush trace exporter", "error", err)
		}
	}()

	// No "version" attr here: the structured logger binds it to EVERY record, so
	// repeating it emitted a duplicate JSON key. git_sha is not a base attr and is
	// the precise build identifier, so it stays.
	logger.Info("Starting Cefiro Storage Agent", "git_sha", gitSHA)
	logger.Info("Logger configured", "logLevel", cfg.LogLevel)
	// LoadConfig only accepts a plaintext or unverified API transport, or an
	// unverified kubelet, with the explicit waiver.
	if insecure := cfg.InsecureSettings(); len(insecure) > 0 {
		logger.Warn("Insecure transport allowed by AGENT_ALLOW_INSECURE_TRANSPORT=true: "+
			"credentials, tokens and reported resources travel unencrypted or to an unverified peer. Development use only.",
			"insecure", insecure)
	}
	cfg.WarnUnknownVariables(logger)
	cfg.WarnUnknownNamespace(logger)

	stopProbe, err := httpserver.StartStartupProbe(ctx, cfg.DiagnosticAddress)
	if err != nil {
		return startupFailed("Failed to start startup probes", err)
	}
	defer stopProbe()

	tokenManager := deps.mainNewTokenManager(logger, cfg.API)
	defer func() {
		// The ordered shutdown already stopped it when the agent ran; this
		// covers the exits before that, and never holds the process past the
		// exit outcome for long.
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tokenManager.StopContext(stopCtx); err != nil {
			logger.Warn("Token manager did not stop in time", "error", err)
		}
	}()

	k8sRestConfig, err := deps.mainGetK8sRestConfig(logger.With("component", "k8s_client"))
	if err != nil {
		return startupFailed("Failed to get Kubernetes REST config", err)
	}
	// Before any client is built from the config, so every one of them reports.
	k8sReachability := k8s.TrackReachability(k8sRestConfig)

	typedClient, err := deps.mainNewK8sClient(k8sRestConfig)
	if err != nil {
		return startupFailed("Failed to create typed Kubernetes client", err)
	}

	if preErr := deps.mainRunPreFlight(ctx, logger, typedClient, tokenManager, cfg); preErr != nil {
		if ctx.Err() != nil {
			// Nothing has started yet, so there is nothing to shut down.
			return exitOutcome{code: exitCodeOK, reason: exitSignal, detail: "signal during pre-flight"}.finish(logger, cfg.TerminationLogPath)
		}
		logger.Error("Pre-flight checks failed", "error", preErr)
		return exitOutcome{code: exitCodeFailure, reason: exitPreflightFailed, detail: preErr.Error()}.finish(logger, cfg.TerminationLogPath)
	}

	agent, err := deps.mainNewAgent(cfg, logger, tokenManager, k8sRestConfig, typedClient)
	if err != nil {
		return startupFailed("Failed to create agent", err)
	}

	agent.exitOnSustainedCredentialRejection(tokenManager)
	agent.exitOnSustainedKubernetesLoss(k8sReachability)

	// Hand the diagnostic port to the fully constructed agent. Both listeners
	// bind synchronously, and failure to bind the operational server is fatal.
	stopProbe()
	// A signal ends the run as an exit the agent requests does: both API
	// streams first, then the run (Agent.endRun).
	runErr := deps.mainRunAgent(agent, ctx)
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		logger.Error("Agent run failed", "error", runErr)
	}
	// The one ordered shutdown, whatever ended the run, with the validated
	// shutdown_timeout: nothing else runs it, so it never gets a second
	// budget that could exceed the pod's grace period (shutdown_timeout + 10s).
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	shutdownErr := agent.Shutdown(shutdownCtx)
	cancelShutdown()
	if shutdownErr != nil {
		logger.Error("Ordered shutdown did not finish within shutdown_timeout", "error", shutdownErr)
	}
	return classifyExit(agent.requestedExit(), runErr, shutdownErr).finish(logger, cfg.TerminationLogPath)
}

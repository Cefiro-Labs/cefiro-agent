package workloadperf

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metricbatch"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"
)

// NamespaceBudget bounds one Ceph namespace's sample (D6): the commands not
// sent by then are not sent, and their sources are read_failed.
const NamespaceBudget = 20 * time.Second

// errnoEOPNOTSUPP is Linux's EOPNOTSUPP: the manager's answer for a command
// of a module that is not enabled (lab trial T4).
const errnoEOPNOTSUPP = 95

// Source lends the sampler the collector's connections: the namespaces it can
// collect and a read through the connection it holds for one of them
// (services/ceph.WorkloadPerfSource). Read fails, without calling read, when
// the namespace has no usable connection.
type Source interface {
	Namespaces() []string
	Read(ctx context.Context, namespace string, read func(context.Context, cephcontract.CephReader) error) error
}

// Config is the sampler's settings. Enabled is AGENT_CEPH_WORKLOAD_PERF_ENABLED
// (D14); Interval, Budget and Now are the sampling period, a namespace's
// budget and the clock, defaulted when zero.
type Config struct {
	Enabled  bool
	Logger   *slog.Logger
	Interval time.Duration
	Budget   time.Duration
	Now      func() time.Time
}

// Sampler is the workload performance sampler, a telemetry producer.
type Sampler struct {
	source Source
	send   func(*pb.CommandResult) error
	cfg    Config
	logger *slog.Logger
	runner background.Runner
	// Only the run goroutine touches the per-namespace state.
	namespaces map[string]*nsState
}

// nsState is what the sampler keeps of one namespace between samples: the
// series it shipped (to mark them stale) and each source's last state (to log
// a change once).
type nsState struct {
	shipped map[string][]*pb.Label
	states  map[string]string
}

// New builds the sampler. send is the command stream's telemetry sender
// (commandstream.Service.SendTelemetry), which never waits.
func New(source Source, send func(*pb.CommandResult) error, cfg Config) *Sampler {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Interval <= 0 {
		cfg.Interval = wire.SampleInterval
	}
	if cfg.Budget <= 0 {
		cfg.Budget = NamespaceBudget
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Sampler{source: source, send: send, cfg: cfg, logger: cfg.Logger, namespaces: map[string]*nsState{}}
}

// Name is the component registry identity.
func (s *Sampler) Name() string { return "workload_perf_sampler" }

// Start admits one sampling owner; Start while it runs is a no-op.
func (s *Sampler) Start(ctx context.Context) error {
	err := s.runner.Start(ctx, func(ctx context.Context) error {
		background.Every(ctx, s.cfg.Interval, true, s.logger, "workloadperf", "sample", s.SampleOnce)
		return nil
	})
	if errors.Is(err, background.ErrAlreadyRunning) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("workload performance sampler: %w", err)
	}
	return nil
}

// Stop cancels the owner and waits within the caller's budget.
func (s *Sampler) Stop(ctx context.Context) error {
	if err := s.runner.Stop(ctx); err != nil {
		return fmt.Errorf("stop workload performance sampler: %w", err)
	}
	return nil
}

// SampleOnce samples every collectable namespace in turn and ships the series
// (criteria 1, 5 and 9). A namespace that is no longer collectable has its
// last series marked stale and is forgotten.
func (s *Sampler) SampleOnce(ctx context.Context) {
	namespaces := slices.Clone(s.source.Namespaces())
	slices.Sort(namespaces)
	namespaces = slices.Compact(namespaces)
	// Each namespace is dated when its read ends and shipped at once: a slow
	// namespace ahead of it must not age its sample past the API's freshness.
	for _, ns := range namespaces {
		if ctx.Err() != nil {
			break
		}
		s.ship(s.sampleNamespace(ctx, ns))
	}
	for ns, st := range s.namespaces {
		if !slices.Contains(namespaces, ns) {
			s.ship(staleMarkers(st.shipped, nil, s.cfg.Now().UnixMilli()))
			delete(s.namespaces, ns)
		}
	}
}

// ship streams one batch of series.
func (s *Sampler) ship(batch []*pb.TimeSeries) {
	if len(batch) == 0 {
		return
	}
	// Defensive only: the telemetry sender never fails (a full lane evicts its
	// oldest message), and a series of a dozen short labels always fits.
	if err := metricbatch.Send(batch, metricbatch.MaxSeries, s.send); err != nil {
		s.logger.Debug("failed to stream workload performance series", "error", err, "series", len(batch))
	}
}

// sampleNamespace reads both sources of one namespace within NamespaceBudget
// and returns its series and the stale markers of what it no longer ships. A
// namespace without a usable connection returns nothing and keeps its state.
func (s *Sampler) sampleNamespace(ctx context.Context, ns string) []*pb.TimeSeries {
	var samples map[string]sourceSample
	if !s.cfg.Enabled {
		samples = map[string]sourceSample{
			wire.SourceRBD:    {State: wire.StateDisabled},
			wire.SourceCephFS: {State: wire.StateDisabled},
		}
	} else {
		nsCtx, cancel := context.WithTimeout(ctx, s.cfg.Budget)
		defer cancel()
		err := s.source.Read(nsCtx, ns, func(ctx context.Context, r cephcontract.CephReader) error {
			samples = map[string]sourceSample{
				wire.SourceRBD:    readRBD(ctx, r),
				wire.SourceCephFS: readCephFS(ctx, r),
			}
			return nil
		})
		if err != nil || samples == nil {
			s.logger.Debug("workload performance sample skipped: no Ceph connection", "namespace", ns, "error", err)
			return nil
		}
	}
	tsMillis := s.cfg.Now().UnixMilli()
	st := s.namespaces[ns]
	if st == nil {
		st = &nsState{states: map[string]string{}}
		s.namespaces[ns] = st
	}
	s.logStateChanges(ns, st, samples)
	series := seriesOf(ns, samples, tsMillis)
	current := make(map[string]bool, len(series))
	shipped := make(map[string][]*pb.Label, len(series))
	for _, ts := range series {
		k := seriesKey(ts)
		current[k] = true
		shipped[k] = ts.Labels
	}
	out := append(series, staleMarkers(st.shipped, current, tsMillis)...)
	st.shipped = shipped
	return out
}

// logStateChanges logs a source whose state changed, once per change: Info
// when it became ok, Warn otherwise.
func (s *Sampler) logStateChanges(ns string, st *nsState, samples map[string]sourceSample) {
	for _, source := range wire.Sources {
		state := samples[source].State
		if st.states[source] == state {
			continue
		}
		st.states[source] = state
		if state == wire.StateOK || state == wire.StateDisabled {
			s.logger.Info("workload performance source", "namespace", ns, "source", source, "state", state)
			continue
		}
		s.logger.Warn("workload performance source unavailable", "namespace", ns, "source", source, "state", state)
	}
}

// readRBD reads the four sorted reports and ranks their union (criteria 1, 2
// and 6). It is ok only when all four were read.
func readRBD(ctx context.Context, r cephcontract.CephReader) sourceSample {
	var candidates []Consumer
	for _, sortBy := range rbdSorts {
		if ctx.Err() != nil {
			return sourceSample{State: wire.StateReadFailed}
		}
		out, err := r.RBDPerfImageStats(ctx, sortBy)
		if err != nil {
			return sourceSample{State: stateOf(err)}
		}
		consumers, err := parseRBDReport(out)
		if err != nil {
			return sourceSample{State: wire.StateUnsupportedOutput}
		}
		candidates = append(candidates, consumers...)
	}
	return sourceSample{State: wire.StateOK, Consumers: Rank(candidates)}
}

// readCephFS lists the filesystems, then, when there is one, reads the stats
// module's report and ranks its subvolumes (criteria 1, 3 and 6).
func readCephFS(ctx context.Context, r cephcontract.CephReader) sourceSample {
	if ctx.Err() != nil {
		return sourceSample{State: wire.StateReadFailed}
	}
	out, _, err := r.MonCommand(ctx, jsonCommand(fsListPrefix))
	if err != nil {
		return sourceSample{State: stateOf(err)}
	}
	filesystems, err := parseFilesystems(out)
	if err != nil {
		return sourceSample{State: wire.StateUnsupportedOutput}
	}
	if len(filesystems) == 0 {
		return sourceSample{State: wire.StateNoFilesystem}
	}
	if ctx.Err() != nil {
		return sourceSample{State: wire.StateReadFailed}
	}
	out, _, err = r.MonCommand(ctx, jsonCommand(fsPerfPrefix))
	if err != nil {
		return sourceSample{State: stateOf(err)}
	}
	filesystem := ""
	if len(filesystems) == 1 {
		filesystem = filesystems[0]
	}
	consumers, err := parseSubvolumeMetrics(out, filesystem)
	if err != nil {
		return sourceSample{State: wire.StateUnsupportedOutput}
	}
	return sourceSample{State: wire.StateOK, Consumers: Rank(consumers)}
}

// stateOf maps a failed command to its state by the error code alone (D9).
func stateOf(err error) string {
	switch {
	case cephcontract.HasErrno(err, errnoEOPNOTSUPP):
		return wire.StateModuleDisabled
	case cephcontract.HasErrno(err, cephcontract.ErrnoEACCES), cephcontract.HasErrno(err, cephcontract.ErrnoEPERM):
		return wire.StateNotPermitted
	}
	return wire.StateReadFailed
}

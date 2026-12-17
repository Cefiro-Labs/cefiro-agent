package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/reporting"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/typed/apiextensions/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

func buildTestAutoCollectorFromRM(t *testing.T, rm kube.ResourceObserver) *ceph.CephAutoCollector {
	t.Helper()
	logger := testLogger()
	mgr := ceph.NewCephConnManager(rm, logger)
	collector := ceph.NewCephStateCollector(mgr, rm, func(ceph.CephConnInfo) ceph.CephAdminClient { return nil }, ceph.NewSnapshotEpochs(), logger, time.Second)
	return ceph.NewCephAutoCollector(mgr, collector, logger, time.Minute, 8)
}

// Spec: agent-lifecycle.md criterion 3. The ceph phase stops the Ceph stack
// NewAgent builds in reverse start order: the change listener has returned
// before the collector it reads from starts stopping, and the connection
// manager stops last. The stack used to stop in a phase list of its own,
// beside the orchestrated groups.
func TestShutdownStopsCephListenerBeforeCollector(t *testing.T) {
	logs := &recordedLogs{}
	cfg, _, restCfg, typed := newAgentTestInputs(t)
	deps := cloneAgentDependencies(defaultAgentDependencies())
	// The Kubernetes API is the fixture's: no request leaves the process.
	deps.agentNewResourceManager = func(dynamic.Interface, kubernetes.Interface, apiextensionsv1.ApiextensionsV1Interface, kube.RESTMappingFunc, *slog.Logger) (*kube.ResourceManager, error) {
		return newFakeResourceManagerForCeph(t).(*kube.ResourceManager), nil
	}
	a, err := newAgentWithDependencies(cfg, logs.logger(), &fakeTokenManager{}, restCfg, typed, deps)
	require.NoError(t, err)
	require.NoError(t, a.cephStack.StartAll(context.Background()))
	require.NoError(t, a.Shutdown(context.Background()))

	require.Equal(t, []string{"ceph_change_listener", "ceph_auto_collector", "ceph_conn_manager"},
		logs.attr("component stopped", "name"), "the Ceph stack stops in reverse start order")
	messages := logs.messages()
	listenerReturned := slices.Index(messages, "Ceph resource change listener stopping")
	require.NotEqual(t, -1, listenerReturned, "the listener ran and was stopped")
	collectorStopping := -1
	for i, msg := range messages {
		if msg == "stopping component" && logs.recordAt(i, "name") == "ceph_auto_collector" {
			collectorStopping = i
			break
		}
	}
	require.NotEqual(t, -1, collectorStopping, "the collector was stopped")
	require.Less(t, listenerReturned, collectorStopping, "the listener returned before the collector started stopping")
}

// Spec: agent-lifecycle.md criterion 5. A Ceph change listener that does not
// return within its stop share stays owned by the Ceph group: the stop
// reports it, a later stop of the group waits for the same run instead of
// reporting it finished, and once it returned the group's stop succeeds.
// Here the listener is held in its stop log.
func TestCephListenerStopWaitsForOwnerAndKeepsDrainSignal(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	a := &Agent{config: minimalTestConfig(), errorHandler: testErrorHandler(t),
		logger: slog.New(holdingHandler{msg: "Ceph resource change listener stopping", release: release})}
	rm := newFakeResourceManagerForCeph(t)
	mgr := ceph.NewCephConnManager(rm, testLogger())
	stack := newCephStack(testLogger(), mgr, buildTestAutoCollectorFromRM(t, rm), a.runCephChangeListener)
	require.NoError(t, stack.StartAll(context.Background()))

	budget, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := stack.StopAll(budget)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "stop ceph_change_listener")

	again, cancelAgain := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelAgain()
	require.ErrorIs(t, stack.StopAll(again), context.DeadlineExceeded, "a later stop still waits for the listener")

	close(release)
	require.NoError(t, stack.StopAll(context.Background()), "once the listener returned, the group's stop succeeds")
}

// holdingHandler holds every log record whose message is msg until release
// closes; other records pass.
type holdingHandler struct {
	msg     string
	release <-chan struct{}
}

func (holdingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h holdingHandler) Handle(_ context.Context, record slog.Record) error {
	if record.Message == h.msg {
		<-h.release
	}
	return nil
}
func (h holdingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h holdingHandler) WithGroup(string) slog.Handler      { return h }

// Spec: agent-metrics.md Drop sites (reporting, not_running). The Ceph stack
// runs before the API dial, and the reporting service runs only once its
// stream was first up: a change the listener hands it before that is not a
// drop (the first up asks the collector to emit everything again), so it is
// not counted, and the listener goes on with the next one.
func TestCephListenerChangesBeforeReportingFirstRunsAreNotDrops(t *testing.T) {
	dropped := metrics.DropCounter(metrics.DropReporting, "not_running")
	before := testutil.ToFloat64(dropped)
	cfg := minimalTestConfig()
	reported := &recordedLogs{}
	a := newTestAgent(t)
	a.eventReportingService = unstartedReporting(t, cfg, reported)
	changes := make(chan ceph.CephResourceChange)
	done := runListener(context.Background(), a, changes)
	changes <- ceph.CephResourceChange{Namespace: "rook-ceph", Resource: "mon_dump", Payload: json.RawMessage(`{"mons":[]}`), Digest: "a"}
	changes <- ceph.CephResourceChange{Namespace: "rook-ceph", Resource: "osd_dump", Payload: json.RawMessage(`{"osds":[]}`), Digest: "b"}
	close(changes)
	<-done
	require.Equal(t, before, testutil.ToFloat64(dropped), "a change before reporting first runs is not a counted drop")
	require.Equal(t, []string{"mon_dump", "osd_dump"}, reported.attr(heldBeforeFirstRun, "resource"), "each change reached reporting")
	require.Empty(t, reported.attr(droppedByReporting, "resource"))
}

// recordedLogs keeps the message and the attributes of every log record.
type recordedLogs struct {
	mu      sync.Mutex
	records []recordedLog
}

type recordedLog struct {
	msg   string
	attrs map[string]string
}

func (r *recordedLogs) logger() *slog.Logger { return slog.New(recordingHandler{r}) }

// messages returns every record's message, in order.
func (r *recordedLogs) messages() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var msgs []string
	for _, rec := range r.records {
		msgs = append(msgs, rec.msg)
	}
	return msgs
}

// attr returns the attribute key of every record with message msg, in order.
func (r *recordedLogs) attr(msg, key string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var values []string
	for _, rec := range r.records {
		if rec.msg == msg {
			values = append(values, rec.attrs[key])
		}
	}
	return values
}

// count returns how many records have message msg.
func (r *recordedLogs) count(msg string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, rec := range r.records {
		if rec.msg == msg {
			n++
		}
	}
	return n
}

// recordAt returns the attribute key of record i.
func (r *recordedLogs) recordAt(i int, key string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.records[i].attrs[key]
}

type recordingHandler struct{ logs *recordedLogs }

func (recordingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h recordingHandler) Handle(_ context.Context, record slog.Record) error {
	attrs := map[string]string{}
	record.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value.String(); return true })
	h.logs.mu.Lock()
	h.logs.records = append(h.logs.records, recordedLog{msg: record.Message, attrs: attrs})
	h.logs.mu.Unlock()
	return nil
}
func (h recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h recordingHandler) WithGroup(string) slog.Handler      { return h }

// droppedByReporting is what an unstarted reporting service logs for each
// RADOS change it is handed: the listener's forwards, observable.
const droppedByReporting = "Dropping RADOS change: reporting service is not running"

// heldBeforeFirstRun is the reporting service's Debug line for a change that
// reaches it before its first run (not a drop: the first up re-requests it).
const heldBeforeFirstRun = "RADOS change before the reporting service first ran; the first up re-requests it"

// unstartedReporting is a reporting service that was never started, logging
// to logs.
func unstartedReporting(t *testing.T, cfg *config.Config, logs *recordedLogs) *reporting.Service {
	t.Helper()
	return reporting.NewService(
		logs.logger(), newFakeResourceManagerForCeph(t), nil, context.Background(),
		cfg, testErrorHandler(t), reporting.ServiceDependencies{Metrics: testMetricsCollector(t)},
	)
}

// runListener runs the change listener on changes until it returns, which
// done reports.
func runListener(ctx context.Context, a *Agent, changes <-chan ceph.CephResourceChange) (done <-chan struct{}) {
	finished := make(chan struct{})
	go func() { defer close(finished); a.runCephChangeListener(ctx, changes) }()
	return finished
}

// The listener ends when its context is cancelled, and when the collector
// closes its channel.
func TestRunCephChangeListener_StopsOnCancelOrClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &Agent{config: minimalTestConfig(), logger: testLogger(), errorHandler: testErrorHandler(t)}

		ctx, cancel := context.WithCancel(context.Background())
		done := runListener(ctx, a, make(chan ceph.CephResourceChange))
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("the listener stopped on its own")
		default:
		}
		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("the listener did not stop on cancel")
		}

		changes := make(chan ceph.CephResourceChange)
		done = runListener(context.Background(), a, changes)
		close(changes)
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("the listener did not stop when its channel closed")
		}
	})
}

// With debug_ceph_json the listener logs each change's payload, and it hands
// the change to the reporting service.
func TestRunCephChangeListener_debugJSON_and_reporting(t *testing.T) {
	cfg := minimalTestConfig()
	cfg.DebugCephJSON = true
	reported := &recordedLogs{}
	svc := unstartedReporting(t, cfg, reported)
	synctest.Test(t, func(t *testing.T) {
		logs := &recordedLogs{}
		a := &Agent{config: cfg, logger: logs.logger(), errorHandler: testErrorHandler(t), eventReportingService: svc}
		changes := make(chan ceph.CephResourceChange)
		ctx, cancel := context.WithCancel(context.Background())
		done := runListener(ctx, a, changes)

		changes <- ceph.CephResourceChange{
			Namespace: "rook-ceph", Resource: "mon_dump",
			Payload: json.RawMessage(`{"mons":[]}`), Digest: "digest123456",
		}
		synctest.Wait()
		assert.Equal(t, []string{`{"mons":[]}`}, logs.attr("Ceph change payload", "json"))
		assert.Equal(t, []string{"mon_dump"}, reported.attr(heldBeforeFirstRun, "resource"))
		cancel()
		<-done
	})
}

// Without debug_ceph_json the listener logs no payload, only the change's
// size and digest prefix.
func TestRunCephChangeListener_NoPayloadLoggedWithoutDebugFlag(t *testing.T) {
	cfg := minimalTestConfig()
	cfg.DebugCephJSON = false
	svc := unstartedReporting(t, cfg, &recordedLogs{})
	synctest.Test(t, func(t *testing.T) {
		logs := &recordedLogs{}
		a := &Agent{config: cfg, logger: logs.logger(), errorHandler: testErrorHandler(t), eventReportingService: svc}
		changes := make(chan ceph.CephResourceChange)
		ctx, cancel := context.WithCancel(context.Background())
		done := runListener(ctx, a, changes)
		changes <- ceph.CephResourceChange{Namespace: "rook-ceph", Resource: "mon_dump", Payload: json.RawMessage(`{"mons":[]}`), Digest: "digest123456"}
		synctest.Wait()
		assert.Equal(t, 1, logs.count("Ceph resource change detected"), "the change was handled")
		assert.Zero(t, logs.count("Ceph change payload"), "the payload is logged only with debug_ceph_json")
		cancel()
		<-done
	})
}

// The listener does not parse dump payloads: it forwards them and the
// reporting converters decode them. Malformed JSON passes through without
// disturbing the loop, so a valid change that follows still reaches
// reporting (the unbuffered send would deadlock the bubble otherwise).
func TestRunCephChangeListener_MalformedPayloadsDoNotStopTheLoop(t *testing.T) {
	cfg := minimalTestConfig()
	reported := &recordedLogs{}
	svc := unstartedReporting(t, cfg, reported)
	synctest.Test(t, func(t *testing.T) {
		a := &Agent{config: cfg, logger: testLogger(), errorHandler: testErrorHandler(t), eventReportingService: svc}
		changes := make(chan ceph.CephResourceChange)
		ctx, cancel := context.WithCancel(context.Background())
		done := runListener(ctx, a, changes)

		changes <- ceph.CephResourceChange{Namespace: "rook-ceph", Resource: "mgr_dump", Payload: json.RawMessage(`{bad`), Digest: "x"}
		changes <- ceph.CephResourceChange{Namespace: "rook-ceph", Resource: "osd_dump", Payload: json.RawMessage(`{bad`), Digest: "y"}
		changes <- ceph.CephResourceChange{Namespace: "rook-ceph", Resource: "mon_dump",
			Payload: json.RawMessage(`{"mons":[{"name":"a","rank":0}],"quorum":[0]}`), Digest: "abcdef1234567890"}
		synctest.Wait()
		assert.Equal(t, []string{"mgr_dump", "osd_dump", "mon_dump"}, reported.attr(heldBeforeFirstRun, "resource"))
		cancel()
		<-done
	})
}

package metrics

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func newLifecycleCollector(t *testing.T) (*Collector, prometheus.Gatherer) {
	t.Helper()
	reg := prometheus.NewRegistry()
	c, err := NewCollector(reg)
	if err != nil {
		t.Fatal(err)
	}
	return c, reg
}

func readLifecycleMetrics(t *testing.T, g prometheus.Gatherer) map[string]*dto.MetricFamily {
	t.Helper()
	families, err := g.Gather()
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]*dto.MetricFamily)
	for _, f := range families {
		result[f.GetName()] = f
	}
	return result
}

// labelValue is the value of the named label of one series.
func labelValue(m *dto.Metric, name string) string {
	for _, l := range m.GetLabel() {
		if l.GetName() == name {
			return l.GetValue()
		}
	}
	return ""
}

func TestCephNamespaceMetricsRetainOnlyCurrentReadings(t *testing.T) {
	c, g := newLifecycleCollector(t)
	ctx := context.Background()
	for _, ns := range []string{"live", "gone"} {
		c.RecordCephConnectivityStatus(ctx, ns, true)
		c.RecordCephLastUpdate(ctx, ns, 123)
		c.RecordCephConnInfoUpdate(ctx, ns)
	}
	// A namespace can disappear before a collect first reads its connectivity.
	c.RecordCephLastUpdate(ctx, "gone-before-first-check", 456)
	c.RecordConnectionMonitorServiceState(ctx, "command_stream", true)
	c.RecordConnectionMonitorFailureCount(ctx, "command_stream", 3)
	readLifecycleMetrics(t, g) // publish previous namespace series first
	c.RetainCephNamespaces([]string{"live"})
	got := readLifecycleMetrics(t, g)
	assertCurrentNamespaceMetrics(t, got)
	assertHistoricalMetrics(t, got)
	c.RetainCephNamespaces(nil)
	got = readLifecycleMetrics(t, g)
	for _, name := range []string{"cefiro_storage_agent_ceph_connectivity_up", "cefiro_storage_agent_ceph_conninfo_last_update_timestamp_seconds"} {
		if _, ok := got[name]; ok {
			t.Errorf("%s is still exported after all namespaces disappeared", name)
		}
	}
	// A namespace that reappears begins with fresh state.
	c.RecordCephConnectivityStatus(ctx, "gone", false)
	c.RecordCephLastUpdate(ctx, "gone", 789)
	c.RetainCephNamespaces([]string{"gone"})
	got = readLifecycleMetrics(t, g)
	status := got["cefiro_storage_agent_ceph_connectivity_up"].GetMetric()
	stamp := got["cefiro_storage_agent_ceph_conninfo_last_update_timestamp_seconds"].GetMetric()
	if len(status) != 1 || status[0].GetGauge().GetValue() != 0 || len(stamp) != 1 || stamp[0].GetGauge().GetValue() != 789 {
		t.Fatalf("recreated namespace inherited old metrics: status=%+v timestamp=%+v", status, stamp)
	}
}

func assertCurrentNamespaceMetrics(t *testing.T, got map[string]*dto.MetricFamily) {
	t.Helper()
	for _, name := range []string{"cefiro_storage_agent_ceph_connectivity_up", "cefiro_storage_agent_ceph_conninfo_last_update_timestamp_seconds"} {
		series := got[name].GetMetric()
		if len(series) != 1 {
			t.Fatalf("%s has %d series after pruning, want 1", name, len(series))
		}
		if namespace := labelValue(series[0], "namespace"); namespace != "live" {
			t.Errorf("%s still exports namespace %q", name, namespace)
		}
	}
}

func assertHistoricalMetrics(t *testing.T, got map[string]*dto.MetricFamily) {
	t.Helper()
	if counts := got["cefiro_storage_agent_ceph_conninfo_updates_total"].GetMetric(); len(counts) != 2 {
		t.Errorf("namespace pruning changed historical events: %+v", counts)
	}
	for _, name := range []string{"cefiro_storage_agent_connection_service_up", "cefiro_storage_agent_connection_service_consecutive_failures"} {
		if len(got[name].GetMetric()) != 1 {
			t.Errorf("namespace pruning changed fixed gauge %s", name)
		}
	}
}

func TestCephWatcherBalancesExpireAfterLastOwnerStops(t *testing.T) {
	c, g := newLifecycleCollector(t)
	ctx := context.Background()
	c.RecordCephWatcherActive(ctx, "ns", "secret", 1)
	c.RecordCephWatcherActive(ctx, "ns", "secret", 1) // overlapping generation
	c.RecordCephWatcherActive(ctx, "ns", "pod", 1)
	c.RecordCephWatcherActive(ctx, "ns", "secret", -1)
	c.RetainCephNamespaces(nil) // still-active owners retain their true balance
	got := readLifecycleMetrics(t, g)
	series := got["cefiro_storage_agent_ceph_watchers_active"].GetMetric()
	if len(series) != 2 {
		t.Fatalf("expected two watcher balances: %+v", series)
	}
	for _, p := range series {
		if p.GetGauge().GetValue() != 1 {
			t.Errorf("one surviving owner must count as 1: %+v", p)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	c.RecordCephWatcherActive(cancelled, "ns", "secret", -1)
	c.RecordCephWatcherActive(cancelled, "ns", "pod", -1)
	got = readLifecycleMetrics(t, g)
	if _, present := got["cefiro_storage_agent_ceph_watchers_active"]; present {
		t.Fatal("zero watcher balances must disappear from subsequent collections")
	}
	c.RecordCephWatcherActive(cancelled, "ns", "secret", -1)
	c.RecordCephWatcherActive(ctx, "ns", "secret", 1)
	got = readLifecycleMetrics(t, g)
	series = got["cefiro_storage_agent_ceph_watchers_active"].GetMetric()
	if len(series) != 1 || series[0].GetGauge().GetValue() != 1 {
		t.Fatalf("late teardown created a negative or stale watcher balance: %+v", series)
	}
}

func TestNamespaceChurnDoesNotRetainHistoricalGaugeLabels(t *testing.T) {
	c, g := newLifecycleCollector(t)
	ctx := context.Background()
	for i := range 500 {
		ns := fmt.Sprintf("disposable-%d", i)
		c.RecordCephConnectivityStatus(ctx, ns, true)
		c.RecordCephLastUpdate(ctx, ns, float64(i))
		c.RecordCephWatcherActive(ctx, ns, "pod", 1)
		c.RecordCephWatcherActive(ctx, ns, "pod", -1)
		c.RetainCephNamespaces(nil)
	}
	got := readLifecycleMetrics(t, g)
	for _, name := range []string{"cefiro_storage_agent_ceph_connectivity_up", "cefiro_storage_agent_ceph_conninfo_last_update_timestamp_seconds", "cefiro_storage_agent_ceph_watchers_active"} {
		if _, present := got[name]; present {
			t.Errorf("namespace churn left a current-state series: %s", name)
		}
	}
	if c.cephConnectivity.vals != nil || c.cephLastUpdate.vals != nil || c.cephWatchers.vals != nil {
		t.Fatal("empty namespace state should release its maps after churn")
	}
}

func TestNamespaceMetricsReconcileWhileRecordingAndCollecting(t *testing.T) {
	c, g := newLifecycleCollector(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for range 100 {
			c.RecordCephConnectivityStatus(ctx, "ns", true)
			c.RecordCephLastUpdate(ctx, "ns", 123)
			c.RecordCephWatcherActive(ctx, "ns", "pod", 1)
			c.RecordCephWatcherActive(ctx, "ns", "pod", -1)
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			c.RetainCephNamespaces(nil)
		}
	}()
	go func() {
		defer wg.Done()
		for range 100 {
			if _, err := g.Gather(); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	wg.Wait()
	c.RetainCephNamespaces(nil)
	if got := readLifecycleMetrics(t, g); len(got) != 0 {
		t.Fatalf("final reconciliation retained stale metrics: %+v", got)
	}
}

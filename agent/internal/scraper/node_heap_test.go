package scraper

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kubelet"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/scrapeconfig"

	"github.com/prometheus/client_golang/prometheus"
	commonconfig "github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery/targetgroup"
	"github.com/prometheus/prometheus/scrape"
)

// denseNode is a synthetic kubelet with pods×containers containers, the
// first rookPods of them Rook OSDs. cadvisor is its /metrics/cadvisor body
// (about 100 series per container, with cadvisor's id, image and name
// labels) and resource its /metrics/resource body for the same containers.
func denseNode(pods, containers, rookPods int) (cadvisor, resource string) {
	families := []string{
		"container_cpu_usage_seconds_total", "container_memory_working_set_bytes",
		"container_cpu_system_seconds_total", "container_cpu_user_seconds_total",
		"container_cpu_cfs_periods_total", "container_cpu_cfs_throttled_periods_total",
		"container_memory_cache", "container_memory_rss", "container_memory_swap",
		"container_memory_usage_bytes", "container_memory_max_usage_bytes",
		"container_memory_mapped_file", "container_spec_memory_limit_bytes",
		"container_spec_cpu_shares", "container_threads", "container_processes",
		"container_last_seen", "container_start_time_seconds",
	}
	var c, r strings.Builder
	r.WriteString("# TYPE container_cpu_usage_seconds_total counter\n# TYPE container_memory_working_set_bytes gauge\n")
	for p := range pods {
		pod := fmt.Sprintf("customer-app-%d-6f9c8d7b5-x%04d", p, p)
		if p < rookPods {
			pod = fmt.Sprintf("rook-ceph-osd-%d-7d9f8b6c5d-x%04d", p, p)
		}
		for ci := range containers {
			ctr := fmt.Sprintf("c%d", ci)
			id := fmt.Sprintf("%064x", p*containers+ci)
			for s := range 100 {
				name := families[s%len(families)]
				device := ""
				if s >= len(families) {
					// cadvisor's per-device and per-state series
					name = fmt.Sprintf("container_fs_reads_bytes_total_%d", s)
					device = fmt.Sprintf(`device="/dev/sd%c",`, 'a'+s%8)
				}
				fmt.Fprintf(&c, "%s{container=%q,%sid=\"/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod%d.slice/cri-containerd-%s.scope\",image=\"quay.io/ceph/ceph:v19.2.3\",name=%q,namespace=\"rook-ceph\",pod=%q} %d\n",
					name, ctr, device, p, id, id, pod, s)
			}
			for _, name := range []string{"container_cpu_usage_seconds_total", "container_memory_working_set_bytes", "container_start_time_seconds"} {
				fmt.Fprintf(&r, "%s{container=%q,namespace=\"rook-ceph\",pod=%q} 1\n", name, ctr, pod)
			}
		}
		for _, name := range []string{"pod_cpu_usage_seconds_total", "pod_memory_working_set_bytes"} {
			fmt.Fprintf(&r, "%s{namespace=\"rook-ceph\",pod=%q} 1\n", name, pod)
		}
	}
	r.WriteString("node_cpu_usage_seconds_total 1\nnode_memory_working_set_bytes 1\nresource_scrape_error 0\n")
	return c.String(), r.String()
}

// Kubelet spec criterion 45 and Limits: Prometheus caches, per target, every
// series a scrape's metric relabelling drops (scrapeCache.droppedSeries) until
// it leaves the endpoint, which cadvisor series never do. The API's node job
// runs here as the scraper runs it, through the real scrape manager and
// GrpcStorage, against a kubelet with about 30,000 cadvisor series. After two
// scrape rounds the heap it retains stays under 4 MiB; scraping
// /metrics/cadvisor instead retains about one cadvisor body (over 10 MiB here).
func TestNodeJobHeapStaysBoundedOnADenseNode(t *testing.T) {
	if testing.Short() {
		t.Skip("runs the scrape manager for a few seconds")
	}
	cadvisor, resource := denseNode(150, 2, 30)

	cfg, err := promconfig.Load(scrapeconfig.DefaultYAML, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	NormalizePushedConfig(cfg)
	var job *promconfig.ScrapeConfig
	var path string
	for _, sc := range cfg.ScrapeConfigs {
		node := false
		for _, rc := range sc.RelabelConfigs {
			if rc.TargetLabel == "cefiro_type" && rc.Replacement == "node" {
				node = true
			}
		}
		for _, rc := range sc.RelabelConfigs {
			if p, ok := kubelet.ProxyPathTarget(rc.Replacement); ok && node && rc.TargetLabel == "__metrics_path__" {
				job, path = sc, p
			}
		}
	}
	if job == nil {
		t.Fatal("no cefiro_type=node kubelet job in DefaultYAML")
	}

	// The kubelet: serves both endpoints, and holds the third scrape of the
	// job's path until the heap is measured, so no body is in flight then.
	var mu sync.Mutex
	scrapes := 0
	measured, third := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := map[string]string{"/metrics/cadvisor": cadvisor, "/metrics/resource": resource}[r.URL.Path]
		if body == "" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Path == path {
			mu.Lock()
			scrapes++
			n := scrapes
			mu.Unlock()
			if n == 3 {
				close(third)
				<-measured
			}
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()
	defer func() {
		select {
		case <-measured:
		default:
			close(measured)
		}
	}()
	u, _ := url.Parse(srv.URL)

	// The node job's own path and metric relabelling, aimed at this kubelet:
	// the API-server proxy rewrite and the credentials have no part in what
	// the scrape caches.
	job.RelabelConfigs = nil
	job.MetricsPath = path
	job.Scheme = "http"
	job.HTTPClientConfig = commonconfig.HTTPClientConfig{}
	job.ScrapeInterval = model.Duration(time.Second)
	job.ScrapeTimeout = model.Duration(time.Second)
	cfg.ScrapeConfigs = []*promconfig.ScrapeConfig{job}

	logger := slog.New(slog.DiscardHandler)
	store := startedStorage(logger)
	defer store.Stop()
	store.SetResultSender(func(*pb.CommandResult) error { return nil })
	sm, err := scrape.NewManager(&scrape.Options{DiscoveryReloadInterval: model.Duration(50 * time.Millisecond)}, logger, nil, store, nil, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	defer sm.Stop()
	if err := sm.ApplyConfig(cfg); err != nil {
		t.Fatal(err)
	}

	heap := func() int64 {
		runtime.GC()
		runtime.GC() // a second cycle frees the sync.Pool victims (scrape buffers)
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return int64(ms.HeapAlloc)
	}
	before := heap()
	tsets := make(chan map[string][]*targetgroup.Group, 1)
	tsets <- map[string][]*targetgroup.Group{job.JobName: {{
		Source:  "dense-node",
		Targets: []model.LabelSet{{model.AddressLabel: model.LabelValue(u.Host)}},
	}}}
	go func() { _ = sm.Run(tsets) }()

	select {
	case <-third:
	case <-time.After(20 * time.Second):
		t.Fatal("the scrape manager did not scrape the node three times")
	}
	retained := heap() - before
	close(measured)
	t.Logf("path=%s cadvisor=%d bytes resource=%d bytes retained=%.1f MiB", path, len(cadvisor), len(resource), float64(retained)/(1<<20))
	if retained > 4<<20 {
		t.Errorf("the node job retains %.1f MiB after two scrapes of %s, want under 4 MiB", float64(retained)/(1<<20), path)
	}
}

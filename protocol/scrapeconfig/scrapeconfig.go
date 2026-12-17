// Package scrapeconfig holds the Prometheus scrape configuration the API pushes
// to agents to activate metrics collection. It lives in api/pkg (not internal)
// so the agent module can validate it against its own Prometheus config parser.
package scrapeconfig

import (
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// DefaultYAML is the scrape configuration pushed to every agent once its streams
// are ready. The agent runs it through its in-cluster Prometheus scrape manager
// (GrpcStorage appender → ScrapedMetrics over gRPC).
//
// Scope is deliberately narrow: only Ceph components that actually expose
// Prometheus metrics are scraped, each by a dedicated job keyed on a stable label
// or port. There is NO generic annotation (prometheus.io/scrape) or named-
// "*metrics*"-port tier — a customer workload that carries the annotation or a
// metrics port is NOT scraped.
//
// The jobs:
//   - ceph-mgr: the mgr prometheus module, which always listens on :9283 (Rook or
//     not). Cluster-summary + per-pool metrics. Tagged cefiro_type=ceph-cluster.
//   - rook-ceph-exporter: the per-daemon perf-counter exporter (:9926). Its series
//     back the "daemon" metric source (per-OSD/MDS/mon perfcounters, per-filesystem,
//     per-pool). Tagged cefiro_type=pod — the API queries filter on that value, so
//     do not change it without updating api/internal/handlers/http/ceph/*_metrics.go.
//   - kubelet-volume-stats: per-PVC capacity/used from the kubelet's /metrics.
//     Tagged cefiro_type=volume. Covers PVC-backed mon/mgr stores (Rook names the
//     PVC after the daemon, e.g. rook-ceph-mon-a) — the fs that raises MON_DISK_LOW.
//   - node-resource: from the kubelet's /metrics/resource endpoint, tagged
//     cefiro_type=node. Keeps container_memory_working_set_bytes +
//     container_cpu_usage_seconds_total for rook-ceph-* and ceph-csi pods —
//     per-daemon memory/CPU, drawn against the configured requests/limits on
//     the Monitoring tabs; the mgr keeps no disk store, so memory (OOMKill) is
//     its analog of MON_DISK_LOW, and this also catches mon RSS creep under
//     quorum churn. Not /metrics/cadvisor (TestDefaultConfigHasNoCadvisorJob):
//     Prometheus caches, per target, every series its metric relabelling
//     drops, so a job keeping two cadvisor families held almost the whole
//     cadvisor body of every node in the agent's heap (over 16 MB on a dense
//     node). Node root-fs usage, where hostPath (dataDirHostPath) mon/mgr
//     stores live, comes from the agent's node filesystem collector
//     (cefiro_node_fs_*), not from a scrape.
//   - agent-self: the agent's own metrics port (the container port the chart
//     names "metrics", :9090 by default), tagged cefiro_type=agent. Six series
//     only (data drops, queue depth, send/heartbeat failures, connection state
//     changes, goroutines) — enough to tell "shipping nothing because there is
//     nothing" from "shipping nothing because the pipeline is broken". Names
//     are docs/specs/agent-metrics.md's, plus the pre-rename names older
//     agents still emit.
//
// Kubelet access contract (kubelet-volume-stats, node-resource): both jobs are
// written in the API-server-proxy form (__address__ kubernetes.default.svc:443,
// __metrics_path__ /api/v1/nodes/$1/proxy/metrics[/resource]) on purpose. It is
// the only form older agents understand, and they scrape it as-is, which needs
// "get nodes/proxy" RBAC. Newer agents rewrite these jobs before loading them
// (agent/internal/kubelet RewriteScrapeConfig, which recognizes them by that
// exact path template) to direct kubelet access (node:10250, authorized by
// nodes/metrics; the agent's node-fs collector reads /stats/summary under
// nodes/stats), and in auto mode fall back to the proxy form per node whose
// direct access fails. Keep the template byte-for-byte (TestKubeletProxyPathContract):
// changing it silently disables that rewrite. Note that "get nodes/proxy" also
// authorizes kubelet exec/attach/port-forward on every node, which is why new
// agents avoid it wherever direct access works. Both jobs set instance to the
// node name: left to default, it is the address, which differs between the
// direct and the proxy form, so an auto-mode switch would rename every series
// of the node (agent TestKubeletTargetIdentityIndependentOfMode).
//
// NOT scraped (validated against a live v1.20 cluster, 2026-07-03): the ceph-csi
// pods (ceph-csi-operator layout: app=<driver>.csi.ceph.com-{ctrl,node}plugin)
// declare no metrics port and there is no CSI metrics Service — CSI Prometheus
// metrics are off by default. Likewise the rook-ceph-operator pod exposes no port
// and no metrics unless operator monitoring is enabled. If you turn either on,
// re-add a dedicated job here scoped to that pod's real label + port (model it on
// rook-ceph-exporter below), and add a cefiro_type consumer on the API side.
//
// Every job sets follow_redirects: false. Prometheus' default is to follow: for
// the credentialed kubelet jobs its authorization round tripper would attach
// the service-account token to the redirected request, whatever host it names,
// and any job would be sent to whatever host a target redirects to. Newer
// agents refuse a job that sets it to true and run an omitted one as false
// (TestDefaultYAMLCredentialedJobsDoNotFollowRedirects,
// TestDefaultYAMLBoundsEveryJobAndNeverFollowsRedirects). The global
// body_size_limit and sample_limit bound every scrape (Prometheus' default is
// unlimited); newer agents fill them when omitted and refuse larger values, so
// raising them here needs the agent's bounds raised first.
//
// Every series is tagged with the source resource's identity so metrics from
// different clusters/components never collide:
//   - cefiro_type: ceph-cluster / pod / volume / node / agent.
//   - cefiro_namespace: the resource's Kubernetes namespace.
//   - cefiro_name: resource name (Rook cluster name when present, else the
//     pod name).
//
// All cefiro_-prefixed to avoid clobbering the exporters' own labels
// (e.g. the Ceph exporter already uses `name`, `pool`).
//
// ponytail: dedicated per-component jobs, no generic auto-discovery — a new
// component needs a new job. That's the intended trade for not ingesting arbitrary
// customer telemetry. Richer per-target control (if you outgrow this) is
// Prometheus-Operator ServiceMonitors/PodMonitors, not more relabel rules here.
//
// Namespaces: every job that discovers pods or endpoints names the namespaces
// it may discover in (agents refuse a job that would discover across the
// whole cluster). The two Ceph jobs discover only in the namespaces of the
// CephClusters the API has stored for the agent (ForNamespaces): their series
// feed the RBD volume panels and the alert evaluator, so any pod elsewhere
// answering on :9283 or labelled app=rook-ceph-exporter would otherwise inject
// Ceph series under the cluster's identity. With no stored CephCluster the
// two jobs are left out. agent-self discovers only in the agent's own
// namespace (own_namespace).
//
// Selectors: Prometheus' Kubernetes discovery caches every object its
// informers list, in full, and two jobs never share an informer. Each Ceph
// job therefore names the Rook label of the objects it scrapes for every
// informer its role builds (TestRookJobsDiscoverOnlyScrapedPods); otherwise
// the agent would hold every pod of the CephCluster namespaces twice (about
// 100 MB per copy on a 1000-OSD cluster). Every agent version accepts them.
var DefaultYAML = ForNamespaces([]string{DefaultRookNamespace})

// DefaultRookNamespace is Rook's default CephCluster namespace; DefaultYAML
// scopes the Ceph jobs to it.
const DefaultRookNamespace = "rook-ceph"

// rookNamespacesPlaceholder is replaced by the quoted namespace list.
const rookNamespacesPlaceholder = "@ROOK_NAMESPACES@"

// ForNamespaces returns the scrape configuration for an agent whose
// CephClusters live in namespaces. Names that are not DNS-1123 labels are
// skipped; the rest are deduplicated and sorted, so the same set always
// yields the same document. An empty set leaves the Ceph jobs out: Prometheus
// reads an empty namespace list as every namespace.
func ForNamespaces(namespaces []string) string {
	names := make([]string, 0, len(namespaces))
	seen := map[string]bool{}
	for _, ns := range namespaces {
		if seen[ns] || !dnsLabel.MatchString(ns) {
			continue
		}
		seen[ns] = true
		names = append(names, ns)
	}
	if len(names) == 0 {
		return configHeader + kubeletAndAgentJobs
	}
	sort.Strings(names)
	quoted := make([]string, len(names))
	for i, ns := range names {
		quoted[i] = strconv.Quote(ns)
	}
	return configHeader + strings.ReplaceAll(rookJobs, rookNamespacesPlaceholder, strings.Join(quoted, ", ")) + kubeletAndAgentJobs
}

// dnsLabel is a Kubernetes namespace name (RFC 1123 label).
var dnsLabel = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

const configHeader = `global:
  scrape_interval: 30s
  scrape_timeout: 10s
  # Prometheus reads a scrape body and its samples without limit by default, so
  # one target answering with a gzip bomb would exhaust the agent's memory.
  # Newer agents enforce these bounds themselves and refuse larger ones.
  body_size_limit: 16MiB
  sample_limit: 100000
scrape_configs:
`

const rookJobs = `  - job_name: ceph-mgr
    # Every job: a redirect could send the scrape to any host.
    follow_redirects: false
    kubernetes_sd_configs:
      - role: endpoints
        # Only the CephCluster namespaces: elsewhere any :9283 endpoint would
        # be read as the cluster's Ceph series.
        namespaces:
          names: [` + rookNamespacesPlaceholder + `]
        # Each informer caches every object it lists, in full: without these
        # the agent would hold every pod of the namespaces. Rook labels the
        # mgr pods and the rook-ceph-mgr Service (whose labels the Endpoints
        # carry) app=rook-ceph-mgr. The keep rule below still picks :9283.
        selectors:
          - role: pod
            label: app=rook-ceph-mgr
          - role: endpoints
            label: app=rook-ceph-mgr
          - role: service
            label: app=rook-ceph-mgr
    relabel_configs:
      - source_labels: [__address__]
        regex: .*:9283
        action: keep
      - target_label: cefiro_type
        replacement: ceph-cluster
      - source_labels: [__meta_kubernetes_namespace]
        target_label: cefiro_namespace
      - source_labels: [__meta_kubernetes_pod_name]
        target_label: cefiro_name
      - source_labels: [__meta_kubernetes_pod_label_rook_cluster]
        regex: (.+)
        target_label: cefiro_name
        replacement: $1
  - job_name: rook-ceph-exporter
    # CephFS subvolume gauges expire after a 30s idle window by default.
    scrape_interval: 15s
    follow_redirects: false
    kubernetes_sd_configs:
      - role: pod
        namespaces:
          names: [` + rookNamespacesPlaceholder + `]
        # Cache only the exporter pods, not every pod of the namespaces.
        selectors:
          - role: pod
            label: app=rook-ceph-exporter
    relabel_configs:
      - source_labels: [__meta_kubernetes_pod_label_app]
        regex: rook-ceph-exporter
        action: keep
      # The exporter's container port is named "http-metrics" (9926 unless
      # spec.monitoring.exporter.port overrides it). Keeping that port's target
      # keeps the address discovery built, bracketed for IPv6, and drops the
      # pod's other ports. Verified live on v1.20 (2026-07-03).
      - source_labels: [__meta_kubernetes_pod_container_port_name]
        regex: http-metrics
        action: keep
      - target_label: cefiro_type
        replacement: pod
      - source_labels: [__meta_kubernetes_namespace]
        target_label: cefiro_namespace
      - source_labels: [__meta_kubernetes_pod_name]
        target_label: cefiro_name
`

const kubeletAndAgentJobs = `  # Kubelet volume stats: per-PVC capacity/used/available + inode usage, labeled
  # by persistentvolumeclaim + namespace (the PVC's own labels). Universal — works
  # for both RBD and CephFS volumes, no Ceph mgr change. Written in the API-server
  # proxy form older agents scrape as-is (needs get nodes/proxy RBAC, which also
  # authorizes kubelet exec); newer agents rewrite it to direct kubelet access
  # (nodes/metrics) with a per-node proxy fallback. Keep the __metrics_path__
  # template exact: it is how the agent recognizes this job. metric_relabel keeps
  # only the volume-stats series so we don't ingest the kubelet's full (large)
  # metric surface.
  - job_name: kubelet-volume-stats
    scheme: https
    kubernetes_sd_configs:
      - role: node
    bearer_token_file: /var/run/secrets/kubernetes.io/serviceaccount/token
    # The kubelet is a verified endpoint the cluster runs: it gets the agent's
    # 64 MiB kubelet cap rather than the 16 MiB discovered-target bound.
    body_size_limit: 64MiB
    # Prometheus would re-send the token to wherever a redirect points; agents
    # refuse a credentialed job that follows redirects.
    follow_redirects: false
    # kubernetes.default.svc's serving cert is signed by the cluster CA mounted
    # in every service account — verify it instead of skipping verification.
    tls_config:
      ca_file: /var/run/secrets/kubernetes.io/serviceaccount/ca.crt
    relabel_configs:
      - target_label: __address__
        replacement: kubernetes.default.svc:443
      - source_labels: [__meta_kubernetes_node_name]
        regex: (.+)
        target_label: __metrics_path__
        replacement: /api/v1/nodes/$1/proxy/metrics
      - target_label: cefiro_type
        replacement: volume
      - source_labels: [__meta_kubernetes_node_name]
        target_label: cefiro_name
      # instance is the node, not the address: direct access (node IP:10250)
      # and the API-server proxy (kubernetes.default.svc:443) then give a
      # node's series one identity, and an auto-mode switch renames nothing.
      - source_labels: [__meta_kubernetes_node_name]
        target_label: instance
    metric_relabel_configs:
      - source_labels: [__name__]
        regex: kubelet_volume_stats_.*
        action: keep
  # Kubelet resource metrics: per-daemon memory + CPU. Same kubelet access
  # contract as kubelet-volume-stats (proxy form here, direct nodes/metrics access
  # after the agent's rewrite, exact path template). Memory (working set) is the
  # mgr's failure analog: it keeps no disk store, so OOMKill is what takes it down.
  #
  # /metrics/resource carries a few series per container (no per-device, per-state
  # or per-interface fan-out). Prometheus keeps every series metric_relabel drops in
  # a per-target cache, so reading /metrics/cadvisor to keep two of its families
  # held almost the whole cadvisor body of every node. The keep pins memory/CPU to
  # rook-ceph-* and Ceph-CSI pods (the Monitoring tabs plot both against the
  # configured requests/limits). Node root-fs comes from the agent's node
  # filesystem collector.
  - job_name: node-resource
    scheme: https
    kubernetes_sd_configs:
      - role: node
    bearer_token_file: /var/run/secrets/kubernetes.io/serviceaccount/token
    # The kubelet is a verified endpoint the cluster runs: it gets the agent's
    # 64 MiB kubelet cap rather than the 16 MiB discovered-target bound.
    body_size_limit: 64MiB
    # Prometheus would re-send the token to wherever a redirect points; agents
    # refuse a credentialed job that follows redirects.
    follow_redirects: false
    # kubernetes.default.svc's serving cert is signed by the cluster CA mounted
    # in every service account — verify it instead of skipping verification.
    tls_config:
      ca_file: /var/run/secrets/kubernetes.io/serviceaccount/ca.crt
    relabel_configs:
      - target_label: __address__
        replacement: kubernetes.default.svc:443
      - source_labels: [__meta_kubernetes_node_name]
        regex: (.+)
        target_label: __metrics_path__
        replacement: /api/v1/nodes/$1/proxy/metrics/resource
      - target_label: cefiro_type
        replacement: node
      - source_labels: [__meta_kubernetes_node_name]
        target_label: cefiro_name
      # instance is the node, not the address (see kubelet-volume-stats).
      - source_labels: [__meta_kubernetes_node_name]
        target_label: instance
    metric_relabel_configs:
      # rook-ceph-* (daemons and operator), the CSI operator, and the CSI plugin
      # pods, named "<driver>.csi.ceph.com-(ctrlplugin|nodeplugin)-…" (the CSI
      # operator Monitoring tab).
      - source_labels: [__name__, pod]
        regex: (container_memory_working_set_bytes|container_cpu_usage_seconds_total);(rook-ceph-|ceph-csi-controller-manager-|.*\.csi\.ceph\.com-).*
        action: keep
  # agent-self: the agent scrapes its own metrics port so the telemetry pipeline
  # reports on itself. Without this job the drop counter — the ONLY signal
  # that drop-oldest is discarding discovered changes — is incremented
  # in-process and read by nobody, and a dead scraper is indistinguishable from
  # an unconfigured one (no series arrive either way, the pod stays Ready and
  # /health says healthy). Verified live 2026-08-03: a connected agent was
  # already sitting on agent_change_dropped_total{reason="send_failed"}=6 with
  # nothing surfacing it (now cefiro_storage_agent_data_dropped_total{subsystem="reporting"}).
  - job_name: agent-self
    follow_redirects: false
    kubernetes_sd_configs:
      - role: pod
        namespaces:
          own_namespace: true
    relabel_configs:
      # The agent pod as the chart labels it (app.kubernetes.io/component,
      # stable under nameOverride, or app.kubernetes.io/name, its Deployment
      # selector, for charts that predate the component label), or
      # app=cefiro-storage-agent on a hand-written manifest.
      - source_labels: [__meta_kubernetes_pod_label_app_kubernetes_io_name, __meta_kubernetes_pod_label_app_kubernetes_io_component, __meta_kubernetes_pod_label_app]
        regex: cefiro-storage-agent;.*;.*|.*;cefiro-storage-agent;.*|.*;.*;cefiro-storage-agent
        action: keep
      # Its container port named metrics (config.metricsPort, 9090 by
      # default): discovery makes one target per container port, at pod
      # IP:port, so the address is already the right one.
      - source_labels: [__meta_kubernetes_pod_container_port_name]
        regex: metrics
        action: keep
      - target_label: cefiro_type
        replacement: agent
      - source_labels: [__meta_kubernetes_namespace]
        target_label: cefiro_namespace
      - source_labels: [__meta_kubernetes_pod_name]
        target_label: cefiro_name
    metric_relabel_configs:
      # Narrow on purpose: only the series that answer "is this agent shipping
      # everything it discovered, and are its streams healthy?". The endpoint
      # serves a few hundred series (go_*, process_*, the agent's families);
      # keeping all of them would multiply this job's ingest for no consumer.
      # Prometheus synthesizes the "up" series for the target on its own, which
      # is the liveness half. (No backticks in here: this is a Go raw string.)
      # The goroutine count is the Go collector's go_goroutines. The agent_
      # alternative is the same series under the pre-rename names of older
      # agents (drop it once the oldest agent the API serves is a88fe57f or
      # later; version window, docs/specs/agent-connection.md).
      - source_labels: [__name__]
        regex: cefiro_storage_agent_(data_dropped_total|reporting_queue_depth|connection_send_failures_total|connection_heartbeat_failures_total|connection_state_changes_total)|go_goroutines|agent_(change_dropped_total|change_queue_length|send_failures_total|heartbeat_failures_total|connection_state_changes_total|goroutines)
        action: keep
      # otel_scope_* was stamped on every series by the OTel Prometheus exporter
      # that agents before the client_golang migration (docs/specs/agent-metrics.md)
      # still run; it carries no information beyond "cefiro.agent". Newer agents
      # serve no such label. Drop this rule once the oldest agent the API
      # serves is a migrated one.
      - regex: otel_scope_.*
        action: labeldrop
`

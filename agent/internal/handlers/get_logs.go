package handlers

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephstack"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logtail"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// RefuseBusyLogRead answers a get_logs_request the agent has no room for
// (agentwire.LogReadBusy), with no Kubernetes call. A read:
// mutation_not_started is not set.
func RefuseBusyLogRead(cmdID string) *pb.CommandResult {
	return logsResult(cmdID, "", false, agentwire.LogReadBusy+"; retry shortly")
}

// LogScope is what get_logs_request may read (docs/specs/agent-log-access.md,
// OD-P2): the pods of the Ceph stack and the pods that use it, never another
// workload. Its zero value, before the first full scan, refuses every read.
type LogScope struct {
	// Ceph are the namespaces whose Ceph stack pods (cephstack.Workload) may
	// be read: those of the RADOS connections and the tracked namespaces that
	// hold Ceph.
	Ceph []string
	// Claims are the namespaces holding Ceph-backed claims the last scan
	// confirmed, each with those claims' names: there, a pod that mounts one
	// may be read.
	Claims map[string][]string
	// OperatorOnly are the tracked namespaces only an operator makes tracked
	// (docs/specs/agent-data-scope.md), each with the label selectors of its
	// operator Deployments: there, the pods those select may be read.
	OperatorOnly map[string][]labels.Selector
}

// covers reports whether any rule of the scope may admit a pod of namespace.
func (s LogScope) covers(namespace string) bool {
	_, claims := s.Claims[namespace]
	_, operators := s.OperatorOnly[namespace]
	return slices.Contains(s.Ceph, namespace) || claims || operators
}

// admits reports whether the scope admits pod, a pod of one of its
// namespaces: a Ceph stack pod of a Ceph namespace, a pod that mounts one of
// the namespace's Ceph-backed claims, or a pod an operator-only namespace's
// operators select.
func (s LogScope) admits(pod *unstructured.Unstructured) bool {
	namespace := pod.GetNamespace()
	if slices.Contains(s.Ceph, namespace) && cephstack.Workload(pod.GetName(), pod.GetLabels()) {
		return true
	}
	if claims := s.Claims[namespace]; len(claims) > 0 {
		volumes, _, _ := unstructured.NestedSlice(pod.Object, "spec", "volumes")
		for _, v := range volumes {
			volume, _ := v.(map[string]interface{})
			if claim, _, _ := unstructured.NestedString(volume, "persistentVolumeClaim", "claimName"); claim != "" && slices.Contains(claims, claim) {
				return true
			}
		}
	}
	podLabels := labels.Set(pod.GetLabels())
	for _, selector := range s.OperatorOnly[namespace] {
		if selector.Matches(podLabels) {
			return true
		}
	}
	return false
}

// LogScopeSource returns the current LogScope.
type LogScopeSource func() LogScope

// PodLogSource is what an on-demand log read needs: the pod itself, which the
// scope decides on, and its log.
type PodLogSource interface {
	kube.ResourceLister
	kube.PodLogReader
}

// logNamespaceScope returns the scope a read of namespace is decided by, and
// whether any of its rules covers the namespace at all. A Kubernetes system
// namespace never is, even when tracked: the same set the API's pod log
// routes refuse (resourcepolicy.CommandScope.ReservedNamespace).
// Contract: docs/specs/agent-log-access.md.
func logNamespaceScope(namespace string, source LogScopeSource) (LogScope, bool) {
	if (resourcepolicy.CommandScope{}).ReservedNamespace(namespace) || source == nil {
		return LogScope{}, false
	}
	scope := source()
	return scope, scope.covers(namespace)
}

// readPod reads one pod by exact name. A pod that cannot be read, or that two
// objects answer for, is an error: the scope cannot be decided.
func readPod(ctx context.Context, rm kube.ResourceLister, namespace, name string) (*unstructured.Unstructured, error) {
	list, err := rm.ListResources(ctx, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, kube.ListOptions{
		Namespace: namespace, SinglePage: true, Limit: 2, FieldSelector: fields.OneTermEqualSelector("metadata.name", name).String()})
	if err != nil {
		return nil, err
	}
	if list == nil || list.GetContinue() != "" || len(list.Items) != 1 || list.Items[0].GetName() != name || list.Items[0].GetNamespace() != namespace {
		return nil, fmt.Errorf("pod %s/%s not found", namespace, name)
	}
	return &list.Items[0], nil
}

// HandleGetLogs retrieves on-demand pod logs and returns them, redacted, in a
// GetLogsResponse. Only pods in scope are read: a namespace no rule covers is
// refused with no Kubernetes call; otherwise the pod is read first, and its
// log only when the scope admits it.
func HandleGetLogs(ctx context.Context, cmdID string, req *pb.GetLogsRequest, rm PodLogSource, source LogScopeSource, logger *slog.Logger) *pb.CommandResult {
	if req.GetNamespace() == "" || req.GetPodName() == "" {
		return logsResult(cmdID, "", false, "namespace and pod_name are required")
	}
	refuse := func() *pb.CommandResult {
		logger.Warn("Refused pod log read outside the agent's log scope", "namespace", req.GetNamespace(), "pod", req.GetPodName())
		return logsResult(cmdID, "", false, agentwire.LogScopeRefusal+": "+req.GetNamespace())
	}
	scope, covered := logNamespaceScope(req.GetNamespace(), source)
	if !covered {
		return refuse()
	}

	var since time.Time
	if raw := req.GetSinceTime(); raw != "" {
		parsed, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return logsResult(cmdID, "", false, "since_time is not an RFC 3339 timestamp")
		}
		since = parsed
	}
	pod, err := readPod(ctx, rm, req.GetNamespace(), req.GetPodName())
	if err != nil {
		logger.Warn("failed to read the pod whose logs were asked for", "namespace", req.GetNamespace(), "pod", req.GetPodName(), "error", err)
		return logsResult(cmdID, "", false, err.Error())
	}
	if pod.GetUID() == "" || !scope.admits(pod) {
		return refuse()
	}

	// tail_lines contract:
	//   < 0  → all available logs (kube omits TailLines; bounded by the 1 MiB cap)
	//   == 0 → unset field, fall back to a safe default
	//   > 0  → that many lines, clamped to a sane maximum
	tail := req.GetTailLines()
	switch {
	case tail < 0:
		tail = 0
	case tail == 0:
		tail = 500
	case tail > 5000:
		tail = 5000
	}

	logs, truncated, err := rm.GetPodLogs(ctx, req.GetNamespace(), req.GetPodName(), kube.PodLogOptions{
		Container: req.GetContainer(), TailLines: tail, Previous: req.GetPrevious(), Timestamps: req.GetTimestamps(), SinceTime: since,
	})
	if err != nil {
		logger.Warn("failed to get pod logs", "namespace", req.GetNamespace(), "pod", req.GetPodName(), "error", err)
		return logsResult(cmdID, "", false, err.Error())
	}

	current, err := readPod(ctx, rm, req.GetNamespace(), req.GetPodName())
	if err != nil || current.GetUID() != pod.GetUID() {
		return refuse()
	}
	scope, covered = logNamespaceScope(req.GetNamespace(), source)
	if !covered || !scope.admits(current) {
		return refuse()
	}
	logs, truncated = logtail.RedactLogTail(logs, truncated, kube.MaxPodLogBytes)
	return logsResult(cmdID, logs, truncated, "")
}

func logsResult(cmdID, logs string, truncated bool, errMsg string) *pb.CommandResult {
	return &pb.CommandResult{
		CommandId: cmdID,
		Payload: &pb.CommandResult_GetLogsResponse{
			GetLogsResponse: &pb.GetLogsResponse{
				Logs:      logs,
				Truncated: truncated,
				Error:     errMsg,
			},
		},
	}
}

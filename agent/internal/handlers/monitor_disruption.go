package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// HandleMonitorDisruption re-reads the Kubernetes identity and the Ceph quorum before
// submitting a monitor restart or deletion. ResourceVersion binds either write to
// the object whose labels identified the monitor.
func HandleMonitorDisruption(ctx context.Context, cmd *v1.Command, target resourcepolicy.ManifestTarget, rm kube.CommandResourceManager, ceph CephAdminExecutor, logger *slog.Logger) *v1.CommandResult {
	refuse := func(reason string) *v1.CommandResult {
		result := MutationRejected(cmd.Id, reason)
		result.GetErrorResponse().Code = resourcepolicy.MonitorDisruptionRefused
		return result
	}
	if rm == nil || ceph == nil {
		return refuse("monitor identity or quorum inspection is unavailable")
	}
	gvk := schema.GroupVersionKind{Group: target.Group, Version: "v1", Kind: target.Kind}
	objects, err := rm.ListResources(ctx, gvk, kube.ListOptions{Namespace: target.Namespace, FieldSelector: fields.OneTermEqualSelector("metadata.name", target.Name).String()})
	if err != nil || objects == nil || len(objects.Items) != 1 {
		return refuse("the monitor workload identity could not be confirmed")
	}
	obj := &objects.Items[0]
	mon := obj.GetLabels()["mon"]
	name := "rook-ceph-mon-" + mon
	targetMatches := target.Name == name || target.Kind == "Pod" && strings.HasPrefix(target.Name, name+"-")
	if obj.GetNamespace() != target.Namespace || obj.GetName() != target.Name || obj.GetUID() == "" || obj.GetResourceVersion() == "" || obj.GetLabels()["app"] != "rook-ceph-mon" || mon == "" || !targetMatches {
		return refuse("the live object does not identify the requested Rook monitor")
	}
	write, isWrite := resourcepolicy.KubernetesWrite(cmd)
	if isWrite && write.Delete.GetForce() && !write.Guarded {
		return refuse("force deletion requires the guarded delete payload with the observed UID")
	}
	if isWrite && write.Guarded && (write.ExpectedUID != string(obj.GetUID()) || write.ExpectedResourceVersion != "" && write.ExpectedResourceVersion != obj.GetResourceVersion()) {
		return refuse("the monitor workload identity changed since it was reviewed")
	}
	request, _ := json.Marshal(nodemaint.InspectRequest{Mons: []string{mon}, MonitorQuorumOnly: true})
	result, _, err := ceph.ExecuteBoundAdminCommand(ctx, target.Namespace, nodemaint.InspectOperation, map[string]string{"request": string(request)}, "")
	if err != nil {
		return refuse("could not inspect the current monitor quorum")
	}
	var facts nodemaint.CephFacts
	if err = json.Unmarshal([]byte(result), &facts); err != nil {
		return refuse("the current monitor quorum could not be read")
	}
	if reason := monitorStopRefusal(facts, mon); reason != "" {
		return refuse(reason)
	}
	if restart := cmd.GetRestartResourceRequest(); restart != nil {
		return restartResource(ctx, cmd.Id, restart, rm, logger, string(obj.GetUID()), obj.GetResourceVersion())
	}
	// Address the same served object used for inspection even when an older API
	// supplied a preferred or historical version. Preserve every other precondition.
	deletion := write.Delete
	if deletion.GetApiVersion() != "v1" {
		if err := resourcepolicy.ValidateTargetShape(deletion.GetGroup(), deletion.GetApiVersion(), deletion.GetKind()); err != nil {
			return refuse("invalid monitor workload identity")
		}
		deletion = proto.Clone(deletion).(*v1.DeleteResourceRequest)
		deletion.ApiVersion = "v1"
	}
	return handleDeleteResource(ctx, cmd.Id, rm, deletion, string(obj.GetUID()), obj.GetResourceVersion())
}

func monitorStopRefusal(facts nodemaint.CephFacts, target string) string {
	// A missing/empty quorum is not positive evidence that a target is already down.
	if len(facts.MonMap) == 0 || len(facts.Quorum) == 0 {
		return "the monitor quorum is unknown"
	}
	members := make(map[string]bool, len(facts.MonMap))
	for _, name := range facts.MonMap {
		if name == "" || members[name] {
			return "the monitor map has an invalid member"
		}
		members[name] = true
	}
	quorum := make(map[string]bool, len(facts.Quorum))
	for _, name := range facts.Quorum {
		if !members[name] || quorum[name] {
			return "the quorum does not identify distinct members of the monitor map"
		}
		quorum[name] = true
	}
	// A confirmed non-voter or stray can recover.
	if !quorum[target] {
		return ""
	}
	if len(quorum)-1 < len(members)/2+1 {
		return fmt.Sprintf("stopping mon.%s would lose the current monitor majority", target)
	}
	if facts.MonOkToStop == nil || !facts.MonOkToStop.OK {
		return fmt.Sprintf("Ceph did not confirm mon.%s is safe to stop", target)
	}
	return ""
}

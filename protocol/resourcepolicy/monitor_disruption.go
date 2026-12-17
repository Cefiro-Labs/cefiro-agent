package resourcepolicy

import (
	"strings"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// MonitorDisruptionRefused is a refusal before the Kubernetes write. It carries
// a public HTTP meaning without exposing the agent's diagnostic body.
const MonitorDisruptionRefused = "MONITOR_DISRUPTION_REFUSED"

// MonitorDisruptionTarget selects the canonical Rook monitor workloads exposed
// by the fleet. The agent resolves the exact object's UID and mon label live.
func MonitorDisruptionTarget(cmd *v1.Command) (ManifestTarget, bool) {
	var target ManifestTarget
	if r := cmd.GetRestartResourceRequest(); r != nil {
		if r.GetKind() != "Deployment" || (r.GetGroup() != "" && r.GetGroup() != "apps") || (r.GetApiVersion() != "" && r.GetApiVersion() != "v1") {
			return target, false
		}
		target = ManifestTarget{Group: "apps", Kind: "Deployment", Namespace: r.GetNamespace(), Name: r.GetName()}
	} else if w, ok := KubernetesWrite(cmd); ok && w.Effect == EffectDelete && w.Delete != nil {
		r := w.Delete
		corePod := r.GetKind() == "Pod" && r.GetGroup() == ""
		appsDeployment := r.GetKind() == "Deployment" && r.GetGroup() == "apps"
		// Deletes resolve by GroupKind when their requested version is omitted or
		// not served. Every representation of the same object needs the guard.
		if !corePod && !appsDeployment {
			return target, false
		}
		target = ManifestTarget{Group: r.GetGroup(), Kind: r.GetKind(), Namespace: r.GetNamespace(), Name: r.GetName()}
	}
	return target, target.Namespace != "" && strings.HasPrefix(target.Name, "rook-ceph-mon-")
}

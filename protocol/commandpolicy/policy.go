// Package commandpolicy classifies every wire operation by its actual effect.
package commandpolicy

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"
)

type Effect string

const (
	Read       Effect = "read"
	Kubernetes Effect = "kubernetes"
	Ceph       Effect = "ceph"
	Internal   Effect = "internal"
	Unknown    Effect = "unknown"
)

func Classify(cmd *v1.Command) Effect {
	if cmd == nil {
		return Unknown
	}
	switch cmd.Payload.(type) {
	case *v1.Command_CephxMountMaintenanceRequest:
		// status is the only read; any other action, known or not, is a
		// Kubernetes effect.
		if cmd.GetCephxMountMaintenanceRequest().GetAction() == "status" {
			return Read
		}
		return Kubernetes
	case *v1.Command_NodeMaintenanceRequest:
		// Same rule as mount maintenance (docs/specs/node-maintenance.md,
		// criterion 25): status reads, every other action writes.
		if cmd.GetNodeMaintenanceRequest().GetAction() == "status" {
			return Read
		}
		return Kubernetes
	case *v1.Command_MirrorPeeringRequest:
		// prepare and export are reads (they change nothing in Kubernetes and
		// their key and token never leave the pairing); import and remove, and
		// any unknown action, write Kubernetes (docs/specs/mirroring.md,
		// criterion 41).
		if mirroring.IsMutation(cmd.GetMirrorPeeringRequest().GetAction()) {
			return Kubernetes
		}
		return Read
	case *v1.Command_MirrorFailoverRequest:
		// consumers and image_state are reads of live objects and images;
		// every other action, and any unknown one, writes Kubernetes
		// (docs/specs/mirroring-failover.md, criterion 35).
		if failover.IsMutation(cmd.GetMirrorFailoverRequest().GetAction()) {
			return Kubernetes
		}
		return Read
	case *v1.Command_GenericApplyYamlRequest, *v1.Command_ApplyYamlRequest, *v1.Command_CreateYamlRequest,
		*v1.Command_UpdateResourceRequest, *v1.Command_GenericUpdateResourceRequest,
		*v1.Command_DeleteResourceIfUidRequest, *v1.Command_DeleteResourceRequest, *v1.Command_GenericDeleteResourceRequest,
		*v1.Command_RestartResourceRequest:
		return Kubernetes
	case *v1.Command_CephAdminCommandRequest:
		// Same source of truth as the audit and reservation decisions, so a query
		// is never a Ceph effect here and a non-mutation there. Unknown
		// operations are not read-only and stay Ceph.
		if cephadmin.IsReadOnly(cmd.GetCephAdminCommandRequest().GetOperation()) {
			return Read
		}
		return Ceph
	case *v1.Command_SetScrapeConfigRequest, *v1.Command_ShutdownNotification:
		return Internal
	case *v1.Command_TelemetryExportRequest:
		// status reads the exporter's state; apply, and any unknown action,
		// replaces the agent's in-memory document and writes nothing to
		// Kubernetes or Ceph (docs/specs/telemetry-export.md, criterion 19).
		if cmd.GetTelemetryExportRequest().GetAction() == telemetryexport.ActionStatus {
			return Read
		}
		return Internal
	case *v1.Command_ListResourcesRequest, *v1.Command_ListResourcePageRequest, *v1.Command_NamespaceOptionsRequest,
		*v1.Command_VolumeReclaimPolicyRequest, *v1.Command_GetLogsRequest, *v1.Command_CapabilitiesRequest, *v1.Command_PingRequest:
		return Read
	default:
		return Unknown
	}
}

const Capability = "management-policy-v1"

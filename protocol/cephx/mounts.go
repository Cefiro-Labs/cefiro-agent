package cephx

import (
	"errors"
	"time"
)

type MaintenanceError struct {
	Message    string
	NotStarted bool
}

func (e *MaintenanceError) Error() string { return e.Message }
func MaintenanceNotStarted(err error) bool {
	var e *MaintenanceError
	return errors.As(err, &e) && e.NotStarted
}

// MountMaintenance is the public, secret-free projection of an agent journal.
// Verified covers managed CSI mounts, not external clients or application tests.
type MountMaintenance struct {
	Protocol        int         `json:"protocol"`
	ClusterUID      string      `json:"cluster_uid"`
	Generation      int64       `json:"generation"`
	OperationID     string      `json:"operation_id,omitempty"`
	ResourceVersion string      `json:"resource_version,omitempty"`
	ReviewToken     string      `json:"review_token"`
	Phase           string      `json:"phase"`
	CanStart        bool        `json:"can_start"`
	Verified        bool        `json:"verified"`
	Blockers        []string    `json:"blockers"`
	Nodes           []MountNode `json:"nodes"`
	VolumeCount     int         `json:"volume_count"`
	UpdatedAt       string      `json:"updated_at,omitempty"`
	// The operation and phase of the journal a fresh plan stands in for (a
	// cancelled one, a complete one a new start may replace, or one bound
	// elsewhere). Set by agents that advertise
	// cephx-mount-maintenance-last-operation-v1; never persisted.
	LastOperationID string `json:"last_operation_id,omitempty"`
	LastPhase       string `json:"last_phase,omitempty"`
}

type MountNode struct {
	Name                  string   `json:"name"`
	UID                   string   `json:"uid"`
	BootID                string   `json:"boot_id"`
	Phase                 string   `json:"phase"`
	Workloads             []string `json:"workloads"`
	Message               string   `json:"message,omitempty"`
	UnmountedAt           string   `json:"unmounted_at,omitempty"`
	CredentialsVerifiedAt string   `json:"credentials_verified_at,omitempty"`
	WasUnschedulable      bool     `json:"was_unschedulable"`
}

// MountMaintenanceLastOperationCapability is an agent's promise that a fresh
// plan names the journal it stands in for (LastOperationID, LastPhase): an
// operation its status names nowhere was never journaled, or its journal was
// replaced by a later start.
const MountMaintenanceLastOperationCapability = "cephx-mount-maintenance-last-operation-v1"

// ProvesRenewal rejects partial evidence even if a peer sets Verified. The agent
// additionally rechecks live node, workload and credential identities.
func (m *MountMaintenance) ProvesRenewal(uid string, generation int64) bool {
	if m == nil || m.Protocol != 1 || !m.Verified || m.Phase != "complete" || m.ClusterUID != uid || m.Generation != generation || m.OperationID == "" || len(m.Nodes) == 0 || len(m.Blockers) != 0 {
		return false
	}
	seen := map[string]bool{}
	for _, n := range m.Nodes {
		if n.Name == "" || n.UID == "" || n.BootID == "" || n.Phase != "verified" || seen[n.UID] {
			return false
		}
		unmounted, err := time.Parse(time.RFC3339, n.UnmountedAt)
		if err != nil {
			return false
		}
		credentials, err := time.Parse(time.RFC3339, n.CredentialsVerifiedAt)
		if err != nil || credentials.Before(unmounted) {
			return false
		}
		seen[n.UID] = true
	}
	return true
}

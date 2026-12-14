// Package capacitywire defines bounded, complete storage-host observations.
package capacitywire

import (
	"fmt"
	"time"
)

const Capability = "capacity-v1"
const ClusterKind = "CefiroCapacityClusters"
const StorageKind = "ceph_capacity_inventory"
const MaxItems = 10000

type Cluster struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
}
type Clusters struct {
	InstallationUID string    `json:"installation_uid"`
	CollectedAt     time.Time `json:"collected_at"`
	Clusters        []Cluster `json:"clusters"`
}
type OSD struct {
	ID       int    `json:"id"`
	NodeUID  string `json:"node_uid"`
	NodeName string `json:"node_name"`
}
type Storage struct {
	InstallationUID string    `json:"installation_uid"`
	Cluster         Cluster   `json:"cluster"`
	FSID            string    `json:"fsid"`
	CollectedAt     time.Time `json:"collected_at"`
	OSDs            []OSD     `json:"osds"`
}

func identity(s string) bool  { return len(s) > 0 && len(s) <= 253 }
func (c Cluster) Valid() bool { return identity(c.Namespace) && identity(c.Name) && identity(c.UID) }
func (s Storage) Validate() error {
	if !identity(s.InstallationUID) || len(s.InstallationUID) > 128 || !s.Cluster.Valid() || !identity(s.FSID) || s.CollectedAt.IsZero() || s.OSDs == nil || len(s.OSDs) > MaxItems {
		return fmt.Errorf("incomplete capacity census")
	}
	seen := map[int]bool{}
	for _, o := range s.OSDs {
		if o.ID < 0 || seen[o.ID] || len(o.NodeUID) > 253 || len(o.NodeName) > 253 || (o.NodeUID == "") != (o.NodeName == "") {
			return fmt.Errorf("invalid OSD identity")
		}
		seen[o.ID] = true
	}
	return nil
}
func (c Clusters) Validate() error {
	if !identity(c.InstallationUID) || len(c.InstallationUID) > 128 || c.CollectedAt.IsZero() || c.Clusters == nil || len(c.Clusters) > MaxItems {
		return fmt.Errorf("incomplete cluster census")
	}
	seen := map[string]bool{}
	for _, r := range c.Clusters {
		if !r.Valid() || seen[r.Namespace] {
			return fmt.Errorf("invalid cluster identity")
		}
		seen[r.Namespace] = true
	}
	return nil
}

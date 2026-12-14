package mirroring

import "time"

// Observation is one ceph_mirroring report of a cluster (criteria 2 to 5).
// Each report replaces the previous one whole.
type Observation struct {
	Protocol    int          `json:"protocol"`
	FSID        string       `json:"fsid,omitempty"`
	CollectedAt time.Time    `json:"collected_at"`
	Pools       []PoolReport `json:"pools"`
	// Truncated says MaxImagesPerCluster was reached: the namespaces listed
	// after it carry no images and say truncated themselves.
	Truncated bool `json:"truncated"`
}

// PoolReport is one RBD pool whose mirror mode is not disabled in at least one
// namespace. A pool whose read failed is reported with Error set and no
// namespaces: it is incomplete, never absent (criterion 5).
type PoolReport struct {
	Pool       string            `json:"pool"`
	Error      string            `json:"error,omitempty"`
	Namespaces []NamespaceReport `json:"namespaces"`
}

// Incomplete reports whether the pool's read failed.
func (p PoolReport) Incomplete() bool { return p.Error != "" }

// NamespaceReport is one namespace of a pool, the default one ("") included,
// whose mirror mode is not disabled.
type NamespaceReport struct {
	Namespace  string `json:"namespace"`
	Mode       string `json:"mode"` // image, pool or init-only
	SiteName   string `json:"site_name"`
	MirrorUUID string `json:"mirror_uuid"`
	Peers      []Peer `json:"peers"`
	// States counts the namespace's mirrored images by status state, as
	// librbd's image status summary gives them.
	States map[string]int `json:"states"`
	Images []Image        `json:"images"`
	// Truncated says the images were cut at a bound: absent images are
	// unknown, never not mirrored.
	Truncated bool `json:"truncated"`
	// UnmirroredCount counts the images that are not mirrored (criterion 4);
	// Unmirrored names the first MaxUnmirroredNames of them by name.
	UnmirroredCount int      `json:"unmirrored_count"`
	Unmirrored      []string `json:"unmirrored"`
}

// Peer is a remote site of a pool. It never holds the peer's key or monitor
// hosts, which the agent never reads (criterion 6).
type Peer struct {
	UUID       string `json:"uuid"`
	SiteName   string `json:"site_name"`
	MirrorUUID string `json:"mirror_uuid"`
	Direction  string `json:"direction"` // rx-only, tx-only or rx-tx
	ClientName string `json:"client_name"`
}

// Image is one mirrored image of a namespace.
type Image struct {
	Name     string `json:"name"`
	GlobalID string `json:"global_id"`
	Mode     string `json:"mode"` // journal or snapshot
	Primary  bool   `json:"primary"`
	State    string `json:"state"` // enabling, enabled, disabling or disabled
	Sites    []Site `json:"sites"`
}

// Site is one site's status of an image. MirrorUUID is empty for the local
// site.
type Site struct {
	MirrorUUID  string `json:"mirror_uuid"`
	State       string `json:"state"`
	Up          bool   `json:"up"`
	Description string `json:"description"` // cut at MaxDescriptionBytes
	LastUpdate  int64  `json:"last_update"` // Unix seconds
	// Replay holds what a description that parses as JSON reports
	// (criterion 3); nil when it does not.
	Replay *Replay `json:"replay,omitempty"`
}

// Replay is the parsed replay status of a site.
type Replay struct {
	LocalSnapshotTimestamp  *int64   `json:"local_snapshot_timestamp,omitempty"`
	RemoteSnapshotTimestamp *int64   `json:"remote_snapshot_timestamp,omitempty"`
	ReplayState             string   `json:"replay_state,omitempty"`
	BytesPerSecond          *float64 `json:"bytes_per_second,omitempty"`
	EntriesBehindPrimary    *int64   `json:"entries_behind_primary,omitempty"`
}

// CutDescription cuts a status description at MaxDescriptionBytes without
// splitting a UTF-8 sequence.
func CutDescription(s string) string {
	if len(s) <= MaxDescriptionBytes {
		return s
	}
	cut := MaxDescriptionBytes
	for cut > 0 && s[cut]&0xC0 == 0x80 {
		cut--
	}
	return s[:cut]
}

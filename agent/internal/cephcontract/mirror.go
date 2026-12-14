package cephcontract

import "context"

// RBDMirrorReader is the optional port of the mirroring collection
// (docs/specs/mirroring.md, criteria 2 to 6). A client that does not implement
// it is not collected from. It is deliberately not part of CephReader: its
// answers are raw, and the collector bounds, parses and cuts them.
//
// No method reads, and no type holds, a peer's attributes (the key and the
// monitor hosts librbd keeps per peer): a peer is its UUID, site name, mirror
// UUID, direction and client name, never its credential (criterion 6).
type RBDMirrorReader interface {
	// RBDMirrorNamespace reads the mirroring state of one namespace of an RBD
	// pool ("" is the default one), opened in that namespace. A namespace whose
	// mirror mode is disabled answers Mode "disabled" and nothing else. At most
	// maxImages mirrored images are returned in Images; MirroredImages still
	// counts all of them, so the caller can tell a cut list from a complete one.
	RBDMirrorNamespace(ctx context.Context, poolName, namespace string, maxImages int) (RBDMirrorNamespace, error)
}

// RBDMirrorNamespace is the raw mirroring state of one pool namespace.
type RBDMirrorNamespace struct {
	Mode       string // disabled, image or pool
	SiteName   string
	MirrorUUID string
	Peers      []RBDMirrorPeer
	// States counts the mirrored images by status state, from librbd's image
	// status summary (not from Images, which may be cut).
	States map[string]int
	// Images holds at most the requested number of mirrored images.
	Images []RBDMirrorImage
	// MirroredImages counts every mirrored image the status listing returned.
	MirroredImages int
	// Unmirrored names every image of the namespace that has no mirror status,
	// sorted: in image mode its mirroring is not enabled; in pool mode it has no
	// journaling feature. The collector counts them and cuts the list.
	Unmirrored []string
}

// RBDMirrorPeer is a remote site of a pool, without its attributes.
type RBDMirrorPeer struct {
	UUID       string
	SiteName   string
	MirrorUUID string
	Direction  string // rx-only, tx-only or rx-tx
	ClientName string
}

// RBDMirrorImage is one mirrored image as librbd reports it.
type RBDMirrorImage struct {
	Name     string
	GlobalID string
	Mode     string // journal or snapshot
	Primary  bool
	State    string // enabling, enabled, disabling or disabled
	Sites    []RBDMirrorSite
}

// RBDMirrorSite is one site's status of an image; MirrorUUID is empty for the
// local site. Description is uncut.
type RBDMirrorSite struct {
	MirrorUUID  string
	State       string
	Up          bool
	Description string
	LastUpdate  int64 // Unix seconds
}

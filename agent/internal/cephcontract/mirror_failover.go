package cephcontract

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"time"
)

// MirrorFailoverClient is the read-only librbd surface of mirroring failover
// (docs/specs/mirroring-failover.md, criteria 20 and 22). Failover writes
// nothing to Ceph: the replication state of an image is changed by the
// CSI-Addons controller from a VolumeReplication. The native client implements
// it next to CephAdminClient; a client that does not is refused by the
// executor's session.
type MirrorFailoverClient interface {
	// RBDImageMirrorInfo opens the image read-only in the pool namespace ("" is
	// the default one) and reads its mirror info, mode and global mirror
	// status, its pool's mirror UUID and, for a mirrored image that is not
	// primary, its newest mirror snapshot. An image that does not exist answers
	// Exists false, not an error.
	RBDImageMirrorInfo(ctx context.Context, poolName, namespace, image string) (MirrorImageInfo, error)
	// RBDImageWatchers lists the clients that have the image open (rbd status).
	// An image that does not exist has none.
	RBDImageWatchers(ctx context.Context, poolName, namespace, image string) ([]ImageWatcher, error)
}

// MonTellClient is the optional read a client offers to ask one monitor by name
// (`ceph tell mon.<name>`), as the monitors' session list is: it is the only
// place Ceph names the cephx user behind a client's global id. A client that
// does not implement it just does not tell a mirror peer's daemon by its user.
type MonTellClient interface {
	MonTell(ctx context.Context, mon string, args []byte) ([]byte, string, error)
}

// MirrorImageInfo is the live mirroring state of one image on this cluster.
type MirrorImageInfo struct {
	Exists   bool
	Mirrored bool
	Primary  bool
	GlobalID string
	// LocalState is the image's status on this site, "up+<state>" or
	// "down+<state>" as rbd mirror image status prints it (up+replaying,
	// up+stopped, up+unknown); LocalDescription is its description.
	LocalState       string
	LocalDescription string
	LastUpdate       time.Time
	// Peers are the other sites' statuses of the image, in the same notation.
	Peers []MirrorPeerStatus
	// Mode is the image's mirroring mode, MirrorModeSnapshot or
	// MirrorModeJournal, read for a mirrored image. It decides what proves a
	// received demotion: the newest mirror snapshot in snapshot mode, the
	// status in journal mode (docs/specs/mirroring-failover.md, criterion 22).
	Mode string
	// MirrorUUID is the mirror UUID of the image's pool on this cluster, read
	// for a mirrored image. With the ID of the image's own demotion snapshot
	// it names that demotion to the other side (criterion 21).
	MirrorUUID string
	// NewestMirrorSnapshot is the image's newest snapshot in the mirror
	// namespace (the highest snapshot ID), read for a mirrored image that is not
	// primary. It is what Ceph keeps of a demotion, made here or received,
	// after the status text has moved on. Nil when the image has none (journal
	// mode) or when the read failed; MirrorSnapshotError then says why it
	// failed, and a failed read proves nothing.
	NewestMirrorSnapshot *MirrorSnapshot
	MirrorSnapshotError  string
}

// Mirroring modes of an image, as rbd names them.
const (
	MirrorModeSnapshot = "snapshot"
	MirrorModeJournal  = "journal"
)

// States of a snapshot in the mirror namespace (librbd's
// rbd_snap_mirror_state_t). rbd snap ls --all prints both demoted states as
// "demoted" and tells them apart by the snapshot's name, .mirror.primary or
// .mirror.non_primary.
const (
	MirrorSnapshotPrimary           = "primary"
	MirrorSnapshotPrimaryDemoted    = "primary_demoted"
	MirrorSnapshotNonPrimary        = "non_primary"
	MirrorSnapshotNonPrimaryDemoted = "non_primary_demoted"
	// MirrorSnapshotUnknown is a state this build does not know; it proves
	// nothing.
	MirrorSnapshotUnknown = "unknown"
)

// MirrorSnapshot is one snapshot of an image in the mirror namespace. Complete
// says its data is fully copied (rbd snap ls --all prints "copied"); a primary
// snapshot is complete from the start. PrimaryMirrorUUID and PrimarySnapID are
// a non-primary snapshot's: the mirror UUID of the pool it was copied from and
// the ID of the snapshot it is the copy of there (librbd's primary_mirror_uuid
// and primary_snap_id). A primary snapshot names no pool.
type MirrorSnapshot struct {
	ID                uint64
	State             string
	Complete          bool
	PrimaryMirrorUUID string
	PrimarySnapID     uint64
}

// MirrorPeerStatus is one other site's status of an image.
type MirrorPeerStatus struct {
	MirrorUUID  string
	State       string
	Description string
}

// ImageWatcher is one client that has an image open; Addr is its address as
// librbd prints it ("10.1.2.3:0/123456", the port and the nonce of the client
// process), ID its Ceph global id (rbd status prints client.<id>) and Cookie
// its watch cookie. ID is 0 when the reader could not tell it.
type ImageWatcher struct {
	Addr   string
	ID     int64
	Cookie uint64
}

// Kinds of DaemonClient.
const (
	DaemonKindRBDMirror = "rbd-mirror"
	DaemonKindMgr       = "mgr"
)

// DaemonClient is a client of Ceph's own, as the cluster itself names it: a
// rbd-mirror daemon (of this cluster or of the peer that replays from it) or
// the manager. Its watchers on an image are Ceph at work, not consumers.
// GlobalID is its Ceph global id (0 when not known) and Addrs its client
// addresses with port and nonce ("10.1.2.3:0/123456"). A watcher is the same
// client when either matches (AddrKey for the address).
type DaemonClient struct {
	Kind     string
	GlobalID int64
	Addrs    []string
}

// AddrKey reduces a client address, as librbd, the service map, the manager
// map or a monitor session print it, to one comparable key made of the host,
// the port and the nonce. "v2:10.1.2.3:0/99", "10.1.2.3:0/99" and the address
// "10.1.2.3:0" of a session with nonce 99 joined as "10.1.2.3:0/99" have one
// key. The host alone is never the key: on a host-network cluster a node's
// clients, its daemons and its kernel mappings share one IP. An address that
// does not parse is its own key, so it still equals only itself.
func AddrKey(addr string) string {
	addr = strings.TrimSpace(addr)
	for _, prefix := range []string{"v1:", "v2:", "any:"} {
		addr = strings.TrimPrefix(addr, prefix)
	}
	nonce := ""
	if i := strings.LastIndex(addr, "/"); i >= 0 {
		addr, nonce = addr[:i], addr[i+1:]
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr + "/" + nonce
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Unmap().String()
	}
	return net.JoinHostPort(host, port) + "/" + nonce
}

// MirrorFailoverSession is one connection to a namespace's Ceph cluster for one
// failover request.
type MirrorFailoverSession interface {
	// FSID is the cluster's live FSID, canonical lower case.
	FSID(ctx context.Context) (string, error)
	ImageInfo(ctx context.Context, pool, namespace, image string) (MirrorImageInfo, error)
	Watchers(ctx context.Context, pool, namespace, image string) ([]ImageWatcher, error)
	// Daemons are the clients of Ceph's own that may hold an image open, read
	// from Ceph: the rbd-mirror daemons of the service map, the manager's
	// clients, and, when the monitors say so, the sessions of a mirror peer's
	// daemon.
	Daemons(ctx context.Context) ([]DaemonClient, error)
	Close(ctx context.Context) error
}

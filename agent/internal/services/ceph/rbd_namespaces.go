package ceph

import (
	"context"
	"encoding/json"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
)

// rbd_namespaces: the RADOS namespaces of every RBD pool with librbd's pool
// stats of each (docs/specs/rados-namespaces-and-subvolume-groups.md,
// criteria 21 to 23). The JSON tags are the wire contract with the API's
// ceph_rbd_namespaces row.

// dropRBDNamespacesIncomplete is the collection failure counter reason of a
// pool whose namespaces, or a namespace whose stats, could not be read.
const dropRBDNamespacesIncomplete = "rbd_namespaces_incomplete"

type rbdNamespacesDocument struct {
	Pools []rbdPoolNamespaces `json:"pools"`
}

// rbdPoolNamespaces is one pool with the `rbd` application. ListingComplete is
// false when its namespaces could not be listed, and then Namespaces is empty.
type rbdPoolNamespaces struct {
	Pool            string              `json:"pool"`
	ListingComplete bool                `json:"listing_complete"`
	Namespaces      []rbdNamespaceEntry `json:"namespaces"`
}

// rbdNamespaceEntry is one namespace of a pool, "" the default one. Complete
// is false when its stats could not be read, and then it carries no counts:
// an unread count is unknown, never zero.
type rbdNamespaceEntry struct {
	Namespace        string  `json:"namespace"`
	Images           *uint64 `json:"images,omitempty"`
	Snapshots        *uint64 `json:"snapshots,omitempty"`
	ProvisionedBytes *uint64 `json:"provisioned_bytes,omitempty"`
	TrashImages      *uint64 `json:"trash_images,omitempty"`
	Complete         bool    `json:"complete"`
}

func completeNamespace(namespace string, s cephcontract.RBDNamespaceStats) rbdNamespaceEntry {
	return rbdNamespaceEntry{
		Namespace:        namespace,
		Images:           &s.Images,
		Snapshots:        &s.Snapshots,
		ProvisionedBytes: &s.ProvisionedBytes,
		TrashImages:      &s.TrashImages,
		Complete:         true,
	}
}

// collectRBDNamespaces reads the namespaces of every RBD pool found in
// poolsRaw, each opened in its own namespace for its stats, and returns the
// ceph_rbd_namespaces payload; nil when it cannot be encoded.
//
//   - A pool that no longer exists (ENOENT) has no entry.
//   - A pool whose namespaces cannot be listed is listing_complete=false, and a
//     namespace whose stats cannot be read is complete=false without counts.
//   - A namespace removed after the listing (ENOENT) has no entry.
//   - A collect whose budget ends first reports the pools and namespaces it did
//     not reach as incomplete, never as absent or empty.
func (c *CephStateCollector) collectRBDNamespaces(ctx context.Context, client CephReader, poolsRaw json.RawMessage) json.RawMessage {
	doc := rbdNamespacesDocument{Pools: []rbdPoolNamespaces{}}
	for _, pool := range rbdPoolNames(poolsRaw) {
		entry := rbdPoolNamespaces{Pool: pool, Namespaces: []rbdNamespaceEntry{}}
		if ctx.Err() != nil {
			c.rbdNamespacesIncomplete("the collect budget ended before the pool's namespaces were listed", pool, "", nil)
			doc.Pools = append(doc.Pools, entry)
			continue
		}
		namespaces, err := client.RBDNamespaces(ctx, pool)
		switch {
		case cephcontract.IsNotFound(err):
			c.logger.Debug("rbd namespaces: pool deleted after the listing", "pool", pool)
			continue
		case err != nil:
			c.rbdNamespacesIncomplete("listing the pool's RBD namespaces failed", pool, "", err)
			doc.Pools = append(doc.Pools, entry)
			continue
		}
		entry.ListingComplete = true
		poolGone := false
		for _, namespace := range namespaces {
			if ctx.Err() != nil {
				c.rbdNamespacesIncomplete("the collect budget ended before the namespace's stats were read", pool, namespace, nil)
				entry.Namespaces = append(entry.Namespaces, rbdNamespaceEntry{Namespace: namespace})
				continue
			}
			stats, err := client.RBDNamespaceStats(ctx, pool, namespace)
			switch {
			case cephcontract.IsNotFound(err) && namespace == "":
				poolGone = true
			case cephcontract.IsNotFound(err):
				c.logger.Debug("rbd namespaces: namespace deleted after the listing", "pool", pool, "namespace", namespace)
			case err != nil:
				c.rbdNamespacesIncomplete("reading the namespace's pool stats failed", pool, namespace, err)
				entry.Namespaces = append(entry.Namespaces, rbdNamespaceEntry{Namespace: namespace})
			default:
				entry.Namespaces = append(entry.Namespaces, completeNamespace(namespace, stats))
			}
			if poolGone {
				break
			}
		}
		if poolGone {
			c.logger.Debug("rbd namespaces: pool deleted after the listing", "pool", pool)
			continue
		}
		doc.Pools = append(doc.Pools, entry)
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		c.logger.Warn("failed to marshal rbd namespaces", "error", err)
		return nil
	}
	return raw
}

// rbdNamespacesIncomplete counts and logs (once a minute) a pool or namespace
// reported incomplete.
func (c *CephStateCollector) rbdNamespacesIncomplete(msg, pool, namespace string, err error) {
	args := []any{"pool", pool, "namespace", namespace}
	if err != nil {
		args = append(args, "error", err)
	}
	metrics.LogDrop(c.logger, metrics.DropCeph, dropRBDNamespacesIncomplete, "rbd namespaces incomplete: "+msg, args...)
}

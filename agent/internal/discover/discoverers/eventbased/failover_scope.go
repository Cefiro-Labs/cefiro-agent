package eventbased

// What leaves the cluster of the five kinds of mirroring failover
// (docs/specs/mirroring-failover.md, criterion 1; docs/specs/agent-data-scope.md):
// only the objects of the Ceph-CSI RBD driver, never another team's.

import (
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	replicationAPIGroup = failover.ReplicationGroup
	csiAddonsAPIGroup   = failover.CSIAddonsGroup
)

// Kinds of mirroring failover, as the scan and the watch name them.
const (
	volumeReplicationKind      = failover.VolumeReplicationKind
	volumeReplicationClassKind = failover.VolumeReplicationClassKind
	networkFenceKind           = failover.NetworkFenceKind
	networkFenceClassKind      = failover.NetworkFenceClassKind
	csiAddonsNodeKind          = failover.CSIAddonsNodeKind
	clientProfileMappingKind   = failover.ClientProfileMappingKind
)

// mappingGVK is the ClientProfileMapping the scan lists after the Driver CRs.
var mappingGVK = schema.GroupVersionKind{Group: cephCSIAPIGroup, Version: failover.ClientProfileMappingVersion, Kind: clientProfileMappingKind}

// networkFenceClassGVK is read, never reported: it only says which provisioner
// a NetworkFence's class belongs to.
var networkFenceClassGVK = schema.GroupVersionKind{Group: csiAddonsAPIGroup, Version: failover.CSIAddonsVersion, Kind: networkFenceClassKind}

// failoverScopedKind reports whether a kind is one of the five that leave the
// cluster only when they belong to the Ceph-CSI RBD driver.
func failoverScopedKind(kind string) bool {
	switch kind {
	case volumeReplicationKind, volumeReplicationClassKind, networkFenceKind, csiAddonsNodeKind, clientProfileMappingKind:
		return true
	}
	return false
}

// failoverScope is what decides those kinds: the replication and fence classes
// the scans saw and whether each is of an RBD provisioner, and the namespaces
// that hold a csi.ceph.io Driver.
type failoverScope struct {
	// published says a scan published it; before that no object is decided.
	published bool
	// classes is "<class kind>/<name>" -> RBD provisioner.
	classes map[string]bool
	// driverNamespaces holds every namespace with a csi.ceph.io Driver CR.
	driverNamespaces map[string]bool
}

func newFailoverScope() failoverScope {
	return failoverScope{classes: map[string]bool{}, driverNamespaces: map[string]bool{}}
}

// noteClass records a class object of the replication or fence classes.
func (s failoverScope) noteClass(kind string, obj map[string]interface{}) {
	switch kind {
	case volumeReplicationClassKind, networkFenceClassKind:
		provisioner, _, _ := unstructured.NestedString(obj, "spec", "provisioner")
		name, _, _ := unstructured.NestedString(obj, "metadata", "name")
		s.classes[kind+"/"+name] = failover.IsRBDDriver(provisioner)
	}
}

// decide says whether an object leaves the cluster. decided is false when the
// scope cannot tell yet (no scan published it, or the object names a class no
// scan has seen): the caller reports nothing and queues a scan.
func (s failoverScope) decide(kind string, obj map[string]interface{}) (in, decided bool) {
	if !s.published {
		return false, false
	}
	str := func(fields ...string) string { v, _, _ := unstructured.NestedString(obj, fields...); return v }
	switch kind {
	case volumeReplicationClassKind:
		return failover.IsRBDDriver(str("spec", "provisioner")), true
	case volumeReplicationKind:
		return s.byClass(volumeReplicationClassKind, str("spec", "volumeReplicationClass"))
	case networkFenceKind:
		if failover.IsRBDDriver(str("spec", "driver")) {
			return true, true
		}
		if class := str("spec", "networkFenceClassName"); class != "" {
			return s.byClass(networkFenceClassKind, class)
		}
		return false, true
	case csiAddonsNodeKind:
		return isCephDriver(str("spec", "driver", "name")), true
	case clientProfileMappingKind:
		return s.driverNamespaces[str("metadata", "namespace")], true
	}
	return false, true
}

func (s failoverScope) byClass(classKind, name string) (in, decided bool) {
	rbd, seen := s.classes[classKind+"/"+name]
	return rbd && seen, seen
}

// failoverClassKinds are the class kinds whose classification the scope keeps.
var failoverClassKinds = []string{volumeReplicationClassKind, networkFenceClassKind}

// nextFailoverScope is the scope one scan publishes, from the published one
// (prev) and what the scan saw. A class kind whose listing did not complete
// keeps the classes published for it, and the Driver namespaces are replaced
// only when both Driver listings completed (driversKnown).
func nextFailoverScope(prev failoverScope, seen failoverScope, listed map[string]bool, driversKnown bool) failoverScope {
	next := newFailoverScope()
	next.published = true
	for _, kind := range failoverClassKinds {
		from := seen.classes
		if !listed[kind] {
			from = prev.classes
		}
		for key, rbd := range from {
			if strings.HasPrefix(key, kind+"/") {
				next.classes[key] = rbd
			}
		}
	}
	from := seen.driverNamespaces
	if !driversKnown {
		from = prev.driverNamespaces
	}
	for ns := range from {
		next.driverNamespaces[ns] = true
	}
	return next
}

// publishFailoverScope publishes one scan's failover scope.
func (d *EventBasedCephDiscoverer) publishFailoverScope(seen failoverScope, listed map[string]bool, driversKnown bool) {
	d.updateScope(func(s *scanScope) {
		s.failover = nextFailoverScope(s.failover, seen, listed, driversKnown)
	})
}

// getFailoverScope is the last published failover scope.
func (d *EventBasedCephDiscoverer) getFailoverScope() failoverScope {
	return d.currentScope().failover
}

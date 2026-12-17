package resourcepolicy

import "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

// GroupKind names a custom resource kind by API group and Kind, the shape the
// agents' kind availability is stored and exposed in.
type GroupKind struct {
	Group string `json:"group"`
	Kind  string `json:"kind"`
}

// ObjectStorageKinds is the catalog of the kinds the object storage features
// read or write, with their API groups: the kinds whose availability the lists
// expose, the writes are refused on and a GitOps plan warns of
// (docs/specs/object-storage.md, criteria 134, 320 and 321).
var ObjectStorageKinds = []GroupKind{
	{Group: "ceph.rook.io", Kind: agentwire.CephObjectStoreKind},
	{Group: "ceph.rook.io", Kind: agentwire.CephObjectStoreUserKind},
	{Group: "ceph.rook.io", Kind: agentwire.CephBucketTopicKind},
	{Group: "ceph.rook.io", Kind: agentwire.CephBucketNotificationKind},
	{Group: "ceph.rook.io", Kind: agentwire.CephObjectRealmKind},
	{Group: "ceph.rook.io", Kind: agentwire.CephObjectZoneGroupKind},
	{Group: "ceph.rook.io", Kind: agentwire.CephObjectZoneKind},
	{Group: "ceph.rook.io", Kind: agentwire.CephObjectStoreAccountKind},
	{Group: "ceph.rook.io", Kind: agentwire.CephCOSIDriverKind},
	{Group: "objectbucket.io", Kind: agentwire.ObjectBucketClaimKind},
	{Group: "objectbucket.io", Kind: agentwire.ObjectBucketKind},
	{Group: "objectstorage.k8s.io", Kind: "BucketClaim"},
	{Group: "objectstorage.k8s.io", Kind: "Bucket"},
	{Group: "objectstorage.k8s.io", Kind: "BucketAccess"},
	{Group: "objectstorage.k8s.io", Kind: "BucketClass"},
	{Group: "objectstorage.k8s.io", Kind: "BucketAccessClass"},
}

// ObjectStorageKind returns the catalog entry of a Kind, false for a kind
// outside the object storage catalog.
func ObjectStorageKind(kind string) (GroupKind, bool) {
	for _, k := range ObjectStorageKinds {
		if k.Kind == kind {
			return k, true
		}
	}
	return GroupKind{}, false
}

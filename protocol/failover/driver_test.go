package failover

import "testing"

// docs/specs/mirroring-failover.md, criteria 1 and 5: the RBD driver is Ceph-CSI's canonical name or that name
// prefixed with the operator's namespace and a dot; a name that only ends in the same letters is not one.
func TestIsRBDDriverAcceptsTheCanonicalAndThePrefixedName(t *testing.T) {
	for driver, want := range map[string]bool{
		"rbd.csi.ceph.com":              true,
		"rook-ceph.rbd.csi.ceph.com":    true,
		"team-a.rbd.csi.ceph.com":       true,
		"foorbd.csi.ceph.com":           false,
		".rbd.csi.ceph.com.evil":        false,
		"cephfs.csi.ceph.com":           false,
		"rook-ceph.cephfs.csi.ceph.com": false,
		"other.csi.example.com":         false,
		"":                              false,
	} {
		if got := IsRBDDriver(driver); got != want {
			t.Errorf("IsRBDDriver(%q) = %v, want %v", driver, got, want)
		}
	}
}

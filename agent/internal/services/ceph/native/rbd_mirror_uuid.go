package native

import (
	"strings"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
)

// poolMirrorUUID is the mirror UUID of the ioctx's pool as Ceph prints it
// (`rbd mirror pool info`), the one every read of it in this package goes
// through: the pool's ceph_mirroring observation (docs/specs/mirroring.md,
// criterion 2) and the image read of mirroring failover, which names a
// demotion by it (docs/specs/mirroring-failover.md, criteria 21 and 22).
//
// go-ceph v0.41.0's rbd.GetMirrorUUID returns string(buf[:size]) with the size
// librbd's rbd_mirror_uuid_get reports, and that size counts the terminating
// NUL: the string is the 36 characters of the UUID and a NUL. The standby's
// copy of a demotion names the same pool by primary_mirror_uuid, which the
// agent reads with C.GoString and so without the NUL, so an untrimmed value
// never matches it, and PostgreSQL stores a NUL neither in jsonb nor in text.
func poolMirrorUUID(ioctx *rados.IOContext) (string, error) {
	uuid, err := rbd.GetMirrorUUID(ioctx)
	if err != nil {
		return "", err
	}
	return cString(uuid), nil
}

// cString is s up to its first NUL, as C reads a string: what a binding that
// slices a C buffer by a size that counts the terminator returns, without it.
func cString(s string) string {
	if i := strings.IndexByte(s, 0); i >= 0 {
		return s[:i]
	}
	return s
}

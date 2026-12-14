// RBD pool-level QoS via librbd pool metadata. `rbd config pool set <pool>
// rbd_qos_*` is stored as `conf_rbd_<key>` pool metadata; this sets it directly.

package native

import (
	"context"

	"github.com/ceph/go-ceph/rados"
)

// rbdQoSSet sets (or clears, with "0") a pool-level RBD QoS limit.
func (ops *nativeCephOps) rbdQoSSet(ctx context.Context, conn *rados.Conn, poolName, key, val string) error {
	_, err := withPool(ctx, ops, conn, poolName, func(_ context.Context, ioctx *rados.IOContext) (struct{}, error) {
		return struct{}{}, ops.setPoolMetadata(ioctx, "conf_rbd_"+key, val)
	})
	return err
}

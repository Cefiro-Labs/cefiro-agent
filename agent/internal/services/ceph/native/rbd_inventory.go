// RBD pool-level QoS read via librbd pool metadata. Lives alongside the rados
// client (same CGO requirement). The pool image/snapshot/trash/mirror inventory
// that used to live here was removed; only the QoS limits are reported now.

package native

import (
	"context"
	"fmt"
	"strings"

	"github.com/ceph/go-ceph/rados"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// rbdPoolInventory opens an IoContext on poolName and reads its pool-level RBD
// QoS limits from pool metadata. Best-effort: missing keys are simply omitted.
func (ops *nativeCephOps) rbdPoolInventory(ctx context.Context, conn *rados.Conn, poolName string) (*RBDPoolInventory, error) {
	return withPool(ctx, ops, conn, poolName, func(ctx context.Context, ioctx *rados.IOContext) (*RBDPoolInventory, error) {
		return ops.readPoolQoS(ctx, ioctx, poolName)
	})
}

// readPoolQoS reads the QoS limits of a pool withPool opened.
func (ops *nativeCephOps) readPoolQoS(ctx context.Context, ioctx *rados.IOContext, poolName string) (*RBDPoolInventory, error) {
	inv := &RBDPoolInventory{Pool: poolName}

	// Pool-level RBD QoS limits, stored as `conf_rbd_<key>` pool metadata.
	for _, k := range cephcontract.RBDQoSKeys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		v, err := ops.getPoolMetadata(ioctx, "conf_rbd_"+k)
		if cephcontract.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read QoS metadata %s for pool %s: %w", k, poolName, err)
		}
		v = strings.TrimSpace(v)
		if v != "" && v != "0" {
			if inv.QoS == nil {
				inv.QoS = make(map[string]string)
			}
			inv.QoS[k] = strings.TrimSpace(v)
		}
	}

	return inv, nil
}

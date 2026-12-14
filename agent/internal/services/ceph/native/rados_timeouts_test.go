package native

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/stretchr/testify/require"
)

// Criterion 28 (ceph-admin-operations): the librados op timeouts of a
// connection are the constant 30 s whatever deadline the dial ran under; only
// the mount (the dial itself) is bounded by it. A collector-cached handle
// dialled under a nearly spent context used to keep a 1 s op timeout forever.
func TestConnectUsesConstantOpTimeouts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		deadline  time.Duration // 0: none
		mountLow  int
		mountHigh int
	}{
		{"no deadline", 0, 30, 30},
		{"short deadline", 5 * time.Second, 4, 5},
		{"nearly spent", 100 * time.Millisecond, 1, 1},
		{"long command deadline", 10 * time.Minute, 30, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			set := map[string]string{}
			ops := newNativeCephOps()
			ops.dial = dialOK
			ops.setConfig = func(_ *rados.Conn, key, val string) error {
				mu.Lock()
				set[key] = val
				mu.Unlock()
				return nil
			}
			c := newNativeTestClient(readyConnInfo("rook-ceph"), ops)
			ctx := context.Background()
			if tc.deadline > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.deadline)
				defer cancel()
			}
			require.NoError(t, c.Connect(ctx))
			defer func() { _ = c.Close(context.Background()) }()
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, "30", set["rados_mon_op_timeout"])
			require.Equal(t, "30", set["rados_osd_op_timeout"])
			mount, err := strconv.Atoi(set["client_mount_timeout"])
			require.NoError(t, err)
			require.GreaterOrEqual(t, mount, tc.mountLow)
			require.LessOrEqual(t, mount, tc.mountHigh)
		})
	}
}

package native

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// A native mutation runs under the command's deadline, not the per-read
// opTimeout: a sweep slower than opTimeout but inside the command's budget
// completes. Without a deadline the opTimeout still bounds it.
// The slow native calls run on synctest's fake clock.
func TestNativeMutationsUseTheCommandDeadline(t *testing.T) {
	synctest.Test(t, testNativeMutationsUseTheCommandDeadline)
}

func testNativeMutationsUseTheCommandDeadline(t *testing.T) {
	const slow = 80 * time.Millisecond
	ops := newNativeCephOps()
	ops.opTimeout = 20 * time.Millisecond
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { time.Sleep(slow); return nil, nil }
	ops.destroyIOContext = func(*rados.IOContext) {}
	ops.setPoolMetadata = func(*rados.IOContext, string, string) error { return nil }
	ops.getTrashList = func(*rados.IOContext) ([]rbdTrashEntry, error) { return nil, nil }
	ops.removeImageSnap = func(context.Context, *rados.IOContext, string, string) error { return nil }
	c := connectedClient(t, ops)
	defer c.Close(context.Background())

	mutations := map[string]func(context.Context) error{
		"qos": func(ctx context.Context) error { return c.RBDQoSSet(ctx, "rbd", "qos_iops_limit", "1") },
		"trash": func(ctx context.Context) error {
			_, err := c.RBDTrashPurge(ctx, "rbd", "")
			return err
		},
		"snap": func(ctx context.Context) error {
			return c.RBDSnapshotRemove(ctx, "rbd", "", "csi-snap-1", cephcontract.RBDSnapKindDirect, "csi-vol-1")
		},
	}
	// No subtests: t.Run is not allowed inside a synctest bubble.
	for name, mutate := range mutations {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		require.NoError(t, mutate(ctx), name)
		cancel()
		require.ErrorIs(t, mutate(context.Background()), context.DeadlineExceeded, name)
	}

	// Reads keep the opTimeout even under a long command deadline.
	ops.getImageNames = func(*rados.IOContext) ([]string, error) { return nil, nil }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.RBDPoolInventory(ctx, "rbd")
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

package native

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/ceph/go-ceph/rados"
	"github.com/stretchr/testify/require"
)

func TestCephRadosClient_Connect_CancelledContext(t *testing.T) {
	info := readyConnInfo("rook-ceph")
	info.MonHosts = []string{"127.0.0.1:1"}
	ops := newNativeCephOps()
	ops.dial = func(*rados.Conn) error { t.Error("a cancelled connect reached the native dial"); return nil }
	c := newNativeTestClient(info, ops)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := c.Connect(ctx)
	if err == nil {
		t.Fatal("expected cancelled connect error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	c.connMu.Lock()
	defer c.connMu.Unlock()
	if c.conn != nil {
		t.Fatal("a cancelled connect published a handle")
	}
}

// Connect never dials from incomplete material: without mon hosts, a user or
// a key it refuses before creating a librados handle, as a not-started
// error. Falling back to ambient defaults (DNS SRV, keyring paths) or to a
// bare user id would dial a cluster nobody configured, or authenticate as
// client.client.admin.
func TestConnectRefusesIncompleteMaterialAsNotStarted(t *testing.T) {
	for name, strip := range map[string]func(*CephConnInfo){
		"no mon hosts": func(info *CephConnInfo) { info.MonHosts = nil },
		"no user":      func(info *CephConnInfo) { info.Username = "" },
		"no key":       func(info *CephConnInfo) { info.SecretKey = "" },
	} {
		t.Run(name, func(t *testing.T) {
			var created, dialled atomic.Bool
			ops := newNativeCephOps()
			ops.newConnWithClusterAndUser = func(string, string) (*rados.Conn, error) {
				created.Store(true)
				return nil, errors.New("handle created")
			}
			ops.dial = func(*rados.Conn) error {
				dialled.Store(true)
				return errors.New("dialled")
			}
			info := readyConnInfo("rook-ceph")
			strip(&info)
			requireNotStarted(t, newNativeTestClient(info, ops).Connect(context.Background()))
			require.False(t, created.Load(), "incomplete material must not create a librados handle")
			require.False(t, dialled.Load(), "incomplete material must not dial")
		})
	}
}

// Complete material always takes the one cluster-and-user path, with the
// full entity name; a cluster name not yet known falls back to "ceph".
func TestConnectUsesTheClusterAndUserPath(t *testing.T) {
	for _, tc := range []struct{ cluster, want string }{{"rook-ceph", "rook-ceph"}, {"", "ceph"}} {
		ops := newNativeCephOps()
		ops.dial = func(*rados.Conn) error { return errors.New("dialled") }
		var gotCluster, gotUser string
		ops.newConnWithClusterAndUser = func(cluster, user string) (*rados.Conn, error) {
			gotCluster, gotUser = cluster, user
			return nil, errors.New("new conn failed")
		}
		info := readyConnInfo("rook-ceph")
		info.ClusterName = tc.cluster
		require.ErrorContains(t, newNativeTestClient(info, ops).Connect(context.Background()), "new conn failed")
		require.Equal(t, tc.want, gotCluster)
		require.Equal(t, "client.admin", gotUser)
	}
}

func TestRadosClient_KeepsMaterialAndRefusesWhenNotConnected(t *testing.T) {
	info := readyConnInfo("rook-ceph")
	c := NewCephClientFromInfo(info).(*cephRadosClient)

	if !c.info.SameMaterial(info) {
		t.Fatalf("the client keeps other material than it was built from: %v", c.info)
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("Close on nil conn: %v", err)
	}
	// Every operation of a client that is not connected is refused as not
	// started, naming rados.ErrNotConnected.
	ctx := context.Background()
	_, _, monErr := c.MonCommand(ctx, []byte(`{"prefix":"status"}`))
	_, inventoryErr := c.RBDPoolInventory(ctx, "rbd")
	_, trashErr := c.RBDTrashPurge(ctx, "rbd", "")
	qosErr := c.RBDQoSSet(ctx, "rbd", "qos_iops_limit", "1000")
	for name, err := range map[string]error{"mon command": monErr, "pool inventory": inventoryErr, "trash purge": trashErr, "qos set": qosErr} {
		require.ErrorIs(t, err, rados.ErrNotConnected, name)
		require.True(t, cephcontract.IsNotStarted(err), "%s: nothing reached librados", name)
	}
}

func TestCephRadosClient_Connect_SetConfigOptionErrors(t *testing.T) {
	ops := newNativeCephOps()

	ops.dial = dialOK

	cases := []struct {
		key string
	}{
		{"mon_host"},
		{"key"},
		{"auth_cluster_required"},
		{"auth_service_required"},
		{"auth_client_required"},
		{"client_mount_timeout"},
		{"rados_mon_op_timeout"},
		{"rados_osd_op_timeout"},
	}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			failKey := tc.key
			ops.setConfig = func(_ *rados.Conn, key, _ string) error {
				if key == failKey {
					return errors.New("set failed")
				}
				return nil
			}
			info := readyConnInfo("rook-ceph")
			c := newNativeTestClient(info, ops)
			if err := c.Connect(context.Background()); err == nil {
				t.Fatalf("expected error for %s", failKey)
			}
		})
	}
}

// The slow command runs on synctest's fake clock.
func TestCephRadosClient_RunRados_SuccessAndTimeout(t *testing.T) {
	synctest.Test(t, testRunRadosSuccessAndTimeout)
}

func TestCephRadosClient_CloseWaitsForCancelledDialCleanup(t *testing.T) {
	ops := newNativeCephOps()
	started, finish := make(chan struct{}), make(chan struct{})
	ops.dial = func(*rados.Conn) error { close(started); <-finish; return errors.New("late dial failure") }
	ops.closeDrainTimeout = 10 * time.Millisecond
	c := NewCephClientFromInfo(readyConnInfo("rook-ceph")).(*cephRadosClient)
	c.native = ops
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- c.Connect(ctx) }()
	<-started
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("dial cancellation: %v", err)
	}
	err := c.Close(context.Background())
	close(finish)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pending dial cleanup must block Close: %v", err)
	}
	select {
	case <-c.closeDone:
	case <-time.After(time.Second):
		t.Fatal("late dial cleanup never completed")
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("completed dial cleanup: %v", err)
	}
}

func dialOK(_ *rados.Conn) error { return nil }

func connectedClient(t *testing.T, adapters ...*nativeCephOps) *cephRadosClient {
	t.Helper()
	info := readyConnInfo("rook-ceph")
	c := NewCephClientFromInfo(info).(*cephRadosClient)
	if len(adapters) > 0 {
		c.native = adapters[0]
	}
	conn, err := rados.NewConnWithClusterAndUser(info.ClusterName, info.Username)
	if err != nil {
		t.Fatalf("NewConnWithClusterAndUser: %v", err)
	}
	c.connMu.Lock()
	c.conn = conn
	c.connMu.Unlock()
	c.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	return c
}

func testRunRadosSuccessAndTimeout(t *testing.T) {
	ops := newNativeCephOps()

	c := connectedClient(t, ops)
	defer c.Close(context.Background())

	ops.monCommand = func(_ *rados.Conn, _ []byte) ([]byte, string, error) {
		return []byte(`{"ok":true}`), "", nil
	}
	buf, status, err := c.MonCommand(context.Background(), []byte(`{"prefix":"status"}`))
	if err != nil || status != "" || len(buf) == 0 {
		t.Fatalf("MonCommand: buf=%q status=%q err=%v", buf, status, err)
	}

	ops.opTimeout = 10 * time.Millisecond
	ops.monCommand = func(_ *rados.Conn, _ []byte) ([]byte, string, error) {
		time.Sleep(50 * time.Millisecond)
		return nil, "", nil
	}
	_, _, err = c.MonCommand(context.Background(), []byte(`{"prefix":"slow"}`))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a read past its bound is a deadline, got %v", err)
	}
	if cephcontract.IsNotStarted(err) {
		t.Fatal("a command that was dispatched is not 'not started'")
	}
}

func newNativeTestClient(info CephConnInfo, ops *nativeCephOps) *cephRadosClient {
	c := NewCephClientFromInfo(info).(*cephRadosClient)
	c.native = ops
	return c
}

package native

import (
	"context"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// nativeCephOps owns the native adapter for one client. Configure before use;
// no package-global test overrides or runtime mutation are needed. The seams
// default to go-ceph's own methods and functions; only the ones with logic of
// their own (the trash listing, the image readers, the mirror reads and the
// snapshot purges) are written here.
type nativeCephOps struct {
	dial                      func(*rados.Conn) error
	setConfig                 func(*rados.Conn, string, string) error
	monCommand                func(*rados.Conn, []byte) ([]byte, string, error)
	monCommandTarget          func(*rados.Conn, string, [][]byte) ([]byte, string, error)
	mgrCommand                func(*rados.Conn, [][]byte) ([]byte, string, error)
	newConnWithClusterAndUser func(string, string) (*rados.Conn, error)
	opTimeout                 time.Duration
	closeDrainTimeout         time.Duration
	openPool                  func(*rados.Conn, string) (*rados.IOContext, error)
	setNamespace              func(*rados.IOContext, string)
	listNamespaces            func(*rados.IOContext) ([]string, error)
	poolStats                 func(*rados.IOContext) (map[rbd.PoolStatOption]uint64, error)
	getPoolMetadata           func(*rados.IOContext, string) (string, error)
	setPoolMetadata           func(*rados.IOContext, string, string) error
	getTrashList              func(*rados.IOContext) ([]rbdTrashEntry, error)
	trashRemove               func(*rados.IOContext, string, bool) error
	destroyIOContext          func(*rados.IOContext)
	getImageNames             func(*rados.IOContext) ([]string, error)
	readImageInfo             func(context.Context, *rados.IOContext, string) (rbdImageInfo, error)
	removeImageSnap           func(context.Context, *rados.IOContext, string, string) error
	purgeImageSnaps           func(context.Context, *rados.IOContext, string) (int, error)
	removeImage               func(*rados.IOContext, string) error
	countImageChildren        func(context.Context, *rados.IOContext, string) (int, error)
	readMirrorImage           func(context.Context, *rados.IOContext, string) (cephcontract.MirrorImageInfo, error)
	newestMirrorSnapshot      func(context.Context, *rados.IOContext, string) (*cephcontract.MirrorSnapshot, error)
}

func newNativeCephOps() *nativeCephOps {
	return &nativeCephOps{
		dial:                      (*rados.Conn).Connect,
		setConfig:                 (*rados.Conn).SetConfigOption,
		monCommand:                (*rados.Conn).MonCommand,
		monCommandTarget:          (*rados.Conn).MonCommandTarget,
		mgrCommand:                (*rados.Conn).MgrCommand,
		newConnWithClusterAndUser: rados.NewConnWithClusterAndUser,
		opTimeout:                 radosCmdTimeout,
		closeDrainTimeout:         radosCmdTimeout + 5*time.Second,
		openPool:                  (*rados.Conn).OpenIOContext,
		setNamespace:              (*rados.IOContext).SetNamespace,
		listNamespaces:            rbd.NamespaceList,
		poolStats:                 rbd.GetAllPoolStats,
		getPoolMetadata:           rbd.GetPoolMetadata,
		setPoolMetadata:           rbd.SetPoolMetadata,
		getTrashList:              defaultRbdGetTrashList,
		trashRemove:               rbd.TrashRemove,
		destroyIOContext:          (*rados.IOContext).Destroy,
		getImageNames:             rbd.GetImageNames,
		readImageInfo:             defaultRbdReadImageInfo,
		removeImageSnap:           defaultRbdRemoveImageSnap,
		purgeImageSnaps:           defaultRbdPurgeImageSnaps,
		removeImage:               rbd.RemoveImage,
		countImageChildren:        defaultRbdCountImageChildren,
		readMirrorImage:           defaultRbdReadMirrorImage,
		newestMirrorSnapshot:      defaultRbdNewestMirrorSnapshot,
	}
}

// withPool opens the pool for one native operation and destroys it after,
// checking ctx before the open and before fn. The production client runs each
// operation in its own runRados call (its own timeout and CGO slot); results
// come back as values, never through captured variables, because a timed-out
// call's goroutine is abandoned while it may still be writing.
func withPool[T any](ctx context.Context, ops *nativeCephOps, conn *rados.Conn, poolName string, fn func(context.Context, *rados.IOContext) (T, error)) (T, error) {
	return withPoolNamespace(ctx, ops, conn, poolName, "", fn)
}

// withPoolNamespace is withPool with the IOContext set to an RBD namespace
// before fn runs (empty is the pool's default namespace, left as opened), so
// every librbd call fn makes resolves its image, snapshot or trash entry in
// that namespace and no other.
func withPoolNamespace[T any](ctx context.Context, ops *nativeCephOps, conn *rados.Conn, poolName, namespace string, fn func(context.Context, *rados.IOContext) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	ioctx, err := ops.openPool(conn, poolName)
	if err != nil {
		return zero, err
	}
	defer ops.destroyIOContext(ioctx)
	if namespace != "" {
		ops.setNamespace(ioctx, namespace)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return fn(ctx, ioctx)
}

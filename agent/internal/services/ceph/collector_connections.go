package ceph

import (
	"context"
	"errors"
	"fmt"

	"golang.org/x/sync/semaphore"
)

// A cancellable reader/writer gate: each collection owns one share, while
// closing the cache owns them all. This is lifecycle admission, not a
// native concurrency limit; the process-wide native slots remain authoritative.
const connectionAdmissionWeight int64 = 1 << 60

var errCollectorClosed = errors.New("ceph state collector is closed")

// errNoConnMaterial: the namespace has no usable connection material
// (hasCompleteMaterial), or no client could be built from it.
var errNoConnMaterial = errors.New("no Ceph connection material")

type namespaceConnGate struct {
	gate  *semaphore.Weighted
	users int // connMu; includes holders and waiters
}

type cephConnLease struct {
	entry   *cachedCephConn
	release func()
}

func (c *CephStateCollector) admissionError() error {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	if c.closed {
		return errCollectorClosed
	}
	return nil
}

func (c *CephStateCollector) admitConnectionWork(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.admissionError(); err != nil {
		return nil, err
	}
	if err := c.dialGate.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	release := func() { c.dialGate.Release(1) }
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	if err := c.admissionError(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

// Namespace gates cover cache creation, rotation and explicit removal. Refcounts
// retain the same gate while waiters exist and remove it when no caller owns it,
// so churn in namespaces or diagnostic requests cannot grow a permanent index.
func (c *CephStateCollector) lockNamespace(ctx context.Context, namespace string) (func(), error) {
	c.connMu.Lock()
	if c.namespaceGates == nil {
		c.namespaceGates = make(map[string]*namespaceConnGate)
	}
	gate := c.namespaceGates[namespace]
	if gate == nil {
		gate = &namespaceConnGate{gate: semaphore.NewWeighted(1)}
		c.namespaceGates[namespace] = gate
	}
	gate.users++
	c.connMu.Unlock()
	forget := func() {
		c.connMu.Lock()
		gate.users--
		if gate.users == 0 {
			delete(c.namespaceGates, namespace)
		}
		c.connMu.Unlock()
	}
	if err := gate.gate.Acquire(ctx, 1); err != nil {
		forget()
		return nil, err
	}
	return func() { gate.gate.Release(1); forget() }, nil
}

// acquireConn hands its admission share to the successful caller. Collect keeps
// the lease through all reads and generation-bound invalidation, so Close waits
// for admitted Go cleanup as well as dials before draining cached handles.
func (c *CephStateCollector) acquireConn(ctx context.Context, namespace string) (_ *cephConnLease, err error) {
	release, err := c.admitConnectionWork(ctx)
	if err != nil {
		return nil, err
	}
	handedOff := false
	defer func() {
		if !handedOff {
			release()
		}
	}()
	unlock, err := c.lockNamespace(ctx, namespace)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.admissionError(); err != nil {
		return nil, err
	}
	c.connMu.Lock()
	cached := c.conns[namespace]
	c.connMu.Unlock()
	info, ok := c.material.GetConnInfo(namespace)
	if !ok || !info.Ready() {
		closeErr := c.dropConn(ctx, namespace, cached)
		return nil, errors.Join(fmt.Errorf("%w for namespace: %s", errNoConnMaterial, namespace), closeErr)
	}
	if cached != nil && !cached.info.SameMaterial(info) {
		c.logger.Info("Ceph connection material changed; redialing", "namespace", namespace)
		if err := c.dropConn(ctx, namespace, cached); err != nil {
			return nil, err
		}
		cached = nil
	}
	if cached == nil {
		client := c.factory(info)
		if client == nil {
			return nil, fmt.Errorf("%w for namespace: %s", errNoConnMaterial, namespace)
		}
		c.logger.Debug("attempting Ceph connection", "namespace", namespace, "mon_hosts", info.MonHosts, "username", info.Username)
		if err := client.Connect(ctx); err != nil {
			c.logger.Warn("Ceph connection failed", "namespace", namespace, "error", err)
			return nil, fmt.Errorf("error connecting to Ceph: %w", err)
		}
		cached = &cachedCephConn{client: client, info: info}
		c.connMu.Lock()
		c.conns[namespace] = cached
		c.connMu.Unlock()
	}
	// The shutdown owner retains any late dial. Never hand it to a new read.
	if err := c.admissionError(); err != nil {
		return nil, err
	}
	handedOff = true
	return &cephConnLease{entry: cached, release: release}, nil
}

// Only the owner that detaches this exact entry closes it. A late cancellation
// from an old Collect cannot remove a replacement or double-close a handle
// already transferred to rotation, namespace release or shutdown.
func (c *CephStateCollector) dropConn(ctx context.Context, namespace string, entry *cachedCephConn) error {
	if entry == nil {
		return nil
	}
	c.connMu.Lock()
	if c.conns[namespace] != entry {
		c.connMu.Unlock()
		return nil
	}
	delete(c.conns, namespace)
	c.connMu.Unlock()
	return c.closeConn(ctx, namespace, entry)
}

func (c *CephStateCollector) closeConn(ctx context.Context, namespace string, entry *cachedCephConn) error {
	if err := entry.client.Close(ctx); err != nil {
		c.logger.Warn("error closing Ceph client", "namespace", namespace, "error", err)
		return fmt.Errorf("close Ceph namespace %s: %w", namespace, err)
	}
	return nil
}

// ReleaseNamespace releases connection state only while the namespace remains
// absent from the connection manager. An older inventory snapshot cannot remove
// a namespace that has reappeared. The bool also controls digest-state pruning.
func (c *CephStateCollector) ReleaseNamespace(ctx context.Context, namespace string) (bool, error) {
	if c == nil {
		return true, nil
	}
	release, err := c.admitConnectionWork(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	unlock, err := c.lockNamespace(ctx, namespace)
	if err != nil {
		return false, err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if _, live := c.material.GetConnInfo(namespace); live {
		return false, nil
	}
	c.forgetSnapshotInventory(namespace)
	c.forgetMirroring(namespace)
	c.connMu.Lock()
	entry := c.conns[namespace]
	c.connMu.Unlock()
	return true, c.dropConn(ctx, namespace, entry)
}

// CloseConnections closes admission immediately, then waits for every active
// collection/dial/release before detaching the cache. Cancellation during that
// wait preserves it for the same lifecycle owner's subsequent cleanup attempt.
func (c *CephStateCollector) CloseConnections(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.connMu.Lock()
	c.closed = true
	c.connMu.Unlock()
	if err := c.dialGate.Acquire(ctx, connectionAdmissionWeight); err != nil {
		return err
	}
	defer c.dialGate.Release(connectionAdmissionWeight)
	c.connMu.Lock()
	conns := c.conns
	c.conns = make(map[string]*cachedCephConn)
	c.connMu.Unlock()
	var closeErr error
	for ns, entry := range conns {
		closeErr = errors.Join(closeErr, c.closeConn(ctx, ns, entry))
	}
	return closeErr
}

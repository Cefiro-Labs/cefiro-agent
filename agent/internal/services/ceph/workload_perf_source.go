package ceph

import (
	"context"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// WorkloadPerfSource lends the workload performance sampler
// (docs/specs/workload-performance.md, criterion 1) the namespaces the
// automatic collector collects and the connection it holds for each: the
// sampler opens no RADOS connection of its own. Its filesystem commands go
// through MonCommand, to a monitor, like every other read; its RBD reports go
// to the manager through the client's own guarded read (criterion 30 of
// ceph-admin-operations, workload-performance D18). It implements
// workloadperf.Source.
type WorkloadPerfSource struct {
	mgr       *CephConnManager
	collector *CephStateCollector
}

// NewWorkloadPerfSource builds the source over the connection manager and the
// collector cmd/server already wires.
func NewWorkloadPerfSource(mgr *CephConnManager, collector *CephStateCollector) *WorkloadPerfSource {
	return &WorkloadPerfSource{mgr: mgr, collector: collector}
}

// Namespaces are the namespaces with collectable connection material.
func (s *WorkloadPerfSource) Namespaces() []string { return s.mgr.CollectableNamespaces() }

// Read runs read with the collector's connection of namespace, holding its
// lease until read returns, so closing the connections waits for it. It
// fails, without calling read, when the namespace has no usable connection or
// the collector is closed.
func (s *WorkloadPerfSource) Read(ctx context.Context, namespace string, read func(context.Context, cephcontract.CephReader) error) error {
	lease, err := s.collector.acquireConn(ctx, namespace)
	if err != nil {
		return err
	}
	defer lease.release()
	return read(ctx, discoveryTraceClient{CephReader: lease.entry.client})
}

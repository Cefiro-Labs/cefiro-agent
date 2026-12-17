package ceph

import "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"

// radosOps are the canonical operations this package's RADOS executor runs:
// the rgw_ operations belong to the HTTP executor class (agent/internal/rgwadmin).
var radosOps = func() []string {
	var ops []string
	for _, op := range cephadmin.Operations {
		if cephadmin.Executor(op) == cephadmin.ExecutorRADOS {
			ops = append(ops, op)
		}
	}
	return ops
}()

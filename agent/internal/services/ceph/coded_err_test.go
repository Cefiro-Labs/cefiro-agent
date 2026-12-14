package ceph

import "fmt"

// codedErr mimics go-ceph's errutil errors: matching happens through the
// ErrorCode() interface, not sentinel equality.
type codedErr struct{ code int }

func (e codedErr) Error() string  { return fmt.Sprintf("rados: ret=%d", e.code) }
func (e codedErr) ErrorCode() int { return e.code }

var errENOENT = codedErr{code: -2}

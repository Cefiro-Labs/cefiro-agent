package cephcontract

// Linux errno values. Ceph reports a failure as the negated Linux errno on
// every platform it is built for, so these are fixed numbers: the syscall
// package's constants differ by host (ETIMEDOUT is 110 on Linux and 60 on
// darwin) and must not be used to read a Ceph error code.
const (
	ErrnoEPERM     = 1
	ErrnoENOENT    = 2
	ErrnoEAGAIN    = 11
	ErrnoEACCES    = 13
	ErrnoEINVAL    = 22
	ErrnoETIMEDOUT = 110
)

// HasErrno reports whether err carries the Ceph error code -errno (see
// ErrorCode). Only the code decides, never the error text.
func HasErrno(err error, errno int) bool {
	code, ok := ErrorCode(err)
	return ok && code == -errno
}

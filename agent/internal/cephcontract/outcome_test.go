package cephcontract

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

// codedErr mimics go-ceph's errutil errors: matching happens through the
// ErrorCode() interface, not sentinel equality.
type codedErr struct{ code int }

func (e codedErr) Error() string  { return fmt.Sprintf("rados: ret=%d", e.code) }
func (e codedErr) ErrorCode() int { return e.code }

var errENOENT = codedErr{code: -2}

func TestIsNotFound(t *testing.T) {
	if !IsNotFound(errENOENT) {
		t.Fatal("-ENOENT must match")
	}
	if !IsNotFound(fmt.Errorf("wrapped: %w", errENOENT)) {
		t.Fatal("wrapped -ENOENT must match")
	}
	if IsNotFound(codedErr{code: -ErrnoEACCES}) || IsNotFound(codedErr{code: -ErrnoETIMEDOUT}) || IsNotFound(codedErr{code: -16}) || IsNotFound(errors.New("plain")) {
		t.Fatal("non-ENOENT errors must not match")
	}
}

// A mark that a mutating step already ran wins over not-started evidence in
// either order of wrapping: IsNotStarted is false, and so is the evidence the
// command handler finds first (docs/specs/ceph-admin-operations.md, criterion
// 18).
func TestMutationStartedMarkWinsOverNotStartedEvidence(t *testing.T) {
	type evidence interface{ MutationNotStarted() bool }
	notStarted := NotStarted("native Ceph connection capacity exhausted")
	for name, err := range map[string]error{
		"after a mutation, not started": AfterMutation(fmt.Errorf("removing clone image: %w", notStarted)),
		"not started, after a mutation": NotStarted("refused: %w", AfterMutation(errors.New("partly applied"))),
	} {
		t.Run(name, func(t *testing.T) {
			assert.True(t, IsMutationStarted(err))
			assert.False(t, IsNotStarted(err))
			var found evidence
			assert.True(t, errors.As(err, &found))
			assert.False(t, found.MutationNotStarted())
		})
	}
	assert.True(t, IsNotStarted(notStarted))
	var found evidence
	assert.True(t, errors.As(fmt.Errorf("wrapped: %w", notStarted), &found))
	assert.True(t, found.MutationNotStarted())
}

func TestHasErrnoReadsTheLinuxCodeOnly(t *testing.T) {
	assert.True(t, HasErrno(codedErr{code: -ErrnoETIMEDOUT}, ErrnoETIMEDOUT))
	assert.True(t, HasErrno(fmt.Errorf("wrapped: %w", codedErr{code: -ErrnoEACCES}), ErrnoEACCES))
	assert.False(t, HasErrno(codedErr{code: -ErrnoEACCES}, ErrnoEPERM))
	assert.False(t, HasErrno(codedErr{code: ErrnoEACCES}, ErrnoEACCES), "the code is negative on the wire")
	assert.False(t, HasErrno(errors.New("rados: ret=-110"), ErrnoETIMEDOUT), "the text never decides")
	assert.False(t, HasErrno(nil, ErrnoENOENT))
	assert.Equal(t, []int{1, 2, 11, 13, 22, 110},
		[]int{ErrnoEPERM, ErrnoENOENT, ErrnoEAGAIN, ErrnoEACCES, ErrnoEINVAL, ErrnoETIMEDOUT}, "Linux values, not the host's syscall constants")
}

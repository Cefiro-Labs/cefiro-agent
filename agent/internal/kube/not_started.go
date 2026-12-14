package kube

// NotStartedError marks a write the resource manager refused before sending
// any request that could change the cluster: a mapping or addressing refusal
// before any request, or a manifest whose decoding or pre-flight failed
// having sent only dry-run requests. The command handlers read
// MutationNotStarted, the convention of cephcontract.NotStartedError, and
// answer mutation_not_started (docs/specs/agent-mutation-lifecycle.md).
type NotStartedError struct{ err error }

func (e *NotStartedError) Error() string { return e.err.Error() }
func (e *NotStartedError) Unwrap() error { return e.err }

// MutationNotStarted marks the error as proof that nothing was written.
func (e *NotStartedError) MutationNotStarted() bool { return true }

// NotStarted marks err as raised before any write was sent.
func NotStarted(err error) error {
	if err == nil {
		return nil
	}
	return &NotStartedError{err: err}
}

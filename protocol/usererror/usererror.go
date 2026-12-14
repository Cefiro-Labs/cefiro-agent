// Package usererror holds the one error type whose text may reach a client.
// A producer of a validation or domain refusal returns it; the error writers
// answer its text and withhold every other error's
// (docs/specs/api-contracts-and-errors.md, criterion 24). It is a leaf so that
// the domain packages (gitops, rook, resourcepolicy) can return it.
package usererror

import (
	"fmt"
)

// UserError is an error whose text our own code wrote for the client.
type UserError struct {
	Message string
	Cause   error
}

func (e *UserError) Error() string { return e.Message }

// Unwrap keeps errors.Is/As working through a sentinel the refusal wraps.
func (e *UserError) Unwrap() error { return e.Cause }

// New is a user-facing error with the given client-safe text.
func New(message string) *UserError { return &UserError{Message: message} }

// Errorf formats a user-facing error like fmt.Errorf; every %w operand stays
// reachable through errors.Is/As. The whole formatted text, operands included,
// reaches the client: wrap only errors about the caller's own input, never a
// database, network or Kubernetes error.
func Errorf(format string, args ...any) *UserError {
	err := fmt.Errorf(format, args...)
	return &UserError{Message: err.Error(), Cause: err}
}

// Wrapping returns the error with cause reachable through errors.Is/As.
func (e *UserError) Wrapping(cause error) *UserError {
	return &UserError{Message: e.Message, Cause: cause}
}

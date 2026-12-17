package rgwadmin

import (
	"errors"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// Error is the only error the executor returns: a refusal code of the spec's
// Refusals table. Its text is the code's fixed text, never a gateway text.
type Error struct {
	Code     api.Code
	Mutation bool // which variant of the text applies
	// PreRead marks a failure of the read that precedes a write: nothing was
	// sent that changes the gateway, whatever the code says (criterion 37).
	PreRead bool
}

// Error returns the fixed text of the code.
func (e *Error) Error() string { return api.Text(e.Code, e.Mutation) }

// RGWCode is the code the command handler turns into the status.
func (e *Error) RGWCode() api.Code { return e.Code }

// MutationNotStarted is true for the refusals before the gateway changed
// anything (the handler's evidence interface).
func (e *Error) MutationNotStarted() bool { return e.PreRead || api.NotStarted(e.Code) }

// preReadFailure turns a failure of the guard read into a not-started refusal
// that keeps the read's code and carries the read variant of its text.
func preReadFailure(err error) error {
	var e *Error
	if errors.As(err, &e) {
		return &Error{Code: e.Code, PreRead: true}
	}
	return err
}

func refuse(code api.Code, mutation bool) error { return &Error{Code: code, Mutation: mutation} }

// CodeOf reads the code of an error returned by Execute.
func CodeOf(err error) (api.Code, bool) {
	var e *Error
	if errors.As(err, &e) {
		return e.Code, true
	}
	return "", false
}

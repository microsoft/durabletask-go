// Package payloaderr classifies large-payload store failures. It is separate
// from internal/largepayload so that payload stores can mark errors without an
// import cycle.
package payloaderr

import (
	"errors"

	"github.com/microsoft/durabletask-go/api"
)

// ErrorTypePermanentFailure is the failure type the worker reports when it fails
// a work item because a payload can never be stored or read.
const ErrorTypePermanentFailure api.ErrorType = "LargePayloadPermanentFailure"

type permanentError struct {
	err error
}

func (e *permanentError) Error() string { return e.err.Error() }

func (e *permanentError) Unwrap() error { return e.err }

// NonRetriable marks failure details built from this error as non-retriable.
func (*permanentError) NonRetriable() bool { return true }

func (*permanentError) DurableTaskErrorType() api.ErrorType { return ErrorTypePermanentFailure }

// Permanent marks err as a failure that a retry with the same input and
// configuration cannot fix. Failure details built from it are non-retriable.
func Permanent(err error) error {
	if err == nil || IsMarked(err) {
		return err
	}
	return &permanentError{err: err}
}

// IsMarked reports whether err or an error it wraps was marked with Permanent.
func IsMarked(err error) bool {
	var marked *permanentError
	return errors.As(err, &marked)
}

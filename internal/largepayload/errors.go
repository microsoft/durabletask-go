package largepayload

import (
	"context"
	"errors"
	"strings"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/payloaderr"
	"github.com/microsoft/durabletask-go/internal/protos"
)

// Permanent marks err as permanent so that failure details built from it are
// non-retriable.
func Permanent(err error) error { return payloaderr.Permanent(err) }

// IsPermanent reports whether a payload error repeats on every retry with the
// same input and configuration: a payload above the configured maximum, a
// malformed, disallowed, or missing reference, an integrity mismatch, or an
// error a store marked as permanent. Cancellation and unclassified store
// errors are not permanent, so the work item is retried.
func IsPermanent(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return payloaderr.IsMarked(err) ||
		errors.Is(err, api.ErrLargePayloadTooLarge) ||
		errors.Is(err, api.ErrLargePayloadReference) ||
		errors.Is(err, api.ErrLargePayloadIntegrity)
}

// maxFailureMessageBytes bounds the message of a permanent payload failure. The
// failure can be copied once per entity operation, so it carries no inner
// failure chain, as in the Python SDK.
const maxFailureMessageBytes = 1024

// FailureDetails returns compact, non-retriable failure details for a payload
// error that can never succeed on retry.
func FailureDetails(err error) *protos.TaskFailureDetails {
	message := err.Error()
	if len(message) > maxFailureMessageBytes {
		message = message[:maxFailureMessageBytes]
	}
	// Protobuf strings must be valid UTF-8, or the completion can't be sent.
	message = strings.ToValidUTF8(message, "")
	return &protos.TaskFailureDetails{
		ErrorType:      string(payloaderr.ErrorTypePermanentFailure),
		ErrorMessage:   message,
		IsNonRetriable: true,
	}
}

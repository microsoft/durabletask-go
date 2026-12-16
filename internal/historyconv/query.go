package historyconv

import (
	"errors"
	"fmt"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/helpers"
)

// NormalizeStreamRequest validates the arguments shared by every
// StreamOrchestrationHistory implementation and applies query defaults.
func NormalizeStreamRequest(
	id api.InstanceID,
	query api.HistoryQuery,
	handler api.HistoryEventHandler,
) (api.HistoryQuery, error) {
	if id == api.EmptyInstanceID {
		return api.HistoryQuery{}, api.WrapInvalidArgument(errors.New("instance ID cannot be empty"))
	}
	if err := helpers.ValidateOrchestrationInstanceID(string(id)); err != nil {
		return api.HistoryQuery{}, api.WrapInvalidArgument(err)
	}
	if handler == nil {
		return api.HistoryQuery{}, api.WrapInvalidArgument(errors.New("history event handler is required"))
	}
	return api.NormalizeHistoryQuery(query)
}

// Collect buffers a bounded history snapshot from a streaming history read.
func Collect(
	id api.InstanceID,
	query api.HistoryQuery,
	stream func(api.HistoryEventHandler) error,
) (*api.OrchestrationHistory, error) {
	result := &api.OrchestrationHistory{InstanceID: id}
	executionID, _, err := StreamValidated(query, stream, func(event *api.HistoryEvent) error {
		result.Events = append(result.Events, event)
		return nil
	})
	if err != nil {
		return nil, err
	}
	result.ExecutionID = executionID
	return result, nil
}

// StreamValidated applies the same aggregate limits and observed execution
// identity checks as Collect without retaining events. stream must invoke its
// handler serially and stop on a handler error. Success includes validation of
// the end of the stream; callers must not publish output before this returns.
func StreamValidated(
	query api.HistoryQuery,
	stream func(api.HistoryEventHandler) error,
	handler api.HistoryEventHandler,
) (executionID string, eventCount int, err error) {
	normalized, err := api.NormalizeHistoryQuery(query)
	if err != nil {
		return "", 0, err
	}
	totalBytes := 0
	validate := func(event *api.HistoryEvent) error {
		if event == nil {
			return errors.New("history event must not be nil")
		}
		if eventCount >= normalized.MaxEvents {
			return fmt.Errorf("%w: limit %d", api.ErrHistoryLimitExceeded, normalized.MaxEvents)
		}
		if isExecutionStarted(event) {
			observed, err := checkExecutionStarted(event, normalized.ExecutionID, executionID)
			if err != nil {
				return err
			}
			executionID = observed
		}
		totalBytes = addSize(totalBytes, ApproximateEventSize(event))
		if totalBytes > normalized.MaxBytes {
			return fmt.Errorf("%w: byte limit %d", api.ErrHistoryLimitExceeded, normalized.MaxBytes)
		}
		eventCount++
		return handler(event)
	}
	var handlerErr error
	err = stream(func(event *api.HistoryEvent) error {
		if handlerErr == nil {
			handlerErr = validate(event)
		}
		return handlerErr
	})
	if handlerErr != nil {
		return "", eventCount, handlerErr
	}
	if err != nil {
		return "", eventCount, err
	}
	if normalized.ExecutionID != "" && executionID == "" {
		return "", eventCount, missingExecutionStarted(normalized.ExecutionID)
	}
	return executionID, eventCount, nil
}

// PinExecution wraps the handler of a streamed history read that requests
// query.ExecutionID. The handler receives only events of the requested
// execution: events before the first ExecutionStarted event are held until it
// confirms the execution, and a later ExecutionStarted for another execution
// fails the read. Held events are bounded by query.MaxEvents and
// query.MaxBytes. Call finish after the stream ends without error; it reports
// a history with no ExecutionStarted event. An unpinned query returns handler
// unchanged. Errors match those of StreamValidated.
func PinExecution(
	query api.HistoryQuery,
	handler api.HistoryEventHandler,
) (pinned api.HistoryEventHandler, finish func() error, err error) {
	normalized, err := api.NormalizeHistoryQuery(query)
	if err != nil {
		return nil, nil, err
	}
	if normalized.ExecutionID == "" {
		return handler, func() error { return nil }, nil
	}
	var (
		observed  string
		held      []*api.HistoryEvent
		heldBytes int
	)
	pinned = func(event *api.HistoryEvent) error {
		if event != nil && isExecutionStarted(event) {
			executionID, err := checkExecutionStarted(event, normalized.ExecutionID, observed)
			if err != nil {
				return err
			}
			observed = executionID
		}
		if observed != "" {
			for len(held) > 0 {
				next := held[0]
				held[0] = nil
				held = held[1:]
				if err := handler(next); err != nil {
					return err
				}
			}
			return handler(event)
		}
		if len(held) >= normalized.MaxEvents {
			return fmt.Errorf("%w: limit %d", api.ErrHistoryLimitExceeded, normalized.MaxEvents)
		}
		heldBytes = addSize(heldBytes, ApproximateEventSize(event))
		if heldBytes > normalized.MaxBytes {
			return fmt.Errorf("%w: byte limit %d", api.ErrHistoryLimitExceeded, normalized.MaxBytes)
		}
		held = append(held, event)
		return nil
	}
	finish = func() error {
		if observed == "" {
			return missingExecutionStarted(normalized.ExecutionID)
		}
		return nil
	}
	return pinned, finish, nil
}

func isExecutionStarted(event *api.HistoryEvent) bool {
	return event.ExecutionStarted != nil || event.Type == api.HistoryEventExecutionStarted
}

// checkExecutionStarted validates an ExecutionStarted event against the
// requested execution, if any, and the execution observed so far, and returns
// the event's execution ID.
func checkExecutionStarted(event *api.HistoryEvent, requested, observed string) (string, error) {
	started := event.ExecutionStarted
	if started == nil || started.ExecutionID == "" {
		return "", executionMismatch("history ExecutionStarted event is missing an execution ID")
	}
	if requested != "" && started.ExecutionID != requested {
		return "", executionMismatch("history execution ID %q does not match requested execution %q",
			started.ExecutionID, requested)
	}
	if observed != "" && started.ExecutionID != observed {
		return "", executionMismatch("history contains conflicting execution IDs %q and %q",
			observed, started.ExecutionID)
	}
	return started.ExecutionID, nil
}

func missingExecutionStarted(requested string) error {
	return executionMismatch("history is missing an ExecutionStarted event for requested execution %q", requested)
}

// executionMismatchError keeps the existing message of an execution identity
// failure and lets callers match it with api.ErrHistoryExecutionMismatch.
type executionMismatchError struct {
	message string
}

func (e *executionMismatchError) Error() string { return e.message }

func (e *executionMismatchError) Unwrap() error { return api.ErrHistoryExecutionMismatch }

func executionMismatch(format string, args ...any) error {
	return &executionMismatchError{message: fmt.Sprintf(format, args...)}
}

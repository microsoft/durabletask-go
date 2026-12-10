package helpers

import "context"

// RejectAllWorkItemFilterName is the sentinel orchestration/activity name a
// worker advertises when its registry matches nothing, so the scheduler sends
// it no work instead of falling back to unfiltered delivery.
const RejectAllWorkItemFilterName = "\x00__durabletask_reject_all__"

type activityExecutionIDKey struct{}

// ContextWithActivityExecutionID records the orchestration execution ID that
// the backend named on a delivered activity work item. The worker sets it so
// the task executor can expose it in api.ActivityContextInfo.
func ContextWithActivityExecutionID(ctx context.Context, executionID string) context.Context {
	return context.WithValue(ctx, activityExecutionIDKey{}, executionID)
}

// ActivityExecutionIDFromContext returns the execution ID recorded by
// [ContextWithActivityExecutionID], or "" when none was recorded.
func ActivityExecutionIDFromContext(ctx context.Context) string {
	executionID, _ := ctx.Value(activityExecutionIDKey{}).(string)
	return executionID
}

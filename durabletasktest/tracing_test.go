package durabletasktest_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/client"
	"github.com/microsoft/durabletask-go/durabletasktest"
	"github.com/microsoft/durabletask-go/task"
	"github.com/microsoft/durabletask-go/tracing"
)

func newTracedHost(t *testing.T, r *task.TaskRegistry) (*durabletasktest.Host, *tracetest.SpanRecorder) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(
		tracing.WithIDGenerator(nil),
		tracing.WithSampler(nil),
		sdktrace.WithSpanProcessor(recorder),
	)
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	host := durabletasktest.New(t, r, durabletasktest.WithWorkerOptions(client.WithWorkerTracerProvider(provider)))
	return host, recorder
}

func tracedSpans(recorder *tracetest.SpanRecorder, name string, kind trace.SpanKind) []sdktrace.ReadOnlySpan {
	var matches []sdktrace.ReadOnlySpan
	for _, span := range recorder.Ended() {
		if span.Name() == name && span.SpanKind() == kind {
			matches = append(matches, span)
		}
	}
	return matches
}

func requireUniqueSpanIDs(t *testing.T, recorder *tracetest.SpanRecorder) {
	t.Helper()
	seen := make(map[trace.SpanID]string)
	for _, span := range recorder.Ended() {
		id := span.SpanContext().SpanID()
		require.NotContains(t, seen, id, "span %s reuses the ID of %s", span.Name(), seen[id])
		seen[id] = span.Name()
	}
}

func requireLinkedTo(t *testing.T, span, target sdktrace.ReadOnlySpan) {
	t.Helper()
	for _, link := range span.Links() {
		if link.SpanContext.TraceID() == target.SpanContext().TraceID() &&
			link.SpanContext.SpanID() == target.SpanContext().SpanID() {
			return
		}
	}
	require.Fail(t, "span is not linked to the orchestration", span.Name())
}

func TestTracingOversizedEntityBatchReportsWorkerOutcome(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddEntityN("large", func(*task.EntityContext) (any, error) {
		return strings.Repeat("x", 5<<20), nil
	}))
	id := api.NewEntityID("large", "a")
	require.NoError(t, registry.AddOrchestratorN("CallLarge", func(ctx *task.OrchestrationContext) (any, error) {
		err := ctx.CallEntity(id, "get").Await(nil)
		var failed *task.EntityOperationFailedError
		if !errors.As(err, &failed) {
			return nil, errors.New("expected an entity operation failure")
		}
		return string(failed.FailureDetails.ErrorType), nil
	}))
	host, recorder := newTracedHost(t, registry)
	metadata := run(t, host, "CallLarge")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var failureType string
	require.NoError(t, metadata.ReadOutput(&failureType))
	require.Equal(t, "EntityResultTooLarge", failureType)

	var spans []sdktrace.ReadOnlySpan
	require.Eventually(t, func() bool {
		spans = tracedSpans(recorder, "entity:large:get", trace.SpanKindServer)
		return len(spans) > 0
	}, 10*time.Second, 5*time.Millisecond)
	require.Len(t, spans, 1)
	require.Equal(t, codes.Unset, spans[0].Status().Code)
}

// orchestrationSpanWithStatus waits for an orchestration span: the worker
// exports it after the backend accepts the completion, which can be after
// the client observes the terminal status.
func orchestrationSpanWithStatus(t *testing.T, recorder *tracetest.SpanRecorder, name, status string) sdktrace.ReadOnlySpan {
	t.Helper()
	var found sdktrace.ReadOnlySpan
	require.Eventually(t, func() bool {
		for _, span := range tracedSpans(recorder, name, trace.SpanKindServer) {
			for _, attr := range span.Attributes() {
				if attr.Key == "durabletask.task.status" && attr.Value.AsString() == status {
					found = span
					return true
				}
			}
		}
		return false
	}, 10*time.Second, 5*time.Millisecond, "%s %s span not exported", name, status)
	return found
}

func TestTracingClientPropagatesCallerSamplingDecision(t *testing.T) {
	state, err := trace.ParseTraceState("vendor=value")
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		flags trace.TraceFlags
	}{
		{name: "unsampled", flags: 0},
		{name: "sampled", flags: trace.FlagsSampled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen atomic.Value
			r := task.NewTaskRegistry()
			require.NoError(t, r.AddActivityN("Step", func(ctx task.ActivityContext) (any, error) {
				seen.Store(trace.SpanContextFromContext(ctx.Context()))
				return nil, nil
			}))
			require.NoError(t, r.AddOrchestratorN("Work", func(ctx *task.OrchestrationContext) (any, error) {
				return nil, ctx.CallActivity("Step").Await(nil)
			}))
			host, recorder := newTracedHost(t, r)
			caller := trace.NewSpanContext(trace.SpanContextConfig{
				TraceID:    trace.TraceID{0xa, 1},
				SpanID:     trace.SpanID{0xb, 1},
				TraceFlags: tc.flags,
				TraceState: state,
			})
			ctx := trace.ContextWithSpanContext(testContext(t), caller)
			id, err := host.Client().ScheduleNewOrchestration(ctx, "Work")
			require.NoError(t, err)
			completed, err := host.Client().WaitForOrchestrationCompletion(testContext(t), id)
			require.NoError(t, err)
			require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.RuntimeStatus)

			activity := seen.Load().(trace.SpanContext)
			require.Equal(t, caller.TraceID(), activity.TraceID())
			require.Equal(t, tc.flags.IsSampled(), activity.IsSampled())
			require.Equal(t, "vendor=value", activity.TraceState().String())
			if !tc.flags.IsSampled() {
				require.Never(t, func() bool { return len(recorder.Ended()) > 0 }, 200*time.Millisecond, 10*time.Millisecond,
					"an unsampled caller must not start a sampled trace")
				return
			}
			orchestration := orchestrationSpanWithStatus(t, recorder, "orchestration:Work", "Completed")
			require.Equal(t, caller.TraceID(), orchestration.SpanContext().TraceID())
			require.Equal(t, caller.SpanID(), orchestration.Parent().SpanID())
		})
	}
}

func TestTracingRewindKeepsRetainedActivityInSchedulingTrace(t *testing.T) {
	var repaired atomic.Bool
	var startedOnce, releaseOnce sync.Once
	started, release := make(chan struct{}), make(chan struct{})
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Slow", func(ctx task.ActivityContext) (any, error) {
		startedOnce.Do(func() { close(started) })
		select {
		case <-release:
			return nil, nil
		case <-ctx.Context().Done():
			return nil, ctx.Context().Err()
		}
	}))
	require.NoError(t, r.AddActivityN("Flaky", func(ctx task.ActivityContext) (any, error) {
		select {
		case <-started:
		case <-ctx.Context().Done():
			return nil, ctx.Context().Err()
		}
		if !repaired.Load() {
			return nil, errors.New("dependency unavailable")
		}
		return nil, nil
	}))
	require.NoError(t, r.AddOrchestratorN("Retained", func(ctx *task.OrchestrationContext) (any, error) {
		slow := ctx.CallActivity("Slow")
		if err := ctx.CallActivity("Flaky").Await(nil); err != nil {
			return nil, err
		}
		return nil, slow.Await(nil)
	}))
	host, recorder := newTracedHost(t, r)
	t.Cleanup(unblock)
	ctx := testContext(t)
	failed := run(t, host, "Retained", api.WithInstanceID("retained"))
	require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)

	repaired.Store(true)
	require.NoError(t, host.Client().RewindInstance(ctx, failed.InstanceID))
	require.Eventually(t, func() bool {
		metadata, fetchErr := host.Client().FetchOrchestrationMetadata(ctx, failed.InstanceID)
		return fetchErr == nil && metadata.ExecutionID != failed.ExecutionID
	}, 10*time.Second, 5*time.Millisecond)
	unblock()
	completed, err := host.Client().WaitForOrchestrationCompletion(ctx, failed.InstanceID)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.RuntimeStatus)

	original := orchestrationSpanWithStatus(t, recorder, "orchestration:Retained", "Failed")
	rewound := orchestrationSpanWithStatus(t, recorder, "orchestration:Retained", "Completed")
	require.NotEqual(t, original.SpanContext().TraceID(), rewound.SpanContext().TraceID())

	execution := tracedSpans(recorder, "activity:Slow", trace.SpanKindServer)
	require.Len(t, execution, 1)
	scheduling := tracedSpans(recorder, "activity:Slow", trace.SpanKindClient)
	require.Len(t, scheduling, 1)
	require.Equal(t, original.SpanContext().TraceID(), scheduling[0].SpanContext().TraceID())
	require.Equal(t, execution[0].Parent().TraceID(), scheduling[0].SpanContext().TraceID())
	require.Equal(t, execution[0].Parent().SpanID(), scheduling[0].SpanContext().SpanID())
	requireLinkedTo(t, scheduling[0], rewound)
	requireUniqueSpanIDs(t, recorder)
}

func TestTracingRewindRenewsFailedChildSchedulingSpan(t *testing.T) {
	var repaired atomic.Bool
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("ChildStep", func(task.ActivityContext) (any, error) {
		if !repaired.Load() {
			return nil, errors.New("dependency unavailable")
		}
		return nil, nil
	}))
	require.NoError(t, r.AddOrchestratorN("Child", func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.CallActivity("ChildStep").Await(nil)
	}))
	require.NoError(t, r.AddOrchestratorN("Parent", func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.CallSubOrchestrator("Child", task.WithSubOrchestrationInstanceID("traced-child")).Await(nil)
	}))
	host, recorder := newTracedHost(t, r)
	ctx := testContext(t)
	failed := run(t, host, "Parent", api.WithInstanceID("traced-parent"))
	require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)

	repaired.Store(true)
	require.NoError(t, host.Client().RewindInstance(ctx, failed.InstanceID))
	completed, err := host.Client().WaitForOrchestrationCompletion(ctx, failed.InstanceID)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.RuntimeStatus)

	rewound := orchestrationSpanWithStatus(t, recorder, "orchestration:Parent", "Completed")
	recoveredChild := orchestrationSpanWithStatus(t, recorder, "orchestration:Child", "Completed")
	scheduling := tracedSpans(recorder, "orchestration:Child", trace.SpanKindClient)
	require.Len(t, scheduling, 2)
	var attempt, recovery sdktrace.ReadOnlySpan
	for _, span := range scheduling {
		if span.Status().Code == codes.Error {
			attempt = span
		} else {
			recovery = span
		}
	}
	require.NotNil(t, attempt)
	require.NotNil(t, recovery)
	require.Equal(t, attempt.SpanContext().TraceID(), recoveredChild.SpanContext().TraceID())
	require.Equal(t, attempt.SpanContext().SpanID(), recoveredChild.Parent().SpanID())
	require.Equal(t, attempt.SpanContext().TraceID(), recovery.SpanContext().TraceID())
	require.NotEqual(t, attempt.SpanContext().SpanID(), recovery.SpanContext().SpanID())
	requireLinkedTo(t, recovery, rewound)
	requireUniqueSpanIDs(t, recorder)
}

func TestTracingRewindKeepsPendingChildSchedulingSpan(t *testing.T) {
	var repaired atomic.Bool
	var startedOnce, releaseOnce sync.Once
	started, release := make(chan struct{}), make(chan struct{})
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Slow", func(ctx task.ActivityContext) (any, error) {
		startedOnce.Do(func() { close(started) })
		select {
		case <-release:
			return nil, nil
		case <-ctx.Context().Done():
			return nil, ctx.Context().Err()
		}
	}))
	require.NoError(t, r.AddActivityN("Flaky", func(ctx task.ActivityContext) (any, error) {
		select {
		case <-started:
		case <-ctx.Context().Done():
			return nil, ctx.Context().Err()
		}
		if !repaired.Load() {
			return nil, errors.New("dependency unavailable")
		}
		return nil, nil
	}))
	require.NoError(t, r.AddOrchestratorN("SlowChild", func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.CallActivity("Slow").Await(nil)
	}))
	require.NoError(t, r.AddOrchestratorN("Waiting", func(ctx *task.OrchestrationContext) (any, error) {
		child := ctx.CallSubOrchestrator("SlowChild", task.WithSubOrchestrationInstanceID("pending-child"))
		if err := ctx.CallActivity("Flaky").Await(nil); err != nil {
			return nil, err
		}
		return nil, child.Await(nil)
	}))
	host, recorder := newTracedHost(t, r)
	t.Cleanup(unblock)
	ctx := testContext(t)
	failed := run(t, host, "Waiting", api.WithInstanceID("waiting-parent"))
	require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)

	repaired.Store(true)
	require.NoError(t, host.Client().RewindInstance(ctx, failed.InstanceID))
	require.Eventually(t, func() bool {
		metadata, fetchErr := host.Client().FetchOrchestrationMetadata(ctx, failed.InstanceID)
		return fetchErr == nil && metadata.ExecutionID != failed.ExecutionID
	}, 10*time.Second, 5*time.Millisecond)
	unblock()
	completed, err := host.Client().WaitForOrchestrationCompletion(ctx, failed.InstanceID)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.RuntimeStatus)

	original := orchestrationSpanWithStatus(t, recorder, "orchestration:Waiting", "Failed")
	rewound := orchestrationSpanWithStatus(t, recorder, "orchestration:Waiting", "Completed")
	child := orchestrationSpanWithStatus(t, recorder, "orchestration:SlowChild", "Completed")
	scheduling := tracedSpans(recorder, "orchestration:SlowChild", trace.SpanKindClient)
	require.Len(t, scheduling, 1)
	require.Equal(t, original.SpanContext().TraceID(), scheduling[0].SpanContext().TraceID())
	require.Equal(t, scheduling[0].SpanContext().TraceID(), child.SpanContext().TraceID())
	require.Equal(t, scheduling[0].SpanContext().SpanID(), child.Parent().SpanID())
	requireLinkedTo(t, scheduling[0], rewound)
	requireUniqueSpanIDs(t, recorder)
}

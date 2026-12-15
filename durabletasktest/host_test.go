package durabletasktest_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/client"
	"github.com/microsoft/durabletask-go/durabletasktest"
	"github.com/microsoft/durabletask-go/task"
)

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func run(t *testing.T, host *durabletasktest.Host, name string, opts ...api.NewOrchestrationOptions) *api.OrchestrationMetadata {
	t.Helper()
	ctx := testContext(t)
	id, err := host.Client().ScheduleNewOrchestration(ctx, name, opts...)
	require.NoError(t, err)
	metadata, err := host.Client().WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	return metadata
}

func TestActivitySequence(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Hello", func(ctx task.ActivityContext) (any, error) {
		var name string
		if err := ctx.GetInput(&name); err != nil {
			return nil, err
		}
		return "Hello, " + name + "!", nil
	}))
	require.NoError(t, r.AddOrchestratorN("Sequence", func(ctx *task.OrchestrationContext) (any, error) {
		var results []string
		for _, city := range []string{"Tokyo", "London", "Seattle"} {
			var result string
			if err := ctx.CallActivity("Hello", task.WithActivityInput(city)).Await(&result); err != nil {
				return nil, err
			}
			results = append(results, result)
		}
		return results, nil
	}))
	host := durabletasktest.New(t, r)

	metadata := run(t, host, "Sequence")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var output []string
	require.NoError(t, metadata.ReadOutput(&output))
	assert.Equal(t, []string{"Hello, Tokyo!", "Hello, London!", "Hello, Seattle!"}, output)

	history, err := host.Client().GetOrchestrationHistory(testContext(t), metadata.InstanceID, api.HistoryQuery{})
	require.NoError(t, err)
	assert.Equal(t, metadata.ExecutionID, history.ExecutionID)
	scheduled := 0
	for _, event := range history.Events {
		if event.Type == api.HistoryEventTaskScheduled {
			scheduled++
		}
	}
	assert.Equal(t, 3, scheduled)
	assert.Equal(t, api.HistoryEventExecutionCompleted, history.Events[len(history.Events)-1].Type)
}

func TestFanOutFanIn(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Square", func(ctx task.ActivityContext) (any, error) {
		var n int
		if err := ctx.GetInput(&n); err != nil {
			return nil, err
		}
		return n * n, nil
	}))
	require.NoError(t, r.AddOrchestratorN("FanOut", func(ctx *task.OrchestrationContext) (any, error) {
		tasks := make([]task.Task, 10)
		for i := range tasks {
			tasks[i] = ctx.CallActivity("Square", task.WithActivityInput(i))
		}
		sum := 0
		for _, t := range tasks {
			var n int
			if err := t.Await(&n); err != nil {
				return nil, err
			}
			sum += n
		}
		return sum, nil
	}))
	host := durabletasktest.New(t, r)

	metadata := run(t, host, "FanOut")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var sum int
	require.NoError(t, metadata.ReadOutput(&sum))
	assert.Equal(t, 285, sum)
}

func TestActivityFailureFailsOrchestration(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Fail", func(task.ActivityContext) (any, error) {
		return nil, errors.New("boom")
	}))
	require.NoError(t, r.AddOrchestratorN("CallsFail", func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.CallActivity("Fail").Await(nil)
	}))
	host := durabletasktest.New(t, r)

	metadata := run(t, host, "CallsFail")
	require.Equal(t, api.RUNTIME_STATUS_FAILED, metadata.RuntimeStatus)
	require.NotNil(t, metadata.FailureDetails)
	assert.Contains(t, metadata.FailureDetails.ErrorMessage, "boom")
}

func TestActivityConcurrencyDoesNotBlockOrchestrationDispatch(t *testing.T) {
	clientCh := make(chan *client.TaskHubGrpcClient, 1)
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("WaitForOrchestration", func(ctx task.ActivityContext) (any, error) {
		c := <-clientCh
		id, err := c.ScheduleNewOrchestration(ctx.Context(), "Notify")
		if err != nil {
			return nil, err
		}
		_, err = c.WaitForOrchestrationCompletion(ctx.Context(), id)
		return nil, err
	}))
	require.NoError(t, r.AddActivityN("Other", func(task.ActivityContext) (any, error) {
		return nil, nil
	}))
	require.NoError(t, r.AddOrchestratorN("FanOut", func(ctx *task.OrchestrationContext) (any, error) {
		wait := ctx.CallActivity("WaitForOrchestration")
		other := ctx.CallActivity("Other")
		if err := wait.Await(nil); err != nil {
			return nil, err
		}
		return nil, other.Await(nil)
	}))
	require.NoError(t, r.AddOrchestratorN("Notify", func(*task.OrchestrationContext) (any, error) {
		return "notified", nil
	}))
	host := durabletasktest.New(t, r,
		durabletasktest.WithWorkerOptions(client.WithMaxConcurrentActivityWorkItems(1)),
	)
	clientCh <- host.Client()

	metadata := run(t, host, "FanOut")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
}

func TestLargeReplayHistory(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Echo", func(ctx task.ActivityContext) (any, error) {
		var input string
		if err := ctx.GetInput(&input); err != nil {
			return nil, err
		}
		return input, nil
	}))
	require.NoError(t, r.AddOrchestratorN("EchoHistory", func(ctx *task.OrchestrationContext) (any, error) {
		var input string
		if err := ctx.GetInput(&input); err != nil {
			return nil, err
		}
		for range 8 {
			var result string
			if err := ctx.CallActivity("Echo", task.WithActivityInput(input)).Await(&result); err != nil {
				return nil, err
			}
			input = result
		}
		return len(input), nil
	}))
	host := durabletasktest.New(t, r)

	metadata := run(t, host, "EchoHistory", api.WithInput(strings.Repeat("x", 384<<10)))
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var length int
	require.NoError(t, metadata.ReadOutput(&length))
	assert.Equal(t, 384<<10, length)
}

func TestEventsLargerThanOneMessageAreDeliveredAcrossTurns(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("TwoEvents", func(ctx *task.OrchestrationContext) (any, error) {
		total := 0
		for _, name := range []string{"A", "B"} {
			var payload string
			if err := ctx.WaitForSingleEvent(name, time.Minute).Await(&payload); err != nil {
				return nil, err
			}
			total += len(payload)
		}
		return total, nil
	}))
	host := durabletasktest.New(t, r)
	ctx := testContext(t)

	// Raise both events before the scheduled start so they are pending together
	// and exceed the 4 MiB message limit as a single turn.
	id, err := host.Client().ScheduleNewOrchestration(ctx, "TwoEvents", api.WithStartTime(time.Now().Add(500*time.Millisecond)))
	require.NoError(t, err)
	payload := strings.Repeat("x", 3<<20)
	require.NoError(t, host.Client().RaiseEvent(ctx, id, "A", api.WithEventPayload(payload)))
	require.NoError(t, host.Client().RaiseEvent(ctx, id, "B", api.WithEventPayload(payload)))
	metadata, err := host.Client().WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var total int
	require.NoError(t, metadata.ReadOutput(&total))
	assert.Equal(t, 2*len(payload), total)
}

func TestOversizedActivityResultFailsOnce(t *testing.T) {
	var executions atomic.Int32
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Big", func(task.ActivityContext) (any, error) {
		executions.Add(1)
		return strings.Repeat("x", 5<<20), nil
	}))
	require.NoError(t, r.AddOrchestratorN("CallsBig", func(ctx *task.OrchestrationContext) (any, error) {
		err := ctx.CallActivity("Big").Await(nil)
		var failed *task.TaskFailedError
		if !errors.As(err, &failed) {
			return nil, fmt.Errorf("expected a task failure, got %w", err)
		}
		return failed.FailureDetails, nil
	}))
	host := durabletasktest.New(t, r)

	metadata := run(t, host, "CallsBig")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var failure api.FailureDetails
	require.NoError(t, metadata.ReadOutput(&failure))
	assert.Equal(t, api.ErrorType("ActivityResponseTooLarge"), failure.ErrorType)
	assert.Contains(t, failure.ErrorMessage, "4194304-byte")
	assert.True(t, failure.NonRetriable())
	assert.Equal(t, int32(1), executions.Load())
}

func TestRequestsOverMessageLimitAreRejected(t *testing.T) {
	host := durabletasktest.New(t, task.NewTaskRegistry())

	_, err := host.Client().ScheduleNewOrchestration(testContext(t), "Any",
		api.WithInput(strings.Repeat("x", 5<<20)))
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
}

func TestNewHostPreservesStartupContextAndDetachesAfterStart(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("Complete", func(*task.OrchestrationContext) (any, error) {
		return "done", nil
	}))

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := durabletasktest.NewHost(canceled, r)
	require.ErrorIs(t, err, context.Canceled)

	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	_, err = durabletasktest.NewHost(expired, r)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	startup, cancelStartup := context.WithCancel(context.Background())
	host, err := durabletasktest.NewHost(startup, r)
	require.NoError(t, err)
	cancelStartup()
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, host.Close(closeCtx))
	})

	metadata := run(t, host, "Complete")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
}

func TestCloseCancelsStuckActivity(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("WaitForCancellation", func(ctx task.ActivityContext) (any, error) {
		close(started)
		<-ctx.Context().Done()
		close(stopped)
		return nil, ctx.Context().Err()
	}))
	require.NoError(t, r.AddOrchestratorN("Wait", func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.CallActivity("WaitForCancellation").Await(nil)
	}))
	host, err := durabletasktest.NewHost(context.Background(), r)
	require.NoError(t, err)
	_, err = host.Client().ScheduleNewOrchestration(testContext(t), "Wait")
	require.NoError(t, err)
	<-started

	closeCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, host.Close(closeCtx), context.DeadlineExceeded)
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("activity was not canceled during host shutdown")
	}
}

func TestSynctestAdvancesDurableTimers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := task.NewTaskRegistry()
		require.NoError(t, r.AddOrchestratorN("LongTimer", func(ctx *task.OrchestrationContext) (any, error) {
			if err := ctx.CreateTimer(24 * time.Hour).Await(nil); err != nil {
				return nil, err
			}
			return "done", nil
		}))
		host := durabletasktest.New(t, r)
		id, err := host.Client().ScheduleNewOrchestration(context.Background(), "LongTimer")
		require.NoError(t, err)
		metadata, err := host.Client().WaitForOrchestrationCompletion(context.Background(), id)
		require.NoError(t, err)
		require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	})
}

func TestSubOrchestrations(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("Child", func(ctx *task.OrchestrationContext) (any, error) {
		var n int
		if err := ctx.GetInput(&n); err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, errors.New("negative input")
		}
		return n * 2, nil
	}))
	require.NoError(t, r.AddOrchestratorN("Parent", func(ctx *task.OrchestrationContext) (any, error) {
		var input int
		if err := ctx.GetInput(&input); err != nil {
			return nil, err
		}
		var result int
		err := ctx.CallSubOrchestrator("Child",
			task.WithSubOrchestratorInput(input),
			task.WithSubOrchestrationInstanceID(string(ctx.ID)+"-child"),
		).Await(&result)
		return result, err
	}))
	host := durabletasktest.New(t, r)

	metadata := run(t, host, "Parent", api.WithInput(21))
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var result int
	require.NoError(t, metadata.ReadOutput(&result))
	assert.Equal(t, 42, result)
	child, err := host.Client().FetchOrchestrationMetadata(testContext(t), metadata.InstanceID+"-child")
	require.NoError(t, err)
	assert.Equal(t, metadata.InstanceID, child.ParentInstanceID)

	metadata = run(t, host, "Parent", api.WithInput(-1))
	require.Equal(t, api.RUNTIME_STATUS_FAILED, metadata.RuntimeStatus)
	assert.Contains(t, metadata.FailureDetails.ErrorMessage, "negative input")
}

func TestTimersAndExternalEvents(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("Approval", func(ctx *task.OrchestrationContext) (any, error) {
		if err := ctx.CreateTimer(10 * time.Millisecond).Await(nil); err != nil {
			return nil, err
		}
		var approver string
		if err := ctx.WaitForSingleEvent("Approve", 5*time.Second).Await(&approver); err != nil {
			return nil, err
		}
		return approver, nil
	}))
	require.NoError(t, r.AddOrchestratorN("TimesOut", func(ctx *task.OrchestrationContext) (any, error) {
		err := ctx.WaitForSingleEvent("Never", 10*time.Millisecond).Await(nil)
		return errors.Is(err, task.ErrTaskCanceled), nil
	}))
	host := durabletasktest.New(t, r)
	ctx := testContext(t)

	id, err := host.Client().ScheduleNewOrchestration(ctx, "Approval")
	require.NoError(t, err)
	require.NoError(t, host.Client().RaiseEvent(ctx, id, "Approve", api.WithEventPayload("alice")))
	metadata, err := host.Client().WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var approver string
	require.NoError(t, metadata.ReadOutput(&approver))
	assert.Equal(t, "alice", approver)

	metadata = run(t, host, "TimesOut")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var timedOut bool
	require.NoError(t, metadata.ReadOutput(&timedOut))
	assert.True(t, timedOut)
}

func TestSendEventBetweenOrchestrations(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("Receiver", func(ctx *task.OrchestrationContext) (any, error) {
		var message string
		err := ctx.WaitForSingleEvent("Message", 5*time.Second).Await(&message)
		return message, err
	}))
	require.NoError(t, r.AddOrchestratorN("Sender", func(ctx *task.OrchestrationContext) (any, error) {
		var target string
		if err := ctx.GetInput(&target); err != nil {
			return nil, err
		}
		return nil, ctx.SendEvent(api.InstanceID(target), "Message", "ping")
	}))
	host := durabletasktest.New(t, r)
	ctx := testContext(t)

	receiver, err := host.Client().ScheduleNewOrchestration(ctx, "Receiver")
	require.NoError(t, err)
	_, err = host.Client().WaitForOrchestrationStart(ctx, receiver)
	require.NoError(t, err)
	run(t, host, "Sender", api.WithInput(string(receiver)))
	metadata, err := host.Client().WaitForOrchestrationCompletion(ctx, receiver)
	require.NoError(t, err)
	var message string
	require.NoError(t, metadata.ReadOutput(&message))
	assert.Equal(t, "ping", message)
}

func TestContinueAsNew(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("Counter", func(ctx *task.OrchestrationContext) (any, error) {
		var n int
		if err := ctx.GetInput(&n); err != nil {
			return nil, err
		}
		if n < 5 {
			ctx.ContinueAsNew(n + 1)
			return nil, nil
		}
		return n, nil
	}))
	host := durabletasktest.New(t, r)

	metadata := run(t, host, "Counter", api.WithInput(0))
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var n int
	require.NoError(t, metadata.ReadOutput(&n))
	assert.Equal(t, 5, n)

	history, err := host.Client().GetOrchestrationHistory(testContext(t), metadata.InstanceID, api.HistoryQuery{})
	require.NoError(t, err)
	started := 0
	for _, event := range history.Events {
		if event.Type == api.HistoryEventExecutionStarted {
			started++
		}
	}
	assert.Equal(t, 1, started, "history should contain only the final execution")
	assert.Equal(t, metadata.ExecutionID, history.ExecutionID)
}

func TestExecutionIDFormat(t *testing.T) {
	var repaired atomic.Bool
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Flaky", func(task.ActivityContext) (any, error) {
		if !repaired.Load() {
			return nil, errors.New("dependency unavailable")
		}
		return nil, nil
	}))
	require.NoError(t, r.AddOrchestratorN("Counter", func(ctx *task.OrchestrationContext) (any, error) {
		var n int
		if err := ctx.GetInput(&n); err != nil {
			return nil, err
		}
		if n < 2 {
			ctx.ContinueAsNew(n + 1)
			return nil, nil
		}
		return n, ctx.CallActivity("Flaky").Await(nil)
	}))
	host := durabletasktest.New(t, r)
	ctx := testContext(t)
	c := host.Client()
	seen := make(map[string]string)
	assertFormat := func(stage, executionID string) {
		t.Helper()
		// DTS assigns random UUIDs formatted as 32 lowercase hex characters.
		assert.Regexp(t, `^[0-9a-f]{32}$`, executionID, stage)
		if previous, ok := seen[executionID]; ok {
			assert.Failf(t, "execution ID reused", "%s reused the execution ID from %s", stage, previous)
		}
		seen[executionID] = stage
	}

	id, err := c.ScheduleNewOrchestration(ctx, "Counter", api.WithInput(2))
	require.NoError(t, err)
	started, err := c.WaitForOrchestrationStart(ctx, id)
	require.NoError(t, err)
	assertFormat("start", started.ExecutionID)
	failed, err := c.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)

	continued := run(t, host, "Counter", api.WithInput(0))
	require.Equal(t, api.RUNTIME_STATUS_FAILED, continued.RuntimeStatus)
	assertFormat("ContinueAsNew", continued.ExecutionID)
	history, err := c.GetOrchestrationHistory(ctx, continued.InstanceID, api.HistoryQuery{})
	require.NoError(t, err)
	assert.Equal(t, continued.ExecutionID, history.ExecutionID)

	restartedID, err := c.RestartInstance(ctx, id)
	require.NoError(t, err)
	require.Equal(t, id, restartedID)
	restarted, err := c.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_FAILED, restarted.RuntimeStatus)
	assertFormat("restart", restarted.ExecutionID)

	repaired.Store(true)
	require.NoError(t, c.RewindInstance(ctx, id, api.WithRewindReason("repaired")))
	rewound, err := c.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, rewound.RuntimeStatus)
	assertFormat("rewind", rewound.ExecutionID)
}

func TestTerminateSuspendAndResume(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("Waiter", func(ctx *task.OrchestrationContext) (any, error) {
		var value string
		err := ctx.WaitForSingleEvent("Go", time.Minute).Await(&value)
		return value, err
	}))
	require.NoError(t, r.AddOrchestratorN("WaitingParent", func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.CallSubOrchestrator("Waiter",
			task.WithSubOrchestrationInstanceID(string(ctx.ID)+"-child")).Await(nil)
	}))
	host := durabletasktest.New(t, r)
	ctx := testContext(t)
	c := host.Client()

	id, err := c.ScheduleNewOrchestration(ctx, "Waiter")
	require.NoError(t, err)
	_, err = c.WaitForOrchestrationStart(ctx, id)
	require.NoError(t, err)
	require.NoError(t, c.SuspendOrchestration(ctx, id, "pause"))
	metadata, err := c.FetchOrchestrationMetadata(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, api.RUNTIME_STATUS_SUSPENDED, metadata.RuntimeStatus)
	assert.ErrorIs(t, c.PurgeOrchestrationState(ctx, id), api.ErrNotCompleted)
	require.NoError(t, c.RaiseEvent(ctx, id, "Go", api.WithEventPayload("done")))
	require.NoError(t, c.ResumeOrchestration(ctx, id, "continue"))
	metadata, err = c.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	assert.ErrorIs(t, c.SuspendOrchestration(ctx, id, "too late"), api.ErrInvalidState)

	parent, err := c.ScheduleNewOrchestration(ctx, "WaitingParent")
	require.NoError(t, err)
	child := parent + "-child"
	require.Eventually(t, func() bool {
		m, err := c.FetchOrchestrationMetadata(ctx, child)
		return err == nil && m.RuntimeStatus == api.RUNTIME_STATUS_RUNNING
	}, 10*time.Second, 10*time.Millisecond)
	require.NoError(t, c.TerminateOrchestration(ctx, parent, api.WithOutput("stopped"), api.WithRecursiveTerminate(true)))
	for _, instance := range []api.InstanceID{parent, child} {
		metadata, err := c.WaitForOrchestrationCompletion(ctx, instance)
		require.NoError(t, err)
		assert.Equal(t, api.RUNTIME_STATUS_TERMINATED, metadata.RuntimeStatus, instance)
	}
}

func TestInstanceManagement(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("Echo", func(ctx *task.OrchestrationContext) (any, error) {
		var input string
		err := ctx.GetInput(&input)
		return input, err
	}))
	host := durabletasktest.New(t, r)
	ctx := testContext(t)
	c := host.Client()

	for i := range 3 {
		run(t, host, "Echo", api.WithInstanceID(api.InstanceID(fmt.Sprintf("echo-%d", i))), api.WithInput("hi"))
	}

	_, err := c.ScheduleNewOrchestration(ctx, "Echo", api.WithInstanceID("echo-0"))
	assert.ErrorIs(t, err, api.ErrDuplicateInstance)
	_, err = c.FetchOrchestrationMetadata(ctx, "missing")
	assert.ErrorIs(t, err, api.ErrInstanceNotFound)

	page, err := c.QueryInstances(ctx, api.OrchestrationQuery{InstanceIDPrefix: "echo-", PageSize: 2, FetchInputsAndOutputs: true})
	require.NoError(t, err)
	require.Len(t, page.Orchestrations, 2)
	assert.Equal(t, `"hi"`, page.Orchestrations[0].SerializedOutput)
	require.NotEmpty(t, page.ContinuationToken)
	page, err = c.QueryInstances(ctx, api.OrchestrationQuery{InstanceIDPrefix: "echo-", PageSize: 2, ContinuationToken: page.ContinuationToken})
	require.NoError(t, err)
	require.Len(t, page.Orchestrations, 1)
	assert.Empty(t, page.ContinuationToken)

	ids, err := c.ListInstanceIDs(ctx, api.InstanceIDQuery{RuntimeStatus: []api.OrchestrationStatus{api.RUNTIME_STATUS_COMPLETED}})
	require.NoError(t, err)
	assert.ElementsMatch(t, []api.InstanceID{"echo-0", "echo-1", "echo-2"}, ids.InstanceIDs)

	restarted, err := c.RestartInstance(ctx, "echo-0", api.WithRestartNewInstanceID(true))
	require.NoError(t, err)
	assert.NotEqual(t, api.InstanceID("echo-0"), restarted)
	metadata, err := c.WaitForOrchestrationCompletion(ctx, restarted)
	require.NoError(t, err)
	assert.Equal(t, `"hi"`, metadata.SerializedOutput)

	require.NoError(t, c.PurgeOrchestrationState(ctx, "echo-0"))
	assert.ErrorIs(t, c.PurgeOrchestrationState(ctx, "echo-0"), api.ErrInstanceNotFound)
	result, err := c.PurgeInstances(ctx, api.PurgeInstancesRequest{InstanceIDs: []api.InstanceID{"echo-1", "echo-2"}})
	require.NoError(t, err)
	assert.Equal(t, 2, result.DeletedInstanceCount)
	result, err = c.PurgeInstances(ctx, api.PurgeInstancesRequest{Filter: &api.PurgeInstanceFilter{
		RuntimeStatus: []api.OrchestrationStatus{api.RUNTIME_STATUS_COMPLETED},
	}})
	require.NoError(t, err)
	assert.Equal(t, 1, result.DeletedInstanceCount)
	assert.True(t, result.IsComplete)
}

func TestRewindRecovery(t *testing.T) {
	for _, mode := range []string{"activity", "child", "purged-child", "nested-child"} {
		t.Run(mode, func(t *testing.T) {
			var repaired atomic.Bool
			var goodCalls, failedCalls, parentGoodCalls atomic.Int32
			r := task.NewTaskRegistry()
			require.NoError(t, r.AddActivityN("Good", func(task.ActivityContext) (any, error) {
				goodCalls.Add(1)
				return "kept", nil
			}))
			require.NoError(t, r.AddActivityN("ParentGood", func(task.ActivityContext) (any, error) {
				parentGoodCalls.Add(1)
				return "parent", nil
			}))
			require.NoError(t, r.AddActivityN("Flaky", func(ctx task.ActivityContext) (any, error) {
				failedCalls.Add(1)
				var input string
				if err := ctx.GetInput(&input); err != nil {
					return nil, err
				}
				if !repaired.Load() {
					return nil, errors.New("dependency unavailable")
				}
				return "recovered:" + input, nil
			}))
			require.NoError(t, r.AddOrchestratorN("Leaf", func(ctx *task.OrchestrationContext) (any, error) {
				var input, good, result string
				if err := ctx.GetInput(&input); err != nil {
					return nil, err
				}
				if err := ctx.CallActivity("Good").Await(&good); err != nil {
					return nil, err
				}
				err := ctx.CallActivity("Flaky", task.WithActivityInput(input)).Await(&result)
				return good + ":" + result, err
			}))
			require.NoError(t, r.AddOrchestratorN("Parent", func(ctx *task.OrchestrationContext) (any, error) {
				var input, good, result string
				if err := ctx.GetInput(&input); err != nil {
					return nil, err
				}
				if err := ctx.CallActivity("ParentGood").Await(&good); err != nil {
					return nil, err
				}
				childName := "Leaf"
				if mode == "nested-child" && ctx.ID == "root" {
					childName = "Parent"
				}
				err := ctx.CallSubOrchestrator(childName, task.WithSubOrchestratorInput(input),
					task.WithSubOrchestrationInstanceID(string(ctx.ID)+"-child")).Await(&result)
				return good + ":" + result, err
			}))
			host := durabletasktest.New(t, r)
			ctx := testContext(t)
			name := "Leaf"
			ids := []api.InstanceID{"root"}
			want := "kept:recovered:payload"
			if mode != "activity" {
				name = "Parent"
				ids = append(ids, "root-child")
				want = "parent:" + want
			}
			if mode == "nested-child" {
				ids = append(ids, "root-child-child")
				want = "parent:" + want
			}
			failed := run(t, host, name, api.WithInstanceID("root"), api.WithInput("payload"))
			require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)
			before := make(map[api.InstanceID]string)
			for _, id := range ids {
				metadata, err := host.Client().FetchOrchestrationMetadata(ctx, id)
				require.NoError(t, err)
				before[id] = metadata.ExecutionID
			}
			if mode == "purged-child" {
				require.NoError(t, host.Client().PurgeOrchestrationState(ctx, "root-child"))
			}
			repaired.Store(true)
			require.NoError(t, host.Client().RewindInstance(ctx, "root", api.WithRewindReason("dependency repaired")))
			completed, err := host.Client().WaitForOrchestrationCompletion(ctx, "root")
			require.NoError(t, err)
			require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.RuntimeStatus)
			var output string
			require.NoError(t, completed.ReadOutput(&output))
			require.Equal(t, want, output)
			require.Nil(t, completed.FailureDetails)
			require.False(t, completed.CompletedAt.IsZero())
			// Successive completions can share a wall-clock tick.
			require.False(t, completed.CompletedAt.Before(failed.CompletedAt))
			goodWant := int32(1)
			if mode == "purged-child" {
				goodWant = 2 // A purged child's successful history is no longer available.
			}
			require.Equal(t, goodWant, goodCalls.Load())
			require.EqualValues(t, 2, failedCalls.Load())
			require.EqualValues(t, len(ids)-1, parentGoodCalls.Load())
			for i, id := range ids {
				history, historyErr := host.Client().GetOrchestrationHistory(ctx, id, api.HistoryQuery{})
				require.NoError(t, historyErr)
				require.NotEqual(t, before[id], history.ExecutionID)
				rewinds := 0
				for _, event := range history.Events {
					require.NotEqual(t, api.HistoryEventTaskFailed, event.Type)
					require.NotEqual(t, api.HistoryEventSubOrchestrationInstanceFailed, event.Type)
					if event.ExecutionRewound != nil {
						rewinds++
						require.Equal(t, "dependency repaired", event.ExecutionRewound.Reason)
					}
					if i > 0 && event.ExecutionStarted != nil {
						parent, parentErr := host.Client().FetchOrchestrationMetadata(ctx, ids[i-1])
						require.NoError(t, parentErr)
						require.Equal(t, parent.ExecutionID, event.ExecutionStarted.Parent.ExecutionID)
					}
				}
				wantRewinds := 1
				if mode == "purged-child" && i > 0 {
					wantRewinds = 0
				}
				require.Equal(t, wantRewinds, rewinds)
			}
		})
	}
}

func TestRewindRecoversOutstandingWork(t *testing.T) {
	var repaired atomic.Bool
	var siblingCalls atomic.Int32
	var startedOnce, releaseOnce sync.Once
	started, release := make(chan struct{}), make(chan struct{})
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Sibling", func(ctx task.ActivityContext) (any, error) {
		siblingCalls.Add(1)
		startedOnce.Do(func() { close(started) })
		select {
		case <-release:
			return "sibling", nil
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
		return "repaired", nil
	}))
	require.NoError(t, r.AddOrchestratorN("Concurrent", func(ctx *task.OrchestrationContext) (any, error) {
		sibling := ctx.CallActivity("Sibling")
		timer := ctx.CreateTimer(2 * time.Second)
		flaky := ctx.CallActivity("Flaky")
		var fixed, message, result string
		if err := flaky.Await(&fixed); err != nil {
			return nil, err
		}
		if err := ctx.WaitForSingleEvent("message", -1).Await(&message); err != nil {
			return nil, err
		}
		if err := sibling.Await(&result); err != nil {
			return nil, err
		}
		if err := timer.Await(nil); err != nil {
			return nil, err
		}
		return fixed + ":" + result + ":" + message, nil
	}))
	host := durabletasktest.New(t, r)
	t.Cleanup(unblock)
	ctx := testContext(t)
	failed := run(t, host, "Concurrent", api.WithInstanceID("concurrent"))
	require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)
	history, err := host.Client().GetOrchestrationHistory(ctx, failed.InstanceID, api.HistoryQuery{})
	require.NoError(t, err)
	var timerCreated bool
	for _, event := range history.Events {
		timerCreated = timerCreated || event.Type == api.HistoryEventTimerCreated
		require.NotEqual(t, api.HistoryEventTimerFired, event.Type)
	}
	require.True(t, timerCreated)

	repaired.Store(true)
	require.NoError(t, host.Client().RewindInstance(ctx, failed.InstanceID))
	require.NoError(t, host.Client().RaiseEvent(ctx, failed.InstanceID, "message", api.WithEventPayload("kept")))
	require.Eventually(t, func() bool {
		metadata, fetchErr := host.Client().FetchOrchestrationMetadata(ctx, failed.InstanceID)
		return fetchErr == nil && metadata.ExecutionID != failed.ExecutionID
	}, 10*time.Second, 5*time.Millisecond)
	unblock()

	completed, err := host.Client().WaitForOrchestrationCompletion(ctx, failed.InstanceID)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.RuntimeStatus)
	var output string
	require.NoError(t, completed.ReadOutput(&output))
	require.Equal(t, "repaired:sibling:kept", output)
	require.EqualValues(t, 1, siblingCalls.Load())
}

func TestRewindRecoversChildCompletedAfterParentFailure(t *testing.T) {
	var repaired atomic.Bool
	var childCalls atomic.Int32
	var startedOnce, releaseOnce sync.Once
	started, release := make(chan struct{}), make(chan struct{})
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("ChildWork", func(ctx task.ActivityContext) (any, error) {
		childCalls.Add(1)
		startedOnce.Do(func() { close(started) })
		select {
		case <-release:
			return "child result", nil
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
	require.NoError(t, r.AddOrchestratorN("Child", func(ctx *task.OrchestrationContext) (any, error) {
		var result string
		err := ctx.CallActivity("ChildWork").Await(&result)
		return result, err
	}))
	require.NoError(t, r.AddOrchestratorN("Parent", func(ctx *task.OrchestrationContext) (any, error) {
		child := ctx.CallSubOrchestrator("Child", task.WithSubOrchestrationInstanceID("late-child"))
		if err := ctx.CallActivity("Flaky").Await(nil); err != nil {
			return nil, err
		}
		var result string
		err := child.Await(&result)
		return result, err
	}))
	host := durabletasktest.New(t, r)
	t.Cleanup(unblock)
	ctx := testContext(t)
	failed := run(t, host, "Parent", api.WithInstanceID("parent"))
	require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)
	unblock()
	child, err := host.Client().WaitForOrchestrationCompletion(ctx, "late-child")
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, child.RuntimeStatus)

	repaired.Store(true)
	require.NoError(t, host.Client().RewindInstance(ctx, failed.InstanceID))
	completed, err := host.Client().WaitForOrchestrationCompletion(ctx, failed.InstanceID)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.RuntimeStatus)
	var output string
	require.NoError(t, completed.ReadOutput(&output))
	require.Equal(t, "child result", output)
	after, err := host.Client().FetchOrchestrationMetadata(ctx, child.InstanceID)
	require.NoError(t, err)
	require.Equal(t, child.ExecutionID, after.ExecutionID)
	require.EqualValues(t, 1, childCalls.Load())
}

func TestRewindRejectsChildIDCollision(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("Unrelated", func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.WaitForSingleEvent("release", -1).Await(nil)
	}))
	require.NoError(t, r.AddOrchestratorN("Child", func(*task.OrchestrationContext) (any, error) {
		return "owned", nil
	}))
	require.NoError(t, r.AddOrchestratorN("Parent", func(ctx *task.OrchestrationContext) (any, error) {
		var result string
		err := ctx.CallSubOrchestrator("Child", task.WithSubOrchestrationInstanceID("shared")).Await(&result)
		return result, err
	}))
	host := durabletasktest.New(t, r)
	ctx := testContext(t)
	shared, err := host.Client().ScheduleNewOrchestration(ctx, "Unrelated", api.WithInstanceID("shared"))
	require.NoError(t, err)
	unrelated, err := host.Client().WaitForOrchestrationStart(ctx, shared)
	require.NoError(t, err)
	failed := run(t, host, "Parent", api.WithInstanceID("parent"))
	require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)
	require.Contains(t, failed.FailureDetails.ErrorMessage, "already exists")

	require.ErrorIs(t, host.Client().RewindInstance(ctx, failed.InstanceID), api.ErrDuplicateInstance)
	after, err := host.Client().FetchOrchestrationMetadata(ctx, shared)
	require.NoError(t, err)
	require.Equal(t, unrelated.ExecutionID, after.ExecutionID)
	require.Equal(t, "Unrelated", after.Name)
	require.Equal(t, api.RUNTIME_STATUS_RUNNING, after.RuntimeStatus)

	require.NoError(t, host.Client().RaiseEvent(ctx, shared, "release"))
	_, err = host.Client().WaitForOrchestrationCompletion(ctx, shared)
	require.NoError(t, err)
	require.NoError(t, host.Client().PurgeOrchestrationState(ctx, shared))
	require.NoError(t, host.Client().RewindInstance(ctx, failed.InstanceID))
	completed, err := host.Client().WaitForOrchestrationCompletion(ctx, failed.InstanceID)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.RuntimeStatus)
	var output string
	require.NoError(t, completed.ReadOutput(&output))
	require.Equal(t, "owned", output)
}

func TestRewindInvalidState(t *testing.T) {
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddOrchestratorN("Done", func(*task.OrchestrationContext) (any, error) {
		return nil, nil
	}))
	require.NoError(t, r.AddOrchestratorN("Waiting", func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.WaitForSingleEvent("finish", -1).Await(nil)
	}))
	host := durabletasktest.New(t, r)
	ctx := testContext(t)
	require.ErrorIs(t, host.Client().RewindInstance(ctx, "missing"), api.ErrInstanceNotFound)
	done := run(t, host, "Done")
	require.ErrorIs(t, host.Client().RewindInstance(ctx, done.InstanceID), api.ErrInvalidState)
	id, err := host.Client().ScheduleNewOrchestration(ctx, "Waiting")
	require.NoError(t, err)
	_, err = host.Client().WaitForOrchestrationStart(ctx, id)
	require.NoError(t, err)
	require.ErrorIs(t, host.Client().RewindInstance(ctx, id), api.ErrInvalidState)
	require.NoError(t, host.Client().SuspendOrchestration(ctx, id, "test"))
	require.ErrorIs(t, host.Client().RewindInstance(ctx, id), api.ErrInvalidState)
	require.NoError(t, host.Client().TerminateOrchestration(ctx, id))
	_, err = host.Client().WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.ErrorIs(t, host.Client().RewindInstance(ctx, id), api.ErrInvalidState)
}

func TestRewindRejectsUnsafeHistory(t *testing.T) {
	for _, mode := range []string{"root", "child"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			r := task.NewTaskRegistry()
			for _, name := range []string{"handled", "good", "terminal"} {
				require.NoError(t, r.AddActivityN(name, func(task.ActivityContext) (any, error) {
					calls.Add(1)
					if name != "good" {
						return nil, errors.New(name)
					}
					return "kept", nil
				}))
			}
			require.NoError(t, r.AddOrchestratorN("Unsafe", func(ctx *task.OrchestrationContext) (any, error) {
				if err := ctx.CallActivity("handled").Await(nil); err == nil {
					return nil, errors.New("expected a handled failure")
				}
				if err := ctx.CallActivity("good").Await(nil); err != nil {
					return nil, err
				}
				return nil, ctx.CallActivity("terminal").Await(nil)
			}))
			require.NoError(t, r.AddOrchestratorN("Parent", func(ctx *task.OrchestrationContext) (any, error) {
				return nil, ctx.CallSubOrchestrator("Unsafe", task.WithSubOrchestrationInstanceID("unsafe-child")).Await(nil)
			}))
			host := durabletasktest.New(t, r)
			ctx, cancel := context.WithTimeout(testContext(t), 10*time.Second)
			defer cancel()
			name := "Unsafe"
			if mode == "child" {
				name = "Parent"
			}
			failed := run(t, host, name)
			require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)
			require.NoError(t, host.Client().RewindInstance(ctx, failed.InstanceID))
			rejected, err := host.Client().WaitForOrchestrationCompletion(ctx, failed.InstanceID)
			require.NoError(t, err)
			require.Equal(t, api.RUNTIME_STATUS_FAILED, rejected.RuntimeStatus)
			if mode == "child" {
				require.NotEqual(t, failed.ExecutionID, rejected.ExecutionID)
				rejected, err = host.Client().FetchOrchestrationMetadata(ctx, "unsafe-child")
				require.NoError(t, err)
			} else {
				require.Equal(t, failed.ExecutionID, rejected.ExecutionID)
			}
			require.Contains(t, rejected.FailureDetails.ErrorMessage, "Go SDK cannot safely rewind this history")
			require.EqualValues(t, 3, calls.Load())
		})
	}
}

func TestRewindRetriesAfterRejectedReplacement(t *testing.T) {
	for _, mode := range []string{"root", "child"} {
		t.Run(mode, func(t *testing.T) {
			var repaired atomic.Bool
			r := task.NewTaskRegistry()
			require.NoError(t, r.AddActivityN("Good", func(task.ActivityContext) (any, error) {
				return strings.Repeat("x", 40_000), nil
			}))
			require.NoError(t, r.AddActivityN("Flaky", func(task.ActivityContext) (any, error) {
				if !repaired.Load() {
					return nil, errors.New("dependency unavailable")
				}
				return "recovered", nil
			}))
			require.NoError(t, r.AddOrchestratorN("Leaf", func(ctx *task.OrchestrationContext) (any, error) {
				if err := ctx.CallActivity("Good").Await(nil); err != nil {
					return nil, err
				}
				var result string
				err := ctx.CallActivity("Flaky").Await(&result)
				return result, err
			}))
			require.NoError(t, r.AddOrchestratorN("Parent", func(ctx *task.OrchestrationContext) (any, error) {
				var result string
				err := ctx.CallSubOrchestrator("Leaf", task.WithSubOrchestrationInstanceID("leaf-child")).Await(&result)
				return result, err
			}))
			// The leaf's replacement history exceeds this limit only with the long reason.
			host := durabletasktest.New(t, r,
				durabletasktest.WithWorkerOptions(client.WithMaxOrchestratorCompletionBytes(64*1024)))
			ctx := testContext(t)
			name, leafID := "Leaf", api.InstanceID("")
			if mode == "child" {
				name, leafID = "Parent", "leaf-child"
			}
			failed := run(t, host, name)
			require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)
			if leafID == "" {
				leafID = failed.InstanceID
			}
			leafBefore, err := host.Client().FetchOrchestrationMetadata(ctx, leafID)
			require.NoError(t, err)
			repaired.Store(true)

			require.NoError(t, host.Client().RewindInstance(ctx, failed.InstanceID,
				api.WithRewindReason(strings.Repeat("r", 30_000))))
			rejected, err := host.Client().WaitForOrchestrationCompletion(ctx, failed.InstanceID)
			require.NoError(t, err)
			require.Equal(t, api.RUNTIME_STATUS_FAILED, rejected.RuntimeStatus)
			if mode == "child" {
				require.NotEqual(t, failed.ExecutionID, rejected.ExecutionID, "the renewed parent observes the rejection")
			}
			leaf, err := host.Client().FetchOrchestrationMetadata(ctx, leafID)
			require.NoError(t, err)
			require.Equal(t, api.RUNTIME_STATUS_FAILED, leaf.RuntimeStatus)
			require.Equal(t, leafBefore.ExecutionID, leaf.ExecutionID)
			require.Equal(t, api.ErrorTypeOrchestratorResponseTooLarge, api.ErrorType(leaf.FailureDetails.ErrorType))
			history, err := host.Client().GetOrchestrationHistory(ctx, leafID, api.HistoryQuery{})
			require.NoError(t, err)
			for _, event := range history.Events {
				require.NotEqual(t, api.HistoryEventExecutionRewound, event.Type,
					"a rejected rewind must not change the rewindable history")
			}

			require.NoError(t, host.Client().RewindInstance(ctx, failed.InstanceID, api.WithRewindReason("short")))
			completed, err := host.Client().WaitForOrchestrationCompletion(ctx, failed.InstanceID)
			require.NoError(t, err)
			require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.RuntimeStatus)
			var output string
			require.NoError(t, completed.ReadOutput(&output))
			require.Equal(t, "recovered", output)
		})
	}
}

func TestQueryByTaskHubNameIsNotSupported(t *testing.T) {
	host := durabletasktest.New(t, task.NewTaskRegistry())

	_, err := host.Client().QueryInstances(testContext(t), api.OrchestrationQuery{TaskHubNames: []string{"hub"}})
	assert.ErrorIs(t, err, api.ErrFeatureNotSupported)
}

func TestTerminalOrchestrationCancelsQueuedActivities(t *testing.T) {
	for _, scenario := range []string{"completed", "failed", "terminated", "restarted"} {
		t.Run(scenario, func(t *testing.T) {
			var cancelledCalls, probeCalls atomic.Int32
			var holdStartedOnce, releaseHoldOnce sync.Once
			holdStarted, releaseHold := make(chan struct{}), make(chan struct{})
			unblockHold := func() { releaseHoldOnce.Do(func() { close(releaseHold) }) }

			r := task.NewTaskRegistry()
			require.NoError(t, r.AddActivityN("Hold", func(ctx task.ActivityContext) (any, error) {
				holdStartedOnce.Do(func() { close(holdStarted) })
				select {
				case <-releaseHold:
					return "released", nil
				case <-ctx.Context().Done():
					return nil, ctx.Context().Err()
				}
			}))
			require.NoError(t, r.AddActivityN("Cancelled", func(task.ActivityContext) (any, error) {
				cancelledCalls.Add(1)
				return "ran", nil
			}))
			require.NoError(t, r.AddActivityN("Probe", func(task.ActivityContext) (any, error) {
				probeCalls.Add(1)
				return "probed", nil
			}))
			require.NoError(t, r.AddOrchestratorN("HoldOrch", func(ctx *task.OrchestrationContext) (any, error) {
				return nil, ctx.CallActivity("Hold").Await(nil)
			}))
			require.NoError(t, r.AddOrchestratorN("ProbeOrch", func(ctx *task.OrchestrationContext) (any, error) {
				return nil, ctx.CallActivity("Probe").Await(nil)
			}))
			require.NoError(t, r.AddOrchestratorN("Target", func(ctx *task.OrchestrationContext) (any, error) {
				var mode string
				if err := ctx.GetInput(&mode); err != nil {
					return nil, err
				}
				_ = ctx.CallActivity("Cancelled")
				switch mode {
				case "completed":
					return "done", nil
				case "failed":
					return nil, errors.New("boom")
				case "terminated":
					return nil, ctx.WaitForSingleEvent("never", -1).Await(nil)
				default:
					return nil, fmt.Errorf("unexpected mode %q", mode)
				}
			}))

			host := durabletasktest.New(t, r,
				durabletasktest.WithWorkerOptions(client.WithMaxConcurrentActivityWorkItems(1)),
			)
			t.Cleanup(unblockHold)
			ctx := testContext(t)

			// Occupy the single activity slot so Target's scheduled activity stays queued.
			holdID, err := host.Client().ScheduleNewOrchestration(ctx, "HoldOrch")
			require.NoError(t, err)
			select {
			case <-holdStarted:
			case <-ctx.Done():
				require.FailNow(t, "timed out waiting for Hold activity to start")
			}

			inputMode := scenario
			if scenario == "restarted" {
				inputMode = "completed"
			}
			targetID, err := host.Client().ScheduleNewOrchestration(ctx, "Target", api.WithInput(inputMode))
			require.NoError(t, err)

			if scenario == "terminated" {
				require.Eventually(t, func() bool {
					history, histErr := host.Client().GetOrchestrationHistory(ctx, targetID, api.HistoryQuery{})
					if histErr != nil {
						return false
					}
					for _, event := range history.Events {
						if event.Type == api.HistoryEventTaskScheduled {
							return true
						}
					}
					return false
				}, 10*time.Second, 5*time.Millisecond)
				require.NoError(t, host.Client().TerminateOrchestration(ctx, targetID))
			}

			meta, err := host.Client().WaitForOrchestrationCompletion(ctx, targetID)
			require.NoError(t, err)
			switch scenario {
			case "completed", "restarted":
				require.Equal(t, api.RUNTIME_STATUS_COMPLETED, meta.RuntimeStatus)
			case "failed":
				require.Equal(t, api.RUNTIME_STATUS_FAILED, meta.RuntimeStatus)
			case "terminated":
				require.Equal(t, api.RUNTIME_STATUS_TERMINATED, meta.RuntimeStatus)
			}

			if scenario == "restarted" {
				_, err = host.Client().RestartInstance(ctx, targetID)
				require.NoError(t, err)
				restartedMeta, waitErr := host.Client().WaitForOrchestrationCompletion(ctx, targetID)
				require.NoError(t, waitErr)
				require.Equal(t, api.RUNTIME_STATUS_COMPLETED, restartedMeta.RuntimeStatus)
			}

			unblockHold()
			holdMeta, err := host.Client().WaitForOrchestrationCompletion(ctx, holdID)
			require.NoError(t, err)
			require.Equal(t, api.RUNTIME_STATUS_COMPLETED, holdMeta.RuntimeStatus)

			probeMeta := run(t, host, "ProbeOrch")
			require.Equal(t, api.RUNTIME_STATUS_COMPLETED, probeMeta.RuntimeStatus)
			assert.EqualValues(t, 1, probeCalls.Load())
			assert.Zero(t, cancelledCalls.Load(), "undispatched activity must not run after terminal transition")
		})
	}
}

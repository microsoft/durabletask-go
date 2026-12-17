package client

import (
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/helpers"
	"github.com/microsoft/durabletask-go/internal/largepayload"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/payload"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type fakeWorkItemResult struct {
	item *protos.WorkItem
	err  error
}

type fakeWorkItemsStream struct {
	protos.TaskHubSidecarService_GetWorkItemsClient
	ctx     context.Context
	results chan fakeWorkItemResult
}

func (s *fakeWorkItemsStream) Recv() (*protos.WorkItem, error) {
	select {
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	case result := <-s.results:
		return result.item, result.err
	}
}

type fakeHistoryStream struct {
	protos.TaskHubSidecarService_StreamInstanceHistoryClient
	ctx    context.Context
	chunks []*protos.HistoryChunk
	block  bool
	index  int
}

func (s *fakeHistoryStream) Recv() (*protos.HistoryChunk, error) {
	if s.index < len(s.chunks) {
		chunk := s.chunks[s.index]
		s.index++
		return chunk, nil
	}
	if s.block {
		<-s.ctx.Done()
		return nil, s.ctx.Err()
	}
	return nil, io.EOF
}

func TestMaximumTimerIntervalWorkerOption(t *testing.T) {
	options := defaultTaskHubGrpcWorkerOptions()
	require.Nil(t, options.maximumTimerInterval)
	require.Empty(t, options.executorOptions())
	require.NoError(t, WithTaskExecutorOptions(task.WithMaximumTimerInterval(time.Hour))(&options))
	require.Len(t, options.executorOptions(), 1)
	require.Error(t, WithMaximumTimerInterval(-time.Second)(&options))
	require.NoError(t, WithMaximumTimerInterval(0)(&options))
	require.Equal(t, task.DefaultMaximumTimerInterval, *options.maximumTimerInterval)
	require.Len(t, options.executorOptions(), 2)
	require.NoError(t, WithMaximumTimerInterval(2*time.Hour)(&options))
	require.Equal(t, 2*time.Hour, *options.maximumTimerInterval)
}

type fakeSchedulerClient struct {
	protos.TaskHubSidecarServiceClient

	mu sync.Mutex

	helloErr error
	stream   *fakeWorkItemsStream
	request  *protos.GetWorkItemsRequest

	history       []*protos.HistoryChunk
	historyBlocks bool

	orchestrationCompletions []*protos.OrchestratorResponse
	activityCompletions      []*protos.ActivityResponse
	entityCompletions        []*protos.EntityBatchResult
	completeOrchestratorErr  error
	activityCompletionErr    error
	activityAbandonErr       error
	entityCompletionErr      error
	orchestrationAbandons    int
	activityAbandons         int
	entityAbandonAttempts    int
	entityAbandonFailures    int
	entityAbandonContextErr  error
}

func (c *fakeSchedulerClient) Hello(context.Context, *emptypb.Empty, ...grpc.CallOption) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, c.helloErr
}

func (c *fakeSchedulerClient) GetWorkItems(
	ctx context.Context,
	request *protos.GetWorkItemsRequest,
	_ ...grpc.CallOption,
) (protos.TaskHubSidecarService_GetWorkItemsClient, error) {
	c.mu.Lock()
	c.request = request
	c.stream.ctx = ctx
	c.mu.Unlock()
	return c.stream, nil
}

func (c *fakeSchedulerClient) CompleteOrchestratorTask(
	_ context.Context,
	response *protos.OrchestratorResponse,
	_ ...grpc.CallOption,
) (*protos.CompleteTaskResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.orchestrationCompletions = append(c.orchestrationCompletions, response)
	return &protos.CompleteTaskResponse{}, c.completeOrchestratorErr
}

func (c *fakeSchedulerClient) CompleteActivityTask(
	_ context.Context,
	response *protos.ActivityResponse,
	_ ...grpc.CallOption,
) (*protos.CompleteTaskResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.activityCompletions = append(c.activityCompletions, response)
	return &protos.CompleteTaskResponse{}, c.activityCompletionErr
}

func (c *fakeSchedulerClient) CompleteEntityTask(
	_ context.Context,
	response *protos.EntityBatchResult,
	_ ...grpc.CallOption,
) (*protos.CompleteTaskResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entityCompletions = append(c.entityCompletions, response)
	return &protos.CompleteTaskResponse{}, c.entityCompletionErr
}

func (c *fakeSchedulerClient) StreamInstanceHistory(
	ctx context.Context,
	_ *protos.StreamInstanceHistoryRequest,
	_ ...grpc.CallOption,
) (protos.TaskHubSidecarService_StreamInstanceHistoryClient, error) {
	return &fakeHistoryStream{ctx: ctx, chunks: c.history, block: c.historyBlocks}, nil
}

func (c *fakeSchedulerClient) AbandonTaskOrchestratorWorkItem(
	_ context.Context,
	_ *protos.AbandonOrchestrationTaskRequest,
	_ ...grpc.CallOption,
) (*protos.AbandonOrchestrationTaskResponse, error) {
	c.mu.Lock()
	c.orchestrationAbandons++
	c.mu.Unlock()
	return &protos.AbandonOrchestrationTaskResponse{}, nil
}

func (c *fakeSchedulerClient) AbandonTaskActivityWorkItem(
	_ context.Context,
	_ *protos.AbandonActivityTaskRequest,
	_ ...grpc.CallOption,
) (*protos.AbandonActivityTaskResponse, error) {
	c.mu.Lock()
	c.activityAbandons++
	c.mu.Unlock()
	return &protos.AbandonActivityTaskResponse{}, c.activityAbandonErr
}

func (c *fakeSchedulerClient) AbandonTaskEntityWorkItem(
	ctx context.Context,
	_ *protos.AbandonEntityTaskRequest,
	_ ...grpc.CallOption,
) (*protos.AbandonEntityTaskResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entityAbandonContextErr = ctx.Err()
	c.entityAbandonAttempts++
	if c.entityAbandonAttempts <= c.entityAbandonFailures {
		return nil, status.Error(codes.Unavailable, "transient")
	}
	return &protos.AbandonEntityTaskResponse{}, nil
}

func TestTaskHubGrpcWorkerAbandonsEntityWithIndependentContext(t *testing.T) {
	client := new(fakeSchedulerClient)
	worker := newFakeWorker(t, client)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	worker.abandonEntity(ctx, client, "token")

	require.Equal(t, 1, client.entityAbandonAttempts)
	require.NoError(t, client.entityAbandonContextErr)
}

type recordingExecutor struct {
	executeOrchestrator func(context.Context, api.InstanceID, []*protos.HistoryEvent, []*protos.HistoryEvent) (*task.ExecutionResults, error)
	executeActivity     func(context.Context, api.InstanceID, *protos.HistoryEvent) (*protos.HistoryEvent, error)
	executeEntity       func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error)
	entityParameters    *protos.OrchestratorEntityParameters
}

func (e *recordingExecutor) ExecuteOrchestrator(
	ctx context.Context,
	id api.InstanceID,
	pastEvents []*protos.HistoryEvent,
	newEvents []*protos.HistoryEvent,
	entityParameters *protos.OrchestratorEntityParameters,
) (*task.ExecutionResults, error) {
	e.entityParameters = entityParameters
	return e.executeOrchestrator(ctx, id, pastEvents, newEvents)
}

func (e *recordingExecutor) ExecuteActivity(
	ctx context.Context,
	id api.InstanceID,
	event *protos.HistoryEvent,
) (*protos.HistoryEvent, error) {
	return e.executeActivity(ctx, id, event)
}

func (*recordingExecutor) Shutdown(context.Context) error {
	return nil
}

func (e *recordingExecutor) ExecuteEntity(
	ctx context.Context,
	request *protos.EntityBatchRequest,
) (*protos.EntityBatchResult, error) {
	return e.executeEntity(ctx, request)
}

func newFakeWorker(t *testing.T, client *fakeSchedulerClient, opts ...TaskHubGrpcWorkerOption) *TaskHubGrpcWorker {
	t.Helper()
	return newFakeWorkerWithRegistry(t, client, task.NewTaskRegistry(), opts...)
}

func newFakeWorkerWithRegistry(
	t *testing.T,
	client *fakeSchedulerClient,
	registry *task.TaskRegistry,
	opts ...TaskHubGrpcWorkerOption,
) *TaskHubGrpcWorker {
	t.Helper()
	options := []TaskHubGrpcWorkerOption{
		WithWorkerHelloTimeout(time.Second),
		WithWorkerSilentDisconnectTimeout(time.Second),
		WithWorkerRPCTimeout(time.Second),
		WithWorkerReconnectBackoff(time.Millisecond, 5*time.Millisecond),
		WithWorkerTransientRetryPolicy(3, time.Millisecond, 5*time.Millisecond),
	}
	options = append(options, opts...)
	worker, err := newTaskHubGrpcWorker(
		func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
			return client, nil, nil
		},
		registry,
		api.DefaultLogger(),
		options...,
	)
	require.NoError(t, err)
	return worker
}

func newFakeWorkItemStream(buffer int) *fakeWorkItemsStream {
	return &fakeWorkItemsStream{results: make(chan fakeWorkItemResult, buffer)}
}

type panickingWorkerResult struct{}

func (panickingWorkerResult) MarshalJSON() ([]byte, error) {
	panic("worker result serialization panic")
}

func TestTaskHubGrpcWorkerContinuesAfterFinalizationPanic(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddOrchestratorN("panicking-result", func(*task.OrchestrationContext) (any, error) {
		return panickingWorkerResult{}, nil
	}))
	require.NoError(t, registry.AddOrchestratorN("healthy", func(*task.OrchestrationContext) (any, error) {
		return "done", nil
	}))
	stream := newFakeWorkItemStream(2)
	scheduler := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(t, scheduler, WithMaxConcurrentOrchestrationWorkItems(1))
	worker.executor = task.NewTaskExecutor(registry)
	for _, name := range []string{"panicking-result", "healthy"} {
		stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
			CompletionToken: name,
			Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
				InstanceId: name,
				NewEvents: []*protos.HistoryEvent{
					helpers.NewOrchestratorStartedEvent(),
					helpers.NewExecutionStartedEvent(name, name, nil, nil, nil, nil),
				},
			}},
		}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, worker.Start(ctx))
	t.Cleanup(func() {
		shutdownCtx, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		require.NoError(t, worker.Shutdown(shutdownCtx))
	})
	require.Eventually(t, func() bool {
		scheduler.mu.Lock()
		defer scheduler.mu.Unlock()
		return len(scheduler.orchestrationCompletions) == 2
	}, time.Second, time.Millisecond)
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	failed := scheduler.orchestrationCompletions[0]
	require.Equal(t, "panicking-result", failed.CompletionToken)
	require.Len(t, failed.Actions, 1)
	require.Equal(t, string(api.ErrorTypeOrchestratorPanic),
		failed.Actions[0].GetCompleteOrchestration().GetFailureDetails().GetErrorType())
	completed := scheduler.orchestrationCompletions[1]
	require.Equal(t, "healthy", completed.CompletionToken)
	require.Len(t, completed.Actions, 1)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.Actions[0].GetCompleteOrchestration().OrchestrationStatus)
	require.Equal(t, `"done"`, completed.Actions[0].GetCompleteOrchestration().GetResult().GetValue())
}

func TestTaskHubGrpcWorkerContinuesAfterActivityFailureProviderPanic(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddActivityN("failing", func(task.ActivityContext) (any, error) {
		return nil, errors.New("activity failed")
	}))
	require.NoError(t, registry.AddActivityN("healthy", func(task.ActivityContext) (any, error) {
		return "done", nil
	}))
	var providerCalls atomic.Int32
	executor := task.NewTaskExecutor(registry, task.WithErrorPropertiesProvider(
		api.ErrorPropertiesProviderFunc(func(error) map[string]any {
			providerCalls.Add(1)
			panic("failure provider panicked")
		}),
	))
	stream := newFakeWorkItemStream(2)
	scheduler := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(t, scheduler, WithMaxConcurrentActivityWorkItems(1))
	worker.executor = executor
	for i, name := range []string{"failing", "healthy"} {
		stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
			CompletionToken: name,
			Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
				Name:                  name,
				TaskId:                int32(i),
				OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
			}},
		}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, worker.Start(ctx))
	t.Cleanup(func() {
		shutdownCtx, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		require.NoError(t, worker.Shutdown(shutdownCtx))
	})
	require.Eventually(t, func() bool {
		scheduler.mu.Lock()
		defer scheduler.mu.Unlock()
		return len(scheduler.activityCompletions) == 2
	}, time.Second, time.Millisecond)
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	require.EqualValues(t, 1, providerCalls.Load())
	failed, completed := scheduler.activityCompletions[0], scheduler.activityCompletions[1]
	require.Equal(t, "failing", failed.CompletionToken)
	require.Equal(t, string(api.ErrorTypeActivityPanic), failed.GetFailureDetails().GetErrorType())
	require.Contains(t, failed.GetFailureDetails().GetErrorMessage(), "failure provider panicked")
	require.Equal(t, "healthy", completed.CompletionToken)
	require.Nil(t, completed.GetFailureDetails())
	require.Equal(t, `"done"`, completed.GetResult().GetValue())
	require.Zero(t, scheduler.activityAbandons)
}

func TestTaskHubGrpcWorkerAdvertisesCapabilitiesAndCompletesActivity(t *testing.T) {
	stream := newFakeWorkItemStream(2)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(
		t,
		client,
		WithMaxConcurrentOrchestrationWorkItems(2),
		WithMaxConcurrentActivityWorkItems(3),
		WithMaxConcurrentEntityWorkItems(4),
		WithWorkItemFilters(&WorkItemFilters{
			Entities: []string{"Counter"},
		}),
	)
	worker.executor = &recordingExecutor{
		executeActivity: func(context.Context, api.InstanceID, *protos.HistoryEvent) (*protos.HistoryEvent, error) {
			return &protos.HistoryEvent{
				EventType: &protos.HistoryEvent_TaskCompleted{
					TaskCompleted: &protos.TaskCompletedEvent{Result: wrapperspb.String(`"done"`)},
				},
			}, nil
		},
	}

	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_HealthPing{HealthPing: &protos.HealthPing{}},
	}}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
			Name:                  "activity",
			TaskId:                7,
			OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
		}},
		CompletionToken: "activity-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.activityCompletions) == 1
	}, time.Second, time.Millisecond)

	client.mu.Lock()
	require.EqualValues(t, 2, client.request.MaxConcurrentOrchestrationWorkItems)
	require.EqualValues(t, 3, client.request.MaxConcurrentActivityWorkItems)
	require.EqualValues(t, 4, client.request.MaxConcurrentEntityWorkItems)
	// Orchestrations and activities are unrestricted, so no filters are sent;
	// see TestWorkItemFiltersToProtoOmitsFiltersWithUnrestrictedKind.
	require.Nil(t, client.request.WorkItemFilters)
	require.Equal(t, []protos.WorkerCapability{
		protos.WorkerCapability_WORKER_CAPABILITY_HISTORY_STREAMING,
	}, client.request.Capabilities)
	require.Equal(t, "activity-token", client.activityCompletions[0].CompletionToken)
	client.mu.Unlock()

	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestPopulateOrchestratorActionTraceContexts(t *testing.T) {
	parent := &protos.TraceContext{
		TraceParent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
		TraceState:  wrapperspb.String("vendor=value"),
	}
	started := helpers.NewExecutionStartedEvent(
		"orchestration",
		"instance",
		nil,
		nil,
		parent,
		nil,
	)
	actions := []*protos.OrchestratorAction{
		helpers.NewScheduleTaskAction(1, "activity", nil),
		helpers.NewCreateSubOrchestrationAction(2, "child", "child-id", nil),
	}

	require.NoError(t, populateOrchestratorActionTraceContexts(
		actions,
		[]*protos.HistoryEvent{started},
		nil,
	))
	activityTrace := actions[0].GetScheduleTask().GetParentTraceContext()
	childTrace := actions[1].GetCreateSubOrchestration().GetParentTraceContext()
	require.NotNil(t, activityTrace)
	require.NotNil(t, childTrace)
	require.Contains(t, activityTrace.TraceParent, "0123456789abcdef0123456789abcdef")
	require.Contains(t, childTrace.TraceParent, "0123456789abcdef0123456789abcdef")
	require.NotEqual(t, parent.TraceParent, activityTrace.TraceParent)
	require.NotEqual(t, activityTrace.TraceParent, childTrace.TraceParent)
	require.Equal(t, "vendor=value", activityTrace.GetTraceState().GetValue())

	existing := helpers.NewScheduleTaskAction(3, "existing", nil)
	existing.GetScheduleTask().ParentTraceContext = parent
	require.NoError(t, populateOrchestratorActionTraceContexts(
		[]*protos.OrchestratorAction{existing},
		[]*protos.HistoryEvent{started},
		nil,
	))
	require.Same(t, parent, existing.GetScheduleTask().GetParentTraceContext())
}

func TestTaskHubGrpcWorkerSendsNumEventsProcessedForPartialTurn(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddOrchestratorN("partial", func(ctx *task.OrchestrationContext) (any, error) {
		ctx.CallActivity("activity")
		return nil, ctx.WaitForSingleEvent("second", -1).Await(nil)
	}))
	require.NoError(t, registry.AddActivityN("activity", func(task.ActivityContext) (any, error) {
		return nil, nil
	}))
	stream := newFakeWorkItemStream(1)
	scheduler := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(t, scheduler)
	worker.executor = task.NewTaskExecutor(
		registry,
		task.WithOrchestrationOptions(task.OrchestrationOptions{MaxEventsPerTurn: 1}),
	)
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
			InstanceId: "partial-instance",
			NewEvents: []*protos.HistoryEvent{
				helpers.NewOrchestratorStartedEvent(),
				helpers.NewExecutionStartedEvent("partial", "partial-instance", nil, nil, nil, nil),
				helpers.NewEventRaisedEvent("first", wrapperspb.String(`"one"`)),
				helpers.NewEventRaisedEvent("second", wrapperspb.String(`"two"`)),
			},
		}},
		CompletionToken: "partial-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		scheduler.mu.Lock()
		defer scheduler.mu.Unlock()
		return len(scheduler.orchestrationCompletions) == 1
	}, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))

	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	response := scheduler.orchestrationCompletions[0]
	require.Equal(t, "partial-token", response.CompletionToken)
	require.EqualValues(t, 1, response.GetNumEventsProcessed().GetValue())
	require.Len(t, response.Actions, 1)
	require.NotNil(t, response.Actions[0].GetScheduleTask())
}

func TestTaskHubGrpcWorkerDoesNotAbandonExpiredActivityLease(t *testing.T) {
	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{
		stream:                stream,
		activityCompletionErr: status.Error(codes.NotFound, "work item not found"),
	}
	worker := newFakeWorker(t, client)
	worker.executor = &recordingExecutor{
		executeActivity: func(context.Context, api.InstanceID, *protos.HistoryEvent) (*protos.HistoryEvent, error) {
			return &protos.HistoryEvent{
				EventType: &protos.HistoryEvent_TaskCompleted{
					TaskCompleted: &protos.TaskCompletedEvent{Result: wrapperspb.String(`"done"`)},
				},
			}, nil
		},
	}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
			Name:                  "activity",
			TaskId:                7,
			OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
		}},
		CompletionToken: "expired-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.activityCompletions) == 1
	}, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))

	client.mu.Lock()
	defer client.mu.Unlock()
	require.Len(t, client.activityCompletions, 1)
	require.Zero(t, client.activityAbandons)
}

// Entity work-item filters are normalized with the same invariant rule as entity
// instance IDs, so a filter keeps matching its own entity name.
func TestEntityWorkItemFiltersUseInvariantCasing(t *testing.T) {
	filters, err := cloneWorkItemFilters(&WorkItemFilters{Entities: []string{"İstanbul"}})
	require.NoError(t, err)
	entityID, err := api.EntityIDFromString(api.NewEntityID("İstanbul", "key").String())
	require.NoError(t, err)
	require.True(t, matchesEntityWorkItemFilters(filters, entityID.Name))
}

func TestWorkItemFiltersApplyIndependentlyByKind(t *testing.T) {
	filters, err := cloneWorkItemFilters(&WorkItemFilters{
		Entities: []string{"Counter"},
	})
	require.NoError(t, err)
	require.True(t, matchesWorkItemFilters(filters, true, "orchestration", "v1"))
	require.True(t, matchesWorkItemFilters(filters, false, "activity", "v1"))
	require.True(t, matchesEntityWorkItemFilters(filters, "counter"))
	require.False(t, matchesEntityWorkItemFilters(filters, "other"))

	filters, err = cloneWorkItemFilters(&WorkItemFilters{RejectAllActivities: true})
	require.NoError(t, err)
	require.False(t, matchesWorkItemFilters(filters, false, "activity", "v1"))
	require.True(t, matchesWorkItemFilters(filters, true, "orchestration", "v1"))
	require.True(t, matchesEntityWorkItemFilters(filters, "counter"))
	wire := workItemFiltersToProto(&WorkItemFilters{
		RejectAllOrchestrations: true,
		RejectAllActivities:     true,
		RejectAllEntities:       true,
	})
	require.Equal(t, helpers.RejectAllWorkItemFilterName, wire.Orchestrations[0].Name)
	require.Equal(t, helpers.RejectAllWorkItemFilterName, wire.Activities[0].Name)
	require.Equal(t, helpers.RejectAllWorkItemFilterName, wire.Entities[0].Name)
}

// DTS delivers nothing of a kind whose list is empty while another kind is
// filtered, so a worker with an unrestricted kind sends no filters. See
// https://github.com/microsoft/durabletask-go/issues/219.
func TestWorkItemFiltersToProtoOmitsFiltersWithUnrestrictedKind(t *testing.T) {
	named := []WorkItemFilter{{Name: "named"}}
	for name, filters := range map[string]*WorkItemFilters{
		"orchestrations": {RejectAllActivities: true, Entities: []string{"counter"}},
		"activities":     {Orchestrations: named, RejectAllEntities: true},
		"entities":       {Orchestrations: named, Activities: named},
		"all":            {},
	} {
		require.Nil(t, workItemFiltersToProto(filters), name)
	}

	wire := workItemFiltersToProto(&WorkItemFilters{Orchestrations: named, Activities: named, RejectAllEntities: true})
	require.NotNil(t, wire)
	require.Equal(t, "named", wire.Orchestrations[0].Name)
	require.Equal(t, "named", wire.Activities[0].Name)
	require.Equal(t, helpers.RejectAllWorkItemFilterName, wire.Entities[0].Name)
}

// With automatic filters, a wildcard handler leaves only its own kind
// unrestricted. No filters are sent, because DTS can't express that, and the
// other kinds keep their derived filters locally. See issue #219.
func TestAutoWorkItemFiltersLeaveWildcardKindUnrestricted(t *testing.T) {
	noopOrchestrator := func(*task.OrchestrationContext) (any, error) { return nil, nil }
	noopActivity := func(task.ActivityContext) (any, error) { return nil, nil }
	noopEntity := func(*task.EntityContext) (any, error) { return nil, nil }
	for kind, register := range map[string]func(*task.TaskRegistry) error{
		"orchestrator": func(r *task.TaskRegistry) error { return r.AddOrchestratorN("*", noopOrchestrator) },
		"activity":     func(r *task.TaskRegistry) error { return r.AddActivityN("*", noopActivity) },
		"entity":       func(r *task.TaskRegistry) error { return r.AddEntityN("*", noopEntity) },
	} {
		registry := task.NewTaskRegistry()
		require.NoError(t, registry.AddOrchestratorN("mine", noopOrchestrator))
		require.NoError(t, registry.AddActivityN("mine", noopActivity))
		require.NoError(t, registry.AddEntityN("mine", noopEntity))
		require.NoError(t, register(registry))
		filters := newFakeWorkerWithRegistry(t, &fakeSchedulerClient{}, registry, WithAutoWorkItemFilters()).options.workItemFilters
		require.Nil(t, workItemFiltersToProto(filters), kind)
		require.True(t, matchesWorkItemFilters(filters, true, "mine", ""), kind)
		require.True(t, matchesWorkItemFilters(filters, false, "mine", ""), kind)
		require.True(t, matchesEntityWorkItemFilters(filters, "mine"), kind)
		require.Equal(t, kind == "orchestrator", matchesWorkItemFilters(filters, true, "other", ""), kind)
		require.Equal(t, kind == "activity", matchesWorkItemFilters(filters, false, "other", ""), kind)
		require.Equal(t, kind == "entity", matchesEntityWorkItemFilters(filters, "other"), kind)
	}
}

// A wildcard orchestrator must not cost the activity kind its routing: an
// activity this worker doesn't register is abandoned for another worker, not
// failed as not found.
func TestAutoWorkItemFiltersWildcardKeepsOtherKindRouting(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddOrchestratorN("*", func(*task.OrchestrationContext) (any, error) { return nil, nil }))
	require.NoError(t, registry.AddActivityN("Mine", func(task.ActivityContext) (any, error) { return nil, nil }))
	outcome, wire := runSingleWorkItem(t, registry, &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
			Name:                  "Other",
			TaskId:                1,
			OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
		}},
		CompletionToken: "activity-token",
	}, WithAutoWorkItemFilters())
	require.Nil(t, wire)
	require.Equal(t, workItemOutcome{Abandoned: true}, outcome)
}

// Auto-filter validation covers only the kinds that automatic filters
// restrict. A wildcard kind starts like an unfiltered worker under any version
// policy, while a named-only kind keeps the strict-version check.
func TestAutoWorkItemFiltersValidateOnlyRestrictedKinds(t *testing.T) {
	noopOrchestrator := func(*task.OrchestrationContext) (any, error) { return nil, nil }
	noopActivity := func(task.ActivityContext) (any, error) { return nil, nil }
	newWorker := func(registry *task.TaskRegistry, options ...TaskHubGrpcWorkerOption) error {
		_, err := newTaskHubGrpcWorker(
			func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
				return &fakeSchedulerClient{}, nil, nil
			},
			registry, api.DefaultLogger(), options...)
		return err
	}
	for name, versioning := range map[string]task.VersioningOptions{
		"current or older": {Version: "2.0", MatchStrategy: task.VersionMatchCurrentOrOlder},
		"strict":           {Version: "2.0", MatchStrategy: task.VersionMatchStrict},
	} {
		for kind, register := range map[string]func(*task.TaskRegistry){
			"orchestrator": func(r *task.TaskRegistry) {
				require.NoError(t, r.AddOrchestratorN("*", noopOrchestrator))
				require.NoError(t, r.AddOrchestratorNVersion("named", "1.0", noopOrchestrator))
			},
			"activity": func(r *task.TaskRegistry) {
				require.NoError(t, r.AddActivityN("*", noopActivity))
				require.NoError(t, r.AddActivityNVersion("named", "1.0", noopActivity))
			},
		} {
			registry := task.NewTaskRegistry()
			register(registry)
			policy := WithTaskVersioning(versioning)
			require.NoError(t, newWorker(registry, policy), "%s %s unfiltered", name, kind)
			require.NoError(t, newWorker(registry, policy, WithAutoWorkItemFilters()), "%s %s auto", name, kind)
		}
	}

	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddOrchestratorN("*", noopOrchestrator))
	require.NoError(t, registry.AddActivityNVersion("named", "1.0", noopActivity))
	require.ErrorContains(t, newWorker(registry, WithAutoWorkItemFilters(), WithTaskVersioning(task.VersioningOptions{
		Version: "2.0", MatchStrategy: task.VersionMatchStrict,
	})), `activity "named" has no registration for strict worker version "2.0"`)
}

// workItemOutcome summarizes how a worker settled one work item.
type workItemOutcome struct {
	Abandoned    bool
	Failed       bool
	ErrorType    string
	NonRetriable bool
}

func runSingleWorkItem(
	t *testing.T,
	registry *task.TaskRegistry,
	item *protos.WorkItem,
	options ...TaskHubGrpcWorkerOption,
) (workItemOutcome, *protos.WorkItemFilters) {
	t.Helper()
	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorkerWithRegistry(t, client, registry, options...)
	stream.results <- fakeWorkItemResult{item: item}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	defer func() {
		cancel()
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelShutdown()
		require.NoError(t, worker.Shutdown(shutdownCtx))
	}()
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.orchestrationCompletions)+len(client.activityCompletions)+
			client.orchestrationAbandons+client.activityAbandons > 0
	}, 5*time.Second, time.Millisecond)

	client.mu.Lock()
	defer client.mu.Unlock()
	var outcome workItemOutcome
	var failure *protos.TaskFailureDetails
	switch {
	case client.orchestrationAbandons+client.activityAbandons > 0:
		outcome.Abandoned = true
	case len(client.activityCompletions) > 0:
		failure = client.activityCompletions[0].GetFailureDetails()
	default:
		for _, action := range client.orchestrationCompletions[0].GetActions() {
			if complete := action.GetCompleteOrchestration(); complete != nil {
				outcome.Failed = complete.GetOrchestrationStatus() == protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED
				failure = complete.GetFailureDetails()
			}
		}
	}
	if failure != nil {
		outcome.Failed = true
		outcome.ErrorType = failure.GetErrorType()
		outcome.NonRetriable = failure.GetIsNonRetriable()
	}
	return outcome, client.request.GetWorkItemFilters()
}

// With a wildcard handler, automatic filters must not make the worker settle
// any work item differently from a worker without filters. These are the
// version-routing cases raised in review of #246: a named 1.0 handler plus a
// wildcard receiving 2.0, and a strict 1.0 worker that fails mismatches.
// Combining a wildcard with automatic filters is documented to give up version
// routing, so the unfiltered outcome is a failure in both cases.
func TestAutoWorkItemFiltersWithWildcardSettleLikeUnfilteredWorker(t *testing.T) {
	strict := WithTaskVersioning(task.VersioningOptions{
		Version:         "1.0",
		MatchStrategy:   task.VersionMatchStrict,
		FailureStrategy: task.VersionFailureFail,
	})
	orchestration := &protos.WorkItem{
		Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
			InstanceId: "instance",
			NewEvents: []*protos.HistoryEvent{
				helpers.NewOrchestratorStartedEvent(),
				helpers.NewExecutionStartedEvent("named", "instance", nil, nil, nil, nil, wrapperspb.String("2.0")),
			},
		}},
		CompletionToken: "orchestration-token",
	}
	activity := &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
			Name:                  "named",
			Version:               wrapperspb.String("2.0"),
			TaskId:                1,
			OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
		}},
		CompletionToken: "activity-token",
	}
	orchestrator := func(*task.OrchestrationContext) (any, error) { return "ok", nil }
	activityFn := func(task.ActivityContext) (any, error) { return "ok", nil }
	tests := []struct {
		name     string
		item     *protos.WorkItem
		versions []string
		options  []TaskHubGrpcWorkerOption
	}{
		{"orchestration 1.0 and wildcard", orchestration, []string{"1.0"}, nil},
		{"activity 1.0 and wildcard", activity, []string{"1.0"}, nil},
		{"orchestration strict fail", orchestration, []string{"1.0", "2.0"}, []TaskHubGrpcWorkerOption{strict}},
		{"activity strict fail", activity, []string{"1.0", "2.0"}, []TaskHubGrpcWorkerOption{strict}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			newRegistry := func() *task.TaskRegistry {
				registry := task.NewTaskRegistry()
				if tt.item.GetOrchestratorRequest() != nil {
					require.NoError(t, registry.AddOrchestratorN("*", orchestrator))
					for _, version := range tt.versions {
						require.NoError(t, registry.AddOrchestratorNVersion("named", version, orchestrator))
					}
				} else {
					require.NoError(t, registry.AddActivityN("*", activityFn))
					for _, version := range tt.versions {
						require.NoError(t, registry.AddActivityNVersion("named", version, activityFn))
					}
				}
				return registry
			}
			unfiltered, _ := runSingleWorkItem(t, newRegistry(), tt.item, tt.options...)
			auto, wire := runSingleWorkItem(t, newRegistry(), tt.item, append(slices.Clone(tt.options), WithAutoWorkItemFilters())...)
			require.Nil(t, wire)
			require.Equal(t, unfiltered, auto)
			require.True(t, auto.Failed, "%+v", auto)
		})
	}
}

// filterAbandonWaits replaces the worker's wait seam. It counts waits of the
// filter abandon delay that happen before any abandon RPC, so a test detects
// an abandon that skips the delay without depending on wall-clock time.
func filterAbandonWaits(client *fakeSchedulerClient, delay time.Duration, waits *atomic.Int32) TaskHubGrpcWorkerOption {
	return func(options *taskHubGrpcWorkerOptions) error {
		options.reconnectBaseDelay = delay
		options.waitFn = func(ctx context.Context, d time.Duration) error {
			client.mu.Lock()
			abandons := client.orchestrationAbandons + client.activityAbandons + client.entityAbandonAttempts
			client.mu.Unlock()
			if d == delay && abandons == 0 {
				waits.Add(1)
			}
			return ctx.Err()
		}
		return nil
	}
}

// startFakeWorker starts worker and registers a bounded shutdown before the
// caller asserts, so a failing assertion can't leak a running worker.
func startFakeWorker(t *testing.T, worker *TaskHubGrpcWorker) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	t.Cleanup(func() {
		cancel()
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelShutdown()
		require.NoError(t, worker.Shutdown(shutdownCtx))
	})
}

// Explicit filters that leave a kind unrestricted send no filters, so the
// unrestricted kind is delivered, and a mismatch of a restricted kind is
// abandoned after reconnectBaseDelay so another worker can take it.
func TestTaskHubGrpcWorkerExplicitFiltersWithUnrestrictedKind(t *testing.T) {
	const delay = 300 * time.Millisecond
	stream := newFakeWorkItemStream(2)
	client := &fakeSchedulerClient{stream: stream}
	var waits atomic.Int32
	worker := newFakeWorker(t, client,
		WithWorkItemFilters(&WorkItemFilters{
			Orchestrations: []WorkItemFilter{{Name: "allowed"}},
		}),
		filterAbandonWaits(client, delay, &waits))
	var orchestrations atomic.Int32
	worker.executor = &recordingExecutor{
		executeOrchestrator: func(context.Context, api.InstanceID, []*protos.HistoryEvent, []*protos.HistoryEvent) (*task.ExecutionResults, error) {
			orchestrations.Add(1)
			return &task.ExecutionResults{Response: &protos.OrchestratorResponse{}}, nil
		},
		executeActivity: func(context.Context, api.InstanceID, *protos.HistoryEvent) (*protos.HistoryEvent, error) {
			return &protos.HistoryEvent{EventType: &protos.HistoryEvent_TaskCompleted{TaskCompleted: &protos.TaskCompletedEvent{}}}, nil
		},
	}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
			InstanceId: "instance",
			NewEvents: []*protos.HistoryEvent{
				helpers.NewExecutionStartedEvent("other", "instance", nil, nil, nil, nil),
			},
		}},
		CompletionToken: "orchestration-token",
	}}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
			Name:                  "any-activity",
			TaskId:                1,
			OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
		}},
		CompletionToken: "activity-token",
	}}

	startFakeWorker(t, worker)
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.orchestrationAbandons == 1 && len(client.activityCompletions) == 1
	}, 5*time.Second, time.Millisecond)
	client.mu.Lock()
	wire := client.request.GetWorkItemFilters()
	client.mu.Unlock()
	require.Nil(t, wire)
	require.EqualValues(t, 1, waits.Load(), "the mismatch must wait reconnectBaseDelay before it is abandoned")
	require.Zero(t, orchestrations.Load())
}

// Because a worker with an unrestricted kind sends no filters, a backend can
// redeliver a filtered entity at once. Abandoning must be delayed like
// orchestrations and activities, or the worker spins.
func TestTaskHubGrpcWorkerDelaysAbandoningFilteredEntity(t *testing.T) {
	const delay = 300 * time.Millisecond
	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{stream: stream}
	var waits atomic.Int32
	worker := newFakeWorker(t, client,
		WithWorkItemFilters(&WorkItemFilters{Entities: []string{"counter"}}),
		filterAbandonWaits(client, delay, &waits))
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_EntityRequestV2{EntityRequestV2: &protos.EntityRequest{
			InstanceId: "@other@key",
		}},
		CompletionToken: "entity-token",
	}}

	startFakeWorker(t, worker)
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.entityAbandonAttempts == 1
	}, 5*time.Second, time.Millisecond)
	require.EqualValues(t, 1, waits.Load(), "the mismatch must wait reconnectBaseDelay before it is abandoned")
}

func TestStrictAutoFiltersPreserveAllowedUnversionedOrchestrator(t *testing.T) {
	filters := workItemFiltersFromRegistry(
		task.TaskRegistrySnapshot{
			Orchestrators: []task.TaskRegistration{
				{Name: "system"},
				{Name: "application", Version: "1.0"},
			},
		},
		&task.VersioningOptions{Version: "1.0", MatchStrategy: task.VersionMatchStrict},
		map[string]struct{}{"system": {}},
		nil,
	)
	require.Contains(t, filters.Orchestrations, WorkItemFilter{Name: "system", Versions: []string{""}})
	require.Contains(t, filters.Orchestrations, WorkItemFilter{Name: "application", Versions: []string{"1.0"}})
}

func TestStrictAutoFiltersPreserveMixedRegistrations(t *testing.T) {
	for _, workerVersion := range []string{"V1", ""} {
		t.Run(workerVersion, func(t *testing.T) {
			registrations := []task.TaskRegistration{
				{Name: "Mixed"},
				{Name: "mixed", Version: "v1"},
				{Name: "Mixed", Version: "v2"},
			}
			snapshot := task.TaskRegistrySnapshot{Orchestrators: registrations, Activities: registrations}
			allowed := map[string]struct{}{"mixed": {}}
			filters := workItemFiltersFromRegistry(snapshot,
				&task.VersioningOptions{Version: workerVersion, MatchStrategy: task.VersionMatchStrict},
				allowed, allowed)
			expected := []string{""}
			if workerVersion != "" {
				expected = append(expected, workerVersion)
			}
			require.Equal(t, []WorkItemFilter{{Name: "Mixed", Versions: expected}}, filters.Orchestrations)
			require.Equal(t, filters.Orchestrations, filters.Activities)
			normalized, err := cloneWorkItemFilters(filters)
			require.NoError(t, err)
			wire := workItemFiltersToProto(normalized)
			require.Equal(t, wire.Orchestrations[0].Versions, wire.Activities[0].Versions)
			require.Len(t, wire.Orchestrations[0].Versions, len(expected))
			for _, orchestrator := range []bool{false, true} {
				require.True(t, matchesWorkItemFilters(normalized, orchestrator, "MIXED", ""))
				require.Equal(t, workerVersion != "", matchesWorkItemFilters(normalized, orchestrator, "mixed", "v1"))
				require.False(t, matchesWorkItemFilters(normalized, orchestrator, "mixed", "v2"))
			}
		})
	}
}

// TestStrictAutoFiltersPreserveAllowedUnversionedActivity keeps a system
// component's unversioned activities routable under strict worker versioning.
// An activity inherits its caller's version, so an unversioned system
// orchestration schedules unversioned activities.
func TestStrictAutoFiltersPreserveAllowedUnversionedActivity(t *testing.T) {
	snapshot := task.TaskRegistrySnapshot{
		Activities: []task.TaskRegistration{
			{Name: "SystemActivity"},
			{Name: "application", Version: "1.0"},
		},
	}
	versioning := &task.VersioningOptions{Version: "1.0", MatchStrategy: task.VersionMatchStrict}

	// Without the allow-list the worker demands its own version for the system
	// activity, so the service never dispatches the unversioned work item.
	blocked := workItemFiltersFromRegistry(snapshot, versioning, nil, nil)
	require.Contains(t, blocked.Activities, WorkItemFilter{Name: "SystemActivity", Versions: []string{"1.0"}})

	allowed := workItemFiltersFromRegistry(
		snapshot, versioning, nil, map[string]struct{}{"systemactivity": {}})
	require.Contains(t, allowed.Activities, WorkItemFilter{Name: "SystemActivity", Versions: []string{""}})
	require.Contains(t, allowed.Activities, WorkItemFilter{Name: "application", Versions: []string{"1.0"}})
}

func TestWithUnversionedActivityNamesRejectsBlankNames(t *testing.T) {
	options := defaultTaskHubGrpcWorkerOptions()
	require.Error(t, WithUnversionedActivityNames("  ")(&options))
	require.NoError(t, WithUnversionedActivityNames("Alpha", "beta")(&options))
	require.Contains(t, options.unversionedActivities, "alpha")
	require.Contains(t, options.unversionedActivities, "beta")
}

func TestWorkItemFiltersFromRegistryMatchVersionedFallbackRules(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddOrchestratorN("legacy", func(*task.OrchestrationContext) (any, error) {
		return nil, nil
	}))
	require.NoError(t, registry.AddOrchestratorN("mixed", func(*task.OrchestrationContext) (any, error) {
		return nil, nil
	}))
	require.NoError(t, registry.AddOrchestratorNVersion("mixed", "v2", func(*task.OrchestrationContext) (any, error) {
		return nil, nil
	}))
	require.NoError(t, registry.AddActivityNVersion("activity", "V1", func(task.ActivityContext) (any, error) {
		return nil, nil
	}))

	filters := workItemFiltersFromRegistry(registry.Snapshot(), nil, nil, nil)
	require.Equal(t, []WorkItemFilter{
		{Name: "legacy", Versions: []string{}},
		{Name: "mixed", Versions: []string{"", "v2"}},
	}, filters.Orchestrations)
	require.Equal(t, []WorkItemFilter{{Name: "activity", Versions: []string{"V1"}}}, filters.Activities)

	strict := workItemFiltersFromRegistry(registry.Snapshot(), &task.VersioningOptions{
		Version:       "v3",
		MatchStrategy: task.VersionMatchStrict,
	}, nil, nil)
	require.Equal(t, []string{"v3"}, strict.Orchestrations[0].Versions)
	require.Equal(t, []string{"v3"}, strict.Activities[0].Versions)
	require.Error(t, validateAutoFilters(registry.Snapshot(), &task.VersioningOptions{
		Version:       "v3",
		MatchStrategy: task.VersionMatchStrict,
	}))
	require.True(t, filters.RejectAllEntities)
}

func TestWorkerVersioningOptionOverridesGenericExecutorVersioning(t *testing.T) {
	worker := newFakeWorker(
		t,
		&fakeSchedulerClient{},
		WithTaskVersioning(task.VersioningOptions{
			Version:         "1.0",
			MatchStrategy:   task.VersionMatchStrict,
			FailureStrategy: task.VersionFailureReject,
		}),
		WithTaskExecutorOptions(task.WithVersioning(task.VersioningOptions{
			Version:         "2.0",
			MatchStrategy:   task.VersionMatchStrict,
			FailureStrategy: task.VersionFailureReject,
		})),
	)

	accepted, err := worker.executor.ExecuteActivity(
		context.Background(),
		"instance",
		helpers.NewTaskScheduledEvent(1, "activity", wrapperspb.String("1.0"), nil, nil),
	)
	require.NoError(t, err)
	require.NotNil(t, accepted.GetTaskFailed(), "v1 should pass version acceptance and reach registry dispatch")

	_, err = worker.executor.ExecuteActivity(
		context.Background(),
		"instance",
		helpers.NewTaskScheduledEvent(1, "activity", wrapperspb.String("2.0"), nil, nil),
	)
	var mismatch *task.VersionMismatchError
	require.ErrorAs(t, err, &mismatch)
	require.Equal(t, "1.0", mismatch.WorkerVersion)
}

func TestExplicitWorkItemFiltersValidateRegisteredNames(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddOrchestratorN("known", func(*task.OrchestrationContext) (any, error) {
		return nil, nil
	}))
	err := validateWorkItemFilters(
		&WorkItemFilters{Orchestrations: []WorkItemFilter{{Name: "unknown"}}},
		registry.Snapshot(),
	)
	require.ErrorContains(t, err, "not registered")
}

func TestTaskHubGrpcWorkerAdvertisesExplicitCapabilitiesAndFilters(t *testing.T) {
	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(
		t,
		client,
		WithScheduledTaskCapability(true),
		WithWorkItemFilters(&WorkItemFilters{
			Orchestrations: []WorkItemFilter{{Name: "orchestration", Versions: []string{"v1", "v2"}}},
			Activities:     []WorkItemFilter{{Name: "activity", Versions: []string{"v3"}}},
			// An unrestricted kind would suppress filters on the wire.
			RejectAllEntities: true,
		}),
	)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.request != nil
	}, time.Second, time.Millisecond)

	client.mu.Lock()
	require.Equal(t, []protos.WorkerCapability{
		protos.WorkerCapability_WORKER_CAPABILITY_HISTORY_STREAMING,
		protos.WorkerCapability_WORKER_CAPABILITY_SCHEDULED_TASKS,
	}, client.request.Capabilities)
	require.Equal(t, []*protos.OrchestrationFilter{{
		Name:     "orchestration",
		Versions: []string{"v1", "v2"},
	}}, client.request.WorkItemFilters.Orchestrations)
	require.Equal(t, []*protos.ActivityFilter{{
		Name:     "activity",
		Versions: []string{"v3"},
	}}, client.request.WorkItemFilters.Activities)
	client.mu.Unlock()

	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerLocallyRejectsFilteredWorkItems(t *testing.T) {
	stream := newFakeWorkItemStream(2)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(
		t,
		client,
		WithWorkItemFilters(&WorkItemFilters{
			Orchestrations: []WorkItemFilter{{Name: "allowed-orchestration", Versions: []string{"v1"}}},
			Activities:     []WorkItemFilter{{Name: "allowed-activity", Versions: []string{"v1"}}},
		}),
	)
	var executionCount atomic.Int32
	worker.executor = &recordingExecutor{
		executeOrchestrator: func(
			context.Context,
			api.InstanceID,
			[]*protos.HistoryEvent,
			[]*protos.HistoryEvent,
		) (*task.ExecutionResults, error) {
			executionCount.Add(1)
			return &task.ExecutionResults{Response: &protos.OrchestratorResponse{}}, nil
		},
		executeActivity: func(context.Context, api.InstanceID, *protos.HistoryEvent) (*protos.HistoryEvent, error) {
			executionCount.Add(1)
			return &protos.HistoryEvent{
				EventType: &protos.HistoryEvent_TaskCompleted{
					TaskCompleted: &protos.TaskCompletedEvent{},
				},
			}, nil
		},
	}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
			InstanceId: "instance",
			NewEvents: []*protos.HistoryEvent{{
				EventType: &protos.HistoryEvent_ExecutionStarted{
					ExecutionStarted: &protos.ExecutionStartedEvent{
						Name:    "other-orchestration",
						Version: wrapperspb.String("v1"),
					},
				},
			}},
		}},
		CompletionToken: "orchestration-token",
	}}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
			Name:                  "allowed-activity",
			Version:               wrapperspb.String("v2"),
			TaskId:                7,
			OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
		}},
		CompletionToken: "activity-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.orchestrationAbandons == 1 && client.activityAbandons == 1
	}, time.Second, time.Millisecond)
	require.Zero(t, executionCount.Load())

	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerHydratesAndExternalizesLargePayloads(t *testing.T) {
	store := payload.NewMemoryStore()
	options := &api.LargePayloadOptions{
		Store:           store,
		Resolver:        store,
		ThresholdBytes:  1,
		MaxPayloadBytes: 1024,
	}
	input, err := largepayload.Externalize(context.Background(), options, wrapperspb.String(`"large-input"`))
	require.NoError(t, err)

	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(t, client, WithWorkerLargePayloads(options))
	worker.executor = &recordingExecutor{
		executeActivity: func(_ context.Context, _ api.InstanceID, event *protos.HistoryEvent) (*protos.HistoryEvent, error) {
			require.Equal(t, `"large-input"`, event.GetTaskScheduled().GetInput().GetValue())
			return &protos.HistoryEvent{
				EventType: &protos.HistoryEvent_TaskCompleted{
					TaskCompleted: &protos.TaskCompletedEvent{Result: wrapperspb.String(`"large-output"`)},
				},
			}, nil
		},
	}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
			Name:                  "activity",
			Input:                 input,
			TaskId:                7,
			OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
		}},
		CompletionToken: "activity-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.activityCompletions) == 1
	}, time.Second, time.Millisecond)

	client.mu.Lock()
	require.Contains(t, client.request.Capabilities, protos.WorkerCapability_WORKER_CAPABILITY_LARGE_PAYLOADS)
	result := client.activityCompletions[0].Result
	client.mu.Unlock()
	require.NotEqual(t, `"large-output"`, result.GetValue())
	hydrated, err := largepayload.Hydrate(context.Background(), options, result)
	require.NoError(t, err)
	require.Equal(t, `"large-output"`, hydrated.GetValue())

	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerStreamsRequiredHistory(t *testing.T) {
	stream := newFakeWorkItemStream(1)
	pastEvent := &protos.HistoryEvent{EventId: 1}
	newEvent := &protos.HistoryEvent{EventId: 2}
	client := &fakeSchedulerClient{
		stream:  stream,
		history: []*protos.HistoryChunk{{Events: []*protos.HistoryEvent{pastEvent}}},
	}
	worker := newFakeWorker(t, client)

	executed := make(chan struct{})
	worker.executor = &recordingExecutor{
		executeOrchestrator: func(
			_ context.Context,
			_ api.InstanceID,
			pastEvents []*protos.HistoryEvent,
			newEvents []*protos.HistoryEvent,
		) (*task.ExecutionResults, error) {
			require.Equal(t, []*protos.HistoryEvent{pastEvent}, pastEvents)
			require.Equal(t, []*protos.HistoryEvent{newEvent}, newEvents)
			close(executed)
			return &task.ExecutionResults{Response: &protos.OrchestratorResponse{}}, nil
		},
	}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
			InstanceId:               "instance",
			NewEvents:                []*protos.HistoryEvent{newEvent},
			RequiresHistoryStreaming: true,
		}},
		CompletionToken: "orchestration-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		select {
		case <-executed:
			return true
		default:
			return false
		}
	}, time.Second, time.Millisecond)
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.orchestrationCompletions) == 1
	}, time.Second, time.Millisecond)

	client.mu.Lock()
	require.Equal(t, "orchestration-token", client.orchestrationCompletions[0].CompletionToken)
	client.mu.Unlock()
	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerAbandonsSilentHistoryStream(t *testing.T) {
	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{
		stream:        stream,
		historyBlocks: true,
	}
	worker := newFakeWorker(t, client, WithWorkerSilentDisconnectTimeout(20*time.Millisecond))

	var executions atomic.Int32
	worker.executor = &recordingExecutor{
		executeOrchestrator: func(
			context.Context,
			api.InstanceID,
			[]*protos.HistoryEvent,
			[]*protos.HistoryEvent,
		) (*task.ExecutionResults, error) {
			executions.Add(1)
			return &task.ExecutionResults{Response: &protos.OrchestratorResponse{}}, nil
		},
	}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
			InstanceId:               "instance",
			RequiresHistoryStreaming: true,
		}},
		CompletionToken: "orchestration-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.orchestrationAbandons == 1
	}, time.Second, time.Millisecond)
	require.Zero(t, executions.Load())

	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerDelaysAbandonAfterStreamedHistoryLimit(t *testing.T) {
	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{
		stream: stream,
		history: []*protos.HistoryChunk{{
			Events: []*protos.HistoryEvent{{EventId: 1}, {EventId: 2}},
		}},
	}
	waits := &recordedWaits{}
	worker := newFakeWorker(
		t,
		client,
		WithMaxStreamedHistoryEvents(1),
		withRecordedWaits(waits),
	)
	var executions atomic.Int32
	worker.executor = &recordingExecutor{
		executeOrchestrator: func(
			context.Context,
			api.InstanceID,
			[]*protos.HistoryEvent,
			[]*protos.HistoryEvent,
		) (*task.ExecutionResults, error) {
			executions.Add(1)
			return &task.ExecutionResults{Response: &protos.OrchestratorResponse{}}, nil
		},
	}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
			InstanceId:               "instance",
			RequiresHistoryStreaming: true,
		}},
		CompletionToken: "orchestration-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.orchestrationAbandons == 1
	}, time.Second, time.Millisecond)
	require.Zero(t, executions.Load())
	require.Contains(t, waits.snapshot(), 5*time.Millisecond)

	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerAppliesActivityBackpressure(t *testing.T) {
	stream := newFakeWorkItemStream(2)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(t, client, WithMaxConcurrentActivityWorkItems(1))

	started := make(chan int32, 2)
	release := make(chan struct{})
	worker.executor = &recordingExecutor{
		executeActivity: func(_ context.Context, _ api.InstanceID, event *protos.HistoryEvent) (*protos.HistoryEvent, error) {
			started <- event.EventId
			<-release
			return &protos.HistoryEvent{
				EventType: &protos.HistoryEvent_TaskCompleted{TaskCompleted: &protos.TaskCompletedEvent{}},
			}, nil
		},
	}
	for taskID := int32(1); taskID <= 2; taskID++ {
		stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
			Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
				Name:                  "activity",
				TaskId:                taskID,
				OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
			}},
			CompletionToken: "token",
		}}
	}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.EqualValues(t, 1, <-started)
	select {
	case taskID := <-started:
		t.Fatalf("second activity %d started before the first completed", taskID)
	case <-time.After(25 * time.Millisecond):
	}
	release <- struct{}{}
	require.EqualValues(t, 2, <-started)
	release <- struct{}{}
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.activityCompletions) == 2
	}, time.Second, time.Millisecond)

	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func newFakeEntitySignalRequest(operation string, input *wrapperspb.StringValue) *protos.EntityRequest {
	return &protos.EntityRequest{
		InstanceId: "@counter@key",
		OperationRequests: []*protos.HistoryEvent{{
			EventType: &protos.HistoryEvent_EntityOperationSignaled{
				EntityOperationSignaled: &protos.EntityOperationSignaledEvent{
					RequestId: uuid.NewString(),
					Operation: operation,
					Input:     input,
				},
			},
		}},
	}
}

func TestTaskHubGrpcWorkerCompletesV2EntityBatches(t *testing.T) {
	stream := newFakeWorkItemStream(2)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(t, client, WithMaxConcurrentEntityWorkItems(1))
	worker.executor = &recordingExecutor{
		executeEntity: func(_ context.Context, request *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			require.Equal(t, "@counter@key", request.InstanceId)
			require.Len(t, request.Operations, 1)
			require.Equal(t, "1", request.Operations[0].Input.GetValue())
			return &protos.EntityBatchResult{
				Results: []*protos.OperationResult{{
					ResultType: &protos.OperationResult_Success{
						Success: &protos.OperationResultSuccess{Result: wrapperspb.String("1")},
					},
				}},
				EntityState: wrapperspb.String("1"),
			}, nil
		},
	}
	signal := newFakeEntitySignalRequest("add", wrapperspb.String("1"))
	callRequestID := uuid.NewString()
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request:         &protos.WorkItem_EntityRequestV2{EntityRequestV2: signal},
		CompletionToken: "signal-token",
	}}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_EntityRequestV2{EntityRequestV2: &protos.EntityRequest{
			InstanceId: "@counter@key",
			OperationRequests: []*protos.HistoryEvent{{
				EventType: &protos.HistoryEvent_EntityOperationCalled{
					EntityOperationCalled: &protos.EntityOperationCalledEvent{
						RequestId:         callRequestID,
						Operation:         "add",
						Input:             wrapperspb.String("1"),
						ParentInstanceId:  wrapperspb.String("caller"),
						ParentExecutionId: wrapperspb.String("caller-execution"),
					},
				},
			}},
		}},
		CompletionToken: "call-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.entityCompletions) == 2
	}, time.Second, time.Millisecond)
	client.mu.Lock()
	require.Equal(t, "signal-token", client.entityCompletions[0].CompletionToken)
	require.Len(t, client.entityCompletions[0].OperationInfos, 1)
	require.Equal(t, signal.OperationRequests[0].GetEntityOperationSignaled().RequestId, client.entityCompletions[0].OperationInfos[0].RequestId)
	require.Nil(t, client.entityCompletions[0].OperationInfos[0].ResponseDestination)
	require.Equal(t, "call-token", client.entityCompletions[1].CompletionToken)
	require.Len(t, client.entityCompletions[1].OperationInfos, 1)
	require.Equal(t, callRequestID, client.entityCompletions[1].OperationInfos[0].RequestId)
	require.Equal(t, "caller", client.entityCompletions[1].OperationInfos[0].ResponseDestination.InstanceId)
	require.Equal(t, "caller-execution", client.entityCompletions[1].OperationInfos[0].ResponseDestination.ExecutionId.GetValue())
	client.mu.Unlock()
	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerRejectsLegacyEntityWorkItems(t *testing.T) {
	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(t, client)
	var executions atomic.Int32
	worker.executor = &recordingExecutor{
		executeEntity: func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			executions.Add(1)
			return &protos.EntityBatchResult{}, nil
		},
	}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_EntityRequest{EntityRequest: &protos.EntityBatchRequest{
			InstanceId: "@counter@key",
			Operations: []*protos.OperationRequest{{Operation: "add", RequestId: uuid.NewString()}},
		}},
		CompletionToken: "legacy-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.entityAbandonAttempts == 1
	}, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
	require.Zero(t, executions.Load())
	require.Empty(t, client.entityCompletions)
}

func TestTaskHubGrpcWorkerForwardsEntityParameters(t *testing.T) {
	client := new(fakeSchedulerClient)
	worker := newFakeWorker(t, client)
	executor := &recordingExecutor{
		executeOrchestrator: func(
			context.Context,
			api.InstanceID,
			[]*protos.HistoryEvent,
			[]*protos.HistoryEvent,
		) (*task.ExecutionResults, error) {
			return &task.ExecutionResults{Response: &protos.OrchestratorResponse{}}, nil
		},
	}
	worker.executor = executor
	parameters := &protos.OrchestratorEntityParameters{
		EntityMessageReorderWindow: durationpb.New(0),
	}
	worker.processOrchestration(context.Background(), client, "token", &protos.OrchestratorRequest{
		InstanceId: "instance",
		NewEvents: []*protos.HistoryEvent{
			helpers.NewOrchestratorStartedEvent(),
			helpers.NewExecutionStartedEvent("orchestration", "instance", nil, nil, nil, nil),
		},
		EntityParameters: parameters,
	})
	require.Same(t, parameters, executor.entityParameters)
}

func TestTaskHubGrpcWorkerAbandonsUnsupportedEntityParameters(t *testing.T) {
	tests := map[string]*protos.OrchestratorEntityParameters{
		"missing-window": {},
		"negative-window": {
			EntityMessageReorderWindow: durationpb.New(-time.Second),
		},
		"positive-window": {
			EntityMessageReorderWindow: durationpb.New(time.Second),
		},
		"malformed-window": {
			EntityMessageReorderWindow: &durationpb.Duration{Seconds: 1, Nanos: -1},
		},
	}
	for name, parameters := range tests {
		t.Run(name, func(t *testing.T) {
			client := new(fakeSchedulerClient)
			waits := new(recordedWaits)
			worker := newFakeWorker(t, client, withRecordedWaits(waits))
			worker.processOrchestration(context.Background(), client, "token", &protos.OrchestratorRequest{
				InstanceId: "instance",
				NewEvents: []*protos.HistoryEvent{
					helpers.NewOrchestratorStartedEvent(),
					helpers.NewExecutionStartedEvent("orchestration", "instance", nil, nil, nil, nil),
				},
				EntityParameters: parameters,
			})
			require.Equal(t, 1, client.orchestrationAbandons)
			require.Empty(t, client.orchestrationCompletions)
			require.NotEmpty(t, waits.snapshot())
		})
	}
}

func TestTaskHubGrpcWorkerBoundsOversizedEntityResultFailure(t *testing.T) {
	const maxBytes = 64 * 1024
	client := new(fakeSchedulerClient)
	worker := newFakeWorker(t, client, WithMaxOrchestratorCompletionBytes(maxBytes))
	state := wrapperspb.String(strings.Repeat("s", maxBytes-4096))
	request := newFakeEntitySignalRequest("first", nil)
	request.EntityState = state
	for range 3 {
		request.OperationRequests = append(request.OperationRequests, newFakeEntitySignalRequest("next", nil).OperationRequests...)
	}
	worker.executor = &recordingExecutor{
		executeEntity: func(_ context.Context, batch *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			// Each operation fails with a large error, so keeping those failures
			// would not fit either.
			results := make([]*protos.OperationResult, len(batch.Operations))
			for i := range results {
				results[i] = &protos.OperationResult{ResultType: &protos.OperationResult_Failure{
					Failure: &protos.OperationResultFailure{FailureDetails: &protos.TaskFailureDetails{
						ErrorMessage: strings.Repeat("e", maxBytes/2),
					}},
				}}
			}
			return &protos.EntityBatchResult{EntityState: wrapperspb.String("changed"), Results: results}, nil
		},
	}

	worker.processEntityV2(context.Background(), client, "entity-token", request)

	require.Len(t, client.entityCompletions, 1)
	completion := client.entityCompletions[0]
	require.LessOrEqual(t, proto.Size(completion), maxBytes)
	require.Nil(t, completion.FailureDetails)
	require.Same(t, state, completion.EntityState, "the original state is kept")
	requireRoutedEntityFailures(t, request, state, completion)
	require.Len(t, completion.Results, 4)
	require.Len(t, completion.OperationInfos, 4)
	for _, result := range completion.Results {
		details := result.GetFailure().GetFailureDetails()
		require.Equal(t, string(api.ErrorTypeEntityResultTooLarge), details.GetErrorType())
		require.True(t, details.GetIsNonRetriable())
	}
}

func TestTaskHubGrpcWorkerOmitsRepeatedDiagnosticFromCompactEntityFailure(t *testing.T) {
	const (
		maxBytes   = 64 * 1024
		operations = 100
	)
	client := new(fakeSchedulerClient)
	worker := newFakeWorker(t, client, WithMaxOrchestratorCompletionBytes(maxBytes))
	request := newFakeEntitySignalRequest("first", nil)
	request.EntityState = wrapperspb.String(strings.Repeat("s", 48*1024))
	for range operations - 1 {
		request.OperationRequests = append(request.OperationRequests, newFakeEntitySignalRequest("next", nil).OperationRequests...)
	}
	worker.executor = &recordingExecutor{
		executeEntity: func(_ context.Context, batch *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			results := make([]*protos.OperationResult, len(batch.Operations))
			for i := range results {
				results[i] = &protos.OperationResult{ResultType: &protos.OperationResult_Success{
					Success: &protos.OperationResultSuccess{},
				}}
			}
			return &protos.EntityBatchResult{EntityState: wrapperspb.String(strings.Repeat("n", maxBytes)), Results: results}, nil
		},
	}

	worker.processEntityV2(context.Background(), client, "entity-token", request)

	require.Len(t, client.entityCompletions, 1)
	completion := client.entityCompletions[0]
	require.LessOrEqual(t, proto.Size(completion), maxBytes)
	requireRoutedEntityFailures(t, request, request.EntityState, completion)
	for _, result := range completion.Results {
		details := result.GetFailure().GetFailureDetails()
		require.Equal(t, string(api.ErrorTypeEntityResultTooLarge), details.GetErrorType())
		require.True(t, details.GetIsNonRetriable())
	}
}

func TestTaskHubGrpcWorkerOmitsTimestampsFromCompactEntityFailure(t *testing.T) {
	const (
		maxBytes   = 64 * 1024
		operations = 100
	)
	client := new(fakeSchedulerClient)
	worker := newFakeWorker(t, client, WithMaxOrchestratorCompletionBytes(maxBytes))
	request := newFakeEntitySignalRequest("first", nil)
	// With two timestamps per operation the compact failure doesn't fit.
	request.EntityState = wrapperspb.String(strings.Repeat("s", 55*1024))
	for range operations - 1 {
		request.OperationRequests = append(request.OperationRequests, newFakeEntitySignalRequest("next", nil).OperationRequests...)
	}
	worker.executor = &recordingExecutor{
		executeEntity: func(_ context.Context, batch *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			results := make([]*protos.OperationResult, len(batch.Operations))
			for i := range results {
				results[i] = &protos.OperationResult{ResultType: &protos.OperationResult_Success{
					Success: &protos.OperationResultSuccess{},
				}}
			}
			return &protos.EntityBatchResult{EntityState: wrapperspb.String(strings.Repeat("n", maxBytes)), Results: results}, nil
		},
	}

	worker.processEntityV2(context.Background(), client, "entity-token", request)

	require.Len(t, client.entityCompletions, 1)
	completion := client.entityCompletions[0]
	require.LessOrEqual(t, proto.Size(completion), maxBytes)
	requireRoutedEntityFailures(t, request, request.EntityState, completion)
	for _, result := range completion.Results {
		require.Equal(t, string(api.ErrorTypeEntityResultTooLarge), result.GetFailure().GetFailureDetails().GetErrorType())
		require.Nil(t, result.GetFailure().GetStartTimeUtc())
	}
}

// newOversizedEntityBatch returns a signal request with the given number of
// operations and inline state, and an executor whose result replaces the state
// with one too large for maxBytes.
func newOversizedEntityBatch(operations, stateBytes, maxBytes int) (*protos.EntityRequest, *recordingExecutor) {
	request := newFakeEntitySignalRequest("first", nil)
	request.EntityState = wrapperspb.String(strings.Repeat("s", stateBytes))
	for range operations - 1 {
		request.OperationRequests = append(request.OperationRequests, newFakeEntitySignalRequest("next", nil).OperationRequests...)
	}
	return request, &recordingExecutor{
		executeEntity: func(_ context.Context, batch *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			results := make([]*protos.OperationResult, len(batch.Operations))
			for i := range results {
				results[i] = &protos.OperationResult{ResultType: &protos.OperationResult_Success{
					Success: &protos.OperationResultSuccess{},
				}}
			}
			return &protos.EntityBatchResult{EntityState: wrapperspb.String(strings.Repeat("n", maxBytes)), Results: results}, nil
		},
	}
}

// requireRoutedEntityFailures checks that a failed batch keeps state and
// routes one failure to each of the request's operations, in order.
func requireRoutedEntityFailures(t *testing.T, request *protos.EntityRequest, state *wrapperspb.StringValue, completion *protos.EntityBatchResult) {
	t.Helper()
	require.True(t, proto.Equal(state, completion.EntityState), "the batch must keep the entity's original state")
	require.Len(t, completion.Results, len(request.OperationRequests))
	require.Len(t, completion.OperationInfos, len(request.OperationRequests))
	for i, operation := range request.OperationRequests {
		require.Equal(t, operation.GetEntityOperationSignaled().GetRequestId(), completion.OperationInfos[i].GetRequestId())
		require.NotNil(t, completion.Results[i].GetFailure())
	}
}

func TestTaskHubGrpcWorkerExternalizesUnchangedStateForCompactEntityFailure(t *testing.T) {
	const (
		maxBytes   = 64 * 1024
		operations = 3
	)
	store := payload.NewMemoryStore()
	options := &api.LargePayloadOptions{Store: store, Resolver: store, ThresholdBytes: 32 * 1024, MaxPayloadBytes: 1 << 20}
	inline := strings.Repeat("s", 80*1024)
	reference, err := largepayload.Externalize(context.Background(), options, wrapperspb.String(inline))
	require.NoError(t, err)
	// Below the store's threshold, but too large for the compact failure.
	belowThreshold := strings.Repeat("s", 65_400)
	highThreshold := &api.LargePayloadOptions{Store: store, Resolver: store, ThresholdBytes: 64 * 1024, MaxPayloadBytes: 1 << 20}

	for _, test := range []struct {
		name    string
		options *api.LargePayloadOptions
		inline  string
		state   *wrapperspb.StringValue
	}{
		{"inline state", options, inline, wrapperspb.String(inline)},
		{"externalized state", options, inline, reference},
		{"inline state below the threshold", highThreshold, belowThreshold, wrapperspb.String(belowThreshold)},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := new(fakeSchedulerClient)
			worker := newFakeWorker(t, client, WithMaxOrchestratorCompletionBytes(maxBytes), WithWorkerLargePayloads(test.options))
			request, _ := newOversizedEntityBatch(operations, 0, maxBytes)
			request.EntityState = test.state
			// Failure details are never externalized, so they force the fallback.
			worker.executor = &recordingExecutor{
				executeEntity: func(_ context.Context, batch *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
					results := make([]*protos.OperationResult, len(batch.Operations))
					for i := range results {
						results[i] = &protos.OperationResult{ResultType: &protos.OperationResult_Failure{
							Failure: &protos.OperationResultFailure{FailureDetails: &protos.TaskFailureDetails{
								ErrorMessage: strings.Repeat("e", maxBytes),
							}},
						}}
					}
					return &protos.EntityBatchResult{EntityState: batch.EntityState, Results: results}, nil
				},
			}

			worker.processEntityV2(context.Background(), client, "entity-token", request)

			require.Len(t, client.entityCompletions, 1)
			require.Zero(t, client.entityAbandonAttempts)
			completion := client.entityCompletions[0]
			require.LessOrEqual(t, proto.Size(completion), maxBytes)
			require.Len(t, completion.Results, operations)
			hydrated, err := largepayload.Hydrate(context.Background(), test.options, completion.EntityState)
			require.NoError(t, err)
			require.Equal(t, test.inline, hydrated.GetValue(), "the original state is kept")
			for _, result := range completion.Results {
				require.Equal(t, string(api.ErrorTypeEntityResultTooLarge), result.GetFailure().GetFailureDetails().GetErrorType())
			}
		})
	}
}

func TestTaskHubGrpcWorkerKeepsFittingOperationFailuresInOversizedEntityBatch(t *testing.T) {
	const maxBytes = 64 * 1024
	client := new(fakeSchedulerClient)
	worker := newFakeWorker(t, client, WithMaxOrchestratorCompletionBytes(maxBytes))
	request := newFakeEntitySignalRequest("fails", nil)
	request.OperationRequests = append(request.OperationRequests, newFakeEntitySignalRequest("big", nil).OperationRequests...)
	applicationFailure := &protos.TaskFailureDetails{ErrorType: "AppError", ErrorMessage: "retry me"}
	worker.executor = &recordingExecutor{
		executeEntity: func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			return &protos.EntityBatchResult{Results: []*protos.OperationResult{
				{ResultType: &protos.OperationResult_Failure{Failure: &protos.OperationResultFailure{FailureDetails: applicationFailure}}},
				{ResultType: &protos.OperationResult_Success{Success: &protos.OperationResultSuccess{
					Result: wrapperspb.String(strings.Repeat("x", maxBytes)),
				}}},
			}}, nil
		},
	}

	worker.processEntityV2(context.Background(), client, "entity-token", request)

	require.Len(t, client.entityCompletions, 1)
	completion := client.entityCompletions[0]
	requireRoutedEntityFailures(t, request, nil, completion)
	kept := completion.Results[0].GetFailure().GetFailureDetails()
	require.Equal(t, "AppError", kept.GetErrorType())
	require.False(t, kept.GetIsNonRetriable(), "a failure that fits keeps its own retryability")
	tooLarge := completion.Results[1].GetFailure().GetFailureDetails()
	require.Equal(t, string(api.ErrorTypeEntityResultTooLarge), tooLarge.GetErrorType())
	require.True(t, tooLarge.GetIsNonRetriable())
}

func TestTaskHubGrpcWorkerCompletesEntityFrameworkFailure(t *testing.T) {
	client := new(fakeSchedulerClient)
	worker := newFakeWorker(t, client)
	worker.executor = &recordingExecutor{
		executeEntity: func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			return nil, errors.New("framework failed")
		},
	}

	worker.processEntityV2(
		context.Background(),
		client,
		"entity-token",
		newFakeEntitySignalRequest("get", nil),
	)

	require.Len(t, client.entityCompletions, 1)
	completion := client.entityCompletions[0]
	require.Equal(t, "entity-token", completion.CompletionToken)
	require.Contains(t, completion.FailureDetails.ErrorMessage, "framework failed")
	require.Empty(t, completion.Results)
	require.Empty(t, completion.Actions)
	require.Empty(t, completion.OperationInfos)
	require.Zero(t, client.entityAbandonAttempts)
}

func TestTaskHubGrpcWorkerCompletesEntityExecutorPanicAndNilResult(t *testing.T) {
	tests := []struct {
		name          string
		executeEntity func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error)
		errorContains string
	}{
		{
			name: "panic",
			executeEntity: func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
				panic("executor panic")
			},
			errorContains: "executor panic",
		},
		{
			name: "nil result",
			executeEntity: func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
				return nil, nil
			},
			errorContains: "returned no result",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := new(fakeSchedulerClient)
			worker := newFakeWorker(t, client)
			worker.executor = &recordingExecutor{executeEntity: test.executeEntity}
			worker.processEntityV2(
				context.Background(),
				client,
				"entity-token",
				&protos.EntityRequest{InstanceId: "@counter@key"},
			)
			require.Len(t, client.entityCompletions, 1)
			require.Contains(t, client.entityCompletions[0].FailureDetails.ErrorMessage, test.errorContains)
		})
	}
}

type failingPayloadBackend struct {
	storeErr   error
	resolveErr error
}

func (backend *failingPayloadBackend) Store(context.Context, []byte) (string, error) {
	return "", backend.storeErr
}

func (backend *failingPayloadBackend) Resolve(context.Context, string) ([]byte, error) {
	return nil, backend.resolveErr
}

func TestTaskHubGrpcWorkerCompletesEntityPayloadFailures(t *testing.T) {
	makeExternalizedInput := func(t *testing.T) (*payload.MemoryStore, *wrapperspb.StringValue) {
		t.Helper()
		store := payload.NewMemoryStore()
		input, err := largepayload.Externalize(
			context.Background(),
			&api.LargePayloadOptions{
				Store:           store,
				Resolver:        store,
				ThresholdBytes:  1,
				MaxPayloadBytes: 1024,
			},
			wrapperspb.String(`"large"`),
		)
		require.NoError(t, err)
		return store, input
	}

	t.Run("hydration", func(t *testing.T) {
		store, input := makeExternalizedInput(t)
		client := new(fakeSchedulerClient)
		worker := newFakeWorker(t, client, WithWorkerLargePayloads(&api.LargePayloadOptions{
			Store:           store,
			Resolver:        &failingPayloadBackend{resolveErr: errors.New("hydrate failed")},
			ThresholdBytes:  1,
			MaxPayloadBytes: 1024,
		}))
		worker.processEntityV2(
			context.Background(),
			client,
			"token",
			newFakeEntitySignalRequest("run", input),
		)
		require.Len(t, client.entityCompletions, 1)
		require.Contains(t, client.entityCompletions[0].FailureDetails.ErrorMessage, "hydrate failed")
	})

	t.Run("hydration cancellation", func(t *testing.T) {
		store, input := makeExternalizedInput(t)
		client := new(fakeSchedulerClient)
		worker := newFakeWorker(t, client, WithWorkerLargePayloads(&api.LargePayloadOptions{
			Store:           store,
			Resolver:        &failingPayloadBackend{resolveErr: context.Canceled},
			ThresholdBytes:  1,
			MaxPayloadBytes: 1024,
		}))
		worker.processEntityV2(
			context.Background(),
			client,
			"token",
			newFakeEntitySignalRequest("run", input),
		)
		require.Empty(t, client.entityCompletions)
		require.Equal(t, 1, client.entityAbandonAttempts)
		require.NoError(t, client.entityAbandonContextErr)
	})

	t.Run("externalization fallback", func(t *testing.T) {
		backend := &failingPayloadBackend{
			storeErr:   errors.New("externalize failed"),
			resolveErr: errors.New("resolve failed"),
		}
		client := new(fakeSchedulerClient)
		worker := newFakeWorker(t, client, WithWorkerLargePayloads(&api.LargePayloadOptions{
			Store:           backend,
			Resolver:        backend,
			ThresholdBytes:  1,
			MaxPayloadBytes: 1024,
		}))
		worker.executor = &recordingExecutor{
			executeEntity: func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
				return &protos.EntityBatchResult{EntityState: wrapperspb.String("large")}, nil
			},
		}
		worker.processEntityV2(
			context.Background(),
			client,
			"token",
			&protos.EntityRequest{InstanceId: "@counter@key"},
		)
		require.Len(t, client.entityCompletions, 1)
		completion := client.entityCompletions[0]
		require.Contains(t, completion.FailureDetails.ErrorMessage, "externalize failed")
		require.Nil(t, completion.EntityState)
	})
}

func TestTaskHubGrpcWorkerAbandonsWhenEntityFailureFallbackCannotComplete(t *testing.T) {
	backend := &failingPayloadBackend{
		storeErr:   errors.New("externalize failed"),
		resolveErr: errors.New("resolve failed"),
	}
	client := &fakeSchedulerClient{entityCompletionErr: status.Error(codes.InvalidArgument, "cannot complete")}
	worker := newFakeWorker(t, client, WithWorkerLargePayloads(&api.LargePayloadOptions{
		Store:           backend,
		Resolver:        backend,
		ThresholdBytes:  1,
		MaxPayloadBytes: 1024,
	}))
	worker.executor = &recordingExecutor{
		executeEntity: func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			return &protos.EntityBatchResult{EntityState: wrapperspb.String("large")}, nil
		},
	}

	worker.processEntityV2(
		context.Background(),
		client,
		"token",
		&protos.EntityRequest{InstanceId: "@counter@key"},
	)
	require.Equal(t, 1, client.entityAbandonAttempts)
}

func TestTaskHubGrpcWorkerConvertsInvalidEntityResultsToBatchFailure(t *testing.T) {
	tests := []struct {
		name          string
		result        *protos.EntityBatchResult
		errorContains string
	}{
		{
			name:          "V2 result count mismatch",
			result:        &protos.EntityBatchResult{},
			errorContains: "does not match operation count",
		},
		{
			name:          "state elision is unsupported",
			result:        &protos.EntityBatchResult{RequiresState: true},
			errorContains: "V2 entity results cannot request state",
		},
		{
			name: "executor supplies routing metadata",
			result: &protos.EntityBatchResult{
				Results:        []*protos.OperationResult{{}},
				OperationInfos: []*protos.OperationInfo{{RequestId: uuid.NewString()}},
			},
			errorContains: "must not set operation routing metadata",
		},
		{
			name: "batch failure with partial state",
			result: &protos.EntityBatchResult{
				FailureDetails: &protos.TaskFailureDetails{ErrorMessage: "failed"},
				EntityState:    wrapperspb.String("partial"),
			},
			errorContains: "must not contain partial effects",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client := new(fakeSchedulerClient)
			worker := newFakeWorker(t, client)
			worker.executor = &recordingExecutor{
				executeEntity: func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
					return test.result, nil
				},
			}

			worker.processEntityV2(
				context.Background(),
				client,
				"entity-token",
				newFakeEntitySignalRequest("get", nil),
			)

			require.Len(t, client.entityCompletions, 1)
			completion := client.entityCompletions[0]
			require.Contains(t, completion.FailureDetails.ErrorMessage, test.errorContains)
			require.Empty(t, completion.OperationInfos)
			require.Nil(t, completion.EntityState)
			require.False(t, completion.RequiresState)
		})
	}
}

func TestValidateEntityBatchResultRequiresV2Routing(t *testing.T) {
	result := &protos.EntityBatchResult{Results: []*protos.OperationResult{{}}}
	require.ErrorContains(t, validateEntityBatchResult(result, nil), "does not match operation count")
}

func TestTaskHubGrpcWorkerAbandonsInvalidV2EntityWithBoundedRetry(t *testing.T) {
	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{stream: stream, entityAbandonFailures: 2}
	worker := newFakeWorker(t, client)
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_EntityRequestV2{EntityRequestV2: &protos.EntityRequest{
			InstanceId: "@counter@key",
			OperationRequests: []*protos.HistoryEvent{{
				EventType: &protos.HistoryEvent_EntityOperationSignaled{
					EntityOperationSignaled: &protos.EntityOperationSignaledEvent{
						RequestId: "not-a-guid",
						Operation: "add",
					},
				},
			}},
		}},
		CompletionToken: "entity-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.entityAbandonAttempts == 3
	}, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerRejectsMismatchedTaskVersion(t *testing.T) {
	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(t, client, WithTaskExecutorOptions(task.WithVersioning(task.VersioningOptions{
		Version:         "1.0",
		MatchStrategy:   task.VersionMatchStrict,
		FailureStrategy: task.VersionFailureReject,
	})))
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
			Name:                  "activity",
			Version:               wrapperspb.String("2.0"),
			TaskId:                1,
			OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
		}},
		CompletionToken: "version-token",
	}}

	ctx, cancel := context.WithCancel(context.Background())
	startedAt := time.Now()
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return client.activityAbandons == 1
	}, 2*time.Second, time.Millisecond)
	require.GreaterOrEqual(t, time.Since(startedAt), 900*time.Millisecond)
	client.mu.Lock()
	require.Empty(t, client.activityCompletions)
	client.mu.Unlock()

	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerRecreatesConnectionAfterTransientDisconnect(t *testing.T) {
	firstStream := newFakeWorkItemStream(1)
	firstStream.results <- fakeWorkItemResult{err: status.Error(codes.Unavailable, "disconnect")}
	secondStream := newFakeWorkItemStream(1)
	secondStream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_HealthPing{HealthPing: &protos.HealthPing{}},
	}}
	clients := []*fakeSchedulerClient{
		{stream: firstStream},
		{stream: secondStream},
	}
	var factoryCalls atomic.Int32

	registry := task.NewTaskRegistry()
	worker, err := newTaskHubGrpcWorker(
		func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
			index := int(factoryCalls.Add(1)) - 1
			if index >= len(clients) {
				return clients[len(clients)-1], nil, nil
			}
			return clients[index], nil, nil
		},
		registry,
		api.DefaultLogger(),
		WithWorkerHelloTimeout(time.Second),
		WithWorkerSilentDisconnectTimeout(time.Second),
		WithWorkerReconnectBackoff(time.Millisecond, 5*time.Millisecond),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool {
		return factoryCalls.Load() >= 2
	}, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerReconnectsAfterAuthenticationError(t *testing.T) {
	firstStream := newFakeWorkItemStream(1)
	firstStream.results <- fakeWorkItemResult{err: status.Error(codes.Unauthenticated, "expired token")}
	secondStream := newFakeWorkItemStream(0)
	thirdStream := newFakeWorkItemStream(1)
	thirdStream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_HealthPing{HealthPing: &protos.HealthPing{}},
	}}
	clients := []*fakeSchedulerClient{
		{stream: firstStream},
		{stream: secondStream, helloErr: status.Error(codes.Unauthenticated, "refresh pending")},
		{stream: thirdStream},
	}
	var factoryCalls atomic.Int32

	worker, err := newTaskHubGrpcWorker(
		func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
			index := min(int(factoryCalls.Add(1))-1, len(clients)-1)
			return clients[index], nil, nil
		},
		task.NewTaskRegistry(),
		api.DefaultLogger(),
		WithWorkerHelloTimeout(time.Second),
		WithWorkerSilentDisconnectTimeout(time.Second),
		WithWorkerReconnectBackoff(time.Millisecond, 5*time.Millisecond),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(ctx))
	require.Eventually(t, func() bool { return factoryCalls.Load() >= 3 }, time.Second, time.Millisecond)
	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

func TestTaskHubGrpcWorkerGracefulDrainKeepsCompletionContextAlive(t *testing.T) {
	stream := newFakeWorkItemStream(1)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(t, client, WithMaxConcurrentActivityWorkItems(1))

	started := make(chan struct{})
	release := make(chan struct{})
	worker.executor = &recordingExecutor{
		executeActivity: func(ctx context.Context, _ api.InstanceID, _ *protos.HistoryEvent) (*protos.HistoryEvent, error) {
			close(started)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
				return &protos.HistoryEvent{
					EventType: &protos.HistoryEvent_TaskCompleted{TaskCompleted: &protos.TaskCompletedEvent{}},
				}, nil
			}
		},
	}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
			Name:                  "activity",
			TaskId:                1,
			OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
		}},
		CompletionToken: "token",
	}}

	runCtx, cancelRun := context.WithCancel(context.Background())
	require.NoError(t, worker.Start(runCtx))
	<-started
	cancelRun()
	close(release)

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), time.Second)
	defer cancelShutdown()
	require.NoError(t, worker.Shutdown(shutdownCtx))
	client.mu.Lock()
	defer client.mu.Unlock()
	require.Len(t, client.activityCompletions, 1)
}

func TestTaskHubGrpcWorkerHelloFailsFast(t *testing.T) {
	client := &fakeSchedulerClient{
		stream:   newFakeWorkItemStream(0),
		helloErr: status.Error(codes.PermissionDenied, "forbidden"),
	}
	worker := newFakeWorker(t, client)
	err := worker.Start(context.Background())
	require.ErrorContains(t, err, "Hello")
	require.False(t, worker.Running())
}

func TestTaskHubGrpcWorkerOptionValidation(t *testing.T) {
	registry := task.NewTaskRegistry()
	_, err := newTaskHubGrpcWorker(
		func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
			return nil, nil, errors.New("unused")
		},
		registry,
		api.DefaultLogger(),
		WithMaxConcurrentActivityWorkItems(0),
	)
	require.Error(t, err)
}

func TestTransientWorkerGRPCCodes(t *testing.T) {
	for _, code := range []codes.Code{
		codes.Canceled,
		codes.DeadlineExceeded,
		codes.NotFound,
		codes.Unauthenticated,
		codes.PermissionDenied,
		codes.ResourceExhausted,
		codes.Aborted,
		codes.Internal,
		codes.Unavailable,
		codes.Unknown,
	} {
		require.True(t, isTransientWorkerGRPCCode(code), code.String())
	}
	for _, code := range []codes.Code{
		codes.InvalidArgument,
	} {
		require.False(t, isTransientWorkerGRPCCode(code), code.String())
	}
	tooLarge := status.Error(codes.ResourceExhausted, "grpc: received message larger than max")
	require.False(t, isTransientWorkerError(tooLarge))
	require.False(t, isTransientWorkerRPCError(tooLarge))
	tooLarge = status.Error(codes.ResourceExhausted, "trying to send message larger than max")
	require.False(t, isTransientWorkerError(tooLarge))
	require.False(t, isTransientWorkerRPCError(tooLarge))
	historyLimit := newStreamedHistoryLimitError("streamed history exceeds limit")
	require.False(t, isTransientWorkerError(historyLimit))
	require.False(t, isTransientWorkerRPCError(historyLimit))
	require.False(t, isTransientWorkerError(
		status.Error(codes.Canceled, "grpc: the client connection is closing"),
	))
}

func TestFailOversizedOrchestratorResponsePreservesValidResponse(t *testing.T) {
	response := &protos.OrchestratorResponse{
		InstanceId:      "instance",
		CompletionToken: "token",
		Actions: []*protos.OrchestratorAction{
			helpers.NewScheduleTaskAction(1, "small", wrapperspb.String("input")),
		},
	}
	unchanged, dropped := failOversizedOrchestratorResponse(response, DefaultMaxOrchestratorCompletionBytes)
	require.Same(t, response, unchanged)
	require.Zero(t, dropped)
}

func TestFailOversizedOrchestratorResponseFailsLargeFanout(t *testing.T) {
	const maxBytes = 1024
	response := &protos.OrchestratorResponse{
		InstanceId:                "fanout",
		CompletionToken:           "token",
		OrchestrationTraceContext: &protos.OrchestrationTraceContext{SpanID: wrapperspb.String("0123456789abcdef")},
		Actions: []*protos.OrchestratorAction{
			helpers.NewScheduleTaskAction(1, "one", wrapperspb.String(strings.Repeat("a", 600))),
			helpers.NewScheduleTaskAction(2, "two", wrapperspb.String(strings.Repeat("b", 600))),
		},
	}
	require.Greater(t, proto.Size(response), maxBytes)

	bounded, _ := failOversizedOrchestratorResponse(response, maxBytes)
	require.NotSame(t, response, bounded)
	require.LessOrEqual(t, proto.Size(bounded), maxBytes)
	require.Equal(t, response.InstanceId, bounded.InstanceId)
	require.Equal(t, response.CompletionToken, bounded.CompletionToken)
	require.Same(t, response.OrchestrationTraceContext, bounded.OrchestrationTraceContext)
	require.Len(t, bounded.Actions, 1)
	failure := bounded.Actions[0].GetCompleteOrchestration()
	require.NotNil(t, failure)
	require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED, failure.GetOrchestrationStatus())
	require.Equal(t, string(api.ErrorTypeOrchestratorResponseTooLarge), failure.GetFailureDetails().GetErrorType())
	require.True(t, failure.GetFailureDetails().GetIsNonRetriable())
	require.Contains(t, failure.GetFailureDetails().GetErrorMessage(), "reduce per-turn fan-out")
}

func TestFailOversizedOrchestratorResponseReleasesHeldEntityLocks(t *testing.T) {
	const maxBytes = 1024
	lockRequested := &protos.HistoryEvent{EventId: 1, EventType: &protos.HistoryEvent_EntityLockRequested{
		EntityLockRequested: &protos.EntityLockRequestedEvent{
			CriticalSectionId: "section",
			LockSet:           []string{"@e@a", "@e@b", "@e@c"},
		},
	}}
	releasedInHistory := &protos.HistoryEvent{EventId: 2, EventType: &protos.HistoryEvent_EntityUnlockSent{
		EntityUnlockSent: &protos.EntityUnlockSentEvent{
			CriticalSectionId: "section",
			TargetInstanceId:  wrapperspb.String("@e@c"),
		},
	}}
	emitted := helpers.NewEntityUnlockSentAction(7, "section", "instance", "@e@a")
	response := &protos.OrchestratorResponse{
		InstanceId:      "instance",
		CompletionToken: "token",
		Actions: []*protos.OrchestratorAction{
			emitted,
			helpers.NewScheduleTaskAction(8, "big", wrapperspb.String(strings.Repeat("x", 2*maxBytes))),
		},
	}

	bounded, dropped := failOversizedOrchestratorResponse(response, maxBytes,
		[]*protos.HistoryEvent{lockRequested}, []*protos.HistoryEvent{releasedInHistory})
	require.Len(t, bounded.Actions, 3)
	require.Same(t, emitted, bounded.Actions[0], "the response's own unlock is kept")
	added := bounded.Actions[1].GetSendEntityMessage().GetEntityUnlockSent()
	require.NotNil(t, added, "the lock still held in history is released")
	require.Equal(t, "@e@b", added.GetTargetInstanceId().GetValue())
	require.Equal(t, "section", added.GetCriticalSectionId())
	require.Equal(t, "instance", added.GetParentInstanceId().GetValue())
	failure := bounded.Actions[2].GetCompleteOrchestration()
	require.Equal(t, string(api.ErrorTypeOrchestratorResponseTooLarge), failure.GetFailureDetails().GetErrorType())
	require.LessOrEqual(t, proto.Size(bounded), maxBytes)
	require.Zero(t, dropped)
}

func TestFailOversizedOrchestratorResponseBoundsUnlocks(t *testing.T) {
	const (
		maxBytes = 4096
		entities = 500
	)
	lockSet := make([]string, entities)
	for i := range lockSet {
		lockSet[i] = "@e@" + strconv.Itoa(i)
	}
	// A compact lock request fits, but one unlock per entity repeats the
	// critical section and owner and doesn't.
	lockRequested := &protos.HistoryEvent{EventId: 1, EventType: &protos.HistoryEvent_EntityLockRequested{
		EntityLockRequested: &protos.EntityLockRequestedEvent{CriticalSectionId: "section", LockSet: lockSet},
	}}
	response := &protos.OrchestratorResponse{
		InstanceId:      "instance",
		CompletionToken: "token",
		Actions: []*protos.OrchestratorAction{
			helpers.NewScheduleTaskAction(2, "big", wrapperspb.String(strings.Repeat("x", 2*maxBytes))),
		},
	}

	bounded, dropped := failOversizedOrchestratorResponse(response, maxBytes, []*protos.HistoryEvent{lockRequested})
	require.LessOrEqual(t, proto.Size(bounded), maxBytes)
	require.Positive(t, dropped)
	require.Greater(t, len(bounded.Actions), 1, "unlocks that fit are kept")
	require.Equal(t, entities, len(bounded.Actions)-1+dropped)
	for i, action := range bounded.Actions[:len(bounded.Actions)-1] {
		require.Equal(t, lockSet[i], action.GetSendEntityMessage().GetEntityUnlockSent().GetTargetInstanceId().GetValue())
	}
	require.NotNil(t, bounded.Actions[len(bounded.Actions)-1].GetCompleteOrchestration())
}

func TestFailOversizedOrchestratorResponseReleasesHeldLockBeforeReacquiredOne(t *testing.T) {
	lockEvent := func(id int32, section string, entities ...string) *protos.HistoryEvent {
		return &protos.HistoryEvent{EventId: id, EventType: &protos.HistoryEvent_EntityLockRequested{
			EntityLockRequested: &protos.EntityLockRequestedEvent{CriticalSectionId: section, LockSet: entities},
		}}
	}
	history := []*protos.HistoryEvent{
		lockEvent(1, "first", "@e@b"),
		{EventId: 2, EventType: &protos.HistoryEvent_EntityUnlockSent{EntityUnlockSent: &protos.EntityUnlockSentEvent{
			CriticalSectionId: "first", TargetInstanceId: wrapperspb.String("@e@b"),
		}}},
		// Acquisition holds A and is blocked at B.
		lockEvent(3, "second", "@e@a", "@e@b"),
	}
	response := &protos.OrchestratorResponse{
		InstanceId: "instance",
		Actions: []*protos.OrchestratorAction{
			helpers.NewScheduleTaskAction(4, "big", wrapperspb.String(strings.Repeat("x", 4096))),
		},
	}
	unlock := helpers.NewEntityUnlockSentAction(-1, "second", "instance", "@e@a")
	withoutUnlocks, _ := failOrchestratorResponse(response, &protos.TaskFailureDetails{ErrorType: "x"}, 0)
	// Room for the failure and exactly one unlock.
	maxBytes := proto.Size(withoutUnlocks) + protowire.SizeTag(orchestratorResponseActionsField) + protowire.SizeBytes(proto.Size(unlock))

	bounded, dropped := failOrchestratorResponse(response, &protos.TaskFailureDetails{ErrorType: "x"}, maxBytes, history)
	require.Equal(t, 1, dropped)
	require.Len(t, bounded.Actions, 2)
	kept := bounded.Actions[0].GetSendEntityMessage().GetEntityUnlockSent()
	require.Equal(t, "@e@a", kept.GetTargetInstanceId().GetValue())
	require.Equal(t, "second", kept.GetCriticalSectionId())
}

func TestFailOversizedOrchestratorResponseIdentifiesOversizedAction(t *testing.T) {
	const maxBytes = 256
	response := &protos.OrchestratorResponse{
		InstanceId:      "instance",
		CompletionToken: "token",
		Actions: []*protos.OrchestratorAction{
			helpers.NewScheduleTaskAction(42, "oversized", wrapperspb.String(strings.Repeat("x", maxBytes*2))),
		},
	}
	bounded, _ := failOversizedOrchestratorResponse(response, maxBytes)
	failure := bounded.Actions[0].GetCompleteOrchestration().GetFailureDetails()
	require.Contains(t, failure.GetErrorMessage(), "action 42")
	require.Contains(t, failure.GetErrorMessage(), "large-payload externalization")
}

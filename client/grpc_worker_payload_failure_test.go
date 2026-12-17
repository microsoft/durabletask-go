package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/largepayload"
	"github.com/microsoft/durabletask-go/internal/payloaderr"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/payload"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var errPayloadStoreUnavailable = errors.New("payload store unavailable")

// externalizedPayload returns a reference that only the returned store can
// resolve.
func externalizedPayload(t *testing.T, value string) *wrapperspb.StringValue {
	t.Helper()
	store := payload.NewMemoryStore()
	reference, err := largepayload.Externalize(context.Background(), &api.LargePayloadOptions{
		Store: store, Resolver: store, ThresholdBytes: 1, MaxPayloadBytes: 1024,
	}, wrapperspb.String(value))
	require.NoError(t, err)
	return reference
}

func requirePermanentPayloadFailure(t *testing.T, details *protos.TaskFailureDetails, message string) {
	t.Helper()
	require.NotNil(t, details)
	require.True(t, details.IsNonRetriable)
	require.Equal(t, string(payloaderr.ErrorTypePermanentFailure), details.ErrorType)
	require.Contains(t, details.ErrorMessage, message)
	require.Nil(t, details.InnerFailure)
}

func TestTaskHubGrpcWorkerOrchestrationPayloadFailures(t *testing.T) {
	unlock := &protos.OrchestratorAction{Id: 3, OrchestratorActionType: &protos.OrchestratorAction_SendEntityMessage{
		SendEntityMessage: &protos.SendEntityMessageAction{EntityMessageType: &protos.SendEntityMessageAction_EntityUnlockSent{
			EntityUnlockSent: &protos.EntityUnlockSentEvent{
				CriticalSectionId: "section",
				TargetInstanceId:  wrapperspb.String("@counter@key"),
			},
		}},
	}}
	largeResult := `"` + strings.Repeat("x", 64) + `"`

	tests := []struct {
		name          string
		maxBytes      int
		storeErr      error
		resolveErr    error
		permanent     bool
		failureReason string
	}{
		{name: "result over the maximum", maxBytes: 32, permanent: true, failureReason: "exceeds 32"},
		{name: "store outage", maxBytes: 1024, storeErr: errPayloadStoreUnavailable},
		{name: "store marks failure permanent", maxBytes: 1024, storeErr: largepayload.Permanent(errors.New("403 forbidden")), permanent: true, failureReason: "403 forbidden"},
		{name: "missing input", maxBytes: 1024, resolveErr: fmt.Errorf("%w: blob was not found", api.ErrLargePayloadReference), permanent: true, failureReason: "blob was not found"},
		{name: "input read outage", maxBytes: 1024, resolveErr: errPayloadStoreUnavailable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := payload.NewMemoryStore()
			options := &api.LargePayloadOptions{Store: store, Resolver: store, ThresholdBytes: 16, MaxPayloadBytes: test.maxBytes}
			input := wrapperspb.String(`"input"`)
			if test.resolveErr != nil {
				input = externalizedPayload(t, `"large input"`)
				options.Resolver = &failingPayloadBackend{resolveErr: test.resolveErr}
			}
			if test.storeErr != nil {
				options.Store = &failingPayloadBackend{storeErr: test.storeErr}
			}
			client := new(fakeSchedulerClient)
			worker := newFakeWorker(t, client, WithWorkerLargePayloads(options))
			executed := false
			worker.executor = &recordingExecutor{executeOrchestrator: func(context.Context, api.InstanceID, []*protos.HistoryEvent, []*protos.HistoryEvent) (*task.ExecutionResults, error) {
				executed = true
				return &task.ExecutionResults{Response: &protos.OrchestratorResponse{
					CustomStatus: wrapperspb.String("status"),
					Actions: []*protos.OrchestratorAction{
						{Id: 1, OrchestratorActionType: &protos.OrchestratorAction_ScheduleTask{
							ScheduleTask: &protos.ScheduleTaskAction{Name: "activity"},
						}},
						unlock,
						{Id: 2, OrchestratorActionType: &protos.OrchestratorAction_CompleteOrchestration{
							CompleteOrchestration: &protos.CompleteOrchestrationAction{
								OrchestrationStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED,
								Result:              wrapperspb.String(largeResult),
							},
						}},
					},
				}}, nil
			}}

			outcome := worker.processOrchestration(context.Background(), client, "token", &protos.OrchestratorRequest{
				InstanceId: "instance",
				NewEvents: []*protos.HistoryEvent{{EventType: &protos.HistoryEvent_ExecutionStarted{
					ExecutionStarted: &protos.ExecutionStartedEvent{Name: "orchestration", Input: input},
				}}},
			})

			if !test.permanent {
				require.Equal(t, workItemAbandoned, outcome)
				require.Empty(t, client.orchestrationCompletions)
				require.Equal(t, 1, client.orchestrationAbandons)
				return
			}
			require.Equal(t, workItemCompleted, outcome)
			require.Zero(t, client.orchestrationAbandons)
			require.Len(t, client.orchestrationCompletions, 1)
			response := client.orchestrationCompletions[0]
			require.Equal(t, "token", response.CompletionToken)
			require.Nil(t, response.CustomStatus)
			actions := response.Actions
			if executed {
				// Unlocks carry no payload and are kept so the entity is released.
				require.Len(t, actions, 2)
				require.Same(t, unlock, actions[0])
				actions = actions[1:]
			}
			require.Equal(t, test.resolveErr == nil, executed)
			require.Len(t, actions, 1)
			completion := actions[0].GetCompleteOrchestration()
			require.NotNil(t, completion)
			require.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED, completion.OrchestrationStatus)
			require.Nil(t, completion.Result)
			requirePermanentPayloadFailure(t, completion.FailureDetails, test.failureReason)
		})
	}
}

func TestTaskHubGrpcWorkerActivityPayloadFailures(t *testing.T) {
	tests := []struct {
		name          string
		maxBytes      int
		storeErr      error
		resolveErr    error
		permanent     bool
		failureReason string
	}{
		{name: "result over the maximum", maxBytes: 32, permanent: true, failureReason: "exceeds 32"},
		{name: "store outage", maxBytes: 1024, storeErr: errPayloadStoreUnavailable},
		{name: "corrupt input", maxBytes: 1024, resolveErr: fmt.Errorf("%w: SHA-256 mismatch", api.ErrLargePayloadIntegrity), permanent: true, failureReason: "SHA-256 mismatch"},
		{name: "input read outage", maxBytes: 1024, resolveErr: errPayloadStoreUnavailable},
		{name: "input read canceled", maxBytes: 1024, resolveErr: context.Canceled},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := payload.NewMemoryStore()
			options := &api.LargePayloadOptions{Store: store, Resolver: store, ThresholdBytes: 16, MaxPayloadBytes: test.maxBytes}
			input := wrapperspb.String(`"input"`)
			if test.resolveErr != nil {
				input = externalizedPayload(t, `"large input"`)
				options.Resolver = &failingPayloadBackend{resolveErr: test.resolveErr}
			}
			if test.storeErr != nil {
				options.Store = &failingPayloadBackend{storeErr: test.storeErr}
			}
			client := new(fakeSchedulerClient)
			worker := newFakeWorker(t, client, WithWorkerLargePayloads(options))
			executed := false
			worker.executor = &recordingExecutor{executeActivity: func(context.Context, api.InstanceID, *protos.HistoryEvent) (*protos.HistoryEvent, error) {
				executed = true
				return &protos.HistoryEvent{EventType: &protos.HistoryEvent_TaskCompleted{
					TaskCompleted: &protos.TaskCompletedEvent{Result: wrapperspb.String(`"` + strings.Repeat("x", 64) + `"`)},
				}}, nil
			}}

			outcome := worker.processActivity(context.Background(), client, "token", &protos.ActivityRequest{
				Name:                  "activity",
				TaskId:                7,
				Input:                 input,
				OrchestrationInstance: &protos.OrchestrationInstance{InstanceId: "instance"},
			})

			if !test.permanent {
				require.Equal(t, workItemAbandoned, outcome)
				require.Empty(t, client.activityCompletions)
				require.Equal(t, 1, client.activityAbandons)
				return
			}
			require.Equal(t, workItemCompleted, outcome)
			require.Zero(t, client.activityAbandons)
			require.Equal(t, test.resolveErr == nil, executed)
			require.Len(t, client.activityCompletions, 1)
			response := client.activityCompletions[0]
			require.Equal(t, int32(7), response.TaskId)
			require.Equal(t, "token", response.CompletionToken)
			require.Nil(t, response.Result)
			requirePermanentPayloadFailure(t, response.FailureDetails, test.failureReason)
		})
	}
}

func TestTaskHubGrpcWorkerEntityPermanentPayloadFailures(t *testing.T) {
	originalState := wrapperspb.String(`"state"`)
	request := func(input *wrapperspb.StringValue) *protos.EntityRequest {
		request := newFakeEntitySignalRequest("first", input)
		request.EntityState = originalState
		second := newFakeEntitySignalRequest("second", nil).OperationRequests[0]
		third := newFakeEntitySignalRequest("third", nil).OperationRequests[0]
		request.OperationRequests = append(request.OperationRequests, second, third)
		return request
	}

	t.Run("result over the maximum", func(t *testing.T) {
		store := payload.NewMemoryStore()
		client := new(fakeSchedulerClient)
		worker := newFakeWorker(t, client, WithWorkerLargePayloads(&api.LargePayloadOptions{
			Store: store, Resolver: store, ThresholdBytes: 16, MaxPayloadBytes: 32,
		}))
		operationFailure := &protos.OperationResult{ResultType: &protos.OperationResult_Failure{
			Failure: &protos.OperationResultFailure{FailureDetails: &protos.TaskFailureDetails{ErrorMessage: "operation failed"}},
		}}
		worker.executor = &recordingExecutor{executeEntity: func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			return &protos.EntityBatchResult{
				EntityState: wrapperspb.String(`"` + strings.Repeat("x", 64) + `"`),
				Results: []*protos.OperationResult{
					{ResultType: &protos.OperationResult_Success{Success: &protos.OperationResultSuccess{Result: wrapperspb.String(`"ok"`)}}},
					operationFailure,
					{ResultType: &protos.OperationResult_Success{Success: &protos.OperationResultSuccess{}}},
				},
				Actions: []*protos.OperationAction{{Id: 1, OperationActionType: &protos.OperationAction_SendSignal{
					SendSignal: &protos.SendSignalAction{InstanceId: "@other@key", Name: "op"},
				}}},
			}, nil
		}}

		outcome := worker.processEntityV2(context.Background(), client, "token", request(nil))

		require.Equal(t, workItemCompleted, outcome)
		require.Len(t, client.entityCompletions, 1)
		result := client.entityCompletions[0]
		// A batch failure is redelivered, so the batch completes with its
		// operations failed instead.
		require.Nil(t, result.FailureDetails)
		require.Same(t, originalState, result.EntityState)
		require.Empty(t, result.Actions)
		require.Len(t, result.OperationInfos, 3)
		require.Len(t, result.Results, 3)
		requirePermanentPayloadFailure(t, result.Results[0].GetFailure().GetFailureDetails(), "exceeds 32")
		require.Same(t, operationFailure, result.Results[1])
		requirePermanentPayloadFailure(t, result.Results[2].GetFailure().GetFailureDetails(), "exceeds 32")
	})

	t.Run("missing input", func(t *testing.T) {
		store := payload.NewMemoryStore()
		client := new(fakeSchedulerClient)
		worker := newFakeWorker(t, client, WithWorkerLargePayloads(&api.LargePayloadOptions{
			Store:           store,
			Resolver:        &failingPayloadBackend{resolveErr: fmt.Errorf("%w: blob was not found", api.ErrLargePayloadReference)},
			ThresholdBytes:  16,
			MaxPayloadBytes: 1024,
		}))
		worker.executor = &recordingExecutor{executeEntity: func(context.Context, *protos.EntityBatchRequest) (*protos.EntityBatchResult, error) {
			t.Fatal("the entity must not run without its input")
			return nil, nil
		}}

		outcome := worker.processEntityV2(context.Background(), client, "token", request(externalizedPayload(t, `"large input"`)))

		require.Equal(t, workItemCompleted, outcome)
		require.Len(t, client.entityCompletions, 1)
		result := client.entityCompletions[0]
		require.Nil(t, result.FailureDetails)
		require.Same(t, originalState, result.EntityState)
		require.Len(t, result.OperationInfos, 3)
		require.Len(t, result.Results, 3)
		for _, operation := range result.Results {
			requirePermanentPayloadFailure(t, operation.GetFailure().GetFailureDetails(), "blob was not found")
			require.NotNil(t, operation.GetFailure().GetStartTimeUtc())
		}
	})
}

func TestTaskHubGrpcWorkerPermanentPayloadFailureReleasesHeldLocks(t *testing.T) {
	// The orchestration entered a critical section in an earlier turn and is
	// still inside it, so this turn emits no unlock of its own.
	pastEvents := []*protos.HistoryEvent{
		{EventId: -1, EventType: &protos.HistoryEvent_ExecutionStarted{
			ExecutionStarted: &protos.ExecutionStartedEvent{Name: "orchestration"},
		}},
		{EventId: 0, EventType: &protos.HistoryEvent_EntityLockRequested{
			EntityLockRequested: &protos.EntityLockRequestedEvent{CriticalSectionId: "section", LockSet: []string{"@counter@key"}},
		}},
	}
	for _, stage := range []string{"hydration", "externalization"} {
		t.Run(stage, func(t *testing.T) {
			store := payload.NewMemoryStore()
			options := &api.LargePayloadOptions{Store: store, Resolver: store, ThresholdBytes: 16, MaxPayloadBytes: 32}
			newEvents := []*protos.HistoryEvent{{EventId: -1, EventType: &protos.HistoryEvent_EntityLockGranted{
				EntityLockGranted: &protos.EntityLockGrantedEvent{CriticalSectionId: "section"},
			}}}
			if stage == "hydration" {
				options.Resolver = &failingPayloadBackend{resolveErr: fmt.Errorf("%w: blob was not found", api.ErrLargePayloadReference)}
				newEvents = append(newEvents, &protos.HistoryEvent{EventId: -1, EventType: &protos.HistoryEvent_EventRaised{
					EventRaised: &protos.EventRaisedEvent{Name: "input", Input: externalizedPayload(t, `"large input"`)},
				}})
			}
			client := new(fakeSchedulerClient)
			worker := newFakeWorker(t, client, WithWorkerLargePayloads(options))
			worker.executor = &recordingExecutor{executeOrchestrator: func(context.Context, api.InstanceID, []*protos.HistoryEvent, []*protos.HistoryEvent) (*task.ExecutionResults, error) {
				require.Equal(t, "externalization", stage)
				// Awaiting an activity whose input is over the maximum.
				return &task.ExecutionResults{Response: &protos.OrchestratorResponse{Actions: []*protos.OrchestratorAction{
					{Id: 1, OrchestratorActionType: &protos.OrchestratorAction_ScheduleTask{ScheduleTask: &protos.ScheduleTaskAction{
						Name: "activity", Input: wrapperspb.String(`"` + strings.Repeat("x", 64) + `"`),
					}}},
				}}}, nil
			}}

			outcome := worker.processOrchestration(context.Background(), client, "token", &protos.OrchestratorRequest{
				InstanceId: "instance",
				PastEvents: pastEvents,
				NewEvents:  newEvents,
			})

			require.Equal(t, workItemCompleted, outcome)
			require.Len(t, client.orchestrationCompletions, 1)
			actions := client.orchestrationCompletions[0].Actions
			require.Len(t, actions, 2)
			unlock := actions[0].GetSendEntityMessage().GetEntityUnlockSent()
			require.NotNil(t, unlock)
			require.Equal(t, "@counter@key", unlock.GetTargetInstanceId().GetValue())
			require.Equal(t, "section", unlock.GetCriticalSectionId())
			require.Equal(t, int32(-1), actions[0].GetId())
			requirePermanentPayloadFailure(t, actions[1].GetCompleteOrchestration().GetFailureDetails(), "")
		})
	}
}

func TestTaskHubGrpcWorkerEntityHydrationFailureFitsCompletionBound(t *testing.T) {
	store := payload.NewMemoryStore()
	client := new(fakeSchedulerClient)
	worker := newFakeWorker(t, client, WithWorkerLargePayloads(&api.LargePayloadOptions{
		Store: store,
		Resolver: &failingPayloadBackend{resolveErr: fmt.Errorf(
			"%w: %s", api.ErrLargePayloadReference, strings.Repeat("missing ", 256),
		)},
		ThresholdBytes:  16,
		MaxPayloadBytes: 1024,
	}))
	const maxBytes = 16 * 1024
	worker.options.maxOrchestratorCompletionBytes = maxBytes
	request := newFakeEntitySignalRequest("first", externalizedPayload(t, `"large input"`))
	for range 49 {
		request.OperationRequests = append(request.OperationRequests, newFakeEntitySignalRequest("next", nil).OperationRequests[0])
	}

	outcome := worker.processEntityV2(context.Background(), client, "token", request)

	require.Equal(t, workItemCompleted, outcome)
	require.Len(t, client.entityCompletions, 1)
	result := client.entityCompletions[0]
	// Fifty 1 KiB diagnostics don't fit, so each operation fails compactly.
	require.LessOrEqual(t, proto.Size(result), maxBytes)
	require.Len(t, result.Results, 50)
	for _, operation := range result.Results {
		details := operation.GetFailure().GetFailureDetails()
		require.Equal(t, string(api.ErrorTypeEntityResultTooLarge), details.GetErrorType())
		require.True(t, details.GetIsNonRetriable())
	}
}

type recordingResolver struct {
	mu    sync.Mutex
	reads int
}

func (r *recordingResolver) Store(context.Context, []byte) (string, error) {
	return "", errors.New("unused")
}

func (r *recordingResolver) Resolve(context.Context, string) ([]byte, error) {
	r.mu.Lock()
	r.reads++
	r.mu.Unlock()
	return nil, fmt.Errorf("%w: this worker can't read the payload", api.ErrLargePayloadReference)
}

type historyCountingClient struct {
	*fakeSchedulerClient
	historyReads int
}

func (c *historyCountingClient) StreamInstanceHistory(
	ctx context.Context,
	request *protos.StreamInstanceHistoryRequest,
	opts ...grpc.CallOption,
) (protos.TaskHubSidecarService_StreamInstanceHistoryClient, error) {
	c.historyReads++
	return c.fakeSchedulerClient.StreamInstanceHistory(ctx, request, opts...)
}

// TestTaskHubGrpcWorkerRejectsBeforeReadingPayloads checks that work meant for
// another worker is abandoned after a delay, without reading its history or
// large payloads, so a payload this worker can't read doesn't fail it.
func TestTaskHubGrpcWorkerRejectsBeforeReadingPayloads(t *testing.T) {
	strictV1 := WithTaskVersioning(task.VersioningOptions{
		Version: "1.0", MatchStrategy: task.VersionMatchStrict, FailureStrategy: task.VersionFailureReject,
	})
	started := func(version string, input *wrapperspb.StringValue) *protos.HistoryEvent {
		return &protos.HistoryEvent{EventId: -1, EventType: &protos.HistoryEvent_ExecutionStarted{ExecutionStarted: &protos.ExecutionStartedEvent{
			Name: "orchestration", Version: wrapperspb.String(version), Input: input,
		}}}
	}
	raised := func(t *testing.T) *protos.HistoryEvent {
		return &protos.HistoryEvent{EventId: -1, EventType: &protos.HistoryEvent_EventRaised{
			EventRaised: &protos.EventRaisedEvent{Name: "input", Input: externalizedPayload(t, `"large input"`)},
		}}
	}
	other := &WorkItemFilters{Orchestrations: []WorkItemFilter{{Name: "other"}}, Activities: []WorkItemFilter{{Name: "other"}}}

	tests := []struct {
		name         string
		options      []TaskHubGrpcWorkerOption
		orchestrator func(t *testing.T) *protos.OrchestratorRequest
		activity     func(t *testing.T) *protos.ActivityRequest
		delay        time.Duration
	}{
		{
			name:    "orchestration version",
			options: []TaskHubGrpcWorkerOption{strictV1},
			orchestrator: func(t *testing.T) *protos.OrchestratorRequest {
				return &protos.OrchestratorRequest{InstanceId: "i", NewEvents: []*protos.HistoryEvent{started("2.0", externalizedPayload(t, `"large input"`))}}
			},
			delay: time.Second,
		},
		{
			name:    "resumed orchestration filter",
			options: []TaskHubGrpcWorkerOption{WithWorkItemFilters(other)},
			orchestrator: func(t *testing.T) *protos.OrchestratorRequest {
				return &protos.OrchestratorRequest{
					InstanceId: "i",
					PastEvents: []*protos.HistoryEvent{started("", nil)},
					NewEvents:  []*protos.HistoryEvent{raised(t)},
				}
			},
			delay: time.Millisecond,
		},
		{
			name:    "streamed orchestration filter",
			options: []TaskHubGrpcWorkerOption{WithWorkItemFilters(other)},
			orchestrator: func(t *testing.T) *protos.OrchestratorRequest {
				return &protos.OrchestratorRequest{InstanceId: "i", RequiresHistoryStreaming: true, NewEvents: []*protos.HistoryEvent{started("", externalizedPayload(t, `"x"`))}}
			},
			delay: time.Millisecond,
		},
		{
			// The executor rejects a positive reorder window, which it doesn't support.
			name: "unsupported entity parameters",
			orchestrator: func(t *testing.T) *protos.OrchestratorRequest {
				return &protos.OrchestratorRequest{
					InstanceId:       "i",
					NewEvents:        []*protos.HistoryEvent{started("", externalizedPayload(t, `"large input"`))},
					EntityParameters: &protos.OrchestratorEntityParameters{EntityMessageReorderWindow: durationpb.New(time.Second)},
				}
			},
			delay: time.Second,
		},
		{
			name:    "reject all orchestrations",
			options: []TaskHubGrpcWorkerOption{WithWorkItemFilters(&WorkItemFilters{RejectAllOrchestrations: true})},
			orchestrator: func(t *testing.T) *protos.OrchestratorRequest {
				return &protos.OrchestratorRequest{InstanceId: "i", RequiresHistoryStreaming: true, NewEvents: []*protos.HistoryEvent{raised(t)}}
			},
			delay: time.Millisecond,
		},
		{
			name:    "activity version",
			options: []TaskHubGrpcWorkerOption{strictV1},
			activity: func(t *testing.T) *protos.ActivityRequest {
				return &protos.ActivityRequest{Name: "activity", Version: wrapperspb.String("2.0"), Input: externalizedPayload(t, `"large input"`)}
			},
			delay: time.Second,
		},
		{
			name:    "activity filter",
			options: []TaskHubGrpcWorkerOption{WithWorkItemFilters(other)},
			activity: func(t *testing.T) *protos.ActivityRequest {
				return &protos.ActivityRequest{Name: "activity", Input: externalizedPayload(t, `"large input"`)}
			},
			delay: time.Millisecond,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resolver := new(recordingResolver)
			client := &historyCountingClient{fakeSchedulerClient: new(fakeSchedulerClient)}
			options := append([]TaskHubGrpcWorkerOption{WithWorkerLargePayloads(&api.LargePayloadOptions{
				Store: resolver, Resolver: resolver, ThresholdBytes: 16, MaxPayloadBytes: 32,
			})}, test.options...)
			worker := newFakeWorker(t, client.fakeSchedulerClient, options...)
			var waits []time.Duration
			worker.options.waitFn = func(_ context.Context, delay time.Duration) error {
				waits = append(waits, delay)
				return nil
			}

			var outcome workItemSettlement
			if test.orchestrator != nil {
				outcome = worker.processOrchestration(context.Background(), client, "token", test.orchestrator(t))
				require.Equal(t, 1, client.orchestrationAbandons)
				require.Empty(t, client.orchestrationCompletions)
			} else {
				request := test.activity(t)
				request.OrchestrationInstance = &protos.OrchestrationInstance{InstanceId: "i"}
				outcome = worker.processActivity(context.Background(), client, "token", request)
				require.Equal(t, 1, client.activityAbandons)
				require.Empty(t, client.activityCompletions)
			}
			require.Equal(t, workItemAbandoned, outcome)
			require.Zero(t, resolver.reads)
			require.Zero(t, client.historyReads)
			require.Equal(t, []time.Duration{test.delay}, waits)
		})
	}
}

func TestTaskHubGrpcWorkerRewindHydrationFailureSendsOneAction(t *testing.T) {
	client := new(fakeSchedulerClient)
	worker := newFakeWorker(t, client, WithWorkerLargePayloads(&api.LargePayloadOptions{
		Store:           payload.NewMemoryStore(),
		Resolver:        &failingPayloadBackend{resolveErr: fmt.Errorf("%w: blob was not found", api.ErrLargePayloadReference)},
		ThresholdBytes:  16,
		MaxPayloadBytes: 1024,
	}))
	// The failed execution still held a lock, but a rejected rewind must
	// complete with only its failure.
	outcome := worker.processOrchestration(context.Background(), client, "token", &protos.OrchestratorRequest{
		InstanceId: "instance",
		PastEvents: []*protos.HistoryEvent{
			{EventId: -1, EventType: &protos.HistoryEvent_ExecutionStarted{ExecutionStarted: &protos.ExecutionStartedEvent{
				Name: "orchestration", Input: externalizedPayload(t, `"large input"`),
			}}},
			{EventId: 0, EventType: &protos.HistoryEvent_EntityLockRequested{
				EntityLockRequested: &protos.EntityLockRequestedEvent{CriticalSectionId: "section", LockSet: []string{"@counter@key"}},
			}},
			{EventId: -1, EventType: &protos.HistoryEvent_ExecutionCompleted{ExecutionCompleted: &protos.ExecutionCompletedEvent{
				OrchestrationStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED,
			}}},
		},
		NewEvents: []*protos.HistoryEvent{
			{EventId: -1, EventType: &protos.HistoryEvent_OrchestratorStarted{OrchestratorStarted: &protos.OrchestratorStartedEvent{}}},
			{EventId: -1, EventType: &protos.HistoryEvent_ExecutionRewound{ExecutionRewound: &protos.ExecutionRewoundEvent{}}},
		},
	})

	require.Equal(t, workItemCompleted, outcome)
	require.Len(t, client.orchestrationCompletions, 1)
	actions := client.orchestrationCompletions[0].Actions
	require.Len(t, actions, 1)
	requirePermanentPayloadFailure(t, actions[0].GetCompleteOrchestration().GetFailureDetails(), "blob was not found")
}

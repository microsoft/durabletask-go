package durabletaskscheduler

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/helpers"
	"github.com/microsoft/durabletask-go/internal/largepayload"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/internal/tagcodec"
	"github.com/microsoft/durabletask-go/payload"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// largeScheduleInput fits a single 4 MiB message but not two copies of it.
func largeScheduleInput() string {
	return `"` + strings.Repeat("a", 2200*1024) + `"`
}

var scheduleSizeCases = []struct {
	name string
	tags map[string]string
}{
	{name: "direct start"},
	{name: "wrapped start", tags: map[string]string{"team": "ops"}},
}

func largeScheduleOptions(tags map[string]string) ScheduleCreationOptions {
	return ScheduleCreationOptions{
		ScheduleID:             "big",
		OrchestrationName:      "Backup",
		OrchestrationInput:     largeScheduleInput(),
		Interval:               time.Hour,
		StartImmediatelyIfLate: true,
		Tags:                   tags,
	}
}

func scheduleCreateRequest(t *testing.T, options ScheduleCreationOptions) *protos.EntityBatchRequest {
	t.Helper()
	input, err := api.DefaultDataConverter().Serialize(options)
	require.NoError(t, err)
	return &protos.EntityBatchRequest{
		InstanceId: api.NewEntityID(ScheduleEntityName, options.ScheduleID).String(),
		Operations: []*protos.OperationRequest{{
			Operation: createScheduleOperation,
			Input:     wrapperspb.String(input),
		}},
	}
}

// storedScheduleState builds the state a successful Create would store,
// without the size check, so tests can run a schedule the check rejects.
func storedScheduleState(t *testing.T, options ScheduleCreationOptions) *wrapperspb.StringValue {
	t.Helper()
	ctx := &task.EntityContext{}
	config, err := scheduleConfigFromCreate(ctx, options)
	require.NoError(t, err)
	now := time.Now().UTC()
	payload, err := json.Marshal(scheduleState{
		Status:                 ScheduleStatusActive,
		ExecutionToken:         newExecutionToken(),
		ScheduleCreatedAt:      now,
		ScheduleLastModifiedAt: now,
		ScheduleConfiguration:  config,
	})
	require.NoError(t, err)
	return wrapperspb.String(string(payload))
}

func runScheduleBatch(
	t *testing.T,
	ctx context.Context,
	executor entityExecutor,
	scheduleID string,
	state *wrapperspb.StringValue,
) *protos.EntityBatchResult {
	t.Helper()
	var decoded scheduleState
	require.NoError(t, json.Unmarshal([]byte(state.GetValue()), &decoded))
	token, err := api.DefaultDataConverter().Serialize(decoded.ExecutionToken)
	require.NoError(t, err)
	ran, err := executor.ExecuteEntity(ctx, &protos.EntityBatchRequest{
		InstanceId:  api.NewEntityID(ScheduleEntityName, scheduleID).String(),
		EntityState: state,
		Operations: []*protos.OperationRequest{{
			RequestId: "00000000-0000-0000-0000-000000000000",
			Operation: runScheduleOperation,
			Input:     wrapperspb.String(token),
		}},
	})
	require.NoError(t, err)
	require.NotNil(t, ran.Results[0].GetSuccess())
	require.NotNil(t, ran.Actions[0].GetStartNewOrchestration())
	// The worker adds the completion token and routing metadata before completing the batch.
	ran.CompletionToken = strings.Repeat("x", projectedCompletionTokenBytes)
	ran.OperationInfos = []*protos.OperationInfo{{RequestId: "00000000-0000-0000-0000-000000000000"}}
	return ran
}

func requireScheduleValidationFailure(t *testing.T, result *protos.EntityBatchResult, message string) {
	t.Helper()
	require.Len(t, result.Results, 1)
	failure := result.Results[0].GetFailure()
	require.NotNil(t, failure, "the operation should fail")
	require.Equal(t, string(scheduleValidationErrorType), failure.GetFailureDetails().GetErrorType())
	require.Contains(t, failure.GetFailureDetails().GetErrorMessage(), message)
	require.Nil(t, result.EntityState)
	require.Empty(t, result.Actions)
}

func newScheduleSizeExecutor(t *testing.T) entityExecutor {
	t.Helper()
	registry := task.NewTaskRegistry()
	require.NoError(t, RegisterScheduledTasks(registry))
	return task.NewTaskExecutor(registry).(entityExecutor)
}

func TestScheduleCreateRejectsInputThatNoRunCanCarry(t *testing.T) {
	executor := newScheduleSizeExecutor(t)
	for _, tc := range scheduleSizeCases {
		t.Run(tc.name, func(t *testing.T) {
			options := largeScheduleOptions(tc.tags)
			request := scheduleCreateRequest(t, options)
			// The creation request itself fits a message.
			require.Less(t, proto.Size(request), 4<<20)

			created, err := executor.ExecuteEntity(context.Background(), request)
			require.NoError(t, err)
			requireScheduleValidationFailure(t, created, "message limit")

			// Without the check, every run would exceed the message limit.
			ran := runScheduleBatch(t, context.Background(), executor, "big", storedScheduleState(t, options))
			require.Greater(t, proto.Size(ran), 4<<20)
		})
	}
}

// Configured externalization doesn't help when both copies stay below the
// threshold, so the check must still reject the schedule.
func TestScheduleCreateRejectsInputThatStaysInlineWithExternalization(t *testing.T) {
	executor := newScheduleSizeExecutor(t)
	store := payload.NewMemoryStore()
	options := &api.LargePayloadOptions{Store: store, Resolver: store, ThresholdBytes: 3 << 20}
	ctx := withPayloadPolicy(options)
	for _, tc := range scheduleSizeCases {
		t.Run(tc.name, func(t *testing.T) {
			created, err := executor.ExecuteEntity(ctx, scheduleCreateRequest(t, largeScheduleOptions(tc.tags)))
			require.NoError(t, err)
			requireScheduleValidationFailure(t, created, "message limit")

			ran := runScheduleBatch(t, ctx, executor, "big", storedScheduleState(t, largeScheduleOptions(tc.tags)))
			require.NoError(t, largepayload.TransformEntityBatchResult(ctx, options, ran))
			require.Greater(t, proto.Size(ran), 4<<20)
		})
	}
}

// A payload over the configured maximum fails every run's externalization.
func TestScheduleCreateRejectsInputThatCannotBeExternalized(t *testing.T) {
	executor := newScheduleSizeExecutor(t)
	store := payload.NewMemoryStore()
	input := largeScheduleInput()
	// The input fits the maximum, but the stored state that contains it doesn't.
	options := &api.LargePayloadOptions{Store: store, Resolver: store, MaxPayloadBytes: len(input) + 16}
	ctx := withPayloadPolicy(options)
	for _, tc := range scheduleSizeCases {
		t.Run(tc.name, func(t *testing.T) {
			created, err := executor.ExecuteEntity(ctx, scheduleCreateRequest(t, largeScheduleOptions(tc.tags)))
			require.NoError(t, err)
			requireScheduleValidationFailure(t, created, "externalize")

			ran := runScheduleBatch(t, ctx, executor, "big", storedScheduleState(t, largeScheduleOptions(tc.tags)))
			require.ErrorIs(t, largepayload.TransformEntityBatchResult(ctx, options, ran), api.ErrLargePayloadTooLarge)
		})
	}
}

// When externalization moves the copies out, Create succeeds and the
// externalized run result fits the message limit.
func TestScheduleCreateAcceptsInputThatIsExternalized(t *testing.T) {
	executor := newScheduleSizeExecutor(t)
	for _, tc := range scheduleSizeCases {
		t.Run(tc.name, func(t *testing.T) {
			store := payload.NewMemoryStore()
			options := &api.LargePayloadOptions{Store: store, Resolver: store}
			ctx := withPayloadPolicy(options)
			created, err := executor.ExecuteEntity(ctx, scheduleCreateRequest(t, largeScheduleOptions(tc.tags)))
			require.NoError(t, err)
			require.NotNil(t, created.Results[0].GetSuccess())

			ran := runScheduleBatch(t, ctx, executor, "big", created.EntityState)
			require.NoError(t, largepayload.TransformEntityBatchResult(ctx, options, ran))
			require.Less(t, proto.Size(ran), maxScheduleRunResultBytes)
		})
	}
}

func TestScheduleUpdateRejectsInputThatNoRunCanCarry(t *testing.T) {
	executor := newScheduleSizeExecutor(t)
	created, err := executor.ExecuteEntity(context.Background(), scheduleCreateRequest(t, ScheduleCreationOptions{
		ScheduleID:         "small",
		OrchestrationName:  "Backup",
		OrchestrationInput: `{"database":"main"}`,
		Interval:           time.Hour,
	}))
	require.NoError(t, err)
	require.NotNil(t, created.Results[0].GetSuccess())

	large := largeScheduleInput()
	update, err := api.DefaultDataConverter().Serialize(ScheduleUpdateOptions{OrchestrationInput: &large})
	require.NoError(t, err)
	updated, err := executor.ExecuteEntity(context.Background(), &protos.EntityBatchRequest{
		InstanceId:  api.NewEntityID(ScheduleEntityName, "small").String(),
		EntityState: created.EntityState,
		Operations: []*protos.OperationRequest{{
			Operation: updateScheduleOperation,
			Input:     wrapperspb.String(update),
		}},
	})
	require.NoError(t, err)
	require.NotNil(t, updated.Results[0].GetFailure())
	require.Equal(t, string(scheduleValidationErrorType),
		updated.Results[0].GetFailure().GetFailureDetails().GetErrorType())
	// A failed operation leaves the stored schedule unchanged.
	require.Equal(t, created.EntityState.GetValue(), updated.EntityState.GetValue())
}

// The preflight must build the same envelope a run sends, so it can't accept
// a schedule whose runs exceed the limit.
func TestScheduleRunSizePreflightCoversRunResult(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, RegisterScheduledTasksWithDefaultVersion(registry, "v1"))
	executor := task.NewTaskExecutor(registry).(entityExecutor)
	// Quotes are escaped again when the input is stored in the schedule state.
	input := `"` + strings.Repeat(`a\"`, 256*1024) + `"`

	for _, tc := range scheduleSizeCases {
		t.Run(tc.name, func(t *testing.T) {
			created, err := executor.ExecuteEntity(context.Background(), scheduleCreateRequest(t, ScheduleCreationOptions{
				ScheduleID:             "fits",
				OrchestrationName:      "Backup",
				OrchestrationInput:     input,
				Interval:               time.Hour,
				StartAt:                time.Now().Add(-time.Minute),
				StartImmediatelyIfLate: true,
				Tags:                   tc.tags,
			}))
			require.NoError(t, err)
			require.NotNil(t, created.Results[0].GetSuccess())
			var state scheduleState
			require.NoError(t, json.Unmarshal([]byte(created.EntityState.GetValue()), &state))

			ran := runScheduleBatch(t, context.Background(), executor, "fits", created.EntityState)
			projected, err := scheduleRunResult(&task.EntityContext{}, state, "v1")
			require.NoError(t, err)
			// Real run timestamps carry nanoseconds; the projection must not be shorter.
			require.GreaterOrEqual(t, len(projected.EntityState.GetValue()), len(ran.EntityState.GetValue()))
			projectedSize, actual := proto.Size(projected), proto.Size(ran)
			require.GreaterOrEqual(t, projectedSize, actual)
			require.Less(t, projectedSize-actual, 256)
		})
	}
}

func withPayloadPolicy(options *api.LargePayloadOptions) context.Context {
	return largepayload.WithCompletionPolicy(context.Background(), largepayload.CompletionPolicy{LargePayloads: options})
}

// A threshold between a real state's size and the worst-case projection may
// leave the real state inline, so the check must treat it as inline.
func TestScheduleCreateTreatsStateNearThresholdAsInline(t *testing.T) {
	executor := newScheduleSizeExecutor(t)
	options := largeScheduleOptions(nil)
	config, err := scheduleConfigFromCreate(&task.EntityContext{}, options)
	require.NoError(t, err)
	worst, err := scheduleRunResult(&task.EntityContext{}, scheduleState{
		Status:                 ScheduleStatusActive,
		ExecutionToken:         newExecutionToken(),
		ScheduleCreatedAt:      time.Now().UTC(),
		ScheduleLastModifiedAt: time.Now().UTC(),
		ScheduleConfiguration:  config,
	}, "")
	require.NoError(t, err)
	store := payload.NewMemoryStore()
	policy := &api.LargePayloadOptions{
		Store:          store,
		Resolver:       store,
		ThresholdBytes: len(worst.EntityState.GetValue()) - 5,
	}
	created, err := executor.ExecuteEntity(withPayloadPolicy(policy), scheduleCreateRequest(t, options))
	require.NoError(t, err)
	requireScheduleValidationFailure(t, created, "message limit")
}

// The worker's completion bound reflects a lower send limit.
func TestScheduleCreateUsesWorkerCompletionBound(t *testing.T) {
	executor := newScheduleSizeExecutor(t)
	options := ScheduleCreationOptions{
		ScheduleID:         "capped",
		OrchestrationName:  "Backup",
		OrchestrationInput: `"` + strings.Repeat("a", 600*1024) + `"`,
		Interval:           time.Hour,
	}
	created, err := executor.ExecuteEntity(context.Background(), scheduleCreateRequest(t, options))
	require.NoError(t, err)
	require.NotNil(t, created.Results[0].GetSuccess())

	capped := largepayload.WithCompletionPolicy(context.Background(), largepayload.CompletionPolicy{MaxBytes: 1 << 20})
	created, err = executor.ExecuteEntity(capped, scheduleCreateRequest(t, options))
	require.NoError(t, err)
	requireScheduleValidationFailure(t, created, "1048576-byte message limit")
}

// An invalid payload reference fails every run's externalization.
func TestScheduleCreateRejectsInvalidPayloadReference(t *testing.T) {
	executor := newScheduleSizeExecutor(t)
	store := payload.NewMemoryStore()
	policy := &api.LargePayloadOptions{Store: store, Resolver: store}
	created, err := executor.ExecuteEntity(withPayloadPolicy(policy), scheduleCreateRequest(t, ScheduleCreationOptions{
		ScheduleID:         "reference",
		OrchestrationName:  "Backup",
		OrchestrationInput: api.DurableTaskPayloadReferencePrefix + "!",
		Interval:           time.Hour,
	}))
	require.NoError(t, err)
	requireScheduleValidationFailure(t, created, "externalize")
}

// The worker adds a completion token to every entity completion, so a run
// that fits a lowered send limit only without the token must be rejected.
func TestScheduleCreateBudgetsCompletionToken(t *testing.T) {
	executor := newScheduleSizeExecutor(t)
	options := ScheduleCreationOptions{
		ScheduleID:         "near-limit",
		OrchestrationName:  "Backup",
		OrchestrationInput: `"` + strings.Repeat("a", 400*1024) + `"`,
		Interval:           time.Hour,
	}
	config, err := scheduleConfigFromCreate(&task.EntityContext{}, options)
	require.NoError(t, err)
	projected, err := scheduleRunResult(&task.EntityContext{}, scheduleState{
		Status:                 ScheduleStatusActive,
		ExecutionToken:         newExecutionToken(),
		ScheduleCreatedAt:      time.Now().UTC(),
		ScheduleLastModifiedAt: time.Now().UTC(),
		ScheduleConfiguration:  config,
	}, "")
	require.NoError(t, err)
	require.Len(t, projected.CompletionToken, projectedCompletionTokenBytes)
	withToken := proto.Size(projected)
	projected.CompletionToken = ""
	withoutToken := proto.Size(projected)

	// A send limit between the two sizes rejects the schedule.
	limit := (withToken + withoutToken) / 2
	capped := largepayload.WithCompletionPolicy(context.Background(), largepayload.CompletionPolicy{MaxBytes: limit})
	created, err := executor.ExecuteEntity(capped, scheduleCreateRequest(t, options))
	require.NoError(t, err)
	requireScheduleValidationFailure(t, created, "message limit")

	// A limit that covers the token accepts it.
	capped = largepayload.WithCompletionPolicy(context.Background(), largepayload.CompletionPolicy{MaxBytes: withToken + 64})
	created, err = executor.ExecuteEntity(capped, scheduleCreateRequest(t, options))
	require.NoError(t, err)
	require.NotNil(t, created.Results[0].GetSuccess())
}

type inclusiveMemoryStore struct{ *payload.MemoryStore }

func (inclusiveMemoryStore) UsesInclusiveLargePayloadThreshold() bool { return true }

func limitedPolicy(store api.LargePayloadStore, resolver api.LargePayloadResolver, bytes int) (context.Context, *api.LargePayloadOptions) {
	options := &api.LargePayloadOptions{Store: store, Resolver: resolver, ThresholdBytes: bytes}
	return largepayload.WithCompletionPolicy(context.Background(), largepayload.CompletionPolicy{
		LargePayloads: options,
		MaxBytes:      bytes,
	}), options
}

// The direct start input reaches the target unchanged, so the check must use
// its exact size against the threshold, not the state's timestamp slack.
func TestScheduleCreateUsesExactSizeForDirectStartInput(t *testing.T) {
	const limit = 64 * 1024
	executor := newScheduleSizeExecutor(t)
	memory := payload.NewMemoryStore()
	inclusive := inclusiveMemoryStore{memory}
	for _, tc := range []struct {
		name      string
		store     api.LargePayloadStore
		inputSize int
		accepted  bool
	}{
		{name: "just above threshold", store: memory, inputSize: limit + 1, accepted: true},
		{name: "at threshold", store: memory, inputSize: limit, accepted: false},
		{name: "at threshold with inclusive store", store: inclusive, inputSize: limit, accepted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, options := limitedPolicy(tc.store, memory, limit)
			request := ScheduleCreationOptions{
				ScheduleID:             "edge",
				OrchestrationName:      "Backup",
				OrchestrationInput:     strings.Repeat("a", tc.inputSize),
				Interval:               time.Hour,
				StartImmediatelyIfLate: true,
			}
			created, err := executor.ExecuteEntity(ctx, scheduleCreateRequest(t, request))
			require.NoError(t, err)
			if !tc.accepted {
				requireScheduleValidationFailure(t, created, "message limit")
				return
			}
			require.NotNil(t, created.Results[0].GetSuccess())
			ran := runScheduleBatch(t, ctx, executor, "edge", created.EntityState)
			require.NoError(t, largepayload.TransformEntityBatchResult(ctx, options, ran))
			require.LessOrEqual(t, proto.Size(ran), limit)
		})
	}
}

// Externalization moves only the input out of the wrapper's response; tags
// and context fields stay inline, so the target launch must also fit.
func TestScheduleCreateChecksWrapperLaunchResponse(t *testing.T) {
	const limit = 64 * 1024
	registry := task.NewTaskRegistry()
	require.NoError(t, RegisterScheduledTasks(registry))
	executor := task.NewTaskExecutor(registry).(entityExecutor)
	memory := payload.NewMemoryStore()
	ctx, options := limitedPolicy(memory, memory, limit)
	// A JSON string with escaped quotes, which grows each time it is re-encoded.
	jsonInput := func(size int) string {
		return `"` + strings.Repeat(`\"`, 3072) + strings.Repeat("a", size-2-2*3072) + `"`
	}
	tag := strings.Repeat("t", 800)

	for _, tc := range []struct {
		name     string
		input    string
		accepted bool
	}{
		{name: "launch over the limit", input: jsonInput(64850), accepted: false},
		{name: "launch within the limit", input: jsonInput(63000), accepted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := ScheduleCreationOptions{
				ScheduleID:             "wrapped",
				OrchestrationName:      "Backup",
				OrchestrationInput:     tc.input,
				Interval:               time.Hour,
				StartImmediatelyIfLate: true,
				Tags:                   map[string]string{"team": tag},
				ContextFields:          api.ContextFields{"tenant": "north"},
			}
			created, err := executor.ExecuteEntity(ctx, scheduleCreateRequest(t, request))
			require.NoError(t, err)
			state := created.EntityState
			if tc.accepted {
				require.NotNil(t, created.Results[0].GetSuccess())
			} else {
				requireScheduleValidationFailure(t, created, "orchestrator response")
				state = storedScheduleState(t, request)
			}

			// Run the schedule, then the wrapper through to the child launch.
			ran := runScheduleBatch(t, ctx, executor, "wrapped", state)
			started := ran.Actions[0].GetStartNewOrchestration()
			require.Equal(t, ExecuteScheduledTaskOrchestratorName, started.Name)
			// The worker hydrates the wrapper's input before running it.
			wrapperInput := started.Input
			require.NoError(t, largepayload.TransformEntityBatchResult(ctx, options, ran))
			require.LessOrEqual(t, proto.Size(ran), limit, "the entity result fits either way")
			response := executeScheduleOperationTurn(t, registry, nil, []*protos.HistoryEvent{
				helpers.NewOrchestratorStartedEvent(),
				helpers.NewExecutionStartedEvent(started.Name, "op", wrapperInput, nil, nil, nil),
			})
			require.Len(t, response.Actions, 1)
			launch := response.Actions[0].GetCreateSubOrchestration()
			require.Equal(t, "Backup", launch.Name)
			require.Equal(t, tag, tagcodec.DecodeUserTagsOrPlain(launch.Tags)["team"])
			response.CompletionToken = strings.Repeat("x", projectedCompletionTokenBytes)
			require.NoError(t, largepayload.TransformOrchestratorResponse(ctx, options, response))
			if tc.accepted {
				require.LessOrEqual(t, proto.Size(response), limit)
			} else {
				require.Greater(t, proto.Size(response), limit)
			}
		})
	}
}

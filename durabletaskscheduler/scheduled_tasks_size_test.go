package durabletaskscheduler

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/largepayload"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// largeScheduleInput fits a single 4 MiB message but not two copies of it.
func largeScheduleInput() string {
	return `"` + strings.Repeat("a", 2200*1024) + `"`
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
	// The worker adds routing metadata before completing the batch.
	ran.OperationInfos = []*protos.OperationInfo{{RequestId: "00000000-0000-0000-0000-000000000000"}}
	return ran
}

func requireScheduleValidationFailure(t *testing.T, result *protos.EntityBatchResult) {
	t.Helper()
	require.Len(t, result.Results, 1)
	failure := result.Results[0].GetFailure()
	require.NotNil(t, failure, "the operation should fail")
	require.Equal(t, string(scheduleValidationErrorType), failure.GetFailureDetails().GetErrorType())
	require.Contains(t, failure.GetFailureDetails().GetErrorMessage(), "message limit")
	require.Nil(t, result.EntityState)
	require.Empty(t, result.Actions)
}

func TestScheduleCreateRejectsInputThatNoRunCanCarry(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, RegisterScheduledTasks(registry))
	executor := task.NewTaskExecutor(registry).(entityExecutor)

	for _, tc := range []struct {
		name string
		tags map[string]string
	}{
		{name: "direct start"},
		{name: "wrapped start", tags: map[string]string{"team": "ops"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := scheduleCreateRequest(t, ScheduleCreationOptions{
				ScheduleID:             "big",
				OrchestrationName:      "Backup",
				OrchestrationInput:     largeScheduleInput(),
				Interval:               time.Hour,
				StartImmediatelyIfLate: true,
				Tags:                   tc.tags,
			})
			// The creation request itself fits a message.
			require.Less(t, proto.Size(request), 4<<20)

			created, err := executor.ExecuteEntity(context.Background(), request)
			require.NoError(t, err)
			requireScheduleValidationFailure(t, created)

			// Without the check, every run would exceed the message limit.
			externalized := largepayload.WithExternalization(context.Background())
			created, err = executor.ExecuteEntity(externalized, request)
			require.NoError(t, err)
			require.NotNil(t, created.Results[0].GetSuccess())
			ran := runScheduleBatch(t, externalized, executor, "big", created.EntityState)
			require.Greater(t, proto.Size(ran), 4<<20)
		})
	}
}

func TestScheduleUpdateRejectsInputThatNoRunCanCarry(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, RegisterScheduledTasks(registry))
	executor := task.NewTaskExecutor(registry).(entityExecutor)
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

// The preflight must measure the same envelope a run sends, so it can't accept
// a schedule whose runs exceed the limit.
func TestScheduleRunSizePreflightCoversRunResult(t *testing.T) {
	registry := task.NewTaskRegistry()
	require.NoError(t, RegisterScheduledTasksWithDefaultVersion(registry, "v1"))
	executor := task.NewTaskExecutor(registry).(entityExecutor)
	input := `"` + strings.Repeat(`a"`, 256*1024) + `"`

	for _, tc := range []struct {
		name string
		tags map[string]string
	}{
		{name: "direct start"},
		{name: "wrapped start", tags: map[string]string{"team": "ops"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			created, err := executor.ExecuteEntity(context.Background(), scheduleCreateRequest(t, ScheduleCreationOptions{
				ScheduleID:             "fits",
				OrchestrationName:      "Backup",
				OrchestrationInput:     strings.ReplaceAll(input, `a"`, `a\"`),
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
			require.NotNil(t, ran.Actions[0].GetStartNewOrchestration())
			projected, err := scheduleRunResultSize(&task.EntityContext{}, state, "v1")
			require.NoError(t, err)
			actual := proto.Size(ran)
			require.GreaterOrEqual(t, projected, actual)
			require.Less(t, projected-actual, 256)
		})
	}
}

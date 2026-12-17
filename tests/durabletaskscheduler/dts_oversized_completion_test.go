package durabletaskscheduler_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
)

// oversizedResultBytes exceeds the DTS 4 MiB message limit.
const oversizedResultBytes = 5 << 20

func TestDTSEmulatorOversizedActivityResultFailsOnce(t *testing.T) {
	var executions atomic.Int32
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddActivityN("DTSOversizedResult", func(task.ActivityContext) (any, error) {
		executions.Add(1)
		return strings.Repeat("x", oversizedResultBytes), nil
	}))
	require.NoError(t, registry.AddOrchestratorN("DTSOversizedResultCaller", func(ctx *task.OrchestrationContext) (any, error) {
		err := ctx.CallActivity("DTSOversizedResult").Await(nil)
		var failed *task.TaskFailedError
		if !errors.As(err, &failed) {
			return nil, fmt.Errorf("expected an activity failure, got %w", err)
		}
		return failed.FailureDetails, nil
	}))
	client, _, _ := startEmulatorClientAndWorker(t, registry)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	id, err := client.ScheduleNewOrchestration(ctx, "DTSOversizedResultCaller",
		api.WithInstanceID(uniqueInstanceID("go-oversized-activity-result")))
	require.NoError(t, err)
	metadata, err := client.WaitForOrchestrationCompletion(ctx, id, api.WithFetchPayloads(true))
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus, "%+v", metadata.FailureDetails)
	var failure api.FailureDetails
	require.NoError(t, metadata.ReadOutput(&failure))
	require.Equal(t, api.ErrorTypeActivityResponseTooLarge, failure.ErrorType)
	require.True(t, failure.NonRetriable())
	require.Equal(t, int32(1), executions.Load())
}

func TestDTSEmulatorOversizedEntityResultFailsCallsWithoutApplyingBatch(t *testing.T) {
	var bigExecutions atomic.Int32
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddEntityN("oversizedresult", func(ctx *task.EntityContext) (any, error) {
		var count int
		if ctx.HasState() {
			if err := ctx.GetState(&count); err != nil {
				return nil, err
			}
		}
		switch ctx.Operation {
		case "big":
			bigExecutions.Add(1)
			if err := ctx.SetState(count + 1); err != nil {
				return nil, err
			}
			return strings.Repeat("x", oversizedResultBytes), nil
		case "increment":
			return nil, ctx.SetState(count + 1)
		case "count":
			return count, nil
		default:
			return nil, fmt.Errorf("unexpected operation %q", ctx.Operation)
		}
	}))
	entityID := api.NewEntityID("oversizedresult", uuid.NewString())
	require.NoError(t, registry.AddOrchestratorN("DTSOversizedEntityCaller", func(ctx *task.OrchestrationContext) (any, error) {
		// A nonzero count tells a preserved state apart from a deleted one.
		if err := ctx.CallEntity(entityID, "increment").Await(nil); err != nil {
			return nil, err
		}
		err := ctx.CallEntity(entityID, "big").Await(nil)
		var failed *task.EntityOperationFailedError
		if !errors.As(err, &failed) {
			return nil, fmt.Errorf("expected an entity operation failure, got %w", err)
		}
		if failed.FailureDetails.ErrorType != api.ErrorTypeEntityResultTooLarge || !failed.FailureDetails.NonRetriable() {
			return nil, fmt.Errorf("unexpected failure %+v", failed.FailureDetails)
		}
		var count int
		if err := ctx.CallEntity(entityID, "count").Await(&count); err != nil {
			return nil, err
		}
		return count, nil
	}))
	client, _, _ := startEmulatorClientAndWorker(t, registry)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	id, err := client.ScheduleNewOrchestration(ctx, "DTSOversizedEntityCaller",
		api.WithInstanceID(uniqueInstanceID("go-oversized-entity-result")))
	require.NoError(t, err)
	metadata, err := client.WaitForOrchestrationCompletion(ctx, id, api.WithFetchPayloads(true))
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus, "%+v", metadata.FailureDetails)
	require.Equal(t, "1", metadata.SerializedOutput, "the failed batch must not change the entity state")
	require.Equal(t, int32(1), bigExecutions.Load())
}

func TestDTSEmulatorOversizedResponseReleasesHeldEntityLocks(t *testing.T) {
	registry := task.NewTaskRegistry()
	key := uuid.NewString()
	entities := []api.EntityID{
		api.NewEntityID("oversizedlock", key+"-a"),
		api.NewEntityID("oversizedlock", key+"-b"),
	}
	require.NoError(t, registry.AddEntityN("oversizedlock", func(*task.EntityContext) (any, error) {
		return "available", nil
	}))
	require.NoError(t, registry.AddActivityN("DTSOversizedLockActivity", func(task.ActivityContext) (any, error) {
		return nil, errors.New("oversized actions should never be dispatched")
	}))
	require.NoError(t, registry.AddOrchestratorN("DTSOversizedLockHolder", func(ctx *task.OrchestrationContext) (any, error) {
		release, err := ctx.LockEntities(entities...)
		if err != nil {
			return nil, err
		}
		defer release()
		return nil, ctx.CallActivity(
			"DTSOversizedLockActivity",
			task.WithActivityInput(strings.Repeat("x", oversizedResultBytes)),
		).Await(nil)
	}))
	require.NoError(t, registry.AddOrchestratorN("DTSOversizedLockProbe", func(ctx *task.OrchestrationContext) (any, error) {
		release, err := ctx.LockEntities(entities...)
		if err != nil {
			return nil, err
		}
		defer release()
		var output string
		if err := ctx.CallEntity(entities[1], "get").Await(&output); err != nil {
			return nil, err
		}
		return output, nil
	}))
	client, _, _ := startEmulatorClientAndWorker(t, registry)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	holderID, err := client.ScheduleNewOrchestration(ctx, "DTSOversizedLockHolder",
		api.WithInstanceID(uniqueInstanceID("go-oversized-lock-holder")))
	require.NoError(t, err)
	holder, err := client.WaitForOrchestrationCompletion(ctx, holderID)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_FAILED, holder.RuntimeStatus)
	require.Equal(t, api.ErrorTypeOrchestratorResponseTooLarge, holder.FailureDetails.ErrorType)
	history := fetchHistory(t, ctx, client, holderID, "")
	require.Equal(t, len(entities), countEvents(history, api.HistoryEventEntityUnlockSent))
	for _, event := range history {
		if event.Type == api.HistoryEventEntityUnlockSent {
			// The rewind guard relies on synthesized unlocks having negative IDs.
			require.Negative(t, event.EventID)
		}
	}

	probeID, err := client.ScheduleNewOrchestration(ctx, "DTSOversizedLockProbe",
		api.WithInstanceID(uniqueInstanceID("go-oversized-lock-probe")))
	require.NoError(t, err)
	probe, err := client.WaitForOrchestrationCompletion(ctx, probeID, api.WithFetchPayloads(true))
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, probe.RuntimeStatus, "%+v", probe.FailureDetails)
	require.Equal(t, `"available"`, probe.SerializedOutput)
}

func TestDTSEmulatorOversizedResponseWithPendingLockAcquisition(t *testing.T) {
	registry := task.NewTaskRegistry()
	key := uuid.NewString()
	entities := []api.EntityID{
		api.NewEntityID("oversizedpending", key+"-a"),
		api.NewEntityID("oversizedpending", key+"-b"),
	}
	require.NoError(t, registry.AddEntityN("oversizedpending", func(*task.EntityContext) (any, error) {
		return "available", nil
	}))
	require.NoError(t, registry.AddActivityN("DTSOversizedPendingActivity", func(task.ActivityContext) (any, error) {
		return nil, errors.New("oversized actions should never be dispatched")
	}))
	require.NoError(t, registry.AddOrchestratorN("DTSOversizedPendingHolder", func(ctx *task.OrchestrationContext) (any, error) {
		release, err := ctx.LockEntities(entities[1])
		if err != nil {
			return nil, err
		}
		defer release()
		ctx.SetCustomStatus(`"holding"`)
		return nil, ctx.WaitForSingleEvent("release", -1).Await(nil)
	}))
	require.NoError(t, registry.AddOrchestratorN("DTSOversizedPendingAcquirer", func(ctx *task.OrchestrationContext) (any, error) {
		ctx.Go(func(ctx *task.OrchestrationContext) {
			release, err := ctx.LockEntities(entities...)
			if err == nil {
				release()
			}
		})
		if err := ctx.WaitForSingleEvent("fail", -1).Await(nil); err != nil {
			return nil, err
		}
		return nil, ctx.CallActivity(
			"DTSOversizedPendingActivity",
			task.WithActivityInput(strings.Repeat("x", oversizedResultBytes)),
		).Await(nil)
	}))
	require.NoError(t, registry.AddOrchestratorN("DTSOversizedPendingProbe", func(ctx *task.OrchestrationContext) (any, error) {
		release, err := ctx.LockEntities(entities...)
		if err != nil {
			return nil, err
		}
		defer release()
		var output string
		if err := ctx.CallEntity(entities[0], "get").Await(&output); err != nil {
			return nil, err
		}
		return output, nil
	}))
	client, _, _ := startEmulatorClientAndWorker(t, registry)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	holderID, err := client.ScheduleNewOrchestration(ctx, "DTSOversizedPendingHolder",
		api.WithInstanceID(uniqueInstanceID("go-oversized-pending-holder")))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		metadata, err := client.FetchOrchestrationMetadata(ctx, holderID, api.WithFetchPayloads(true))
		return err == nil && metadata.SerializedCustomStatus == `"holding"`
	}, 20*time.Second, 100*time.Millisecond)

	acquirerID, err := client.ScheduleNewOrchestration(ctx, "DTSOversizedPendingAcquirer",
		api.WithInstanceID(uniqueInstanceID("go-oversized-pending-acquirer")))
	require.NoError(t, err)
	// Wait until acquisition holds the first entity and is blocked at the second.
	require.Eventually(t, func() bool {
		page, err := client.QueryEntities(ctx, api.EntityQuery{
			InstanceIDStartsWith: entities[0].String(),
			IncludeTransient:     true,
		})
		if err != nil || page == nil {
			return false
		}
		for _, metadata := range page.Entities {
			if metadata != nil && metadata.InstanceID == entities[0] && metadata.LockedBy == string(acquirerID) {
				return true
			}
		}
		return false
	}, 20*time.Second, 100*time.Millisecond)
	require.NoError(t, client.RaiseEvent(ctx, acquirerID, "fail"))
	acquirer, err := client.WaitForOrchestrationCompletion(ctx, acquirerID)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_FAILED, acquirer.RuntimeStatus)
	require.Equal(t, api.ErrorTypeOrchestratorResponseTooLarge, acquirer.FailureDetails.ErrorType)

	require.NoError(t, client.RaiseEvent(ctx, holderID, "release"))
	holder, err := client.WaitForOrchestrationCompletion(ctx, holderID)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, holder.RuntimeStatus)

	probeID, err := client.ScheduleNewOrchestration(ctx, "DTSOversizedPendingProbe",
		api.WithInstanceID(uniqueInstanceID("go-oversized-pending-probe")))
	require.NoError(t, err)
	probeCtx, probeCancel := context.WithTimeout(ctx, 20*time.Second)
	defer probeCancel()
	probe, err := client.WaitForOrchestrationCompletion(probeCtx, probeID, api.WithFetchPayloads(true))
	require.NoError(t, err, "both entities must be lockable after the failed acquirer's pending grant")
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, probe.RuntimeStatus, "%+v", probe.FailureDetails)
	require.Equal(t, `"available"`, probe.SerializedOutput)
}

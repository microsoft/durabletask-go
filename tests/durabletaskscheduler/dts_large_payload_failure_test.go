package durabletaskscheduler_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/payload"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
)

// TestDTSEmulatorPermanentPayloadFailuresDoNotRetry checks that payloads over
// the configured maximum fail their work items once instead of being retried.
// An entity batch failure is redelivered, so the entity's operations fail and
// the entity runs only once.
func TestDTSEmulatorPermanentPayloadFailuresDoNotRetry(t *testing.T) {
	store := payload.NewMemoryStore()
	options := emulatorOptions(t)
	options.LargePayloads = &api.LargePayloadOptions{
		Store:           store,
		Resolver:        store,
		ThresholdBytes:  16,
		MaxPayloadBytes: 256,
	}
	oversized := strings.Repeat("x", 512)
	var entityRuns, activityRuns atomic.Int32
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddEntityN("DTSOversizedResultEntity", func(*task.EntityContext) (any, error) {
		entityRuns.Add(1)
		return oversized, nil
	}))
	require.NoError(t, registry.AddActivityN("DTSOversizedResultActivity", func(task.ActivityContext) (any, error) {
		activityRuns.Add(1)
		return oversized, nil
	}))
	require.NoError(t, registry.AddOrchestratorN("DTSOversizedPayloadCaller", func(ctx *task.OrchestrationContext) (any, error) {
		var failures []string
		var ignored string
		for _, err := range []error{
			ctx.CallEntity(api.NewEntityID("DTSOversizedResultEntity", "key"), "run").Await(&ignored),
			ctx.CallActivity("DTSOversizedResultActivity").Await(&ignored),
		} {
			var failed api.DurableTaskFailureDetailsProvider
			if errors.As(err, &failed) {
				failures = append(failures, string(failed.DurableTaskFailureDetails().ErrorType))
			}
		}
		return failures, nil
	}))
	require.NoError(t, registry.AddOrchestratorN("DTSOversizedOutput", func(*task.OrchestrationContext) (any, error) {
		return oversized, nil
	}))
	managementClient, _ := startEmulatorWithOptions(t, options, registry)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	callerID, err := managementClient.ScheduleNewOrchestration(ctx, "DTSOversizedPayloadCaller",
		api.WithInstanceID(uniqueInstanceID("go-payload-failure-caller")))
	require.NoError(t, err)
	outputID, err := managementClient.ScheduleNewOrchestration(ctx, "DTSOversizedOutput",
		api.WithInstanceID(uniqueInstanceID("go-payload-failure-output")))
	require.NoError(t, err)

	caller, err := managementClient.WaitForOrchestrationCompletion(ctx, callerID, api.WithFetchPayloads(true))
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, caller.RuntimeStatus)
	require.JSONEq(t, `["LargePayloadPermanentFailure","LargePayloadPermanentFailure"]`, caller.SerializedOutput)

	output, err := managementClient.WaitForOrchestrationCompletion(ctx, outputID, api.WithFetchPayloads(true))
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_FAILED, output.RuntimeStatus)
	require.NotNil(t, output.FailureDetails)
	require.Equal(t, "LargePayloadPermanentFailure", string(output.FailureDetails.ErrorType))

	// Give any redelivery time to run before checking that nothing retried.
	time.Sleep(2 * time.Second)
	require.EqualValues(t, 1, entityRuns.Load())
	require.EqualValues(t, 1, activityRuns.Load())
	require.NoError(t, managementClient.PurgeOrchestrationState(ctx, callerID))
	require.NoError(t, managementClient.PurgeOrchestrationState(ctx, outputID))
}

// TestDTSEmulatorPermanentPayloadFailureReleasesEntityLocks checks that an
// orchestration failed for a payload over the maximum releases a lock it took
// in an earlier turn, so another orchestration can lock the same entity.
func TestDTSEmulatorPermanentPayloadFailureReleasesEntityLocks(t *testing.T) {
	store := payload.NewMemoryStore()
	options := emulatorOptions(t)
	options.LargePayloads = &api.LargePayloadOptions{
		Store:           store,
		Resolver:        store,
		ThresholdBytes:  16,
		MaxPayloadBytes: 256,
	}
	entity := api.NewEntityID("DTSPayloadLockEntity", string(uniqueInstanceID("key")))
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddEntityN("DTSPayloadLockEntity", func(*task.EntityContext) (any, error) {
		return nil, nil
	}))
	require.NoError(t, registry.AddActivityN("DTSPayloadLockActivity", func(task.ActivityContext) (any, error) {
		return nil, nil
	}))
	require.NoError(t, registry.AddOrchestratorN("DTSPayloadLockHolder", func(ctx *task.OrchestrationContext) (any, error) {
		release, err := ctx.LockEntities(entity)
		if err != nil {
			return nil, err
		}
		defer release()
		// This turn is still inside the critical section, and its input can
		// never be stored.
		return nil, ctx.CallActivity("DTSPayloadLockActivity", task.WithActivityInput(strings.Repeat("x", 512))).Await(nil)
	}))
	require.NoError(t, registry.AddOrchestratorN("DTSPayloadLockNext", func(ctx *task.OrchestrationContext) (any, error) {
		release, err := ctx.LockEntities(entity)
		if err != nil {
			return nil, err
		}
		release()
		return "locked", nil
	}))
	managementClient, _ := startEmulatorWithOptions(t, options, registry)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	holderID, err := managementClient.ScheduleNewOrchestration(ctx, "DTSPayloadLockHolder",
		api.WithInstanceID(uniqueInstanceID("go-payload-lock-holder")))
	require.NoError(t, err)
	holder, err := managementClient.WaitForOrchestrationCompletion(ctx, holderID)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_FAILED, holder.RuntimeStatus)
	require.Equal(t, "LargePayloadPermanentFailure", string(holder.FailureDetails.ErrorType))

	nextID, err := managementClient.ScheduleNewOrchestration(ctx, "DTSPayloadLockNext",
		api.WithInstanceID(uniqueInstanceID("go-payload-lock-next")))
	require.NoError(t, err)
	next, err := managementClient.WaitForOrchestrationCompletion(ctx, nextID, api.WithFetchPayloads(true))
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, next.RuntimeStatus)
	require.Equal(t, `"locked"`, next.SerializedOutput)
	require.NoError(t, managementClient.PurgeOrchestrationState(ctx, holderID))
	require.NoError(t, managementClient.PurgeOrchestrationState(ctx, nextID))
}

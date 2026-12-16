package client

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/helpers"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// taskRoutes must resolve exactly as the task registry does, so that a worker
// with a wildcard registration rejects what its executor can't run (issue
// #219). The executor reports an unresolved activity as a failed task.
func TestTaskRoutesMatchRegistryResolution(t *testing.T) {
	registrations := map[string][]task.TaskRegistration{
		"wildcard and versioned name":   {{Name: "*"}, {Name: "named", Version: "1.0"}},
		"wildcard and unversioned name": {{Name: "*"}, {Name: "named"}},
		"wildcard and mixed name":       {{Name: "*"}, {Name: "named"}, {Name: "named", Version: "1.0"}},
		"versioned wildcard":            {{Name: "*", Version: "1.0"}, {Name: "named"}},
		"versioned and unversioned wildcard": {
			{Name: "*"}, {Name: "*", Version: "1.0"}, {Name: "named", Version: "2.0"},
		},
	}
	for name, regs := range registrations {
		t.Run(name, func(t *testing.T) {
			registry := task.NewTaskRegistry()
			for _, registration := range regs {
				require.NoError(t, registry.AddActivityNVersion(registration.Name, registration.Version,
					func(task.ActivityContext) (any, error) { return nil, nil }))
			}
			routes := newTaskRoutes(registry.Snapshot())
			require.NotNil(t, routes)
			executor := task.NewTaskExecutor(registry)
			for _, activity := range []string{"named", "NAMED", "other", "*"} {
				for _, version := range []string{"", " ", "1.0", "2.0", "3.0"} {
					result, err := executor.ExecuteActivity(context.Background(), "instance",
						helpers.NewTaskScheduledEvent(1, activity, wrapperspb.String(version), nil, nil))
					require.NoError(t, err)
					runs := result.GetTaskFailed() == nil
					require.Equal(t, runs, routes.resolves(false, activity, version), "%s %q", activity, version)
					require.True(t, routes.resolves(true, activity, version), "orchestrations have no wildcard")
				}
			}
		})
	}
	require.Nil(t, newTaskRoutes(task.TaskRegistrySnapshot{
		Orchestrators: []task.TaskRegistration{{Name: "named", Version: "1.0"}},
	}), "named filters already route a kind without a wildcard")
}

// With automatic filters and a wildcard, a version that only another worker
// registers must be abandoned for that worker, not failed as not found.
func TestTaskHubGrpcWorkerAbandonsUnroutableVersionWithWildcard(t *testing.T) {
	stream := newFakeWorkItemStream(2)
	client := &fakeSchedulerClient{stream: stream}
	registry := task.NewTaskRegistry()
	noop := func(*task.OrchestrationContext) (any, error) { return nil, nil }
	require.NoError(t, registry.AddOrchestratorN("*", noop))
	require.NoError(t, registry.AddOrchestratorNVersion("named", "1.0", noop))
	activity := func(task.ActivityContext) (any, error) { return nil, nil }
	require.NoError(t, registry.AddActivityN("*", activity))
	require.NoError(t, registry.AddActivityNVersion("named", "1.0", activity))
	worker, err := newTaskHubGrpcWorker(
		func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) { return client, nil, nil },
		registry, api.DefaultLogger(),
		WithWorkerHelloTimeout(time.Second),
		WithWorkerRPCTimeout(time.Second),
		WithWorkerReconnectBackoff(time.Millisecond, 5*time.Millisecond),
		WithAutoWorkItemFilters())
	require.NoError(t, err)
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
			InstanceId: "instance",
			NewEvents: []*protos.HistoryEvent{{EventType: &protos.HistoryEvent_ExecutionStarted{
				ExecutionStarted: &protos.ExecutionStartedEvent{Name: "named", Version: wrapperspb.String("2.0")},
			}}},
		}},
		CompletionToken: "orchestration-token",
	}}
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		Request: &protos.WorkItem_ActivityRequest{ActivityRequest: &protos.ActivityRequest{
			Name:                  "named",
			Version:               wrapperspb.String("2.0"),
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
	client.mu.Lock()
	require.Empty(t, client.activityCompletions)
	client.mu.Unlock()
	cancel()
	require.NoError(t, worker.Shutdown(context.Background()))
}

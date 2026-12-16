package durabletaskscheduler_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/microsoft/durabletask-go/api"
	durabletaskclient "github.com/microsoft/durabletask-go/client"
	"github.com/microsoft/durabletask-go/durabletaskscheduler"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// TestDTSParityEmptyWorkItemFilterKind pins how DTS reads a GetWorkItems
// filter message whose orchestration list is empty (issue #219):
//   - If another kind's list isn't empty, no orchestrations are delivered.
//   - If every list is empty, the stream is unrestricted.
//
// The Go SDK therefore never sends filters with an unrestricted kind; see
// TestWorkItemFiltersToProtoOmitsFiltersWithUnrestrictedKind in client. The
// in-memory host copies this; see TestWorkItemFiltersMatchWorkerSemantics and
// TestEntityWorkItemFilters in internal/inmemory. If this test fails after an
// emulator upgrade, update the in-memory host to match.
func TestDTSParityEmptyWorkItemFilterKind(t *testing.T) {
	tests := []struct {
		name      string
		filters   *protos.WorkItemFilters
		delivered bool
	}{
		{"activities filtered", &protos.WorkItemFilters{
			Activities: []*protos.ActivityFilter{{Name: "DTSParityFilterUnrelated"}},
		}, false},
		{"entities filtered", &protos.WorkItemFilters{
			Entities: []*protos.EntityFilter{{Name: "dtsparityfilterunrelated"}},
		}, false},
		{"all lists empty", &protos.WorkItemFilters{}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := emulatorOptions(t)
			var connection atomic.Pointer[grpc.ClientConn]
			options.UnaryInterceptors = append(options.UnaryInterceptors, func(
				ctx context.Context,
				method string,
				request, reply any,
				conn *grpc.ClientConn,
				invoker grpc.UnaryInvoker,
				callOptions ...grpc.CallOption,
			) error {
				connection.CompareAndSwap(nil, conn)
				return invoker(ctx, method, request, reply, conn, callOptions...)
			})
			client, err := durabletaskscheduler.NewClient(context.Background(), options, api.DefaultLogger())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			require.NotNil(t, connection.Load(), "the client's Hello must have been observed")

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			streamCtx, closeStream := context.WithCancel(ctx)
			defer closeStream()
			stream, err := protos.NewTaskHubSidecarServiceClient(connection.Load()).GetWorkItems(
				streamCtx, &protos.GetWorkItemsRequest{WorkItemFilters: tt.filters})
			require.NoError(t, err)

			name := "DTSParityFilter_" + uuid.NewString()[:8]
			id := api.InstanceID(name)
			delivered := make(chan struct{})
			go func() {
				for {
					item, recvErr := stream.Recv()
					if recvErr != nil {
						return
					}
					if item.GetOrchestratorRequest().GetInstanceId() == string(id) {
						close(delivered)
						return
					}
				}
			}()
			_, err = client.ScheduleNewOrchestration(ctx, name, api.WithInstanceID(id))
			require.NoError(t, err)
			select {
			case <-delivered:
				require.True(t, tt.delivered, "the orchestration was delivered")
			case <-time.After(5 * time.Second):
				require.False(t, tt.delivered, "the orchestration was not delivered")
			}
			// Ending the stream releases any lease; an unfiltered worker then
			// completes the instance, which also proves it was deliverable.
			closeStream()
			registry := task.NewTaskRegistry()
			require.NoError(t, registry.AddOrchestratorN(name, func(*task.OrchestrationContext) (any, error) { return nil, nil }))
			worker, err := durabletaskscheduler.NewWorker(options, registry, api.DefaultLogger())
			require.NoError(t, err)
			require.NoError(t, worker.Start(ctx))
			defer func() { require.NoError(t, worker.Shutdown(context.Background())) }()
			metadata, err := client.WaitForOrchestrationCompletion(ctx, id)
			require.NoError(t, err)
			require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
		})
	}
}

// TestDTSAutoWorkItemFiltersWithWildcardOrchestrator checks that a worker
// with automatic filters and a wildcard orchestrator receives orchestrations
// and its named activities. See issue #219.
func TestDTSAutoWorkItemFiltersWithWildcardOrchestrator(t *testing.T) {
	prefix := "DTSWildcardFilter_" + uuid.NewString()[:8] + "_"
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddOrchestratorN("*", func(ctx *task.OrchestrationContext) (any, error) {
		var result string
		err := ctx.CallActivity(prefix + "Activity").Await(&result)
		return result, err
	}))
	require.NoError(t, registry.AddActivityN(prefix+"Activity", func(task.ActivityContext) (any, error) {
		return "done", nil
	}))
	client, _, _ := startEmulatorClientAndWorker(t, registry, durabletaskclient.WithAutoWorkItemFilters())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	id, err := client.ScheduleNewOrchestration(ctx, prefix+"Orchestrator")
	require.NoError(t, err)
	t.Cleanup(func() { cleanupTeardownInstance(t, client, id) })
	metadata, err := client.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var result string
	require.NoError(t, metadata.ReadOutput(&result))
	require.Equal(t, "done", result)
}

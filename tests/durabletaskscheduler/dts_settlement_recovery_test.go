package durabletaskscheduler_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/microsoft/durabletask-go/api"
	durabletaskclient "github.com/microsoft/durabletask-go/client"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestDTSSettlementRecoveryRejectsStaleActivityCompletion(t *testing.T) {
	options := emulatorOptions(t)
	id := uniqueInstanceID("go-settlement-recovery")
	activity := string(id) + "-activity"
	registry := task.NewTaskRegistry()
	var executions atomic.Int32
	require.NoError(t, registry.AddActivityN(activity, func(task.ActivityContext) (any, error) {
		return executions.Add(1), nil
	}))
	require.NoError(t, registry.AddOrchestratorN(string(id), func(ctx *task.OrchestrationContext) (any, error) {
		var result int
		err := ctx.CallActivity(activity).Await(&result)
		return result, err
	}))

	var first atomic.Pointer[protos.ActivityResponse]
	var abandoned, streams atomic.Int32
	var probe sync.Once
	staleResult := make(chan error, 1)
	options.StreamInterceptors = append(options.StreamInterceptors, func(ctx context.Context, desc *grpc.StreamDesc,
		cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if method == protos.TaskHubSidecarService_GetWorkItems_FullMethodName {
			streams.Add(1)
		}
		return streamer(ctx, desc, cc, method, opts...)
	})
	options.UnaryInterceptors = append(options.UnaryInterceptors, func(ctx context.Context, method string,
		req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		switch request := req.(type) {
		case *protos.ActivityResponse:
			if request.InstanceId != string(id) {
				break
			}
			first.CompareAndSwap(nil, proto.CloneOf(request))
			old := first.Load()
			if request.CompletionToken == old.CompletionToken {
				return status.Error(codes.Unavailable, "test: completion did not reach DTS")
			}
			// A fresh token is leased but not yet completed. Send the original
			// response to DTS now, so rejection cannot be due to task completion.
			probe.Do(func() { staleResult <- invoke(ctx, method, old, &protos.CompleteTaskResponse{}, cc, opts...) })
		case *protos.AbandonActivityTaskRequest:
			if old := first.Load(); old != nil && request.CompletionToken == old.CompletionToken {
				abandoned.Add(1)
				return status.Error(codes.Unavailable, "test: abandonment did not reach DTS")
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	})

	client, _ := startEmulatorWithOptions(t, options, registry, durabletaskclient.WithAutoWorkItemFilters(),
		durabletaskclient.WithWorkerTransientRetryPolicy(1, time.Millisecond, time.Millisecond))
	t.Cleanup(func() { cleanupTeardownInstance(t, client, id) })
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	_, err := client.ScheduleNewOrchestration(ctx, string(id), api.WithInstanceID(id))
	require.NoError(t, err)
	select {
	case err := <-staleResult:
		require.Equal(t, codes.NotFound, status.Code(err), "stale completion: %v", err)
	case <-ctx.Done():
		t.Fatal("DTS did not redeliver the unsettled activity with a fresh token")
	}
	result, err := client.WaitForOrchestrationCompletion(ctx, id, api.WithFetchPayloads(true))
	require.NoError(t, err)
	var output int
	require.NoError(t, result.ReadOutput(&output))
	require.Equal(t, 2, output, "only the redelivery's result may commit")
	require.EqualValues(t, 1, abandoned.Load())
	require.EqualValues(t, 2, streams.Load())
}

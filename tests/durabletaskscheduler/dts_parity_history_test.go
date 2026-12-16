package durabletaskscheduler_test

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestDTSParityHistoryReads pins surprising DTS StreamInstanceHistory behavior
// that the in-memory test host copies (issue #222):
//   - A client read ignores the requested execution ID and streams the current
//     execution's history, even for a replaced or made-up execution.
//   - A nonexistent instance has an empty history, not NotFound.
//
// The matching in-memory tests are TestStreamInstanceHistoryMatchesDTS in
// internal/inmemory and TestHistoryReadsMatchDTS in durabletasktest. If this
// test fails after an emulator upgrade, update the in-memory host to match.
func TestDTSParityHistoryReads(t *testing.T) {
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
	registry := task.NewTaskRegistry()
	require.NoError(t, registry.AddOrchestratorN("DTSParityHistoryWaiter", func(ctx *task.OrchestrationContext) (any, error) {
		var n int
		if err := ctx.GetInput(&n); err != nil {
			return nil, err
		}
		if n == 0 {
			if err := ctx.WaitForSingleEvent("next", -1).Await(nil); err != nil {
				return nil, err
			}
			ctx.ContinueAsNew(n + 1)
			return nil, nil
		}
		return n, nil
	}))
	client, _ := startEmulatorWithOptions(t, options, registry)
	require.NotNil(t, connection.Load(), "the client's Hello must have been observed")
	rpc := protos.NewTaskHubSidecarServiceClient(connection.Load())

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	readHistory := func(t *testing.T, instanceID string, executionID *wrapperspb.StringValue) []*protos.HistoryEvent {
		t.Helper()
		stream, err := rpc.StreamInstanceHistory(ctx, &protos.StreamInstanceHistoryRequest{
			InstanceId:  instanceID,
			ExecutionId: executionID,
		})
		require.NoError(t, err)
		var events []*protos.HistoryEvent
		for {
			chunk, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return events
			}
			require.NoError(t, err)
			events = append(events, chunk.GetEvents()...)
		}
	}
	startedExecution := func(t *testing.T, events []*protos.HistoryEvent) string {
		t.Helper()
		for _, event := range events {
			if started := event.GetExecutionStarted(); started != nil {
				return started.GetOrchestrationInstance().GetExecutionId().GetValue()
			}
		}
		require.FailNow(t, "history has no ExecutionStarted event")
		return ""
	}

	id := api.InstanceID("parity-history-" + uuid.NewString())
	_, err := client.ScheduleNewOrchestration(ctx, "DTSParityHistoryWaiter", api.WithInstanceID(id), api.WithInput(0))
	require.NoError(t, err)
	first, err := client.WaitForOrchestrationStart(ctx, id)
	require.NoError(t, err)
	require.NotEmpty(t, first.ExecutionID)

	t.Run("made-up execution", func(t *testing.T) {
		events := readHistory(t, string(id), wrapperspb.String("made-up-"+uuid.NewString()))
		assert.Equal(t, first.ExecutionID, startedExecution(t, events))
	})

	require.NoError(t, client.RaiseEvent(ctx, id, "next"))
	second, err := client.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, second.RuntimeStatus)
	require.NotEqual(t, first.ExecutionID, second.ExecutionID)

	t.Run("replaced execution", func(t *testing.T) {
		current := readHistory(t, string(id), nil)
		replaced := readHistory(t, string(id), wrapperspb.String(first.ExecutionID))
		assert.Equal(t, second.ExecutionID, startedExecution(t, replaced))
		assert.Len(t, replaced, len(current))

		_, err := client.GetOrchestrationHistory(ctx, id, api.HistoryQuery{ExecutionID: first.ExecutionID})
		require.ErrorIs(t, err, api.ErrHistoryExecutionMismatch)

		delivered := 0
		err = client.StreamOrchestrationHistory(ctx, id, api.HistoryQuery{ExecutionID: first.ExecutionID},
			func(*api.HistoryEvent) error {
				delivered++
				return nil
			})
		require.ErrorIs(t, err, api.ErrHistoryExecutionMismatch)
		assert.Zero(t, delivered, "a pinned stream must not deliver another execution's events")
	})

	t.Run("nonexistent instance", func(t *testing.T) {
		missing := "parity-history-missing-" + uuid.NewString()
		assert.Empty(t, readHistory(t, missing, nil))
		assert.Empty(t, readHistory(t, missing, wrapperspb.String(first.ExecutionID)))

		history, err := client.GetOrchestrationHistory(ctx, api.InstanceID(missing), api.HistoryQuery{})
		require.NoError(t, err)
		assert.Empty(t, history.Events)
		assert.Empty(t, history.ExecutionID)
	})
}

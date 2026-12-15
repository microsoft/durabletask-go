package inmemory

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/microsoft/durabletask-go/internal/helpers"
	"github.com/microsoft/durabletask-go/internal/protos"
)

func TestSuspendAndResumeBeforeScheduledStart(t *testing.T) {
	s := NewServer()
	defer s.Close()
	ctx := t.Context()

	_, err := s.StartInstance(ctx, &protos.CreateInstanceRequest{
		InstanceId:              "id",
		Name:                    "orchestrator",
		ScheduledStartTimestamp: timestamppb.New(time.Now().Add(time.Hour)),
	})
	require.NoError(t, err)
	getReq := &protos.GetInstanceRequest{InstanceId: "id"}
	waitForStart := func() error {
		waitCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		defer cancel()
		_, err := s.WaitForInstanceStart(waitCtx, getReq)
		return err
	}

	_, err = s.SuspendInstance(ctx, &protos.SuspendRequest{InstanceId: "id"})
	require.NoError(t, err)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(waitForStart()), "a suspended instance has not started")

	_, err = s.ResumeInstance(ctx, &protos.ResumeRequest{InstanceId: "id"})
	require.NoError(t, err)
	resp, err := s.GetInstance(ctx, getReq)
	require.NoError(t, err)
	assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_PENDING, resp.GetOrchestrationState().GetOrchestrationStatus())
	assert.Equal(t, codes.DeadlineExceeded, status.Code(waitForStart()))

	_, err = s.SuspendInstance(ctx, &protos.SuspendRequest{InstanceId: "id"})
	require.NoError(t, err)
	_, err = s.TerminateInstance(ctx, &protos.TerminateRequest{InstanceId: "id"})
	require.NoError(t, err)
	resp, err = s.WaitForInstanceStart(ctx, getReq)
	require.NoError(t, err)
	assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED, resp.GetOrchestrationState().GetOrchestrationStatus())
}

type testHistoryStream struct {
	grpc.ServerStream
	events []*protos.HistoryEvent
}

func (s *testHistoryStream) Send(chunk *protos.HistoryChunk) error {
	s.events = append(s.events, chunk.GetEvents()...)
	return nil
}

// TestStreamInstanceHistoryMatchesDTS pins the DTS behavior checked by
// tests/durabletaskscheduler TestDTSParityHistoryReads (issue #222).
func TestStreamInstanceHistoryMatchesDTS(t *testing.T) {
	s := NewServer()
	defer s.Close()
	history := []*protos.HistoryEvent{helpers.NewEventRaisedEvent("event", nil)}
	s.mu.Lock()
	s.instances["id"] = &instance{id: "id", executionID: "current", history: history}
	s.mu.Unlock()

	tests := []struct {
		name          string
		instanceID    string
		executionID   *wrapperspb.StringValue
		forWorkItem   bool
		want          []*protos.HistoryEvent
		wantErrorCode codes.Code
	}{
		{name: "current", instanceID: "id", want: history},
		{name: "named current execution", instanceID: "id", executionID: wrapperspb.String("current"), want: history},
		{name: "other execution", instanceID: "id", executionID: wrapperspb.String("replaced"), want: history},
		{name: "unknown instance", instanceID: "missing"},
		{name: "unknown instance and execution", instanceID: "missing", executionID: wrapperspb.String("replaced")},
		{name: "worker read of current execution", instanceID: "id", executionID: wrapperspb.String("current"), forWorkItem: true, want: history},
		{name: "worker read of other execution", instanceID: "id", executionID: wrapperspb.String("replaced"), forWorkItem: true, wantErrorCode: codes.NotFound},
		{name: "worker read of unknown instance", instanceID: "missing", forWorkItem: true, wantErrorCode: codes.NotFound},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stream := &testHistoryStream{}
			err := s.StreamInstanceHistory(&protos.StreamInstanceHistoryRequest{
				InstanceId:            test.instanceID,
				ExecutionId:           test.executionID,
				ForWorkItemProcessing: test.forWorkItem,
			}, stream)
			if test.wantErrorCode != codes.OK {
				assert.Equal(t, test.wantErrorCode, status.Code(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, stream.events)
		})
	}
}

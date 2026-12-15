package durabletaskscheduler_test

// These tests pin DTS emulator behavior that the in-memory test host
// (durabletasktest) copies for activities that are queued but not yet
// dispatched. Each test runs orchestrators on a worker that registers no
// activities, so scheduled activities stay queued in the service. An
// activity-only worker starts once the instance has reached the state under
// test.
//
// If one of the TestDTSParity tests fails after an emulator upgrade, DTS
// behavior changed: update the in-memory host in internal/inmemory/work.go to
// match, along with its tests in durabletasktest/activity_queue_test.go and
// internal/inmemory/work_test.go.

import (
	"context"
	"errors"
	"slices"
	"sync"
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

// activityQueueGrace bounds how long a test waits for an activity that must
// not run, after a control activity queued behind it has run.
const activityQueueGrace = 2 * time.Second

// activityQueueScenario runs orchestrators now and activities later, and
// records the execution ID of every activity work item it receives.
type activityQueueScenario struct {
	t          *testing.T
	prefix     string
	options    *durabletaskscheduler.Options
	client     *durabletaskscheduler.Client
	activities *task.TaskRegistry

	mu         sync.Mutex
	deliveries map[string][]string
	calls      map[string]*atomic.Int32
}

func newActivityQueueScenario(t *testing.T, register func(prefix string, r *task.TaskRegistry), activities ...string) *activityQueueScenario {
	t.Helper()
	s := &activityQueueScenario{
		t:          t,
		prefix:     "GoActivityQueue_" + uuid.NewString()[:8] + "_",
		options:    emulatorOptions(t),
		activities: task.NewTaskRegistry(),
		deliveries: make(map[string][]string),
		calls:      make(map[string]*atomic.Int32),
	}
	for _, name := range activities {
		calls := new(atomic.Int32)
		s.calls[name] = calls
		require.NoError(t, s.activities.AddActivityN(s.prefix+name, func(task.ActivityContext) (any, error) {
			calls.Add(1)
			return name, nil
		}))
	}
	orchestrators := task.NewTaskRegistry()
	register(s.prefix, orchestrators)
	s.client, _ = startEmulatorWithOptions(t, s.options, orchestrators, durabletaskclient.WithAutoWorkItemFilters())
	return s
}

func (s *activityQueueScenario) schedule(ctx context.Context, orchestrator string, opts ...api.NewOrchestrationOptions) api.InstanceID {
	s.t.Helper()
	id := api.InstanceID(s.prefix + orchestrator + "_" + uuid.NewString()[:8])
	_, err := s.client.ScheduleNewOrchestration(ctx, s.prefix+orchestrator, append(opts, api.WithInstanceID(id))...)
	require.NoError(s.t, err)
	s.t.Cleanup(func() { cleanupTeardownInstance(s.t, s.client, id) })
	return id
}

// startActivities starts the activity-only worker. It runs one activity at a
// time, so activities complete in dispatch order.
func (s *activityQueueScenario) startActivities() {
	s.t.Helper()
	options := *s.options
	options.StreamInterceptors = append(slices.Clone(s.options.StreamInterceptors), func(
		ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		stream, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil || method != protos.TaskHubSidecarService_GetWorkItems_FullMethodName {
			return stream, err
		}
		return &activityRecordingStream{ClientStream: stream, scenario: s}, nil
	})
	startEmulatorWithOptions(s.t, &options, s.activities, durabletaskclient.WithAutoWorkItemFilters(),
		durabletaskclient.WithMaxConcurrentActivityWorkItems(1))
}

func (s *activityQueueScenario) record(request *protos.ActivityRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := request.GetName()[len(s.prefix):]
	s.deliveries[name] = append(s.deliveries[name], request.GetOrchestrationInstance().GetExecutionId().GetValue())
}

// executionIDs returns the execution IDs the named activity was delivered with.
func (s *activityQueueScenario) executionIDs(name string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.deliveries[name])
}

func (s *activityQueueScenario) callCount(name string) int32 {
	return s.calls[name].Load()
}

// requireNotRun asserts that the named activity doesn't run. It must be called
// after a control activity that was scheduled later has run.
func (s *activityQueueScenario) requireNotRun(name string) {
	s.t.Helper()
	time.Sleep(activityQueueGrace)
	require.Zero(s.t, s.callCount(name), "%s ran", name)
	require.Empty(s.t, s.executionIDs(name), "%s was delivered", name)
}

// waitForScheduled waits until the instance's current execution, other than
// the excluded one, has scheduled the named activity, and returns that
// execution's ID.
func (s *activityQueueScenario) waitForScheduled(ctx context.Context, id api.InstanceID, name, exclude string) string {
	s.t.Helper()
	var executionID string
	require.Eventually(s.t, func() bool {
		history, err := s.client.GetOrchestrationHistory(ctx, id, api.HistoryQuery{})
		if err != nil || history.ExecutionID == exclude {
			return false
		}
		for _, event := range history.Events {
			if event.TaskScheduled != nil && event.TaskScheduled.Name == s.prefix+name {
				executionID = history.ExecutionID
				return true
			}
		}
		return false
	}, 30*time.Second, 50*time.Millisecond)
	return executionID
}

type activityRecordingStream struct {
	grpc.ClientStream
	scenario *activityQueueScenario
}

func (s *activityRecordingStream) RecvMsg(message any) error {
	if err := s.ClientStream.RecvMsg(message); err != nil {
		return err
	}
	if item, ok := message.(*protos.WorkItem); ok && item.GetActivityRequest() != nil {
		s.scenario.record(item.GetActivityRequest())
	}
	return nil
}

// runControl runs an orchestration whose activity is queued after the
// activities under test, and waits for it to complete.
func (s *activityQueueScenario) runControl(ctx context.Context, id api.InstanceID) {
	s.t.Helper()
	metadata, err := s.client.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(s.t, err)
	require.Equal(s.t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	require.EqualValues(s.t, 1, s.callCount("Control"))
}

func registerControl(t *testing.T, prefix string, r *task.TaskRegistry) {
	require.NoError(t, r.AddOrchestratorN(prefix+"Control", func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.CallActivity(prefix + "Control").Await(nil)
	}))
}

// TestDTSParityQueuedActivitiesCanceledAtTerminalTransition pins that DTS
// cancels an instance's undispatched activities when the instance completes,
// fails or is terminated, so they never run. Running activities are not
// affected. See https://github.com/microsoft/durabletask-go/issues/223 and
// TestQueuedActivityCanceledWhenOrchestrationEnds in durabletasktest.
func TestDTSParityQueuedActivitiesCanceledAtTerminalTransition(t *testing.T) {
	for _, transition := range []string{"final-turn", "terminated", "failed"} {
		t.Run(transition, func(t *testing.T) {
			s := newActivityQueueScenario(t, func(prefix string, r *task.TaskRegistry) {
				registerControl(t, prefix, r)
				require.NoError(t, r.AddOrchestratorN(prefix+"Orchestrator", func(ctx *task.OrchestrationContext) (any, error) {
					ctx.CallActivity(prefix + "Target")
					if transition == "final-turn" {
						return "done", nil
					}
					if err := ctx.WaitForSingleEvent("end", -1).Await(nil); err != nil {
						return nil, err
					}
					return nil, errors.New("failed by test")
				}))
			}, "Target", "Control")
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			id := s.schedule(ctx, "Orchestrator")
			s.waitForScheduled(ctx, id, "Target", "")
			switch transition {
			case "terminated":
				require.NoError(t, s.client.TerminateOrchestration(ctx, id))
			case "failed":
				require.NoError(t, s.client.RaiseEvent(ctx, id, "end"))
			}
			metadata, err := s.client.WaitForOrchestrationCompletion(ctx, id)
			require.NoError(t, err)
			want := map[string]protos.OrchestrationStatus{
				"final-turn": api.RUNTIME_STATUS_COMPLETED,
				"terminated": api.RUNTIME_STATUS_TERMINATED,
				"failed":     api.RUNTIME_STATUS_FAILED,
			}[transition]
			require.Equal(t, want, metadata.RuntimeStatus)

			control := s.schedule(ctx, "Control")
			s.startActivities()
			s.runControl(ctx, control)
			s.requireNotRun("Target")
		})
	}
}

// TestDTSParityRestartDoesNotRunPreviousRunsQueuedActivity pins that an
// activity left queued by a completed run doesn't run after RestartInstance
// reuses the instance ID: it was canceled when that run completed. See
// https://github.com/microsoft/durabletask-go/issues/223 and
// TestRestartDoesNotRunPreviousRunsQueuedActivity in durabletasktest.
func TestDTSParityRestartDoesNotRunPreviousRunsQueuedActivity(t *testing.T) {
	s := newActivityQueueScenario(t, func(prefix string, r *task.TaskRegistry) {
		require.NoError(t, r.AddOrchestratorN(prefix+"Orchestrator", func(ctx *task.OrchestrationContext) (any, error) {
			ctx.CallActivity(prefix + "Target")
			return nil, ctx.WaitForSingleEvent("end", -1).Await(nil)
		}))
	}, "Target")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	id := s.schedule(ctx, "Orchestrator")
	first := s.waitForScheduled(ctx, id, "Target", "")
	require.NoError(t, s.client.RaiseEvent(ctx, id, "end"))
	metadata, err := s.client.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)

	_, err = s.client.RestartInstance(ctx, id)
	require.NoError(t, err)
	second := s.waitForScheduled(ctx, id, "Target", first)

	// The second run's activity is queued behind the first run's, so it is the
	// control.
	s.startActivities()
	require.Eventually(t, func() bool { return s.callCount("Target") > 0 }, 30*time.Second, 50*time.Millisecond)
	time.Sleep(activityQueueGrace)
	require.Equal(t, []string{second}, s.executionIDs("Target"))
}

// TestDTSParityContinueAsNewTurnDiscardsActivities pins that DTS never runs an
// activity scheduled in the same turn that calls ContinueAsNew. See
// https://github.com/microsoft/durabletask-go/issues/224 and
// TestContinueAsNewTurnDiscardsActivities in durabletasktest.
func TestDTSParityContinueAsNewTurnDiscardsActivities(t *testing.T) {
	s := newActivityQueueScenario(t, func(prefix string, r *task.TaskRegistry) {
		require.NoError(t, r.AddOrchestratorN(prefix+"Orchestrator", func(ctx *task.OrchestrationContext) (any, error) {
			var generation int
			if err := ctx.GetInput(&generation); err != nil {
				return nil, err
			}
			if generation == 0 {
				ctx.CallActivity(prefix + "Target")
				ctx.ContinueAsNew(1)
				return nil, nil
			}
			if err := ctx.CallActivity(prefix + "Control").Await(nil); err != nil {
				return nil, err
			}
			// Stay running, so terminal cleanup can't hide a surviving Target.
			return nil, ctx.WaitForSingleEvent("end", -1).Await(nil)
		}))
	}, "Target", "Control")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	id := s.schedule(ctx, "Orchestrator", api.WithInput(0))
	s.waitForScheduled(ctx, id, "Control", "")
	s.startActivities()
	// Target would be queued ahead of Control.
	require.Eventually(t, func() bool { return s.callCount("Control") > 0 }, 30*time.Second, 50*time.Millisecond)
	s.requireNotRun("Target")
	metadata, err := s.client.FetchOrchestrationMetadata(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_RUNNING, metadata.RuntimeStatus)

	require.NoError(t, s.client.RaiseEvent(ctx, id, "end"))
	metadata, err = s.client.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
}

// TestDTSParityActivityQueuedBeforeContinueAsNewUsesNewExecution pins that an
// activity still queued when its execution continues as new is delivered with
// the new execution's ID, and that its result is discarded rather than
// applied to the new execution's task with the same ID. See
// https://github.com/microsoft/durabletask-go/issues/225 and
// TestActivityQueuedBeforeContinueAsNewUsesCurrentExecution in
// internal/inmemory.
func TestDTSParityActivityQueuedBeforeContinueAsNewUsesNewExecution(t *testing.T) {
	s := newActivityQueueScenario(t, func(prefix string, r *task.TaskRegistry) {
		require.NoError(t, r.AddOrchestratorN(prefix+"Orchestrator", func(ctx *task.OrchestrationContext) (any, error) {
			var generation int
			if err := ctx.GetInput(&generation); err != nil {
				return nil, err
			}
			if generation == 0 {
				ctx.CallActivity(prefix + "Queued") // task ID 0
				if err := ctx.WaitForSingleEvent("next", -1).Await(nil); err != nil {
					return nil, err
				}
				ctx.ContinueAsNew(1)
				return nil, nil
			}
			var result string
			err := ctx.CallActivity(prefix + "Current").Await(&result) // task ID 0
			return result, err
		}))
	}, "Queued", "Current")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	id := s.schedule(ctx, "Orchestrator", api.WithInput(0))
	first := s.waitForScheduled(ctx, id, "Queued", "")
	require.NoError(t, s.client.RaiseEvent(ctx, id, "next"))
	second := s.waitForScheduled(ctx, id, "Current", first)

	// With one activity slot, Queued completes while Current is still pending,
	// so a stale result would be applied to the new execution's task 0.
	s.startActivities()
	metadata, err := s.client.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var result string
	require.NoError(t, metadata.ReadOutput(&result))
	require.Equal(t, "Current", result)
	require.Eventually(t, func() bool { return s.callCount("Queued") > 0 }, 30*time.Second, 50*time.Millisecond)
	require.Equal(t, []string{second}, s.executionIDs("Queued"))
}

// TestDTSDivergenceRewindAfterCanceledQueuedActivityStaysRunning asserts a DTS
// defect that the in-memory host deliberately doesn't copy: rewinding a
// failed orchestration whose queued activity was canceled at the failure
// leaves it RUNNING, because the canceled activity is never scheduled again.
// The in-memory host schedules it again, so the rewind completes; see
// TestRewindRunsActivityCanceledByFailure in durabletasktest,
// https://github.com/microsoft/durabletask-go/issues/223, and the entry in
// the divergence list under "Production backend parity" in README.md.
//
// A failure here usually means DTS fixed the defect, but it can also mean a
// metadata fetch failed. Before you delete this test and its README entry,
// confirm on the emulator that DTS schedules the activity again and that the
// rewind completes.
func TestDTSDivergenceRewindAfterCanceledQueuedActivityStaysRunning(t *testing.T) {
	var repaired atomic.Bool
	s := newActivityQueueScenario(t, func(prefix string, r *task.TaskRegistry) {
		registerControl(t, prefix, r)
		require.NoError(t, r.AddOrchestratorN(prefix+"Orchestrator", func(ctx *task.OrchestrationContext) (any, error) {
			target := ctx.CallActivity(prefix + "Target")
			if err := ctx.WaitForSingleEvent("end", -1).Await(nil); err != nil {
				return nil, err
			}
			if !repaired.Load() {
				return nil, errors.New("failed by test")
			}
			var result string
			err := target.Await(&result)
			return result, err
		}))
	}, "Target", "Control")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	id := s.schedule(ctx, "Orchestrator")
	s.waitForScheduled(ctx, id, "Target", "")
	require.NoError(t, s.client.RaiseEvent(ctx, id, "end"))
	failed, err := s.client.WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)
	s.startActivities()

	repaired.Store(true)
	require.NoError(t, s.client.RewindInstance(ctx, id))
	require.Eventually(t, func() bool {
		current, fetchErr := s.client.FetchOrchestrationMetadata(ctx, id)
		return fetchErr == nil && current.ExecutionID != failed.ExecutionID &&
			current.RuntimeStatus == api.RUNTIME_STATUS_RUNNING
	}, 30*time.Second, 50*time.Millisecond)
	// Prove the activity worker is receiving work before observing.
	s.runControl(ctx, s.schedule(ctx, "Control"))
	require.Never(t, func() bool {
		current, fetchErr := s.client.FetchOrchestrationMetadata(ctx, id)
		return fetchErr != nil || current.RuntimeStatus != api.RUNTIME_STATUS_RUNNING
	}, 5*time.Second, 250*time.Millisecond, "the rewound orchestration left RUNNING, or a metadata fetch failed")
	require.Empty(t, s.executionIDs("Target"), "Target was delivered")
	require.Zero(t, s.callCount("Target"))
}

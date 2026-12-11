package durabletasktest_test

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/client"
	"github.com/microsoft/durabletask-go/durabletasktest"
	"github.com/microsoft/durabletask-go/task"
)

// activityQueueFixture runs one activity at a time, so that a blocking
// activity keeps the activities scheduled after it queued. Activities are
// dispatched in order, so once a Control activity scheduled later has run,
// any activity still queued ahead of it has run too.
type activityQueueFixture struct {
	host                      *durabletasktest.Host
	started, release          chan struct{}
	startedOnce, releaseOnce  sync.Once
	blockerCalls, targetCalls atomic.Int32
	controlCalls              atomic.Int32
}

func newActivityQueueFixture(t *testing.T, register func(r *task.TaskRegistry)) *activityQueueFixture {
	t.Helper()
	f := &activityQueueFixture{started: make(chan struct{}), release: make(chan struct{})}
	r := task.NewTaskRegistry()
	require.NoError(t, r.AddActivityN("Blocker", func(ctx task.ActivityContext) (any, error) {
		f.blockerCalls.Add(1)
		f.startedOnce.Do(func() { close(f.started) })
		select {
		case <-f.release:
			return "Blocker", nil
		case <-ctx.Context().Done():
			return nil, ctx.Context().Err()
		}
	}))
	require.NoError(t, r.AddActivityN("Target", func(task.ActivityContext) (any, error) {
		f.targetCalls.Add(1)
		return "Target", nil
	}))
	require.NoError(t, r.AddActivityN("Control", func(task.ActivityContext) (any, error) {
		f.controlCalls.Add(1)
		return nil, nil
	}))
	require.NoError(t, r.AddOrchestratorN("Control", func(ctx *task.OrchestrationContext) (any, error) {
		return nil, ctx.CallActivity("Control").Await(nil)
	}))
	register(r)
	f.host = durabletasktest.New(t, r, durabletasktest.WithWorkerOptions(client.WithMaxConcurrentActivityWorkItems(1)))
	t.Cleanup(f.unblock)
	return f
}

func (f *activityQueueFixture) unblock() { f.releaseOnce.Do(func() { close(f.release) }) }

func (f *activityQueueFixture) waitForBlocker(t *testing.T) {
	t.Helper()
	select {
	case <-f.started:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the blocking activity didn't start")
	}
}

// drain releases the blocking activity and waits until a Control activity
// scheduled now has run.
func (f *activityQueueFixture) drain(t *testing.T) {
	t.Helper()
	ctx := testContext(t)
	id, err := f.host.Client().ScheduleNewOrchestration(ctx, "Control")
	require.NoError(t, err)
	f.unblock()
	metadata, err := f.host.Client().WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
}

// Matches the DTS emulator; see TestDTSParityQueuedActivitiesCanceledAtTerminalTransition.
func TestQueuedActivityCanceledWhenOrchestrationEnds(t *testing.T) {
	for _, tc := range []struct {
		transition string
		status     api.OrchestrationStatus
	}{
		{"final-turn", api.RUNTIME_STATUS_COMPLETED},
		{"terminated", api.RUNTIME_STATUS_TERMINATED},
		{"failed", api.RUNTIME_STATUS_FAILED},
	} {
		t.Run(tc.transition, func(t *testing.T) {
			f := newActivityQueueFixture(t, func(r *task.TaskRegistry) {
				require.NoError(t, r.AddOrchestratorN("Orchestrator", func(ctx *task.OrchestrationContext) (any, error) {
					if tc.transition == "final-turn" {
						ctx.CallActivity("Target")
						return "done", nil
					}
					ctx.CallActivity("Blocker")
					ctx.CallActivity("Target")
					if err := ctx.WaitForSingleEvent("end", -1).Await(nil); err != nil {
						return nil, err
					}
					return nil, errors.New("failed by test")
				}))
			})
			ctx := testContext(t)
			id, err := f.host.Client().ScheduleNewOrchestration(ctx, "Orchestrator")
			require.NoError(t, err)
			switch tc.transition {
			case "terminated":
				f.waitForBlocker(t)
				require.NoError(t, f.host.Client().TerminateOrchestration(ctx, id))
			case "failed":
				f.waitForBlocker(t)
				require.NoError(t, f.host.Client().RaiseEvent(ctx, id, "end"))
			}
			metadata, err := f.host.Client().WaitForOrchestrationCompletion(ctx, id)
			require.NoError(t, err)
			require.Equal(t, tc.status, metadata.RuntimeStatus)

			f.drain(t)
			require.Zero(t, f.targetCalls.Load())
			if tc.transition != "final-turn" {
				// The running activity wasn't canceled.
				require.EqualValues(t, 1, f.blockerCalls.Load())
			}

			history, err := f.host.Client().GetOrchestrationHistory(ctx, id, api.HistoryQuery{})
			require.NoError(t, err)
			var scheduled []string
			for _, event := range history.Events {
				if event.TaskScheduled != nil {
					scheduled = append(scheduled, event.TaskScheduled.Name)
				}
			}
			require.Contains(t, scheduled, "Target", "canceled activities stay in history, like DTS")
		})
	}
}

// A canceled activity is scheduled again by rewind, so the rewound
// orchestration completes. The DTS emulator leaves it running instead; see
// TestDTSDivergenceRewindAfterCanceledQueuedActivityStaysRunning.
func TestRewindRunsActivityCanceledByFailure(t *testing.T) {
	var repaired atomic.Bool
	f := newActivityQueueFixture(t, func(r *task.TaskRegistry) {
		require.NoError(t, r.AddOrchestratorN("Orchestrator", func(ctx *task.OrchestrationContext) (any, error) {
			blocker := ctx.CallActivity("Blocker")
			target := ctx.CallActivity("Target")
			if err := ctx.WaitForSingleEvent("end", -1).Await(nil); err != nil {
				return nil, err
			}
			if !repaired.Load() {
				return nil, errors.New("failed by test")
			}
			var first, second string
			if err := blocker.Await(&first); err != nil {
				return nil, err
			}
			if err := target.Await(&second); err != nil {
				return nil, err
			}
			return first + ":" + second, nil
		}))
	})
	ctx := testContext(t)
	id, err := f.host.Client().ScheduleNewOrchestration(ctx, "Orchestrator")
	require.NoError(t, err)
	f.waitForBlocker(t)
	require.NoError(t, f.host.Client().RaiseEvent(ctx, id, "end"))
	failed, err := f.host.Client().WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_FAILED, failed.RuntimeStatus)
	f.drain(t)
	require.Zero(t, f.targetCalls.Load())

	repaired.Store(true)
	require.NoError(t, f.host.Client().RewindInstance(ctx, id))
	require.Eventually(t, func() bool {
		metadata, fetchErr := f.host.Client().FetchOrchestrationMetadata(ctx, id)
		return fetchErr == nil && metadata.ExecutionID != failed.ExecutionID
	}, 10*time.Second, 5*time.Millisecond)
	completed, err := f.host.Client().WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, completed.RuntimeStatus)
	var output string
	require.NoError(t, completed.ReadOutput(&output))
	require.Equal(t, "Blocker:Target", output)
	require.EqualValues(t, 1, f.blockerCalls.Load(), "the result of the running activity is kept for rewind")
	require.EqualValues(t, 1, f.targetCalls.Load())
}

// Matches the DTS emulator; see TestDTSParityRestartDoesNotRunPreviousRunsQueuedActivity.
func TestRestartDoesNotRunPreviousRunsQueuedActivity(t *testing.T) {
	f := newActivityQueueFixture(t, func(r *task.TaskRegistry) {
		require.NoError(t, r.AddOrchestratorN("Orchestrator", func(ctx *task.OrchestrationContext) (any, error) {
			ctx.CallActivity("Blocker")
			ctx.CallActivity("Target")
			return nil, ctx.WaitForSingleEvent("end", -1).Await(nil)
		}))
	})
	ctx := testContext(t)
	id, err := f.host.Client().ScheduleNewOrchestration(ctx, "Orchestrator")
	require.NoError(t, err)
	f.waitForBlocker(t)
	require.NoError(t, f.host.Client().RaiseEvent(ctx, id, "end"))
	first, err := f.host.Client().WaitForOrchestrationCompletion(ctx, id)
	require.NoError(t, err)
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, first.RuntimeStatus)

	restarted, err := f.host.Client().RestartInstance(ctx, id)
	require.NoError(t, err)
	require.Equal(t, id, restarted)
	require.Eventually(t, func() bool {
		history, historyErr := f.host.Client().GetOrchestrationHistory(ctx, id, api.HistoryQuery{})
		if historyErr != nil || history.ExecutionID == first.ExecutionID {
			return false
		}
		for _, event := range history.Events {
			if event.TaskScheduled != nil && event.TaskScheduled.Name == "Target" {
				return true
			}
		}
		return false
	}, 10*time.Second, 5*time.Millisecond)
	f.drain(t)
	require.EqualValues(t, 1, f.targetCalls.Load(), "only the second run's activity runs")
}

// Matches the DTS emulator; see TestDTSParityContinueAsNewTurnDiscardsActivities.
func TestContinueAsNewTurnDiscardsActivities(t *testing.T) {
	f := newActivityQueueFixture(t, func(r *task.TaskRegistry) {
		require.NoError(t, r.AddOrchestratorN("Orchestrator", func(ctx *task.OrchestrationContext) (any, error) {
			var generation int
			if err := ctx.GetInput(&generation); err != nil {
				return nil, err
			}
			if generation == 0 {
				ctx.CallActivity("Target")
				ctx.ContinueAsNew(1)
				return nil, nil
			}
			return generation, ctx.CallActivity("Control").Await(nil)
		}))
	})
	f.unblock()
	metadata := run(t, f.host, "Orchestrator", api.WithInput(0))
	require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
	var generation int
	require.NoError(t, metadata.ReadOutput(&generation))
	require.Equal(t, 1, generation)
	require.EqualValues(t, 1, f.controlCalls.Load())
	require.Zero(t, f.targetCalls.Load())
}

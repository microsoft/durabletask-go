package client

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type leaseAwareSchedulerClient struct {
	*fakeSchedulerClient
	acknowledged   atomic.Int32
	expired        atomic.Int32
	ackStarted     chan struct{}
	releaseAck     chan struct{}
	abandoned      atomic.Int32
	abandonStarted chan struct{}
	releaseAbandon chan struct{}
}

func (c *leaseAwareSchedulerClient) CompleteActivityTask(
	ctx context.Context,
	response *protos.ActivityResponse,
	options ...grpc.CallOption,
) (*protos.CompleteTaskResponse, error) {
	if c.ackStarted != nil {
		close(c.ackStarted)
		select {
		case <-c.releaseAck:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if c.stream.ctx.Err() != nil {
		c.expired.Add(1)
		return nil, status.Error(codes.NotFound, "intake ended and released the work item lease")
	}
	result, err := c.fakeSchedulerClient.CompleteActivityTask(ctx, response, options...)
	if err == nil {
		c.acknowledged.Add(1)
	}
	return result, err
}

func (c *leaseAwareSchedulerClient) AbandonTaskActivityWorkItem(
	ctx context.Context,
	request *protos.AbandonActivityTaskRequest,
	options ...grpc.CallOption,
) (*protos.AbandonActivityTaskResponse, error) {
	if c.abandonStarted != nil {
		close(c.abandonStarted)
		select {
		case <-c.releaseAbandon:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if c.stream.ctx.Err() != nil {
		c.expired.Add(1)
		return nil, status.Error(codes.NotFound, "intake ended and released the work item lease")
	}
	result, err := c.fakeSchedulerClient.AbandonTaskActivityWorkItem(ctx, request, options...)
	if err == nil {
		c.abandoned.Add(1)
	}
	return result, err
}

type cancelOnIntakeCheckContext struct {
	context.Context
	cancel context.CancelFunc
}

// Each generation gets an independent fake sidecar with healthy intake and an
// unavailable settlement path. Tests can restore individual RPCs between calls.
func settlementWorker(t *testing.T, opts ...TaskHubGrpcWorkerOption) (*TaskHubGrpcWorker, <-chan *fakeSchedulerClient) {
	t.Helper()
	opts = append(opts, WithWorkerTransientRetryPolicy(1, time.Millisecond, time.Millisecond), WithWorkerSilentDisconnectTimeout(time.Hour))
	worker := newFakeWorker(t, nil, opts...)
	opened := make(chan *fakeSchedulerClient, 8)
	worker.clientFactory = func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
		failure := status.Error(codes.Unavailable, "settlement unavailable")
		c := &fakeSchedulerClient{stream: newFakeWorkItemStream(8), activityCompletionErr: failure, activityAbandonErr: failure}
		opened <- c
		return c, nil, nil
	}
	t.Cleanup(func() { require.NoError(t, worker.Shutdown(context.Background())) })
	return worker, opened
}

func TestWorkerSettlementRecoveryBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		waits := &recordedWaits{}
		w, opened := settlementWorker(t, WithWorkerReconnectOnUnconfirmedAbandonment(true), withRecordedWaits(waits))
		require.NoError(t, w.Start(context.Background()))
		for i := range 3 {
			c := awaitCompletionTest(t, opened)
			c.stream.results <- fakeWorkItemResult{item: &protos.WorkItem{Request: &protos.WorkItem_HealthPing{}}}
			if i == 2 {
				// A confirmed abandonment resets the schedule; a ping does not.
				failure := c.activityAbandonErr
				c.activityAbandonErr = nil
				c.stream.results <- completionTestActivity("confirmed")
				synctest.Wait()
				c.activityAbandonErr = failure
			}
			c.stream.results <- completionTestActivity("unconfirmed")
			synctest.Wait()
		}
		require.Equal(t, []time.Duration{time.Millisecond, 2 * time.Millisecond, time.Millisecond}, waits.snapshot())
	})
}

func TestWorkerSettlementSuccessDuringDrainResetsOnlyNextReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		waits := &recordedWaits{}
		w, opened := settlementWorker(t, WithWorkerReconnectOnUnconfirmedAbandonment(true),
			WithMaxConcurrentActivityWorkItems(2), withRecordedWaits(waits))
		hold := make(chan struct{})
		release := sync.OnceFunc(func() { close(hold) })
		defer release()
		w.executor = &recordingExecutor{executeActivity: func(_ context.Context, id api.InstanceID, _ *protos.HistoryEvent) (*protos.HistoryEvent, error) {
			if id == "settles-during-drain" {
				<-hold
			}
			return nil, nil
		}}
		require.NoError(t, w.Start(context.Background()))
		for i := range 3 {
			c := awaitCompletionTest(t, opened)
			if i == 1 {
				c.stream.results <- completionTestActivity("settles-during-drain")
				synctest.Wait()
			}
			c.stream.results <- completionTestActivity("cannot-abandon")
			synctest.Wait()
			if i == 1 {
				require.Empty(t, opened)
				c.activityCompletionErr = nil
				release()
				synctest.Wait()
			}
		}
		require.Equal(t, []time.Duration{time.Millisecond, 2 * time.Millisecond, time.Millisecond}, waits.snapshot())
	})
}

type settlementTestRecv func() (*protos.WorkItem, error)

func (recv settlementTestRecv) Recv() (*protos.WorkItem, error) { return recv() }

func TestWorkerHeartbeatAndSettlementDrainOrdering(t *testing.T) {
	const heartbeat = time.Second
	for _, first := range []string{"heartbeat", "settlement"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newRunLoopTestRun()
				defer run.cancelIntake()
				defer run.cancelProcessing()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				returnRead := make(chan struct{})
				c := &grpcWorkerConnection{
					cancelStream: cancel, recoveryRequested: make(chan struct{}), recoveryDrained: make(chan struct{}),
					stream: settlementTestRecv(func() (*protos.WorkItem, error) {
						<-ctx.Done()
						<-returnRead
						return nil, ctx.Err()
					}),
				}
				w := newFakeWorker(t, nil, WithWorkerSilentDisconnectTimeout(heartbeat))
				require.True(t, c.registerWorkItem(run))
				require.True(t, c.registerWorkItem(run))
				finishSlow := sync.OnceFunc(func() { c.finishWorkItem(run) })
				defer finishSlow()
				done := make(chan error, 1)
				go func() { _, err := w.consumeConnection(run, c); done <- err }()
				synctest.Wait()

				if first == "heartbeat" {
					time.Sleep(heartbeat)
					synctest.Wait()
					require.ErrorIs(t, ctx.Err(), context.Canceled)
				}
				c.recordSettlement(workItemUnsettled)
				c.finishWorkItem(run)
				close(returnRead)
				synctest.Wait()
				if first == "heartbeat" {
					select {
					case err := <-done:
						require.ErrorIs(t, err, errSilentDisconnect)
					default:
						t.Fatal("a late settlement failure delayed an already canceled stream")
					}
				} else {
					time.Sleep(2 * heartbeat)
					synctest.Wait()
					require.NoError(t, ctx.Err(), "heartbeat expiry must not release the slow handler's lease")
					finishSlow()
					require.ErrorIs(t, <-done, errSettlementRecovery)
				}
			})
		})
	}
}

func TestWorkerSettlementDeadlineStartsWithFirstRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newRunLoopTestRun()
		defer run.cancelIntake()
		defer run.cancelProcessing()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c := &grpcWorkerConnection{cancelStream: cancel, recoveryRequested: make(chan struct{}), recoveryDrained: make(chan struct{})}
		w := newFakeWorker(t, nil)
		for range 3 {
			require.True(t, c.registerWorkItem(run))
		}
		c.recordSettlement(workItemUnsettled)
		c.finishWorkItem(run)
		// The recovery watcher observes the signal late. Neither that nor a
		// second failed handler should give the remaining handler a new budget.
		time.Sleep(settlementDrainTimeout / 2)
		c.recordSettlement(workItemUnsettled)
		c.finishWorkItem(run)
		defer c.finishWorkItem(run)
		done := make(chan error, 1)
		go func() { _, err := w.consumeConnection(run, c); done <- err }()
		synctest.Wait()
		time.Sleep(settlementDrainTimeout/2 - time.Millisecond)
		require.NoError(t, ctx.Err())
		time.Sleep(time.Millisecond)
		synctest.Wait()
		require.ErrorIs(t, ctx.Err(), context.Canceled, "the original deadline must release the intake stream")
		require.ErrorIs(t, <-done, errSettlementRecovery)
	})
}

func TestWorkerHeartbeatBeforeBufferedDeliveryKeepsItsDisconnectCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newRunLoopTestRun()
		defer run.cancelIntake()
		defer run.cancelProcessing()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream := &racingStream{ctx: ctx, item: completionTestActivity("buffered").item}
		c := &grpcWorkerConnection{stream: stream, cancelStream: cancel, recoveryRequested: make(chan struct{}), recoveryDrained: make(chan struct{})}
		w := newFakeWorker(t, nil, WithWorkerSilentDisconnectTimeout(time.Second))
		item, err := w.receiveWorkItem(run, c)
		require.NoError(t, err)
		require.Same(t, stream.item, item)
		c.recordSettlement(workItemUnsettled)
		c.finishWorkItem(run)
		_, err = w.receiveWorkItem(run, c)
		require.ErrorIs(t, err, errSilentDisconnect)
		require.False(t, c.recovering())
	})
}

func TestWorkerDoesNotRecoverWithoutOptIn(t *testing.T) {
	for _, tt := range []struct {
		name        string
		opts        []TaskHubGrpcWorkerOption
		abandonCode codes.Code
	}{
		{name: "generic worker default", abandonCode: codes.Unavailable},
		{name: "opted out abandonment NotFound", opts: []TaskHubGrpcWorkerOption{WithWorkerReconnectOnUnconfirmedAbandonment(false)}, abandonCode: codes.NotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w, opened := settlementWorker(t, tt.opts...)
				require.NoError(t, w.Start(context.Background()))
				c := awaitCompletionTest(t, opened)
				c.activityAbandonErr = status.Error(tt.abandonCode, "abandon")
				c.stream.results <- completionTestActivity("failed")
				synctest.Wait()
				require.Equal(t, 1, c.activityAbandons)
				require.NoError(t, c.stream.ctx.Err())
				c.activityCompletionErr = nil
				c.stream.results <- completionTestActivity("next")
				synctest.Wait()
				require.Len(t, c.activityCompletions, 2)
				require.Equal(t, "next", c.activityCompletions[1].CompletionToken)
				require.Empty(t, opened)
			})
		})
	}
}

func TestWorkerSettlementRecoveryDrainsOnlyFailingGeneration(t *testing.T) {
	for _, mode := range []string{"drained", "deadline", "graceful shutdown"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w, opened := settlementWorker(t, WithWorkerReconnectOnUnconfirmedAbandonment(true),
					WithMaxConcurrentActivityWorkItems(3), withRecordedWaits(&recordedWaits{}))
				releaseSlow, releaseFailures := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(releaseSlow) })
				defer release()
				w.executor = &recordingExecutor{executeActivity: func(ctx context.Context, id api.InstanceID, _ *protos.HistoryEvent) (*protos.HistoryEvent, error) {
					switch id {
					case "slow":
						<-releaseSlow
						if ctx.Err() != nil {
							t.Error("reconnect canceled an in-flight handler")
						}
					case "failure1", "failure2":
						<-releaseFailures
					default:
						t.Errorf("dispatched %q during drain", id)
					}
					return nil, nil
				}}
				require.NoError(t, w.Start(context.Background()))
				c := awaitCompletionTest(t, opened)
				for _, token := range []string{"slow", "failure1", "failure2"} {
					c.stream.results <- completionTestActivity(token)
				}
				if mode == "deadline" {
					c.stream.results <- completionTestActivity("waiting-for-slot")
				}
				synctest.Wait()
				close(releaseFailures)
				synctest.Wait()
				require.Equal(t, 2, c.activityAbandons)
				require.NoError(t, c.stream.ctx.Err(), "both failures must leave the slow handler's lease intact")
				require.Empty(t, opened)

				if mode == "graceful shutdown" {
					stopped := make(chan error, 1)
					go func() { stopped <- w.Shutdown(context.Background()) }()
					synctest.Wait()
					time.Sleep(2 * settlementDrainTimeout)
					require.NoError(t, c.stream.ctx.Err(), "shutdown must retain the slow handler's lease")
					c.activityCompletionErr = nil
					release()
					require.NoError(t, awaitCompletionTest(t, stopped))
					require.Empty(t, opened)
					return
				}
				if mode == "deadline" {
					time.Sleep(settlementDrainTimeout - time.Millisecond)
					require.NoError(t, c.stream.ctx.Err())
					time.Sleep(time.Millisecond)
				} else {
					// The outstanding Recv returns after admission closed. Do
					// not execute it or interrupt the slow handler's lease.
					c.stream.results <- completionTestActivity("racing-receive")
					synctest.Wait()
					require.NoError(t, c.stream.ctx.Err())
					c.activityCompletionErr = nil
					release()
				}
				next := awaitCompletionTest(t, opened)
				require.ErrorIs(t, c.stream.ctx.Err(), context.Canceled)
				release() // A late failure on the old generation must not close the new one.
				synctest.Wait()
				require.NoError(t, next.stream.ctx.Err())
				require.Empty(t, opened)
			})
		})
	}
}

func (c cancelOnIntakeCheckContext) Err() error {
	c.cancel()
	return c.Context.Err()
}

func TestWorkerCanceledDispatchWaitsForAbandonment(t *testing.T) {
	for _, phase := range []string{"waiting for slot", "slot reserved"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				worker := newFakeWorker(t, &fakeSchedulerClient{})
				run := newRunLoopTestRun()
				defer run.cancelIntake()
				defer run.cancelProcessing()
				connection := &grpcWorkerConnection{}
				require.True(t, connection.registerWorkItem(run))
				slots := make(chan struct{}, 1)
				if phase == "waiting for slot" {
					slots <- struct{}{}
				} else {
					// Cancel at the post-admission check, after the only
					// ready select case has reserved the free slot.
					run.intakeCtx = cancelOnIntakeCheckContext{run.intakeCtx, run.cancelIntake}
				}
				started, release := make(chan struct{}), make(chan struct{})
				var releaseOnce sync.Once
				t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
				dispatchDone := make(chan error, 1)
				go func() {
					dispatchDone <- worker.dispatch(run, connection, slots, nil,
						func(context.Context) {
							close(started)
							<-release
						},
						func(context.Context) workItemSettlement {
							t.Error("work was executed after logical intake stop")
							return workItemUnsettled
						})
				}()
				synctest.Wait()
				if phase == "waiting for slot" {
					run.cancelIntake()
				}
				awaitCompletionTest(t, started)

				runDrained, connectionDrained := make(chan struct{}), make(chan struct{})
				go func() {
					run.pending.Wait()
					close(runDrained)
				}()
				go func() {
					connection.waitForWorkItems()
					close(connectionDrained)
				}()
				synctest.Wait()
				for _, drained := range []<-chan struct{}{runDrained, connectionDrained} {
					select {
					case <-drained:
						t.Error("drain finished before the abandonment returned")
					default:
					}
				}

				releaseOnce.Do(func() { close(release) })
				require.ErrorIs(t, awaitCompletionTest(t, dispatchDone), context.Canceled)
				awaitCompletionTest(t, runDrained)
				awaitCompletionTest(t, connectionDrained)
				if phase == "waiting for slot" {
					<-slots
				}
				require.Empty(t, slots)
			})
		})
	}
}

func TestWorkerGracefulStopRacingBufferedReceive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for range 300 {
			client := &leaseAwareSchedulerClient{fakeSchedulerClient: &fakeSchedulerClient{stream: newFakeWorkItemStream(1)}}
			worker := newFakeWorker(t, client.fakeSchedulerClient)
			worker.clientFactory = func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
				return client, nil, nil
			}
			started, release := make(chan struct{}), make(chan struct{})
			worker.executor = &recordingExecutor{
				executeActivity: func(context.Context, api.InstanceID, *protos.HistoryEvent) (*protos.HistoryEvent, error) {
					close(started)
					<-release
					return &protos.HistoryEvent{EventType: &protos.HistoryEvent_TaskCompleted{
						TaskCompleted: &protos.TaskCompletedEvent{},
					}}, nil
				},
			}
			ctx, cancel := context.WithCancel(context.Background())
			require.NoError(t, worker.Start(ctx))
			client.stream.results <- completionTestActivity("accepted")
			awaitCompletionTest(t, started)
			cancel()
			synctest.Wait()
			// Deliver a final buffered item as the previously accepted work
			// drains the count to zero and wakes the stop watcher.
			close(release)
			client.stream.results <- completionTestActivity("raced-intake-stop")
			synctest.Wait()
			require.NoError(t, worker.Shutdown(context.Background()))
			require.False(t, worker.Running())
			client.mu.Lock()
			completed, abandoned := len(client.activityCompletions), client.activityAbandons
			client.mu.Unlock()
			require.Equal(t, 1, completed)
			require.LessOrEqual(t, abandoned, 1)
			require.Zero(t, client.expired.Load(), "no acknowledgement may use a lease released by shutdown")
		}
	})
}

func TestWorkerReceiveHandoffPreservesLeaseUntilAbandoned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &leaseAwareSchedulerClient{
			fakeSchedulerClient: &fakeSchedulerClient{stream: newFakeWorkItemStream(1)},
			abandonStarted:      make(chan struct{}),
			releaseAbandon:      make(chan struct{}),
		}
		run := newRunLoopTestRun()
		defer run.cancelIntake()
		defer run.cancelProcessing()
		streamCtx, cancelStream := context.WithCancel(context.Background())
		defer cancelStream()
		client.stream.ctx = streamCtx
		connection := &grpcWorkerConnection{client: client, stream: client.stream, cancelStream: cancelStream}
		worker := newFakeWorker(t, client.fakeSchedulerClient)
		var releaseOnce sync.Once
		dispatched := false
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(client.releaseAbandon) })
			if !dispatched {
				connection.pendingMu.Lock()
				registered := connection.pendingWorkItems > 0
				connection.pendingMu.Unlock()
				if registered {
					connection.finishWorkItem(run)
				}
			}
		})
		client.stream.results <- completionTestActivity("receive-handoff")
		item, err := worker.receiveWorkItem(run, connection)
		require.NoError(t, err)

		// Pause after successful receipt, before entering dispatch at all.
		run.cancelIntake()
		stopped := make(chan struct{})
		go func() {
			connection.stopIntake()
			close(stopped)
		}()
		synctest.Wait()
		require.NoError(t, streamCtx.Err(), "receipt must already be registered before dispatch")

		dispatchDone := make(chan error, 1)
		dispatched = true
		go func() {
			dispatchDone <- worker.dispatchActivity(run, connection, item.GetCompletionToken(), item.GetActivityRequest())
		}()
		awaitCompletionTest(t, client.abandonStarted)
		synctest.Wait()
		require.NoError(t, streamCtx.Err(), "the abandonment must retain the received item's lease")
		releaseOnce.Do(func() { close(client.releaseAbandon) })
		require.ErrorIs(t, awaitCompletionTest(t, dispatchDone), context.Canceled)
		awaitCompletionTest(t, stopped)
		run.pending.Wait()
		require.EqualValues(t, 1, client.abandoned.Load())
		require.Zero(t, client.expired.Load())
	})
}

func TestWorkerStoppedIntakeRejectsUnregisteredDelivery(t *testing.T) {
	run := newRunLoopTestRun()
	defer run.cancelIntake()
	defer run.cancelProcessing()
	streamCtx, cancelStream := context.WithCancel(context.Background())
	defer cancelStream()
	stream := &racingStream{ctx: streamCtx, item: completionTestActivity("late-delivery").item}
	client := &fakeSchedulerClient{}
	connection := &grpcWorkerConnection{client: client, stream: stream, cancelStream: cancelStream}
	worker := newFakeWorker(t, client)
	run.cancelIntake()
	connection.stopIntake()

	// Recv returns buffered work even though cancellation already released its lease.
	item, err := worker.receiveWorkItem(run, connection)
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Nil(t, item)
	connection.waitForWorkItems()
	run.pending.Wait()
	require.Empty(t, client.activityCompletions)
	require.Zero(t, client.activityAbandons)
}

func TestWorkerGracefulStopKeepsRejectedItemLeaseUntilAbandoned(t *testing.T) {
	const shutdownDeadline = time.Second
	for _, stop := range []string{"shutdown", "run context", "shutdown deadline"} {
		t.Run(stop, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := &leaseAwareSchedulerClient{
					fakeSchedulerClient: &fakeSchedulerClient{stream: newFakeWorkItemStream(0)},
					abandonStarted:      make(chan struct{}),
					releaseAbandon:      make(chan struct{}),
				}
				// Only the shutdown deadline should cancel the blocked abandonment.
				worker := newFakeWorker(t, client.fakeSchedulerClient,
					WithMaxConcurrentActivityWorkItems(1),
					WithWorkerRPCTimeout(2*shutdownDeadline))
				closer := &countingCloser{}
				worker.clientFactory = func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
					return client, closer, nil
				}
				executionStarted, releaseExecution := make(chan struct{}), make(chan struct{})
				worker.executor = &recordingExecutor{
					executeActivity: func(context.Context, api.InstanceID, *protos.HistoryEvent) (*protos.HistoryEvent, error) {
						close(executionStarted)
						<-releaseExecution
						return &protos.HistoryEvent{EventType: &protos.HistoryEvent_TaskCompleted{
							TaskCompleted: &protos.TaskCompletedEvent{},
						}}, nil
					},
				}
				ctx, cancel := context.WithCancel(context.Background())
				var executionOnce, abandonOnce sync.Once
				t.Cleanup(func() {
					executionOnce.Do(func() { close(releaseExecution) })
					abandonOnce.Do(func() { close(client.releaseAbandon) })
					cancel()
					shutdownCtx, stopShutdown := context.WithTimeout(context.Background(), 5*time.Second)
					defer stopShutdown()
					require.NoError(t, worker.Shutdown(shutdownCtx))
					require.NoError(t, worker.Wait(shutdownCtx))
				})
				require.NoError(t, worker.Start(ctx))
				client.stream.results <- completionTestActivity("accepted")
				awaitCompletionTest(t, executionStarted)
				client.stream.results <- completionTestActivity("rejected")
				synctest.Wait()

				stopped := make(chan error, 1)
				if stop == "run context" {
					cancel()
					go func() { stopped <- worker.Wait(context.Background()) }()
				} else {
					go func() { stopped <- worker.Shutdown(context.Background()) }()
				}
				awaitCompletionTest(t, client.abandonStarted)
				executionOnce.Do(func() { close(releaseExecution) })
				synctest.Wait()
				require.EqualValues(t, 1, client.acknowledged.Load())
				require.NoError(t, client.stream.ctx.Err(), "the rejected item's lease must remain alive during abandonment")
				require.Zero(t, closer.closes.Load())
				require.True(t, worker.Running())

				if stop == "shutdown deadline" {
					shutdownCtx, stopShutdown := context.WithTimeout(context.Background(), shutdownDeadline)
					defer stopShutdown()
					require.ErrorIs(t, worker.Shutdown(shutdownCtx), context.DeadlineExceeded)
				} else {
					abandonOnce.Do(func() { close(client.releaseAbandon) })
				}
				require.NoError(t, awaitCompletionTest(t, stopped))
				require.EqualValues(t, 1, closer.closes.Load())
				require.Zero(t, client.expired.Load())
				if stop == "shutdown deadline" {
					require.Zero(t, client.abandoned.Load())
				} else {
					require.EqualValues(t, 1, client.abandoned.Load())
				}
			})
		})
	}
}

func TestWorkerGracefulDrainKeepsPendingAcknowledgementAndSilentIntakeAlive(t *testing.T) {
	client := &leaseAwareSchedulerClient{
		fakeSchedulerClient: &fakeSchedulerClient{stream: newFakeWorkItemStream(1)},
		ackStarted:          make(chan struct{}),
		releaseAck:          make(chan struct{}),
	}
	worker := newFakeWorker(t, client.fakeSchedulerClient,
		WithMaxConcurrentActivityWorkItems(1),
		WithWorkerSilentDisconnectTimeout(100*time.Millisecond))
	worker.clientFactory = func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
		return client, nil, nil
	}
	worker.executor = &recordingExecutor{
		executeActivity: func(context.Context, api.InstanceID, *protos.HistoryEvent) (*protos.HistoryEvent, error) {
			return &protos.HistoryEvent{EventType: &protos.HistoryEvent_TaskCompleted{
				TaskCompleted: &protos.TaskCompletedEvent{},
			}}, nil
		},
	}
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(client.releaseAck) })
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, worker.Shutdown(ctx))
		require.NoError(t, worker.Wait(ctx))
	})
	require.NoError(t, worker.Start(context.Background()))
	client.stream.results <- completionTestActivity("pending-ack")
	awaitCompletionTest(t, client.ackStarted)
	worker.mu.Lock()
	run := worker.run
	worker.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- worker.Shutdown(context.Background()) }()
	awaitCompletionTest(t, run.intakeCtx.Done())
	select {
	case <-client.stream.ctx.Done():
		t.Fatal("silence timeout released the lease while its acknowledgement was pending")
	case <-time.After(2 * worker.options.silentDisconnectTimeout):
	}
	releaseOnce.Do(func() { close(client.releaseAck) })
	require.NoError(t, awaitCompletionTest(t, done))
	require.EqualValues(t, 1, client.acknowledged.Load())
	require.Zero(t, client.expired.Load())
}

func TestWorkerStoppedDispatchDoesNotExecuteEvenWithFreeSlot(t *testing.T) {
	worker := newFakeWorker(t, &fakeSchedulerClient{})
	for range 100 {
		run := newRunLoopTestRun()
		run.cancelIntake()
		connection := &grpcWorkerConnection{}
		require.True(t, connection.registerWorkItem(run))
		var abandoned bool
		err := worker.dispatch(run, connection, run.activitySlots, nil,
			func(context.Context) { abandoned = true },
			func(context.Context) workItemSettlement {
				t.Error("work was executed after logical intake stop")
				return workItemUnsettled
			})
		require.ErrorIs(t, err, context.Canceled)
		require.True(t, abandoned)
		require.Empty(t, run.activitySlots)
		run.pending.Wait()
		run.cancelProcessing()
	}
}

func TestWorkerSaturatedKindDoesNotBlockOtherKinds(t *testing.T) {
	stream := newFakeWorkItemStream(3)
	client := &fakeSchedulerClient{stream: stream}
	worker := newFakeWorker(t, client, WithMaxConcurrentActivityWorkItems(1))
	started := make(chan string, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	worker.executor = &recordingExecutor{
		executeOrchestrator: func(context.Context, api.InstanceID, []*protos.HistoryEvent, []*protos.HistoryEvent) (*task.ExecutionResults, error) {
			return &task.ExecutionResults{Response: &protos.OrchestratorResponse{}}, nil
		},
		executeActivity: func(ctx context.Context, id api.InstanceID, _ *protos.HistoryEvent) (*protos.HistoryEvent, error) {
			started <- string(id)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &protos.HistoryEvent{EventType: &protos.HistoryEvent_TaskCompleted{
				TaskCompleted: &protos.TaskCompletedEvent{},
			}}, nil
		},
	}
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, worker.Shutdown(ctx))
	})
	require.NoError(t, worker.Start(context.Background()))

	// The backend delivers a second activity while the only activity slot is
	// busy, followed by an orchestration.
	stream.results <- completionTestActivity("first")
	require.Equal(t, "first", awaitCompletionTest(t, started))
	stream.results <- completionTestActivity("parked")
	stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
		CompletionToken: "orchestration",
		Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
			InstanceId: "orchestration",
		}},
	}}
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.orchestrationCompletions) == 1
	}, 5*time.Second, time.Millisecond, "orchestration must not wait behind a saturated activity slot")
	select {
	case id := <-started:
		t.Fatalf("parked activity %q ran beyond the activity limit", id)
	default:
	}

	releaseOnce.Do(func() { close(release) })
	require.Equal(t, "parked", awaitCompletionTest(t, started))
	require.Eventually(t, func() bool {
		client.mu.Lock()
		defer client.mu.Unlock()
		return len(client.activityCompletions) == 2
	}, 5*time.Second, time.Millisecond)
}

// blockingActivities is an activity executor whose handlers each block until
// released by instance ID or until their context is canceled.
type blockingActivities struct {
	started  chan string
	mu       sync.Mutex
	releases map[string]chan struct{}
	closed   bool
}

func newBlockingActivities(t *testing.T) *blockingActivities {
	b := &blockingActivities{started: make(chan string, 16), releases: map[string]chan struct{}{}}
	t.Cleanup(b.releaseAll)
	return b
}

func (b *blockingActivities) gate(id string) chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	gate, ok := b.releases[id]
	if !ok {
		gate = make(chan struct{})
		if b.closed {
			close(gate)
		}
		b.releases[id] = gate
	}
	return gate
}

func (b *blockingActivities) release(id string) {
	gate := b.gate(id)
	b.mu.Lock()
	defer b.mu.Unlock()
	select {
	case <-gate:
	default:
		close(gate)
	}
}

func (b *blockingActivities) releaseAll() {
	b.mu.Lock()
	b.closed = true
	ids := make([]string, 0, len(b.releases))
	for id := range b.releases {
		ids = append(ids, id)
	}
	b.mu.Unlock()
	for _, id := range ids {
		b.release(id)
	}
}

func (b *blockingActivities) execute(ctx context.Context, id api.InstanceID, _ *protos.HistoryEvent) (*protos.HistoryEvent, error) {
	b.started <- string(id)
	select {
	case <-b.gate(string(id)):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &protos.HistoryEvent{EventType: &protos.HistoryEvent_TaskCompleted{
		TaskCompleted: &protos.TaskCompletedEvent{},
	}}, nil
}

func startBlockingActivityWorker(t *testing.T, client *fakeSchedulerClient) (*TaskHubGrpcWorker, *blockingActivities) {
	t.Helper()
	worker := newFakeWorker(t, client, WithMaxConcurrentActivityWorkItems(1))
	activities := newBlockingActivities(t)
	worker.executor = &recordingExecutor{
		executeOrchestrator: func(context.Context, api.InstanceID, []*protos.HistoryEvent, []*protos.HistoryEvent) (*task.ExecutionResults, error) {
			return &task.ExecutionResults{Response: &protos.OrchestratorResponse{}}, nil
		},
		executeActivity: activities.execute,
	}
	require.NoError(t, worker.Start(context.Background()))
	t.Cleanup(func() {
		activities.releaseAll()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, worker.Shutdown(ctx))
	})
	return worker, activities
}

// requireNoActivityStart must run inside a synctest bubble: it waits until
// every worker goroutine is blocked before checking.
func requireNoActivityStart(t *testing.T, activities *blockingActivities, why string) {
	t.Helper()
	synctest.Wait()
	select {
	case id := <-activities.started:
		t.Fatalf("activity %q started: %s", id, why)
	default:
	}
}

func TestWorkerShutdownAbandonsParkedWorkItem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := newFakeWorkItemStream(2)
		client := &fakeSchedulerClient{stream: stream}
		worker, activities := startBlockingActivityWorker(t, client)
		stream.results <- completionTestActivity("first")
		require.Equal(t, "first", awaitCompletionTest(t, activities.started))
		stream.results <- completionTestActivity("parked")
		// The parked item's goroutine is blocked on the slot and the receive
		// loop is back in Recv.
		synctest.Wait()
		require.Empty(t, stream.results)

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutdownDone := make(chan error, 1)
		go func() { shutdownDone <- worker.Shutdown(shutdownCtx) }()
		synctest.Wait()
		client.mu.Lock()
		abandons := client.activityAbandons
		client.mu.Unlock()
		require.Equal(t, 1, abandons, "a parked work item must be abandoned when intake stops")
		activities.release("first")
		require.NoError(t, awaitCompletionTest(t, shutdownDone))
		requireNoActivityStart(t, activities, "parked work ran after intake stopped")
		client.mu.Lock()
		defer client.mu.Unlock()
		require.Len(t, client.activityCompletions, 1)
	})
}

func TestWorkerRetiredConnectionDoesNotRunParkedWorkItem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := newFakeWorkItemStream(3)
		client := &fakeSchedulerClient{stream: stream}
		_, activities := startBlockingActivityWorker(t, client)
		stream.results <- completionTestActivity("first")
		require.Equal(t, "first", awaitCompletionTest(t, activities.started))
		stream.results <- completionTestActivity("parked")
		synctest.Wait()
		// The stream ends while one activity runs and the other is parked. The
		// backend releases the parked delivery's lease and will redeliver it.
		stream.results <- fakeWorkItemResult{err: io.EOF}
		// Retirement completes, and the parked item gives up its parking place,
		// while the first activity still holds the only slot.
		synctest.Wait()
		require.Empty(t, stream.results)

		activities.release("first")
		synctest.Wait()
		client.mu.Lock()
		completions := len(client.activityCompletions)
		client.mu.Unlock()
		require.Equal(t, 1, completions)
		requireNoActivityStart(t, activities, "parked work from a retired stream must not run")
		client.mu.Lock()
		defer client.mu.Unlock()
		require.Zero(t, client.activityAbandons, "the retired stream's lease is already released")
	})
}

// heldCancellationStream models a transport that is slow to report its own
// cancellation: after the stream context ends, Recv returns only once hold is
// closed.
type heldCancellationStream struct {
	*fakeWorkItemsStream
	hold chan struct{}
}

func (s *heldCancellationStream) Recv() (*protos.WorkItem, error) {
	select {
	case result := <-s.results:
		return result.item, result.err
	case <-s.ctx.Done():
		<-s.hold
		return nil, s.ctx.Err()
	}
}

func TestWorkerSilenceTimeoutFencesParkedWorkItemBeforeRecvReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := newFakeWorkItemStream(2)
		fake := &fakeSchedulerClient{stream: stream}
		held := &heldCancellationStream{fakeWorkItemsStream: stream, hold: make(chan struct{})}
		client := &openingSchedulerClient{
			fakeSchedulerClient: fake,
			open: func(ctx context.Context) (protos.TaskHubSidecarService_GetWorkItemsClient, error) {
				fake.mu.Lock()
				stream.ctx = ctx
				fake.mu.Unlock()
				return held, nil
			},
		}
		worker := newFakeWorker(t, fake, WithMaxConcurrentActivityWorkItems(1))
		worker.clientFactory = func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
			return client, nil, nil
		}
		activities := newBlockingActivities(t)
		worker.executor = &recordingExecutor{executeActivity: activities.execute}
		require.NoError(t, worker.Start(context.Background()))
		t.Cleanup(func() {
			activities.releaseAll()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, worker.Shutdown(ctx))
		})
		var holdOnce sync.Once
		releaseHold := func() { holdOnce.Do(func() { close(held.hold) }) }
		t.Cleanup(releaseHold)

		stream.results <- completionTestActivity("first")
		require.Equal(t, "first", awaitCompletionTest(t, activities.started))
		stream.results <- completionTestActivity("parked")
		synctest.Wait()
		require.Empty(t, stream.results)

		// The silence timeout cancels the stream, releasing the parked
		// delivery's lease, but Recv has not reported the cancellation yet.
		time.Sleep(2 * worker.options.silentDisconnectTimeout)
		synctest.Wait()
		require.Error(t, stream.ctx.Err())

		activities.release("first")
		requireNoActivityStart(t, activities, "parked work ran after the silence timeout released its lease")
		releaseHold()
		requireNoActivityStart(t, activities, "parked work ran after the silence timeout released its lease")
	})
}

func TestWorkerOverflowDispatchUsesFreedParking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := newFakeWorkItemStream(4)
		client := &fakeSchedulerClient{stream: stream}
		_, activities := startBlockingActivityWorker(t, client)
		stream.results <- completionTestActivity("a1")
		require.Equal(t, "a1", awaitCompletionTest(t, activities.started))
		stream.results <- completionTestActivity("a2") // parked
		// a2's parking goroutine blocks on the slot before a3 queues behind it.
		synctest.Wait()
		stream.results <- completionTestActivity("a3") // waits in the receive loop
		synctest.Wait()
		require.Empty(t, stream.results)

		// a2 takes the freed slot and keeps it, which frees its parking place.
		activities.release("a1")
		require.Equal(t, "a2", awaitCompletionTest(t, activities.started))
		stream.results <- fakeWorkItemResult{item: &protos.WorkItem{
			CompletionToken: "orchestration",
			Request: &protos.WorkItem_OrchestratorRequest{OrchestratorRequest: &protos.OrchestratorRequest{
				InstanceId: "orchestration",
			}},
		}}
		synctest.Wait()
		client.mu.Lock()
		completions := len(client.orchestrationCompletions)
		client.mu.Unlock()
		require.Equal(t, 1, completions, "a3 must move to the freed parking place so intake keeps reading")
		requireNoActivityStart(t, activities, "a3 must wait for a slot")
	})
}

func TestWorkerGracefulDrainPreservesIntakeLeaseUntilAcknowledged(t *testing.T) {
	for _, stop := range []string{"shutdown", "run context"} {
		t.Run(stop, func(t *testing.T) {
			client := &leaseAwareSchedulerClient{fakeSchedulerClient: &fakeSchedulerClient{stream: newFakeWorkItemStream(1)}}
			worker := newFakeWorker(t, client.fakeSchedulerClient, WithMaxConcurrentActivityWorkItems(1))
			worker.clientFactory = func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
				return client, nil, nil
			}
			started, release := make(chan struct{}), make(chan struct{})
			var releaseOnce sync.Once
			worker.executor = &recordingExecutor{
				executeActivity: func(ctx context.Context, _ api.InstanceID, _ *protos.HistoryEvent) (*protos.HistoryEvent, error) {
					close(started)
					select {
					case <-release:
						return &protos.HistoryEvent{EventType: &protos.HistoryEvent_TaskCompleted{
							TaskCompleted: &protos.TaskCompletedEvent{},
						}}, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				},
			}
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(func() {
				releaseOnce.Do(func() { close(release) })
				cancel()
				shutdownCtx, stopShutdown := context.WithTimeout(context.Background(), 5*time.Second)
				defer stopShutdown()
				require.NoError(t, worker.Shutdown(shutdownCtx))
				require.NoError(t, worker.Wait(shutdownCtx))
			})
			require.NoError(t, worker.Start(ctx))
			client.stream.results <- completionTestActivity("drain")
			awaitCompletionTest(t, started)
			worker.mu.Lock()
			run := worker.run
			worker.mu.Unlock()
			if stop == "run context" {
				cancel()
			}
			shutdownDone := make(chan error, 1)
			go func() { shutdownDone <- worker.Shutdown(context.Background()) }()
			awaitCompletionTest(t, run.intakeCtx.Done())
			require.NoError(t, client.stream.ctx.Err(), "logical intake stop must not revoke an accepted work item's lease")
			releaseOnce.Do(func() { close(release) })
			require.NoError(t, awaitCompletionTest(t, shutdownDone))
			require.EqualValues(t, 1, client.acknowledged.Load())
			require.Zero(t, client.expired.Load())
		})
	}
}

// openingSchedulerClient lets a test control how GetWorkItems establishes its
// stream, such as blocking at a saturated HTTP/2 stream limit.
type openingSchedulerClient struct {
	*fakeSchedulerClient
	open func(context.Context) (protos.TaskHubSidecarService_GetWorkItemsClient, error)
}

func (c *openingSchedulerClient) GetWorkItems(
	ctx context.Context,
	_ *protos.GetWorkItemsRequest,
	_ ...grpc.CallOption,
) (protos.TaskHubSidecarService_GetWorkItemsClient, error) {
	return c.open(ctx)
}

func TestWorkerIntakeStopInterruptsStreamOpen(t *testing.T) {
	for _, stop := range []string{"shutdown", "run context"} {
		t.Run(stop, func(t *testing.T) {
			opening := make(chan struct{})
			client := &openingSchedulerClient{
				fakeSchedulerClient: &fakeSchedulerClient{stream: newFakeWorkItemStream(0)},
				open: func(ctx context.Context) (protos.TaskHubSidecarService_GetWorkItemsClient, error) {
					close(opening)
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				},
			}
			worker := newFakeWorker(t, client.fakeSchedulerClient)
			closer := &countingCloser{}
			worker.clientFactory = func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
				return client, closer, nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			startDone := make(chan error, 1)
			go func() { startDone <- worker.Start(ctx) }()
			awaitCompletionTest(t, opening)

			if stop == "run context" {
				cancel()
			} else {
				shutdownCtx, stopShutdown := context.WithTimeout(context.Background(), 5*time.Second)
				defer stopShutdown()
				_ = worker.Shutdown(shutdownCtx)
			}
			require.Error(t, awaitCompletionTest(t, startDone))
			require.False(t, worker.Running())
			require.EqualValues(t, 1, closer.closes.Load())
		})
	}
}

func TestWorkerIntakeStopRacingStreamOpenDoesNotEstablishCancelledStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var streamCtx context.Context
	client := &openingSchedulerClient{fakeSchedulerClient: &fakeSchedulerClient{stream: newFakeWorkItemStream(0)}}
	client.open = func(ctx context.Context) (protos.TaskHubSidecarService_GetWorkItemsClient, error) {
		streamCtx = ctx
		// The stop lands after the open succeeded but before connect returns.
		cancel()
		return client.stream, nil
	}
	worker := newFakeWorker(t, client.fakeSchedulerClient)
	closer := &countingCloser{}
	worker.clientFactory = func(context.Context) (protos.TaskHubSidecarServiceClient, io.Closer, error) {
		return client, closer, nil
	}

	require.Error(t, worker.Start(ctx))
	require.False(t, worker.Running())
	require.EqualValues(t, 1, closer.closes.Load())
	awaitCompletionTest(t, streamCtx.Done())
}

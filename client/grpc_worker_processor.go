package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/microsoft/durabletask-go/api"
	"github.com/microsoft/durabletask-go/internal/contextprop"
	"github.com/microsoft/durabletask-go/internal/dttrace"
	"github.com/microsoft/durabletask-go/internal/failure"
	"github.com/microsoft/durabletask-go/internal/helpers"
	"github.com/microsoft/durabletask-go/internal/largepayload"
	"github.com/microsoft/durabletask-go/internal/protos"
	"github.com/microsoft/durabletask-go/task"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type workItemSettlement int

const (
	workItemUnsettled workItemSettlement = iota
	workItemCompleted
	workItemAbandoned
	workItemOwnershipLost
)

func (w *TaskHubGrpcWorker) consumeConnection(run *grpcWorkerRun, connection *grpcWorkerConnection) (bool, error) {
	stopWatcher, watcherDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-run.intakeCtx.Done():
			connection.stopIntake()
			return
		case <-connection.recoveryRequested:
		case <-stopWatcher:
		}
		// The reader can notice the recovery request and exit before this
		// watcher runs. In either case keep the leases until the bounded drain.
		if connection.recovering() {
			w.logger.Warn("unconfirmed work item abandonment; draining the gRPC stream before reconnecting")
			select {
			case <-connection.recoveryDrained:
			case <-connection.retiredSignal():
				// The stream already ended and released every lease, so there
				// is nothing left to drain before reconnecting.
				return
			case <-run.intakeCtx.Done():
			case <-time.After(time.Until(connection.recoveryDeadline)):
				if run.intakeCtx.Err() == nil {
					w.logger.Warn("settlement drain timed out; outstanding work may be redelivered")
					connection.releaseLeases()
					return
				}
			}
			// Graceful shutdown takes precedence over reconnect. Keep leases
			// until the remaining handlers finish or shutdown cancels processing.
			connection.stopIntake()
		}
	}()
	defer func() {
		if run.intakeCtx.Err() != nil {
			connection.waitForWorkItems()
		}
		close(stopWatcher)
		<-watcherDone
	}()

	observedMessage := false
	for {
		if err := run.intakeCtx.Err(); err != nil {
			return observedMessage, err
		}
		if connection.recovering() {
			return observedMessage, errSettlementRecovery
		}
		workItem, err := w.receiveWorkItem(run, connection)
		if err != nil {
			if connection.recovering() && (isStreamCancellation(err) || errors.Is(err, errSilentDisconnect)) {
				return observedMessage, errSettlementRecovery
			}
			return observedMessage, err
		}
		observedMessage = true

		switch request := workItem.Request.(type) {
		case *protos.WorkItem_HealthPing:
			connection.finishWorkItem(run)
			continue
		case *protos.WorkItem_OrchestratorRequest:
			if err := w.dispatchOrchestration(run, connection, workItem.GetCompletionToken(), request.OrchestratorRequest); err != nil {
				return observedMessage, err
			}
		case *protos.WorkItem_ActivityRequest:
			if err := w.dispatchActivity(run, connection, workItem.GetCompletionToken(), request.ActivityRequest); err != nil {
				return observedMessage, err
			}
		case *protos.WorkItem_EntityRequest:
			if err := w.dispatchEntity(run, connection, workItem.GetCompletionToken(), func(ctx context.Context) workItemSettlement {
				w.logger.Error("legacy entity work items are not supported; the scheduler must send EntityRequestV2")
				return w.abandonEntity(ctx, connection.client, workItem.GetCompletionToken())
			}); err != nil {
				return observedMessage, err
			}
		case *protos.WorkItem_EntityRequestV2:
			if err := w.dispatchEntity(run, connection, workItem.GetCompletionToken(), func(ctx context.Context) workItemSettlement {
				return w.processEntityV2(ctx, connection.client, workItem.GetCompletionToken(), request.EntityRequestV2)
			}); err != nil {
				return observedMessage, err
			}
		default:
			w.logger.Warnf("received unknown work item type with completion token present=%t", workItem.GetCompletionToken() != "")
			connection.finishWorkItem(run)
		}
	}
}

func (w *TaskHubGrpcWorker) receiveWorkItem(run *grpcWorkerRun, connection *grpcWorkerConnection) (*protos.WorkItem, error) {
	cancelOnSilence := func() {
		connection.expireSilence(run.intakeCtx)
	}
	workItem, err := recvBeforeSilenceTimeout(connection.stream.Recv, cancelOnSilence, w.options.silentDisconnectTimeout)
	if err != nil {
		// A failed Recv ends the stream and its leases. Fence queued work now
		// rather than when the connection retires, so a slot freed meanwhile
		// cannot start an item the backend will redeliver.
		connection.releaseLeases()
		// A buffered delivery may have won the previous Recv even though its
		// timer canceled the stream. Preserve that cause on the next Recv.
		if isStreamCancellation(err) {
			connection.pendingMu.Lock()
			expired := connection.silenceExpired
			connection.pendingMu.Unlock()
			if expired {
				return nil, errSilentDisconnect
			}
		}
		return nil, err
	}
	if workItem == nil {
		return nil, status.Error(codes.Internal, "received a nil work item")
	}
	if !connection.registerWorkItem(run) {
		// Do not dispatch or abandon an unregistered delivery: disconnect
		// releases its lease along with any other unsettled deliveries.
		w.logger.Debug("work item delivery raced closed intake; disconnect releases its lease")
		return nil, status.Error(codes.Canceled, "worker intake closed before work item registration")
	}
	return workItem, nil
}

// recvBeforeSilenceTimeout receives one message from a server stream, canceling
// the stream and reporting errSilentDisconnect if nothing arrives before the
// configured silent disconnect timeout. A message that is delivered
// concurrently with the timeout is still returned rather than lost inside the
// receive: the stream is already canceled and the following receive reports
// the disconnect. Because the cancellation released that delivery's lease,
// admission releases it without running it, logs the release, and the backend
// redelivers it.
//
// A terminal error that races the timeout is only rewritten to
// errSilentDisconnect when it is the cancellation the timer itself induced.
// Any other status, such as Unauthenticated or PermissionDenied, is propagated
// rather than masked as a silent disconnect.
func recvBeforeSilenceTimeout[T any](recv func() (T, error), cancelStream context.CancelFunc, timeout time.Duration) (T, error) {
	timedOut := make(chan struct{})
	timer := time.AfterFunc(timeout, func() {
		cancelStream()
		close(timedOut)
	})
	message, err := recv()
	if timer.Stop() {
		return message, err
	}
	<-timedOut
	if err == nil {
		return message, nil
	}
	if !isStreamCancellation(err) {
		return message, err
	}
	var zero T
	return zero, errSilentDisconnect
}

// isStreamCancellation reports whether err is the context cancellation that
// canceling the stream produces, as opposed to a status the service returned on
// its own.
func isStreamCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled
}

func (w *TaskHubGrpcWorker) dispatchOrchestration(
	run *grpcWorkerRun,
	connection *grpcWorkerConnection,
	completionToken string,
	request *protos.OrchestratorRequest,
) error {
	return w.dispatch(run, connection, run.orchestrations,
		func(ctx context.Context) { w.abandonOrchestration(ctx, connection.client, completionToken) },
		func(ctx context.Context) workItemSettlement {
			return w.processOrchestration(ctx, connection.client, completionToken, request)
		},
	)
}

func (w *TaskHubGrpcWorker) dispatchActivity(
	run *grpcWorkerRun,
	connection *grpcWorkerConnection,
	completionToken string,
	request *protos.ActivityRequest,
) error {
	return w.dispatch(run, connection, run.activities,
		func(ctx context.Context) { w.abandonActivity(ctx, connection.client, completionToken) },
		func(ctx context.Context) workItemSettlement {
			return w.processActivity(ctx, connection.client, completionToken, request)
		},
	)
}

func (w *TaskHubGrpcWorker) dispatchEntity(
	run *grpcWorkerRun,
	connection *grpcWorkerConnection,
	completionToken string,
	process func(context.Context) workItemSettlement,
) error {
	return w.dispatch(
		run,
		connection,
		run.entities,
		func(ctx context.Context) { w.abandonEntity(ctx, connection.client, completionToken) },
		process,
	)
}

// workItemQueue admits one kind of work item. Each kind has its own
// concurrency slots and its own FIFO of received work items that wait for a
// slot, so a kind at its limit does not stop the receive loop from reading
// other kinds. One dispatcher goroutine per kind drains the FIFO in order.
type workItemQueue struct {
	slots chan struct{}
	limit int

	mu sync.Mutex
	// items holds the work items waiting for a slot, oldest first. Its storage
	// follows the items actually queued, not the concurrency limit.
	items []queuedWorkItem
	// waiting counts the queued items plus the one the dispatcher holds. Up to
	// limit may wait; the receive loop blocks while waiting is at the limit.
	// Only the receive loop increments it, so a zero means the dispatcher holds
	// nothing that a new delivery could overtake.
	waiting int
	closed  bool
	// itemAdded wakes the dispatcher and itemTaken wakes the receive loop. Each
	// has a single waiter, so one buffered signal cannot be lost.
	itemAdded       chan struct{}
	itemTaken       chan struct{}
	startDispatcher sync.Once
}

type queuedWorkItem struct {
	connection *grpcWorkerConnection
	abandon    func(context.Context)
	process    func(context.Context) workItemSettlement
}

func newWorkItemQueue(limit int) *workItemQueue {
	return &workItemQueue{
		slots:     make(chan struct{}, limit),
		limit:     limit,
		itemAdded: make(chan struct{}, 1),
		itemTaken: make(chan struct{}, 1),
	}
}

func notify(signal chan struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}

func (q *workItemQueue) idle() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.waiting == 0
}

func (q *workItemQueue) tryEnqueue(entry queuedWorkItem) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.waiting >= q.limit {
		return false
	}
	q.waiting++
	q.items = append(q.items, entry)
	notify(q.itemAdded)
	return true
}

// next returns the oldest queued work item, waiting for one if necessary. It
// reports false once the queue is closed and empty.
func (q *workItemQueue) next() (queuedWorkItem, bool) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			entry := q.items[0]
			q.items[0] = queuedWorkItem{}
			q.items = q.items[1:]
			if len(q.items) == 0 {
				q.items = nil
			}
			q.mu.Unlock()
			return entry, true
		}
		closed := q.closed
		q.mu.Unlock()
		if closed {
			return queuedWorkItem{}, false
		}
		<-q.itemAdded
	}
}

// taken records that the dispatcher has started or released the item it held.
func (q *workItemQueue) taken() {
	q.mu.Lock()
	q.waiting--
	q.mu.Unlock()
	notify(q.itemTaken)
}

func (q *workItemQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	notify(q.itemAdded)
}

// dispatch runs process in the background under the processing context, so a
// graceful drain can still complete in-flight work. When the kind has a free
// slot and nothing queued, the work item starts at once. Otherwise it joins the
// kind's FIFO, and the receive loop blocks only while that FIFO is full. If
// intake is canceled before a slot is free, the work item is abandoned instead.
// The receive path registers work before exposing it to dispatch.
func (w *TaskHubGrpcWorker) dispatch(
	run *grpcWorkerRun,
	connection *grpcWorkerConnection,
	queue *workItemQueue,
	abandon func(context.Context),
	process func(context.Context) workItemSettlement,
) error {
	if queue.idle() {
		select {
		case queue.slots <- struct{}{}:
			return w.startWorkItem(run, connection, queue.slots, abandon, process)
		default:
		}
	}

	queue.startDispatcher.Do(func() {
		run.dispatchers.Add(1)
		go func() {
			defer run.dispatchers.Done()
			w.runDispatcher(run, queue)
		}()
	})
	entry := queuedWorkItem{connection: connection, abandon: abandon, process: process}
	// When the backend delivers more of this kind than the worker can hold,
	// block intake until the dispatcher takes an item or intake stops.
	for !queue.tryEnqueue(entry) {
		select {
		case <-queue.itemTaken:
		case <-connection.recoveryRequested:
			connection.finishWorkItem(run)
			return errSettlementRecovery
		case <-run.intakeCtx.Done():
			if connection.isRetired() {
				// The stream already released this delivery's lease, so there
				// is nothing to abandon; the backend redelivers it.
				w.releaseRetiredWorkItem(run, connection)
				return run.intakeCtx.Err()
			}
			defer connection.finishWorkItem(run)
			abandon(run.processingCtx)
			return run.intakeCtx.Err()
		}
	}
	return nil
}

// startWorkItem runs a work item that the receive loop admitted to a free slot.
// The checks cover retirement, cancellation and recovery racing the free slot,
// in the same order as admitQueuedWorkItem, so a delivery is gated the same way
// whether or not it had to queue.
func (w *TaskHubGrpcWorker) startWorkItem(
	run *grpcWorkerRun,
	connection *grpcWorkerConnection,
	slots chan struct{},
	abandon func(context.Context),
	process func(context.Context) workItemSettlement,
) error {
	if connection.isRetired() {
		// A delivery that raced the silence timeout arrives on a stream whose
		// leases are already released; the backend redelivers it.
		<-slots
		w.releaseRetiredWorkItem(run, connection)
		return nil
	}
	if err := run.intakeCtx.Err(); err != nil {
		<-slots
		defer connection.finishWorkItem(run)
		abandon(run.processingCtx)
		return err
	}
	if connection.recovering() {
		<-slots
		connection.finishWorkItem(run)
		return errSettlementRecovery
	}
	runWorkItem(run, connection, slots, process)
	return nil
}

func runWorkItem(
	run *grpcWorkerRun,
	connection *grpcWorkerConnection,
	slots chan struct{},
	process func(context.Context) workItemSettlement,
) {
	go func() {
		defer func() {
			<-slots
			connection.finishWorkItem(run)
		}()
		connection.recordSettlement(process(run.processingCtx))
	}()
}

// runDispatcher admits one kind's queued work items in delivery order. It exits
// once the receive loop has stopped for good and closed the queue, after
// handling every entry still in it.
func (w *TaskHubGrpcWorker) runDispatcher(run *grpcWorkerRun, queue *workItemQueue) {
	for {
		entry, ok := queue.next()
		if !ok {
			return
		}
		w.admitQueuedWorkItem(run, queue.slots, entry)
		queue.taken()
	}
}

// closeWorkItemQueues stops the dispatchers. Call it only after the receive
// loop, the only sender, has returned.
func (run *grpcWorkerRun) closeWorkItemQueues() {
	for _, queue := range []*workItemQueue{run.orchestrations, run.activities, run.entities} {
		if queue != nil {
			queue.close()
		}
	}
}

// admitQueuedWorkItem waits for a slot for a queued work item. If its stream
// releases its leases first, the backend redelivers the item, so it is released
// without running or abandoning it.
func (w *TaskHubGrpcWorker) admitQueuedWorkItem(run *grpcWorkerRun, slots chan struct{}, entry queuedWorkItem) {
	connection := entry.connection
	select {
	case slots <- struct{}{}:
	default:
		select {
		case slots <- struct{}{}:
		case <-connection.retiredSignal():
			w.releaseRetiredWorkItem(run, connection)
			return
		case <-connection.recoveryRequested:
			connection.finishWorkItem(run)
			return
		case <-run.intakeCtx.Done():
			w.abandonQueuedWorkItem(run, entry)
			return
		}
	}

	switch {
	case connection.isRetired():
		<-slots
		w.releaseRetiredWorkItem(run, connection)
	case run.intakeCtx.Err() != nil:
		<-slots
		w.abandonQueuedWorkItem(run, entry)
	case connection.recovering():
		<-slots
		connection.finishWorkItem(run)
	default:
		runWorkItem(run, connection, slots, entry.process)
	}
}

func (w *TaskHubGrpcWorker) releaseRetiredWorkItem(run *grpcWorkerRun, connection *grpcWorkerConnection) {
	w.logger.Debug("queued work item released without running because its stream's leases ended; the backend redelivers it")
	connection.finishWorkItem(run)
}

// abandonQueuedWorkItem abandons in the background so the dispatcher can reach
// the rest of the queue. The registration keeps the stream open until it ends.
// A retired stream has already released the lease, so there is nothing to
// abandon.
func (w *TaskHubGrpcWorker) abandonQueuedWorkItem(run *grpcWorkerRun, entry queuedWorkItem) {
	if entry.connection.isRetired() {
		w.releaseRetiredWorkItem(run, entry.connection)
		return
	}
	go func() {
		defer entry.connection.finishWorkItem(run)
		entry.abandon(run.processingCtx)
	}()
}

// workItemPrechecker is implemented by executors that can reject a work item
// for its version or registration before the worker reads its payloads, so that
// a payload this worker can't read doesn't fail work meant for another worker.
type workItemPrechecker interface {
	PrecheckOrchestrator(pastEvents, newEvents []*protos.HistoryEvent, entityParameters *protos.OrchestratorEntityParameters) error
	PrecheckActivity(name, version string) error
}

func rejectionDelay(err error, fallback time.Duration) time.Duration {
	var delayed workItemAbandonDelayError
	if errors.As(err, &delayed) {
		return delayed.WorkItemAbandonDelay()
	}
	return fallback
}

func (w *TaskHubGrpcWorker) processOrchestration(
	ctx context.Context,
	client protos.TaskHubSidecarServiceClient,
	completionToken string,
	request *protos.OrchestratorRequest,
) workItemSettlement {
	pastEvents := request.PastEvents
	// Reject what this worker can't run before reading history or payloads.
	// New events take precedence in orchestrationWorkItemIdentity, so an
	// identity found there is final.
	if filters := w.options.workItemFilters; filters != nil {
		name, version, ok := orchestrationWorkItemIdentity(nil, request.NewEvents)
		if filters.RejectAllOrchestrations || ok && !matchesWorkItemFilters(filters, true, name, version) {
			w.logger.Warnf("%s: orchestration work item does not match configured filters; abandoning it", request.InstanceId)
			_ = w.wait(ctx, w.options.reconnectBaseDelay)
			return w.abandonOrchestration(ctx, client, completionToken)
		}
	}
	if request.RequiresHistoryStreaming {
		history, err := w.streamHistory(ctx, client, request)
		if err != nil {
			w.logger.Errorf("%s: failed to stream required orchestration history: %v", request.InstanceId, err)
			if errors.Is(err, ErrStreamedHistoryLimitExceeded) {
				_ = w.wait(ctx, w.options.transientRetryMaxDelay)
			}
			return w.abandonOrchestration(ctx, client, completionToken)
		}
		pastEvents = history
	}
	if w.options.workItemFilters != nil {
		name, version, ok := orchestrationWorkItemIdentity(pastEvents, request.NewEvents)
		if ok && !matchesWorkItemFilters(w.options.workItemFilters, true, name, version) {
			w.logger.Warnf("%s: orchestration work item does not match configured filters; abandoning it", request.InstanceId)
			_ = w.wait(ctx, w.options.reconnectBaseDelay)
			return w.abandonOrchestration(ctx, client, completionToken)
		}
	}
	if prechecker, ok := w.executor.(workItemPrechecker); ok {
		if err := prechecker.PrecheckOrchestrator(pastEvents, request.NewEvents, request.EntityParameters); err != nil {
			w.logger.Warnf("%s: orchestration work item rejected; abandoning it: %v", request.InstanceId, err)
			_ = w.wait(ctx, rejectionDelay(err, w.options.reconnectBaseDelay))
			return w.abandonOrchestration(ctx, client, completionToken)
		}
	}
	payloadRequest := &protos.OrchestratorRequest{
		PastEvents: pastEvents,
		NewEvents:  request.NewEvents,
	}
	if err := largepayload.TransformOrchestratorRequest(ctx, w.options.largePayloads, payloadRequest); err != nil {
		if largepayload.IsPermanent(err) {
			w.logger.Errorf("%s: orchestration work item payloads can never be read; failing the orchestration: %v", request.InstanceId, err)
			response := &protos.OrchestratorResponse{
				InstanceId:                request.InstanceId,
				CompletionToken:           completionToken,
				OrchestrationTraceContext: request.OrchestrationTraceContext,
			}
			unlockHistory := [][]*protos.HistoryEvent{pastEvents, request.NewEvents}
			if isRewindRequest(pastEvents, request.NewEvents) {
				// A rejected rewind must complete with exactly one failure action.
				unlockHistory = nil
			}
			return w.completeOrchestratorResponse(ctx, client, w.failOrchestrationForPayload(response, err, unlockHistory...))
		}
		w.logger.Errorf("%s: failed to hydrate orchestration work item payloads; abandoning it: %v", request.InstanceId, err)
		_ = w.wait(ctx, w.options.transientRetryMaxDelay)
		return w.abandonOrchestration(ctx, client, completionToken)
	}

	executeCtx := ctx
	var orchestrationTrace *dttrace.Orchestration
	if w.options.tracer != nil {
		orchestrationTrace = w.options.tracer.StartOrchestration(
			request.InstanceId,
			request.OrchestrationTraceContext,
			pastEvents,
			request.NewEvents,
		)
		executeCtx = dttrace.WithOrchestration(ctx, orchestrationTrace)
	}
	results, err := w.executor.ExecuteOrchestrator(
		executeCtx,
		api.InstanceID(request.InstanceId),
		pastEvents,
		request.NewEvents,
		request.EntityParameters,
	)
	var delayed workItemAbandonDelayError
	if errors.As(err, &delayed) {
		w.logger.Warnf("%s: orchestration work item rejected; abandoning it: %v", request.InstanceId, err)
		_ = w.wait(ctx, delayed.WorkItemAbandonDelay())
		return w.abandonOrchestration(ctx, client, completionToken)
	}
	if err != nil && ctx.Err() != nil {
		w.logger.Warnf("%s: orchestration execution canceled; abandoning work item", request.InstanceId)
		return w.abandonOrchestration(ctx, client, completionToken)
	}

	response := &protos.OrchestratorResponse{
		InstanceId:                request.InstanceId,
		CompletionToken:           completionToken,
		OrchestrationTraceContext: request.OrchestrationTraceContext,
	}
	switch {
	case err != nil:
		w.logger.Errorf("%s: orchestration execution failed: %v", request.InstanceId, err)
		response.Actions = []*protos.OrchestratorAction{helpers.NewCompleteOrchestrationAction(
			-1,
			protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED,
			wrapperspb.String("An internal error occurred while executing the orchestration."),
			nil,
			failure.FromError(err),
		)}
	case results == nil || results.Response == nil:
		response.Actions = []*protos.OrchestratorAction{helpers.NewCompleteOrchestrationAction(
			-1,
			protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED,
			wrapperspb.String("The orchestration executor returned no response."),
			nil,
			&protos.TaskFailureDetails{
				ErrorType:    "MissingOrchestratorResponse",
				ErrorMessage: "the orchestration executor returned no response",
			},
		)}
	default:
		response = results.Response
		response.InstanceId = request.InstanceId
		response.CompletionToken = completionToken
		if response.OrchestrationTraceContext == nil {
			response.OrchestrationTraceContext = request.OrchestrationTraceContext
		}
		if !orchestrationTrace.Enabled() {
			if err := populateOrchestratorActionTraceContexts(
				response.Actions,
				pastEvents,
				request.NewEvents,
			); err != nil {
				w.logger.Warnf("%s: failed to populate action trace contexts: %v", request.InstanceId, err)
			}
		}
	}
	if orchestrationTrace.Enabled() {
		orchestrationTrace.PrepareResponse(response)
	}
	unlockHistory := [][]*protos.HistoryEvent{pastEvents, request.NewEvents}
	if isRewindResponse(response) {
		// A rejected rewind must complete with exactly one failure action.
		unlockHistory = nil
	}
	if err := largepayload.TransformOrchestratorResponse(ctx, w.options.largePayloads, response); err != nil {
		if !largepayload.IsPermanent(err) {
			w.logger.Errorf("%s: failed to externalize orchestration response payloads; abandoning it: %v", request.InstanceId, err)
			_ = w.wait(ctx, w.options.transientRetryMaxDelay)
			return w.abandonOrchestration(ctx, client, completionToken)
		}
		w.logger.Errorf("%s: orchestration response payloads can never be stored; failing the orchestration: %v", request.InstanceId, err)
		response = w.failOrchestrationForPayload(response, err, unlockHistory...)
	}

	response = w.failOversizedOrchestration(response, unlockHistory...)
	outcome := w.completeOrchestratorResponse(ctx, client, response)
	if outcome == workItemCompleted {
		// Spans describe the response the backend accepted, after any worker-side
		// rewrite such as the oversized-response failure.
		orchestrationTrace.Emit(response)
	}
	return outcome
}

// failOversizedOrchestration applies failOversizedOrchestratorResponse and
// reports any entity unlocks that didn't fit.
func (w *TaskHubGrpcWorker) failOversizedOrchestration(
	response *protos.OrchestratorResponse,
	history ...[]*protos.HistoryEvent,
) *protos.OrchestratorResponse {
	response, droppedUnlocks := failOversizedOrchestratorResponse(response, w.options.maxOrchestratorCompletionBytes, history...)
	w.reportDroppedUnlocks(response.GetInstanceId(), droppedUnlocks)
	return response
}

// failOrchestrationForPayload replaces a response with a non-retriable failure
// for a payload that can never be stored or read, as the other Durable Task SDKs
// do. Like any worker-side failure, it releases the entity locks that history
// shows as still held.
func (w *TaskHubGrpcWorker) failOrchestrationForPayload(
	response *protos.OrchestratorResponse,
	err error,
	history ...[]*protos.HistoryEvent,
) *protos.OrchestratorResponse {
	failed, droppedUnlocks := failOrchestratorResponse(
		response,
		largepayload.FailureDetails(err),
		w.options.maxOrchestratorCompletionBytes,
		history...,
	)
	w.reportDroppedUnlocks(response.GetInstanceId(), droppedUnlocks)
	return failed
}

func (w *TaskHubGrpcWorker) reportDroppedUnlocks(instanceID string, dropped int) {
	if dropped > 0 {
		w.logger.Errorf(
			"%s: %d entity unlocks don't fit in the orchestration failure and weren't sent; run CleanEntityStorage to release those entities",
			instanceID, dropped,
		)
	}
}

func (w *TaskHubGrpcWorker) completeOrchestratorResponse(
	ctx context.Context,
	client protos.TaskHubSidecarServiceClient,
	response *protos.OrchestratorResponse,
) workItemSettlement {
	err := w.executeRPCWithRetry(ctx, "complete orchestration task", func(callCtx context.Context) error {
		_, callErr := client.CompleteOrchestratorTask(callCtx, response)
		return callErr
	})
	if err != nil {
		if w.assumeWorkItemGone(err) {
			w.logger.Warnf("%s: orchestration work item was no longer available before completion", response.InstanceId)
			return workItemOwnershipLost
		}
		w.logger.Errorf("%s: failed to complete orchestration work item: %v", response.InstanceId, err)
		return w.abandonOrchestration(ctx, client, response.CompletionToken)
	}
	return workItemCompleted
}

// failOversizedOrchestratorResponse converts a response that modern DTS cannot
// accept into a small, non-retriable orchestration failure. The Go worker does
// not use the deprecated legacy response-chunking fields; validation against the
// current DTS emulator confirmed that splitting is not a portable recovery path.
// It returns the response to send and the number of entity unlocks that didn't
// fit in it; see failOrchestratorResponse.
func failOversizedOrchestratorResponse(
	response *protos.OrchestratorResponse,
	maxBytes int,
	history ...[]*protos.HistoryEvent,
) (*protos.OrchestratorResponse, int) {
	if response == nil || maxBytes <= 0 {
		return response, 0
	}
	responseSize := proto.Size(response)
	if responseSize <= maxBytes {
		return response, 0
	}
	boundMiB := float64(maxBytes) / (1024 * 1024)
	message := fmt.Sprintf(
		"orchestrator response with %d actions exceeds the %.2f MiB worker completion bound: %.2f MiB; reduce per-turn fan-out or configure large-payload externalization for action payloads",
		len(response.Actions), boundMiB, float64(responseSize)/(1024*1024),
	)
	for _, action := range response.Actions {
		if actionSize := proto.Size(action); actionSize > maxBytes {
			message = fmt.Sprintf(
				"orchestrator action %d exceeds the %.2f MiB worker completion bound: %.2f MiB; configure large-payload externalization for oversized action payloads",
				action.GetId(), boundMiB, float64(actionSize)/(1024*1024),
			)
			break
		}
	}
	return failOrchestratorResponse(response, &protos.TaskFailureDetails{
		ErrorType:      string(api.ErrorTypeOrchestratorResponseTooLarge),
		ErrorMessage:   message,
		IsNonRetriable: true,
	}, maxBytes, history...)
}

// failOrchestratorResponse replaces a response that can't be sent with a
// non-retriable orchestration failure carrying details. The failure releases
// the entity locks the orchestration holds, as .NET and Python do: it keeps the
// response's own unlock actions and adds unlocks for locks that history shows
// as requested and not yet released. Every other action and the custom status
// are dropped.
//
// When maxBytes is positive, unlocks that would push the response over it are
// left out, so that the failure itself is never rejected and abandoned; the
// second result is the number left out, which the caller must report.
func failOrchestratorResponse(
	response *protos.OrchestratorResponse,
	details *protos.TaskFailureDetails,
	maxBytes int,
	history ...[]*protos.HistoryEvent,
) (*protos.OrchestratorResponse, int) {
	const failureActionID = -1
	completion := helpers.NewCompleteOrchestrationAction(
		failureActionID,
		protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED,
		nil,
		nil,
		details,
	)
	failed := &protos.OrchestratorResponse{
		InstanceId:                response.GetInstanceId(),
		CompletionToken:           response.GetCompletionToken(),
		OrchestrationTraceContext: response.GetOrchestrationTraceContext(),
		Actions:                   []*protos.OrchestratorAction{completion},
	}
	unlocks := entityUnlocksForFailure(response, failureActionID, history...)
	kept := len(unlocks)
	if maxBytes > 0 {
		budget := maxBytes - proto.Size(failed)
		for i, unlock := range unlocks {
			size := proto.Size(unlock)
			// Each repeated element costs its tag, length prefix, and body.
			budget -= protowire.SizeTag(orchestratorResponseActionsField) + protowire.SizeBytes(size)
			if budget < 0 {
				kept = i
				break
			}
		}
	}
	dropped := len(unlocks) - kept
	unlocks = append(unlocks[:kept:kept], completion)
	failed.Actions = unlocks
	return failed, dropped
}

var orchestratorResponseActionsField = (&protos.OrchestratorResponse{}).ProtoReflect().
	Descriptor().Fields().ByName("actions").Number()

// entityUnlocksForFailure returns the unlock actions a replacement terminal
// failure must send: the response's own unlocks, followed by unlocks for every
// entity locked in history and neither released in history nor by the
// response, in lock order. Added unlocks use actionID, as .NET does.
//
// A requested lock set is treated as held even before it is granted. The DTS
// emulator releases such a partially acquired set once its pending grant
// completes, so the unlocks are safe to send.
func entityUnlocksForFailure(
	response *protos.OrchestratorResponse,
	actionID int32,
	history ...[]*protos.HistoryEvent,
) []*protos.OrchestratorAction {
	// held maps each locked entity to its critical section. order records each
	// lock in the order it was requested; entries from an earlier critical
	// section no longer match held and are skipped.
	type orderedLock struct{ entity, criticalSectionID string }
	held := make(map[string]string)
	var order []orderedLock
	for _, events := range history {
		for _, event := range events {
			if requested := event.GetEntityLockRequested(); requested != nil {
				for _, entity := range requested.GetLockSet() {
					held[entity] = requested.GetCriticalSectionId()
					order = append(order, orderedLock{entity, requested.GetCriticalSectionId()})
				}
			} else if unlocked := event.GetEntityUnlockSent(); unlocked != nil {
				delete(held, unlocked.GetTargetInstanceId().GetValue())
			}
		}
	}
	var actions []*protos.OrchestratorAction
	for _, action := range response.GetActions() {
		if unlocked := action.GetSendEntityMessage().GetEntityUnlockSent(); unlocked != nil {
			actions = append(actions, action)
			delete(held, unlocked.GetTargetInstanceId().GetValue())
		}
	}
	for _, lock := range order {
		if criticalSectionID, ok := held[lock.entity]; !ok || criticalSectionID != lock.criticalSectionID {
			continue
		}
		delete(held, lock.entity)
		actions = append(actions, helpers.NewEntityUnlockSentAction(
			actionID,
			lock.criticalSectionID,
			response.GetInstanceId(),
			lock.entity,
		))
	}
	return actions
}

// isRewindResponse reports whether response answers a rewind request.
// isRewindRequest matches the executor's test for a request to rewind a
// completed orchestration.
func isRewindRequest(pastEvents, newEvents []*protos.HistoryEvent) bool {
	return slices.ContainsFunc(newEvents, func(event *protos.HistoryEvent) bool {
		return event.GetExecutionRewound() != nil
	}) && slices.ContainsFunc(pastEvents, func(event *protos.HistoryEvent) bool {
		return event.GetExecutionCompleted() != nil
	})
}

func isRewindResponse(response *protos.OrchestratorResponse) bool {
	return slices.ContainsFunc(response.GetActions(), func(action *protos.OrchestratorAction) bool {
		return action.GetRewindOrchestration() != nil
	})
}

func populateOrchestratorActionTraceContexts(
	actions []*protos.OrchestratorAction,
	pastEvents []*protos.HistoryEvent,
	newEvents []*protos.HistoryEvent,
) error {
	parent := executionStartedTraceContext(pastEvents, newEvents)
	if parent == nil {
		return nil
	}
	for _, action := range actions {
		if action == nil {
			continue
		}
		switch {
		case action.GetScheduleTask() != nil:
			scheduled := action.GetScheduleTask()
			if scheduled.ParentTraceContext == nil {
				traceContext, err := helpers.OrchestratorActionTraceContext(parent)
				if err != nil {
					return fmt.Errorf("schedule task action %d: %w", action.Id, err)
				}
				scheduled.ParentTraceContext = traceContext
			}
		case action.GetCreateSubOrchestration() != nil:
			created := action.GetCreateSubOrchestration()
			if created.ParentTraceContext == nil {
				traceContext, err := helpers.OrchestratorActionTraceContext(parent)
				if err != nil {
					return fmt.Errorf("create sub-orchestration action %d: %w", action.Id, err)
				}
				created.ParentTraceContext = traceContext
			}
		}
	}
	return nil
}

func executionStartedTraceContext(eventLists ...[]*protos.HistoryEvent) *protos.TraceContext {
	for _, events := range eventLists {
		for _, event := range events {
			if started := event.GetExecutionStarted(); started != nil {
				return started.GetParentTraceContext()
			}
		}
	}
	return nil
}

func (w *TaskHubGrpcWorker) streamHistory(
	ctx context.Context,
	client protos.TaskHubSidecarServiceClient,
	request *protos.OrchestratorRequest,
) ([]*protos.HistoryEvent, error) {
	historyCtx, cancelHistory := context.WithCancel(ctx)
	defer cancelHistory()
	stream, err := client.StreamInstanceHistory(historyCtx, &protos.StreamInstanceHistoryRequest{
		InstanceId:            request.InstanceId,
		ExecutionId:           request.ExecutionId,
		ForWorkItemProcessing: true,
	})
	if err != nil {
		return nil, err
	}

	var (
		history      []*protos.HistoryEvent
		historyBytes int64
	)
	for {
		chunk, recvErr := recvBeforeSilenceTimeout(stream.Recv, cancelHistory, w.options.silentDisconnectTimeout)
		if errors.Is(recvErr, io.EOF) {
			return history, nil
		}
		if recvErr != nil {
			return nil, recvErr
		}
		if chunk == nil {
			return nil, status.Error(codes.Internal, "received a nil history chunk")
		}
		if limit := w.options.maxStreamedHistoryEvents; limit > 0 &&
			len(chunk.Events) > limit-len(history) {
			return nil, newStreamedHistoryLimitError(
				"streamed history exceeds %d events",
				limit,
			)
		}
		chunkBytes := int64(proto.Size(chunk))
		if limit := w.options.maxStreamedHistoryBytes; limit > 0 &&
			chunkBytes > limit-historyBytes {
			return nil, newStreamedHistoryLimitError(
				"streamed history exceeds %d bytes",
				limit,
			)
		}
		history = append(history, chunk.Events...)
		historyBytes += chunkBytes
	}
}

func (w *TaskHubGrpcWorker) processActivity(
	ctx context.Context,
	client protos.TaskHubSidecarServiceClient,
	completionToken string,
	request *protos.ActivityRequest,
) workItemSettlement {
	if request.OrchestrationInstance == nil {
		w.logger.Error("received activity work item without an orchestration instance; abandoning it")
		return w.abandonActivity(ctx, client, completionToken)
	}
	if !matchesWorkItemFilters(w.options.workItemFilters, false, request.Name, request.Version.GetValue()) {
		w.logger.Warnf(
			"%s/%s#%d: activity work item does not match configured filters; abandoning it",
			request.OrchestrationInstance.InstanceId,
			request.Name,
			request.TaskId,
		)
		_ = w.wait(ctx, w.options.reconnectBaseDelay)
		return w.abandonActivity(ctx, client, completionToken)
	}
	if prechecker, ok := w.executor.(workItemPrechecker); ok {
		if err := prechecker.PrecheckActivity(request.Name, request.Version.GetValue()); err != nil {
			w.logger.Warnf(
				"%s/%s#%d: activity work item rejected; abandoning it: %v",
				request.OrchestrationInstance.InstanceId,
				request.Name,
				request.TaskId,
				err,
			)
			_ = w.wait(ctx, rejectionDelay(err, w.options.reconnectBaseDelay))
			return w.abandonActivity(ctx, client, completionToken)
		}
	}
	if err := largepayload.TransformActivityRequest(ctx, w.options.largePayloads, request); err != nil {
		if largepayload.IsPermanent(err) {
			w.logger.Errorf(
				"%s/%s#%d: activity payload can never be read; failing the activity: %v",
				request.OrchestrationInstance.InstanceId,
				request.Name,
				request.TaskId,
				err,
			)
			return w.completeActivityResponse(ctx, client, request, &protos.ActivityResponse{
				InstanceId:      request.OrchestrationInstance.InstanceId,
				TaskId:          request.TaskId,
				CompletionToken: completionToken,
				FailureDetails:  largepayload.FailureDetails(err),
			})
		}
		w.logger.Errorf(
			"%s/%s#%d: failed to hydrate activity payload; abandoning it: %v",
			request.OrchestrationInstance.InstanceId,
			request.Name,
			request.TaskId,
			err,
		)
		_ = w.wait(ctx, w.options.transientRetryMaxDelay)
		return w.abandonActivity(ctx, client, completionToken)
	}

	event := helpers.NewTaskScheduledEvent(
		request.TaskId,
		request.Name,
		request.Version,
		request.Input,
		request.ParentTraceContext,
	)
	event.GetTaskScheduled().Tags = contextprop.Clone(request.Tags)
	executeCtx := ctx
	var activityTrace *dttrace.Activity
	if w.options.tracer != nil {
		activityTrace = w.options.tracer.NewActivity(
			request.Name,
			request.Version.GetValue(),
			request.OrchestrationInstance.InstanceId,
			request.TaskId,
			request.ParentTraceContext,
		)
		executeCtx = dttrace.WithActivity(ctx, activityTrace)
	}
	result, err := w.executor.ExecuteActivity(executeCtx, api.InstanceID(request.OrchestrationInstance.InstanceId), event)
	// The span reports the activity's own outcome; whether that outcome reaches
	// the backend does not change it. Rejected work never starts a span.
	activityTrace.End(result, err)
	var delayed workItemAbandonDelayError
	if errors.As(err, &delayed) {
		w.logger.Warnf(
			"%s/%s#%d: activity work item rejected; abandoning it: %v",
			request.OrchestrationInstance.InstanceId,
			request.Name,
			request.TaskId,
			err,
		)
		_ = w.wait(ctx, delayed.WorkItemAbandonDelay())
		return w.abandonActivity(ctx, client, completionToken)
	}

	if err != nil && ctx.Err() != nil {
		w.logger.Warnf("%s/%s#%d: activity execution canceled; abandoning work item", request.OrchestrationInstance.InstanceId, request.Name, request.TaskId)
		return w.abandonActivity(ctx, client, completionToken)
	}

	response := &protos.ActivityResponse{
		InstanceId:      request.OrchestrationInstance.InstanceId,
		TaskId:          request.TaskId,
		CompletionToken: completionToken,
	}
	if err != nil {
		response.FailureDetails = failure.FromError(err)
	} else if completed := result.GetTaskCompleted(); completed != nil {
		response.Result = completed.Result
	} else if failed := result.GetTaskFailed(); failed != nil {
		response.FailureDetails = failed.FailureDetails
	} else {
		response.FailureDetails = &protos.TaskFailureDetails{
			ErrorType:    "UnknownTaskResult",
			ErrorMessage: "activity executor returned an unknown task result",
		}
	}
	if err := largepayload.TransformActivityResponse(ctx, w.options.largePayloads, response); err != nil {
		if !largepayload.IsPermanent(err) {
			w.logger.Errorf(
				"%s/%s#%d: failed to externalize activity response payload; abandoning it: %v",
				request.OrchestrationInstance.InstanceId,
				request.Name,
				request.TaskId,
				err,
			)
			_ = w.wait(ctx, w.options.transientRetryMaxDelay)
			return w.abandonActivity(ctx, client, completionToken)
		}
		w.logger.Errorf(
			"%s/%s#%d: activity response payload can never be stored; failing the activity: %v",
			request.OrchestrationInstance.InstanceId,
			request.Name,
			request.TaskId,
			err,
		)
		response.Result = nil
		response.FailureDetails = largepayload.FailureDetails(err)
	}
	if failure := oversizedCompletionFailure(
		api.ErrorTypeActivityResponseTooLarge,
		"activity response",
		proto.Size(response),
		w.options.maxOrchestratorCompletionBytes,
	); failure != nil {
		// DTS would reject the completion, and an abandoned activity runs again.
		w.logger.Errorf(
			"%s/%s#%d: %s",
			request.OrchestrationInstance.InstanceId,
			request.Name,
			request.TaskId,
			failure.ErrorMessage,
		)
		response = &protos.ActivityResponse{
			InstanceId:      response.InstanceId,
			TaskId:          response.TaskId,
			CompletionToken: response.CompletionToken,
			FailureDetails:  failure,
		}
	}
	return w.completeActivityResponse(ctx, client, request, response)
}

func (w *TaskHubGrpcWorker) completeActivityResponse(
	ctx context.Context,
	client protos.TaskHubSidecarServiceClient,
	request *protos.ActivityRequest,
	response *protos.ActivityResponse,
) workItemSettlement {
	err := w.executeRPCWithRetry(ctx, "complete activity task", func(callCtx context.Context) error {
		_, callErr := client.CompleteActivityTask(callCtx, response)
		return callErr
	})
	if err != nil {
		if w.assumeWorkItemGone(err) {
			w.logger.Warnf(
				"%s/%s#%d: activity work item was no longer available before completion",
				request.OrchestrationInstance.InstanceId,
				request.Name,
				request.TaskId,
			)
			return workItemOwnershipLost
		}
		w.logger.Errorf("%s/%s#%d: failed to complete activity work item: %v", request.OrchestrationInstance.InstanceId, request.Name, request.TaskId, err)
		return w.abandonActivity(ctx, client, response.CompletionToken)
	}
	return workItemCompleted
}

func (w *TaskHubGrpcWorker) processEntityV2(
	ctx context.Context,
	client protos.TaskHubSidecarServiceClient,
	completionToken string,
	request *protos.EntityRequest,
) workItemSettlement {
	batch, operationInfos, err := entityBatchFromRequestV2(request)
	if err != nil {
		w.logger.Errorf("invalid V2 entity work item: %v", err)
		return w.abandonEntity(ctx, client, completionToken)
	}
	entityID, parseErr := api.EntityIDFromString(batch.GetInstanceId())
	if parseErr != nil {
		w.logger.Errorf("%s: invalid entity instance ID: %v", batch.GetInstanceId(), parseErr)
		return w.abandonEntity(ctx, client, completionToken)
	}
	if !matchesEntityWorkItemFilters(w.options.workItemFilters, entityID.Name) {
		w.logger.Warnf("%s: entity work item does not match configured filters; abandoning it", request.GetInstanceId())
		_ = w.wait(ctx, w.options.reconnectBaseDelay)
		return w.abandonEntity(ctx, client, completionToken)
	}
	var batchTrace *dttrace.EntityBatch
	if w.options.tracer != nil {
		batchTrace = w.options.tracer.NewEntityBatch(entityID, batch)
	}
	originalState := batch.GetEntityState()
	if err := largepayload.TransformEntityBatchRequest(ctx, w.options.largePayloads, batch); err != nil {
		w.logger.Errorf("%s: failed to hydrate entity batch payloads: %v", request.GetInstanceId(), err)
		if entityProcessingCanceled(ctx, err) {
			return w.abandonEntity(ctx, client, completionToken)
		}
		failedAt := time.Now()
		var result *protos.EntityBatchResult
		if largepayload.IsPermanent(err) {
			result = failEntityOperations(completionToken, originalState, operationInfos, nil, largepayload.FailureDetails(err), failedAt)
			if result, err = w.boundEntityBatchResult(ctx, request, operationInfos, result, failedAt); err != nil {
				return w.abandonEntity(ctx, client, completionToken)
			}
		} else {
			result = newEntityBatchFailure(completionToken, err)
		}
		outcome := w.completeEntityBatchResult(ctx, client, request.GetInstanceId(), result)
		if outcome == workItemCompleted {
			batchTrace.Emit(result, failedAt, failedAt)
		}
		return outcome
	}
	executor, ok := w.executor.(task.EntityExecutor)
	if !ok {
		w.logger.Error("task executor does not support entity work items")
		return w.abandonEntity(ctx, client, completionToken)
	}
	entityStartedAt := time.Now()
	result, err := executeEntitySafely(dttrace.WithEntityBatch(ctx, batchTrace), executor, batch)
	entityEndedAt := time.Now()
	if err != nil {
		if entityProcessingCanceled(ctx, err) {
			w.logger.Warnf("%s: entity execution canceled; abandoning work item", request.GetInstanceId())
			return w.abandonEntity(ctx, client, completionToken)
		}
		w.logger.Errorf("%s: entity execution failed: %v", request.GetInstanceId(), err)
		result = newEntityBatchFailure(completionToken, err)
	} else if result == nil {
		missingResultErr := errors.New("entity executor returned no result")
		w.logger.Errorf("%s: %v", request.GetInstanceId(), missingResultErr)
		result = newEntityBatchFailure(completionToken, missingResultErr)
	}
	result.CompletionToken = completionToken
	if err := validateEntityBatchResult(result, operationInfos); err != nil {
		w.logger.Errorf("%s: invalid entity executor result: %v", request.GetInstanceId(), err)
		result = newEntityBatchFailure(completionToken, err)
	}
	if err := largepayload.TransformEntityBatchResult(ctx, w.options.largePayloads, result); err != nil {
		w.logger.Errorf("%s: failed to externalize entity batch payloads: %v", request.GetInstanceId(), err)
		if entityProcessingCanceled(ctx, err) {
			return w.abandonEntity(ctx, client, completionToken)
		}
		if largepayload.IsPermanent(err) {
			result = failEntityOperations(completionToken, originalState, operationInfos, result.Results, largepayload.FailureDetails(err), entityEndedAt)
		} else {
			result = newEntityBatchFailure(completionToken, err)
		}
	}
	if result, err = w.boundEntityBatchResult(ctx, request, operationInfos, result, entityEndedAt); err != nil {
		return w.abandonEntity(ctx, client, completionToken)
	}

	outcome := w.completeEntityBatchResult(ctx, client, request.GetInstanceId(), result)
	if outcome == workItemCompleted {
		batchTrace.Emit(result, entityStartedAt, entityEndedAt)
	}
	return outcome
}

// boundEntityBatchResult replaces a result that exceeds the worker completion
// bound, which DTS would reject, with per-operation failures that fit. It
// returns an error only when it was canceled, and the work item must then be
// abandoned.
func (w *TaskHubGrpcWorker) boundEntityBatchResult(
	ctx context.Context,
	request *protos.EntityRequest,
	operationInfos []*protos.OperationInfo,
	result *protos.EntityBatchResult,
	failedAt time.Time,
) (*protos.EntityBatchResult, error) {
	completionToken := result.GetCompletionToken()
	if failure := oversizedCompletionFailure(
		api.ErrorTypeEntityResultTooLarge,
		"entity batch result",
		proto.Size(result),
		w.options.maxOrchestratorCompletionBytes,
	); failure != nil {
		w.logger.Errorf(
			"%s: %s; failing the calls and dropping the signals of %d entity operations without applying them",
			request.GetInstanceId(),
			failure.ErrorMessage,
			len(operationInfos),
		)
		executed := result.GetResults()
		state := request.GetEntityState()
		compact := &protos.TaskFailureDetails{ErrorType: failure.ErrorType, IsNonRetriable: true}
		maxBytes := w.options.maxOrchestratorCompletionBytes
		result = failEntityOperations(completionToken, state, operationInfos, executed, failure, failedAt)
		if proto.Size(result) > maxBytes {
			// The operations' own failures, or the diagnostic repeated for each
			// operation, may be what doesn't fit; the log above keeps the message.
			result = failEntityOperations(completionToken, state, operationInfos, nil, compact, failedAt)
		}
		if proto.Size(result) > maxBytes {
			// The per-operation timestamps are optional.
			result = failEntityOperations(completionToken, state, operationInfos, nil, compact, time.Time{})
		}
		if proto.Size(result) > maxBytes && w.options.largePayloads != nil {
			// The unchanged state may have arrived inline, possibly below the
			// store's threshold. Store it only now, when the send is otherwise
			// known to fail. References are kept.
			externalized, err := largepayload.ExternalizeAnySize(ctx, w.options.largePayloads, state)
			if err != nil {
				w.logger.Errorf("%s: failed to externalize the unchanged entity state for the failed batch: %v", request.GetInstanceId(), err)
				if entityProcessingCanceled(ctx, err) {
					return nil, err
				}
			} else {
				result = failEntityOperations(completionToken, externalized, operationInfos, nil, compact, time.Time{})
			}
		}
		if size := proto.Size(result); size > maxBytes {
			w.logger.Errorf(
				"%s: the entity's state and the routing of its %d operations alone take %d bytes, more than the %d-byte worker completion bound; the batch can't be settled",
				request.GetInstanceId(), len(operationInfos), size, maxBytes,
			)
		}
	}
	return result, nil
}

// failEntityOperations settles a batch that can't be applied. DTS retries a
// batch-level failure, so the batch instead keeps the entity's original state
// and drops its actions, and every operation that hasn't already failed fails
// with details. Successful operations keep their start and end times; the
// others use failedAt, or no times when failedAt is zero.
func failEntityOperations(
	completionToken string,
	originalState *wrapperspb.StringValue,
	operationInfos []*protos.OperationInfo,
	executed []*protos.OperationResult,
	details *protos.TaskFailureDetails,
	failedAt time.Time,
) *protos.EntityBatchResult {
	results := make([]*protos.OperationResult, len(operationInfos))
	for i := range results {
		if i < len(executed) && executed[i].GetFailure() != nil {
			results[i] = executed[i]
			continue
		}
		var startedAt, endedAt *timestamppb.Timestamp
		if !failedAt.IsZero() {
			startedAt, endedAt = timestamppb.New(failedAt), timestamppb.New(failedAt)
		}
		if i < len(executed) && executed[i].GetSuccess() != nil {
			startedAt, endedAt = executed[i].GetSuccess().GetStartTimeUtc(), executed[i].GetSuccess().GetEndTimeUtc()
		}
		results[i] = &protos.OperationResult{ResultType: &protos.OperationResult_Failure{
			Failure: &protos.OperationResultFailure{
				FailureDetails: details,
				StartTimeUtc:   startedAt,
				EndTimeUtc:     endedAt,
			},
		}}
	}
	return &protos.EntityBatchResult{
		CompletionToken: completionToken,
		EntityState:     originalState,
		Results:         results,
		OperationInfos:  append([]*protos.OperationInfo(nil), operationInfos...),
	}
}

// oversizedCompletionFailure returns a non-retriable failure when a completion
// of size bytes exceeds maxBytes, or nil when it fits. kind describes the
// completion in the failure message.
func oversizedCompletionFailure(errorType api.ErrorType, kind string, size, maxBytes int) *protos.TaskFailureDetails {
	if maxBytes <= 0 || size <= maxBytes {
		return nil
	}
	return &protos.TaskFailureDetails{
		ErrorType: string(errorType),
		ErrorMessage: fmt.Sprintf(
			"%s exceeds the %.2f MiB worker completion bound: %.2f MiB; configure large-payload externalization or reduce the payload size",
			kind, float64(maxBytes)/(1024*1024), float64(size)/(1024*1024),
		),
		IsNonRetriable: true,
	}
}

func executeEntitySafely(
	ctx context.Context,
	executor task.EntityExecutor,
	request *protos.EntityBatchRequest,
) (result *protos.EntityBatchResult, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = &entityExecutorPanicError{
				message: fmt.Sprintf("entity executor panic: %v", recovered),
				stack:   string(debug.Stack()),
			}
		}
	}()
	return executor.ExecuteEntity(ctx, request)
}

type entityExecutorPanicError struct {
	message string
	stack   string
}

func (e *entityExecutorPanicError) Error() string {
	return e.message
}

func (e *entityExecutorPanicError) DurableTaskStackTrace() string {
	return e.stack
}

func newEntityBatchFailure(completionToken string, err error) *protos.EntityBatchResult {
	return &protos.EntityBatchResult{
		CompletionToken: completionToken,
		FailureDetails:  failure.FromError(err),
	}
}

func validateEntityBatchResult(
	result *protos.EntityBatchResult,
	operationInfos []*protos.OperationInfo,
) error {
	if result.RequiresState {
		return fmt.Errorf("V2 entity results cannot request state; every work item includes entity state")
	}
	if result.FailureDetails != nil {
		if len(result.Results) != 0 || len(result.Actions) != 0 || result.EntityState != nil ||
			len(result.OperationInfos) != 0 {
			return fmt.Errorf("entity batch failures must not contain partial effects")
		}
		result.OperationInfos = nil
		return nil
	}
	if len(result.OperationInfos) != 0 {
		return fmt.Errorf("entity executor result must not set operation routing metadata")
	}
	if len(operationInfos) != len(result.Results) {
		return fmt.Errorf(
			"V2 entity result count %d does not match operation count %d",
			len(result.Results),
			len(operationInfos),
		)
	}
	result.OperationInfos = append([]*protos.OperationInfo(nil), operationInfos...)
	return nil
}

func entityProcessingCanceled(ctx context.Context, err error) bool {
	return ctx.Err() != nil ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}

func (w *TaskHubGrpcWorker) completeEntityBatchResult(
	ctx context.Context,
	client protos.TaskHubSidecarServiceClient,
	instanceID string,
	result *protos.EntityBatchResult,
) workItemSettlement {
	err := w.executeRPCWithRetry(ctx, "complete entity task", func(callCtx context.Context) error {
		_, callErr := client.CompleteEntityTask(callCtx, result)
		return callErr
	})
	if err != nil {
		if w.assumeWorkItemGone(err) {
			w.logger.Warnf("%s: entity work item was no longer available before completion", instanceID)
			return workItemOwnershipLost
		}
		w.logger.Errorf("%s: failed to complete entity work item: %v", instanceID, err)
		return w.abandonEntity(ctx, client, result.CompletionToken)
	}
	return workItemCompleted
}

func orchestrationWorkItemIdentity(pastEvents, newEvents []*protos.HistoryEvent) (string, string, bool) {
	for _, events := range [][]*protos.HistoryEvent{newEvents, pastEvents} {
		for i := len(events) - 1; i >= 0; i-- {
			event := events[i]
			if event == nil {
				continue
			}
			if rewound := event.GetExecutionRewound(); rewound != nil && rewound.GetName().GetValue() != "" {
				return rewound.GetName().GetValue(), rewound.GetVersion().GetValue(), true
			}
			if started := event.GetExecutionStarted(); started != nil {
				return started.GetName(), started.GetVersion().GetValue(), true
			}
		}
	}
	return "", "", false
}

func matchesWorkItemFilters(filters *WorkItemFilters, orchestration bool, name, version string) bool {
	if filters == nil {
		return true
	}
	candidates := filters.Activities
	rejectAll := filters.RejectAllActivities
	if orchestration {
		candidates = filters.Orchestrations
		rejectAll = filters.RejectAllOrchestrations
	}
	if rejectAll {
		return false
	}
	if len(candidates) == 0 {
		return true
	}
	for _, filter := range candidates {
		if !strings.EqualFold(filter.Name, name) {
			continue
		}
		if len(filter.Versions) == 0 || slices.ContainsFunc(filter.Versions, func(candidate string) bool {
			return strings.EqualFold(candidate, version)
		}) {
			return true
		}
	}
	return false
}

func matchesEntityWorkItemFilters(filters *WorkItemFilters, name string) bool {
	if filters == nil {
		return true
	}
	if filters.RejectAllEntities {
		return false
	}
	if len(filters.Entities) == 0 {
		return true
	}
	return slices.Contains(filters.Entities, name)
}

func (w *TaskHubGrpcWorker) abandonOrchestration(
	ctx context.Context,
	client protos.TaskHubSidecarServiceClient,
	completionToken string,
) workItemSettlement {
	return w.abandon(ctx, "orchestration", completionToken, func(callCtx context.Context) error {
		_, callErr := client.AbandonTaskOrchestratorWorkItem(callCtx, &protos.AbandonOrchestrationTaskRequest{
			CompletionToken: completionToken,
		})
		return callErr
	})
}

func (w *TaskHubGrpcWorker) abandonActivity(
	ctx context.Context,
	client protos.TaskHubSidecarServiceClient,
	completionToken string,
) workItemSettlement {
	return w.abandon(ctx, "activity", completionToken, func(callCtx context.Context) error {
		_, callErr := client.AbandonTaskActivityWorkItem(callCtx, &protos.AbandonActivityTaskRequest{
			CompletionToken: completionToken,
		})
		return callErr
	})
}

func (w *TaskHubGrpcWorker) abandonEntity(
	ctx context.Context,
	client protos.TaskHubSidecarServiceClient,
	completionToken string,
) workItemSettlement {
	return w.abandon(context.WithoutCancel(ctx), "entity", completionToken, func(callCtx context.Context) error {
		_, callErr := client.AbandonTaskEntityWorkItem(callCtx, &protos.AbandonEntityTaskRequest{
			CompletionToken: completionToken,
		})
		return callErr
	})
}

func (w *TaskHubGrpcWorker) abandon(ctx context.Context, kind, token string, action func(context.Context) error) workItemSettlement {
	if token == "" {
		w.logger.Warnf("cannot abandon %s work item without a completion token", kind)
		return workItemUnsettled
	}
	err := w.executeRPCWithRetry(ctx, "abandon "+kind+" task", action)
	if w.assumeWorkItemGone(err) {
		w.logger.Warnf("%s work item was no longer available before abandonment", kind)
		return workItemOwnershipLost
	} else if err != nil {
		w.logger.Errorf("failed to abandon %s work item: %v", kind, err)
		return workItemUnsettled
	}
	return workItemAbandoned
}

func (w *TaskHubGrpcWorker) executeRPCWithRetry(
	ctx context.Context,
	operation string,
	action func(context.Context) error,
) error {
	var lastErr error
	for attempt := 1; attempt <= w.options.transientRetryMaxAttempts; attempt++ {
		callCtx, cancel := context.WithTimeout(ctx, w.options.rpcTimeout)
		lastErr = action(callCtx)
		cancel()
		if lastErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !isTransientWorkerRPCError(lastErr) {
			return fmt.Errorf("%s failed with a non-retryable error: %w", operation, lastErr)
		}
		if attempt == w.options.transientRetryMaxAttempts {
			break
		}
		if err := w.wait(ctx, w.retryDelay(attempt)); err != nil {
			return err
		}
	}
	return fmt.Errorf("%s failed after %d attempts: %w", operation, w.options.transientRetryMaxAttempts, lastErr)
}

// retryDelay returns the deterministic delay before the given attempt. Delays
// double from the configured base and never leave [base, max].
func (w *TaskHubGrpcWorker) retryDelay(attempt int) time.Duration {
	delay := w.options.transientRetryBaseDelay
	for i := 1; i < attempt; i++ {
		next := doubleDurationBounded(delay, w.options.transientRetryMaxDelay)
		if next == delay {
			break
		}
		delay = next
	}
	return delay
}

func isTransientWorkerRPCError(err error) bool {
	if errors.Is(err, ErrStreamedHistoryLimitExceeded) {
		return false
	}
	grpcStatus, ok := status.FromError(err)
	if !ok {
		return false
	}
	if grpcStatus.Code() == codes.NotFound {
		return false
	}
	return isTransientWorkerGRPCStatus(grpcStatus)
}

// Without stream recovery, preserve the existing terminal handling. With
// recovery, NotFound can also precede the backend's token lookup: attempt
// abandonment after a completion error and drain only if it is unconfirmed.
func (w *TaskHubGrpcWorker) assumeWorkItemGone(err error) bool {
	return !w.options.recoverUnsettled && status.Code(err) == codes.NotFound
}

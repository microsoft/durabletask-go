# Durable Task SDK for Go

[![Build](https://github.com/microsoft/durabletask-go/actions/workflows/pr-validation.yml/badge.svg)](https://github.com/microsoft/durabletask-go/actions/workflows/pr-validation.yml)

> This SDK is currently in **beta**.

This SDK lets you write reliable business logic in Go. You write the logic as normal Go code. The SDK calls this logic an *orchestration*.

You write the orchestrations, activities, and entities. [Azure Durable Task Scheduler](https://learn.microsoft.com/azure/azure-functions/durable/durable-task-scheduler/durable-task-scheduler) (DTS) keeps the durable state. DTS also dispatches the work and recovers the work after a failure.

DTS is the only supported runtime. This SDK does not include a storage backend.

The SDK provides two roles:

- A **management client** starts orchestrations and reads their state.
- A **worker** runs your registered orchestrators, activities, and entities.

## Features

### Basic features

You need these features for almost all applications.

| Feature | Description |
| --- | --- |
| Orchestrations | Write a workflow as a Go function. DTS saves the progress after each step. |
| Activities | Call a function that does work with side effects, for example an HTTP request. |
| Retries and failure handling | Retry a failed task with a policy. Read the cause from typed errors. |
| Orchestration management | Start, query, wait for, terminate, suspend, resume, and purge an orchestration. |

### Common patterns

Most applications use one or more of these patterns.

| Feature | Description |
| --- | --- |
| Fan-out and fan-in | Start many activities in parallel. Then wait for all of the results. |
| Durable timers | Wait for a time period. The timer stays correct after a restart. |
| External events | Stop the orchestration until an external system sends an event. |
| Sub-orchestrations | Call one orchestration from a different orchestration. |
| Durable entities | Keep addressable state. An entity does its operations one at a time. |

### Advanced features

Use these features for large systems or for special conditions.

| Feature | Description |
| --- | --- |
| Task versions | Register more than one implementation under the same logical name. |
| Data converters | Replace the default JSON serialization of your payloads. |
| Large payloads | Keep large payloads in Azure Blob Storage and send a reference token. |
| Tags and trace context | Attach user tags to actions. Send the caller trace context to DTS. |
| [Distributed tracing](./tracing/README.md) | Opt in to replay-aware client and worker OpenTelemetry spans through your application's provider. DTS doesn't emit durable spans itself. |
| Replay-hazard analysis | Find nondeterministic orchestrator code with `cmd/orchestratorvet`. |
| History export (preview) | Copy terminal orchestration histories to Azure Blob Storage. |
| In-process testing | Run orchestrations in a test with an in-memory service and `durabletasktest`. |

## Quick start

This project needs Go 1.26 or later.

1. Start the [DTS emulator](https://learn.microsoft.com/azure/azure-functions/durable/durable-task-scheduler/quickstart-durable-task-scheduler). Use any OCI runtime:

   ```bash
   docker run -d -p 8080:8080 -p 8082:8082 \
     -e DTS_TASK_HUB_NAMES=default \
     mcr.microsoft.com/dts/dts-emulator:latest
   ```

   The dashboard runs on port `8082`.

2. Set the connection string:

   ```bash
   export DTS_CONNECTION_STRING="Endpoint=http://localhost:8080;TaskHub=default;Authentication=None"
   ```

3. Run a sample:

   ```bash
   go run ./samples/durabletaskscheduler
   ```

## Connection to DTS

The [`durabletaskscheduler`](./durabletaskscheduler) package is the integration surface. The package validates your connection string and supplies Azure token credentials. It owns the management connection separately from the worker's connection group. Each worker has one intake connection and three dedicated completion connections by default, while retaining one identity and executor. Use `durabletaskclient.WithWorkerCompletionConnections(n)` to tune the completion budget from 1 to 8; isolation cannot be disabled. The worker stream recovers after a network failure.

```go
options, err := durabletaskscheduler.NewOptionsFromConnectionString(
    os.Getenv("DTS_CONNECTION_STRING"))
if err != nil {
    return err
}

registry := task.NewTaskRegistry()
if err := registry.AddOrchestratorN("ActivitySequence", ActivitySequence); err != nil {
    return err
}
if err := registry.AddActivityN("SayHello", SayHello); err != nil {
    return err
}

logger := api.DefaultLogger()

// The management client schedules orchestrations and reads their state.
client, err := durabletaskscheduler.NewClient(ctx, options, logger)
if err != nil {
    return err
}
defer client.Close()

// The worker executes the registered orchestrators and activities.
worker, err := durabletaskscheduler.NewWorker(
    options, registry, logger, durabletaskclient.WithAutoWorkItemFilters())
if err != nil {
    return err
}
if err := worker.Start(ctx); err != nil {
    return err
}
defer worker.Shutdown(ctx)

id, err := client.ScheduleNewOrchestration(ctx, "ActivitySequence")
if err != nil {
    return err
}
metadata, err := client.WaitForOrchestrationCompletion(ctx, id)
```

In this example, `durabletaskclient` is the import alias for the [`client`](./client) package.

Management clients also read the orchestration history and the recurring interval schedules. These APIs do not expose the generated protobuf messages.

For more information, read the [DTS transport guide and feature matrix](./durabletaskscheduler/README.md).

## Samples

Each sample connects to the task hub in `DTS_CONNECTION_STRING`. Set that variable first. Then run `go run ./samples/<name>`.

The [complete feature-to-sample catalogue](./samples/README.md) covers the SDK's
feature families and documents how to run and validate each example. These are
useful starting points:

| Sample | Description |
| --- | --- |
| [durabletaskscheduler](./samples/durabletaskscheduler) | Connect to DTS and call activities in sequence. |
| [parallel](./samples/parallel) | Run activities in parallel. |
| [externalevents](./samples/externalevents) | Wait for an event from an external system. |
| [retries](./samples/retries) | Retry an activity after a failure. |
| [entity](./samples/entity) | Use durable entities. |
| [exporthistory](./samples/exporthistory) | Export orchestration histories to Azure Blob Storage. |
| [distributedtracing](./samples/distributedtracing) | Send trace data to an OpenTelemetry collector. |

Some samples need additional services:

- `distributedtracing` is a separate Go module and uses a local OTLP collector. Run it with `cd samples/distributedtracing && go run .`.
- `exporthistory` and `largepayloads` need blob storage; see their READMEs for the storage connection variables.
- `authentication` requires a real Azure identity and DTS endpoint. `serviceoperations` performs hub-wide cleanup; read its warning before running it.

Most samples use the shared helper [`samples/internal/dtssample`](./samples/internal/dtssample). The helper reads `DTS_CONNECTION_STRING`, opens the client, and starts the worker. The `exporthistory` sample does not use the helper. That sample needs the client before it registers the export system tasks.

## Orchestrations in Go

### Pattern 1: Activity sequence

An activity sequence is the most simple pattern. The orchestrator calls the activities one after the other.

```go
// ActivitySequenceOrchestrator makes three activity calls in sequence.
// It returns the results as an array.
func ActivitySequenceOrchestrator(ctx *task.OrchestrationContext) (any, error) {
	var helloTokyo string
	if err := ctx.CallActivity("SayHello", task.WithActivityInput("Tokyo")).Await(&helloTokyo); err != nil {
		return nil, err
	}
	var helloLondon string
	if err := ctx.CallActivity("SayHello", task.WithActivityInput("London")).Await(&helloLondon); err != nil {
		return nil, err
	}
	var helloSeattle string
	if err := ctx.CallActivity("SayHello", task.WithActivityInput("Seattle")).Await(&helloSeattle); err != nil {
		return nil, err
	}
	return []string{helloTokyo, helloLondon, helloSeattle}, nil
}

// SayHelloActivity returns a greeting. An orchestrator function can call it.
func SayHelloActivity(ctx task.ActivityContext) (any, error) {
	var input string
	if err := ctx.GetInput(&input); err != nil {
		return "", err
	}
	return fmt.Sprintf("Hello, %s!", input), nil
}
```

Full sample: [samples/durabletaskscheduler](./samples/durabletaskscheduler).

### Pattern 2: Fan-out and fan-in

In this pattern, the orchestrator starts many activities in parallel. Then it waits for all of the results. This example does not show the `GetDevicesToUpdate` and `UpdateDevice` activities.

```go
// UpdateDevicesOrchestrator runs activities in parallel.
func UpdateDevicesOrchestrator(ctx *task.OrchestrationContext) (any, error) {
	// Get a dynamic list of devices to update.
	var devices []string
	if err := ctx.CallActivity("GetDevicesToUpdate").Await(&devices); err != nil {
		return nil, err
	}

	// Start a dynamic number of tasks in parallel. Do not wait for the results now.
	tasks := make([]task.Task, len(devices))
	for i, id := range devices {
		tasks[i] = ctx.CallActivity("UpdateDevice", task.WithActivityInput(id))
	}

	// All tasks are started. Wait for the results and calculate the success rate.
	successCount := 0
	for _, task := range tasks {
		var succeeded bool
		if err := task.Await(&succeeded); err == nil && succeeded {
			successCount++
		}
	}

	return float32(successCount) / float32(len(devices)), nil
}
```

Full sample: [samples/parallel](./samples/parallel).

To check whether a task has finished without blocking, call `task.IsCompleted(t)`. A task counts as finished when it succeeds, fails, or is canceled. The check doesn't consume the result, so call `Await` to read it. The check reflects the current replay position. After `WhenAny` or `Select` wakes on a completion, only the selected task is guaranteed to be complete. Other completions in the same batch become visible only after the orchestration waits again. A loop that only polls never lets a task finish, so wait with `Await`, `WhenAny`, or `Select`. The [externalevents](./samples/externalevents) sample checks for a stop request between checkpoints.

### Pattern 3: External events

An orchestration can wait for input from an external system. For example, an approval workflow waits for a signal from a user. Use the `WaitForSingleEvent` method to stop the orchestration until the event comes.

Set a timeout value to limit the wait time. Use `-1` for an infinite timeout.

```go
// ExternalEventOrchestrator waits 30 seconds for a "Name" event.
func ExternalEventOrchestrator(ctx *task.OrchestrationContext) (any, error) {
	var nameInput string
	if err := ctx.WaitForSingleEvent("Name", 30*time.Second).Await(&nameInput); err != nil {
		// The timeout expired.
		return nil, err
	}

	return fmt.Sprintf("Hello, %s!", nameInput), nil
}
```

Use the `RaiseEvent` method of the client to send an event.

```go
id, _ := client.ScheduleNewOrchestration(ctx, "ExternalEventOrchestrator")

// Ask the user for a name and send the name to the orchestrator.
go func() {
	fmt.Println("Enter your first name: ")
	var nameInput string
	fmt.Scanln(&nameInput)

	client.RaiseEvent(ctx, id, "Name", api.WithEventPayload(nameInput))
}()
```

DTS keeps each event in the orchestration state. The orchestration reads the event when it calls `WaitForSingleEvent` with the same event name.

Two rules control the order:

- If more than one live wait uses the same event name, the newest wait gets the next event. This rule is last in, first out. It agrees with the Durable Task .NET replay contract.
- If an event arrives before any wait, DTS keeps the event. The orchestration then reads these events in arrival order. This rule is first in, first out.

A wait stays live until it gets an event, times out, or is canceled. This is true even if the wait lost a `WhenAny` race. A live wait that no code awaits still takes the next event with its name. To keep the event for later code, cancel the losing wait with `ctx.WithCancel`. You can also read events with `task.NewEventChannel` and `ctx.Select`. A channel keeps an event until a `Select` case receives it.

With `task.WithKeepUnprocessedEvents`, `ContinueAsNew` moves the undelivered events to the next execution. This includes an event that arrives in the same work item after the orchestrator function returns, even if a wait for that name is still live.

Full sample: [samples/externalevents](./samples/externalevents).

### Pattern 4: Retries and failure handling

An activity or a sub-orchestration that fails returns a `*task.TaskFailedError`. An entity call that fails returns a `*task.EntityOperationFailedError`. Both errors contain an `api.FailureDetails` value. This value holds the error type, the message, the stack trace, the inner failure, the non-retriable marker, and the custom properties.

```go
err := ctx.CallActivity("ChargeCard").Await(nil)
var failed *task.TaskFailedError
if errors.As(err, &failed) {
	fmt.Printf("%s failed: %s\n", failed.TaskName, failed.FailureDetails)
}
```

Attach a retry policy to call a failed task again:

```go
policy := &task.RetryPolicy{
	MaxAttempts:          3,
	InitialRetryInterval: time.Second,
	Handle: func(retry task.RetryContext) bool {
		return !retry.LastFailure.IsCausedBy(api.ErrorTypeActivityTaskNotFound)
	},
}
```

Obey these rules when you write a retry handler:

- The handler runs again during replay. Do not do I/O in the handler. Do not read the wall clock in the handler.
- The retry options copy the policy when you make the option. Validation does not change your policy value.
- If the next backoff goes past `RetryTimeout`, the SDK stops the retries. The SDK makes this decision from the failure event, so the result is stable across replay and redelivery.
- Some failures are non-retriable and skip your handler. Missing activity registrations, missing entity registrations, and version mismatches are non-retriable.

`OrchestrationContext.Context()` is separate from the host context of the worker. It holds only the persisted orchestration identity and context fields. It never holds host values, deadlines, or cancellation. Use durable timers and task cancellation scopes to control the orchestration. Use `ctx.Logger()` for replay-safe logging. Use the activity context for host cancellation and for outbound I/O.

Full sample: [samples/retries](./samples/retries).

### Selectable coroutine channels

Use `task.NewChannel[T](ctx, capacity)` to pass values between `ctx.Go` branches
inside one orchestration. Capacity zero requires a sender/receiver rendezvous;
positive capacity provides a bounded FIFO buffer. This is separate from
`task.NewEventChannel`, which receives events raised by clients or other
orchestrations.

```go
results := task.NewChannel[int](ctx, 0)
ctx.Go(func(branch *task.OrchestrationContext) {
	var value int
	if err := branch.CallActivity("Calculate").Await(&value); err != nil {
		panic(err)
	}
	results.Send(branch, value)
})
value := results.Receive(ctx)
```

`Send` and `Receive` are the durable equivalents of Go's `ch <- value` and
`value := <-ch`. `SendErr` and `ReceiveErr` return `task.ErrTaskCanceled` if the
waiting scope is canceled before the operation commits; the convenience forms
panic on cancellation. A committed exchange is not undone by later
cancellation. Values are passed by assignment without serialization, like Go
channels; do not mutate shared values concurrently or make replay-unsafe values
in orchestration code.

Use the existing selector to wait for channel operations alongside durable
tasks and external events:

```go
ctx.Select(
	task.OnReceive(results, func(value int) { /* process value */ }),
	task.OnEvent(task.NewEventChannel[string](ctx, "Stop"), func(string) {
		/* request cancellation of branch operations */
	}),
	task.OnTask(timer, func(task.Task) { /* handle timeout */ }),
)
```

`task.OnSend(channel, value, handler)` is the send equivalent. Only the winning
case sends or consumes a value. For an unbuffered exchange, both selections
commit their channel cases before either callback runs. Each callback executes
in its own selecting coroutine. Task and external event readiness is ordered
by history; channel readiness is ordered deterministically by the SDK scheduler.
Argument order breaks ties, but does not give a stop event priority over an
earlier ready result. A repeated case within one `Select` is treated as its
first occurrence and registered only once; cases can also be reused by later calls.

Channel waits yield to the SDK, allowing other branches to schedule activities.
When all branches are waiting and available history is exhausted, the execution
unloads and its durable actions are dispatched. Replay reconstructs branches,
buffers, and exchanges; channels do not keep goroutines alive between turns.
Never use native Go channels or native `select` inside an orchestrator.

If channel operations are waiting with no runnable coroutine, pending durable
task, or external event wait, the SDK fails the orchestration with
`task.ErrOrchestrationDeadlock` rather than leaving an unrecoverable local
cycle silently stuck. Detection is conservative: pending durable work prevents
this diagnosis even if application logic will still be unable to progress.
It cannot detect arbitrary application loops that never yield. Channels have
no close operation; use known result counts, explicit completion messages, or
cancellation to finish receivers.

`ctx.IsCanceled()` inspects applied cancellation of the durable scope, not the
host Go context. Cancellation requested by a `WithCancel` cancel function is
applied at the next scheduler boundary. Canceling a scope releases its pending
channel operations without closing the shared channel or canceling other
scopes. It does not guarantee an already-dispatched activity stops remotely.
Join uncanceled coroutine wrappers when cleanup must finish before returning.

Full sample: [samples/coroutines](./samples/coroutines).

### Deferred work and cooperative cleanup

A root or child coroutine's defers can schedule and await durable work during
normal return, error return, or an application panic. A deferred `Await` can
span turns: replay resumes the cleanup before that coroutine completes.

Forced unloading is different. At the end of a waiting turn, or when the
orchestration ends with waiting children, Go unwinds their stacks. Durable
operations in those defers panic with `task.ErrTaskBlocked` before changing
durable state. Never recover this signal. The rest of that deferred function
is skipped, but other defers still run. Termination does not run business cleanup.

`ctx.Logger()` suppresses replay and forced-unload output without changing
`ctx.IsReplaying`. Other local defers, such as metrics or `span.End`, can run
every turn. Keep local-resource cleanup separate from durable cleanup.

To finish child cleanup before completion, run the child on the uncanceled
root, cancel only its body operations, and join it. A coroutine canceled before
it starts is skipped, so do not rely on a `Done` deferred inside `child.Go`.

```go
func CleanupOrchestrator(ctx *task.OrchestrationContext) (any, error) {
	work, cancel := ctx.WithCancel()
	group := ctx.NewWaitGroup()
	var childErr error
	group.Add(1)
	ctx.Go(func(cleanup *task.OrchestrationContext) {
		defer group.Done()
		defer func() {
			childErr = errors.Join(childErr, cleanup.CallActivity("Cleanup").Await(nil))
		}()
		childErr = work.WaitForSingleEvent("work", -1).Await(nil)
		if childErr == task.ErrTaskCanceled {
			childErr = nil // The body cancellation is expected; cleanup errors are not.
		}
	})
	if err := ctx.WaitForSingleEvent("stop", -1).Await(nil); err != nil {
		return nil, err
	}
	cancel()
	group.Wait(ctx)
	return nil, childErr
}
```

The `Cleanup` activity must act only on resources this workflow owns and must
be idempotent, since activity delivery is at least once. For multiple children,
keep separate error slots and combine them after joining.

Unlike `Await`, `Select` and `WaitGroup.Wait` panic on cancellation; wrap those
body operations with a handler that recovers only the exact
`task.ErrTaskCanceled` value and re-panics everything else.

Use a deferred function when scheduling itself should be deferred.
`defer ctx.CallActivity("Cleanup").Await(nil)` schedules the activity immediately
and defers only the await.

### Orchestration management

Use a `TaskRegistry` to register your orchestrator, activity, and entity functions. Then use the client from `durabletaskscheduler.NewClient` to control the orchestrations.

```go
r := task.NewTaskRegistry()
r.AddOrchestratorN("ActivitySequence", ActivitySequenceOrchestrator)
r.AddActivityN("SayHello", SayHelloActivity)

id, err := client.ScheduleNewOrchestration(ctx, "ActivitySequence")
if err != nil {
  panic(err)
}

metadata, err := client.WaitForOrchestrationCompletion(ctx, id)
if err != nil {
  panic(err)
}

fmt.Printf("orchestration completed: %v\n", metadata)
```

This example does not show the client and worker setup. Read [Connection to DTS](#connection-to-dts) for that code.

The client also does these operations, if the connected service supplies them:

- Query the instances with a limit. List the instance IDs.
- Restart an orchestration.
- Rewind a failed orchestration without repeating successful activities.
- Purge in a batch or with a filter.
- Terminate an orchestration.
- Read the tags and the worker capabilities.

The SDK does not expose skip-graceful-termination operations.

`RewindInstance(ctx, id, api.WithRewindReason("dependency repaired"))` only
enqueues recovery. Observe a **new execution ID** and its final status separately;
an immediate completion wait can still return the previous failed execution.
The worker replaces failed history using the same protocol as the Python SDK,
and DTS recursively rewinds failed children. The Go worker rejects replacement
when additional durable events follow a failed activity or child operation;
handled failures followed by more work, retry timers, and some concurrent
histories require a new orchestration instead. See the [rewind sample](./samples/rewind) and
[rewind behavior and limitations](./durabletaskscheduler/README.md#rewind).

To read a long history, use `StreamOrchestrationHistory`. This method reads the history one part at a time. If you buffer the history instead, the SDK applies a validated event cap.

`GetOrchestrationHistory` and `StreamOrchestrationHistory` also check the execution ID in the history's `ExecutionStarted` events. When they do not identify the requested execution, the error wraps `api.ErrHistoryExecutionMismatch`; use `errors.Is` to detect it. A successful pinned read therefore returns only the requested execution's history. A pinned stream holds the events before the first `ExecutionStarted` event until it confirms the execution, so its handler never receives another execution's events. Whether the history of an earlier execution, for example one replaced by ContinueAsNew, can still be read depends on the backend.

## Durable entities

A durable entity is an addressable object that holds state. An entity does its operations one at a time.

```go
type Counter struct {
	task.EntityObjectBase[CounterState]
}

type CounterState struct {
	Value int `json:"value"`
}

func (counter *Counter) Add(amount int) {
	counter.State().Value += amount
}

func (counter *Counter) Get() int {
	return counter.State().Value
}

counterFactory := task.NewEntityObjectFactory[CounterState, *Counter](
	func(task.EntityFactoryContext) (*Counter, error) {
		return new(Counter), nil
	},
)
registry.AddEntityFactoryN("counter", counterFactory)
counter := api.NewEntityID("counter", "orders")

client.SignalEntity(ctx, counter, "Add", api.WithSignalInput(1))

registry.AddOrchestratorN("read-counter", func(ctx *task.OrchestrationContext) (any, error) {
	var value int
	err := ctx.CallEntity(counter, "Get").Await(&value)
	return value, err
})
```

The SDK supports raw entity functions, state-struct dispatch, and persistent entity objects with separate durable state. Entity factories run once per operation batch, may run concurrently across batches, and can capture dependencies. A factory can return batch cleanup, and an entity object can implement `task.EntityBatchCloser`. Shared functions registered with `AddEntityN` must be thread-safe. Entity IDs use the compact JSON form `"@name@key"`. Reflected operations can use `task.OptionalEntityInput[T]` when input is optional.

The SDK also supports scheduled signals, orchestration calls, entity-to-entity signals, queries, cleanup, and ordered critical sections across more than one entity.

Multi-entity locks use lexicographic ordering of serialized `@name@key` IDs,
matching the Python SDK's ordering. The .NET SDK currently orders the name and
key separately using culture-sensitive comparison. These orders can differ,
even for names such as `counter` and `counter2`. Do not use Go/Python and .NET
orchestrations to acquire overlapping multi-entity lock sets concurrently;
different acquisition orders can deadlock. Keep those lock sets isolated until
the SDKs share an ordering contract.

When upgrading from a pre-release build that retained canceled lock acquisitions,
complete or terminate affected orchestrations on the old workers first. Releasing
an abandoned acquisition as soon as its grant arrives changes the action sequence
relative to older histories that released it only at orchestration completion.

Entity names and operation names are matched case-insensitively using the same invariant rule as the .NET SDK, so a name resolves to the same entity in both SDKs.

The DTS worker accepts only V2 entity work items (`EntityRequestV2`).

Full sample: [samples/entity](./samples/entity).

## Task versions

An orchestrator or an activity can have more than one implementation under the same logical name. The registry identity contains the name and the version. The registry ignores letter case.

```go
registry.AddOrchestratorNVersion("orders", "v1", ordersV1)
registry.AddOrchestratorNVersion("orders", "v2", ordersV2)
registry.AddActivityNVersion("charge", "v2", chargeV2)
```

Dispatch obeys these rules:

- An exact match of the name and the version has priority.
- A versioned request uses an unversioned registration only if the logical name has no versioned registrations.
- An activity uses the version of its parent orchestration. To select a different version, supply `task.WithActivityVersion`. To request the unversioned activity, supply `""`.
- A sub-orchestration uses `VersioningOptions.DefaultVersion`. You can override this value.
- `task.WithContinueAsNewVersion` moves the next execution to a different version. This change happens at a deterministic ContinueAsNew boundary. To go back to an unversioned registration, use `task.UnversionedTaskVersion`.

Set `durabletaskscheduler.Options.Versioning` to configure the management client and the worker together. The reject and fail strategies for a version mismatch stay available for rolling deployments.

## Data converters

`api.DataConverter` controls how the SDK serializes your payloads. The default converter is `api.JSONDataConverter`. It keeps the existing `encoding/json` wire format.

Set `durabletaskscheduler.Options.DataConverter` one time. The SDK gives the converter to the management client and to the worker.

The converter applies to the typed payloads. These payloads include the orchestration, activity, entity, event, status, management, metadata, and ContinueAsNew values.

The converter does not apply to these values:

- The `WithRaw*` options.
- The serialized metadata fields.
- The failure metadata.
- The large-payload reference descriptors.

The SDK does not save the identity of the converter. A new converter must continue to decode the payloads from your earlier deployments.

## Tags, trace context, and turn limits

Use `api.WithTags`, `task.WithActivityTags`, and `task.WithSubOrchestrationTags` to attach user tags. An activity and a sub-orchestration inherit the tags of the parent orchestration. A tag on the action has priority over an inherited tag. The completion actions carry the current tags, so ContinueAsNew keeps them.

Activities, sub-orchestrations, and ContinueAsNew do not add owning-orchestration
identity tags. Without caller tags or context fields, their tag maps
are absent on the wire, matching .NET's default automatic-tag behavior. Go keeps
its user-tag inheritance and immutable context-field propagation; when either is
present, the encoding marker separates user tags from context fields.
Distributed trace context remains a separate protocol field.

Activity contexts expose the activity's own name, version, and task ID in
`api.ActivityContextInfo`, and the owning instance ID in
`api.OrchestrationContextInfo`. Orchestrator contexts obtain their full identity
from native history fields, including after sub-orchestration starts and
ContinueAsNew version changes.

The client sends the caller's trace context, including its sampling decision and tracestate, when it schedules an orchestration or signals an entity. By default, the worker propagates action trace contexts without emitting Durable Task spans. DTS persists and forwards trace context but doesn't emit durable spans either. Opt-in tracing adds replay-aware client and worker spans through your application's provider. V2 entity requests do not carry per-operation trace context, so entity execution spans are independent roots.

Use `task.OrchestrationOptions.MaxEventsPerTurn` to limit the new events in one turn. If the worker uses only part of a batch, it sets `numEventsProcessed`. DTS then keeps the remaining events for the next replay. This count obeys the DTS work-item rules. The orchestration control markers do not count against the limit.

To control instance-ID reuse, configure `api.OrchestrationIDReusePolicy.DedupeStatuses`:

| Value | Result |
| --- | --- |
| A status in the list | The new start is rejected. |
| A status that is not in the list | DTS can terminate the instance and replace it. |
| A nil slice | The service default applies. |
| An empty non-nil slice | Replacement is permitted for every reusable status. |

## Large payloads

To externalize large payloads, set `durabletaskscheduler.Options.LargePayloads` to an `*api.LargePayloadOptions` value. This value holds an `api.LargePayloadStore` that saves the bytes. It also holds an `api.LargePayloadResolver` that reads the bytes back. The SDK applies the option to the management client and to the worker.

The [`payload`](./payload) package includes Azure Blob Storage support. It emits the same self-describing `blob:v2` tokens as the .NET SDK.
Reads default to the configured storage endpoint and container. Use
`AllowAllContainersInConfiguredAccount` for primary account-wide reads or
`AdditionalAccountURLs` for identity-authenticated reads of explicitly listed
accounts. See [large payload configuration](./durabletaskscheduler/README.md#large-payloads).

## Distributed tracing

Tracing is opt-in. Without tracing options, the SDK propagates W3C trace context
but emits no spans. DTS persists and forwards that context, but it doesn't emit
durable orchestration, activity, or timer spans or export spans to your
backend. To see durable spans next to your application telemetry, enable SDK
tracing with an OpenTelemetry provider that your application owns:

```go
func ConfigureOTLPTracing(ctx context.Context) (*sdktrace.TracerProvider, error) {
	exp, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpoint("localhost:4318"),
		otlptracehttp.WithInsecure(),
	)
	if err != nil {
		return nil, err
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName("sample-app")),
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
	)
	if err != nil {
		return nil, err
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		tracing.WithIDGenerator(nil),
		tracing.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	return tp, nil
}
```

Pass the provider to each surface you want to trace, and shut down in order:
the worker, then the client, then the provider.

```go
func run(ctx context.Context) (err error) {
	tp, err := ConfigureOTLPTracing(ctx)
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err = errors.Join(err, tp.Shutdown(shutdownCtx))
	}()

	worker, err := durabletaskscheduler.NewWorker(options, registry, logger,
		durabletaskclient.WithWorkerTracerProvider(tp))
	if err != nil {
		return err
	}
	managementClient, err := durabletaskscheduler.NewClient(ctx, options, logger,
		durabletaskclient.WithTracerProvider(tp))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, managementClient.Close()) }()
	if err := worker.Start(ctx); err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err = errors.Join(err, worker.Shutdown(shutdownCtx))
	}()

	// Schedule and wait for orchestrations.
	return nil
}
```

Deferred calls run in reverse order, so the worker shuts down first, the client
closes next, and the provider flushes last. The worker provider must use
**both** tracing wrappers. They let the worker reconstruct completed spans with
persisted identities and consistent sampling decisions across replay. The worker
rejects a provider that is missing either wrapper with an error that wraps
`tracing.ErrUnsupportedTracerProvider`.

The trace tree is caller -> create orchestration PRODUCER -> orchestration
SERVER -> activity or sub-orchestration CLIENT -> execution SERVER, plus timer
INTERNAL and event-send PRODUCER spans. Each orchestration execution has one
logical span that's exported when the execution finishes, not one span per
replay. Activity spans are active in `ActivityContext.Context()`, so your HTTP
and database spans nest under them. Telemetry is best effort in both
directions: retried or redelivered work can export duplicate spans, and spans
can be lost if a completion is accepted but its reply is lost.

Entity spans follow DurableTask.Core names and kinds. V2 entity execution spans
are independent roots because entity operations carry no parent context. Event
receipt emits no CONSUMER span and doesn't join the sender's trace. If another
component also emits durable spans for the same work into your backend, enable
only one source.

The [tracing guide](./tracing/README.md) has the full span catalog, the
difference between logical and execution-turn spans, the limitations, and a
parity table for the .NET, Python, and JavaScript SDKs. The
[distributed tracing sample](./samples/distributedtracing) exports durable and
application HTTP spans to a real OTLP collector and verifies that the collector
received them.

## History export (preview)

> [!WARNING]
> This package is a preview. The exported API can change without a major version. The saved shape of the `ExportJob` entity state and the names of the system tasks can also change. Extended sessions are not supported.

The [`exporthistory`](./exporthistory) package copies terminal orchestration histories to Azure Blob Storage. The output format is gzip-compressed JSONL.

The package uses a durable entity for the job state. It also uses an operation orchestrator, an export orchestrator, and two activities. One activity lists the instances. The other activity exports them.

```go
store, err := exporthistory.NewAzureBlobHistoryStore(exporthistory.AzureBlobHistoryStoreOptions{
    ConnectionString: storageConnectionString,
    ContainerName:    "history-exports",
})
err = exporthistory.Register(registry, exporthistory.WorkerOptions{
    Source: taskHubClient, // supplies ListInstanceIDs and orchestration history
    Store:  store,
})
worker, err := durabletaskscheduler.NewWorker(options, registry, logger,
    durabletaskclient.WithAutoWorkItemFilters(),
    exporthistory.WithExportHistory(),
)

exportClient, err := exporthistory.NewClient(taskHubClient, exporthistory.ClientOptions{
    ContainerName: "history-exports",
})
job, err := exportClient.CreateJob(ctx, exporthistory.JobCreationOptions{
    Mode:              exporthistory.ExportModeBatch,
    CompletedTimeFrom: from,
    CompletedTimeTo:   to,
})
description, err := job.Describe(ctx)
```

The package supports batch jobs and continuous jobs. It also supports durable checkpoints, terminal-status filters, and a per-batch instance limit. It collects the failures. It returns typed errors for validation, not-found, and invalid-transition conditions.

Each successful `Create` reserves a new generation-specific orchestration ID, exposed as `description.OrchestratorInstanceID`. Only the current generation can change job state, though older work can briefly remain in flight. Recreation retains previous generations' orchestration histories. `Delete` captures the ID of the generation it removes and cleans only that ID, so concurrent recreation is safe. Legacy export jobs and mixed .NET/older Go export-history workers are not supported.

Each exported object is an opaque gzip file. The name ends with `.jsonl.gz`. The content type is `application/gzip`. The object has no `Content-Encoding` header. Every reader therefore gets the bytes that the object name promises.

For more information, read the [export history guide](./exporthistory/README.md). See also the [sample](./samples/exporthistory).

## Testing orchestrations

The `durabletasktest` package runs your orchestrations, activities, and entities in your test process. It starts an in-memory Durable Task service, a worker for your registry, and a connected client. By default the parts talk over an in-memory gRPC transport, so the test needs no emulator, network port, or Azure resource. The worker, executor, and client are the same code that runs against DTS.

```go
func TestGreeting(t *testing.T) {
    registry := task.NewTaskRegistry()
    registry.AddOrchestratorN("Greeting", greeting)
    registry.AddActivityN("SayHello", func(ctx task.ActivityContext) (any, error) {
        return "Hello, test!", nil // Stub the real activity.
    })

    host := durabletasktest.New(t, registry) // Closed when the test ends.
    id, err := host.Client().ScheduleNewOrchestration(t.Context(), "Greeting")
    require.NoError(t, err)
    metadata, err := host.Client().WaitForOrchestrationCompletion(t.Context(), id)
    require.NoError(t, err)
    require.Equal(t, api.RUNTIME_STATUS_COMPLETED, metadata.RuntimeStatus)
}
```

To isolate an orchestration from its dependencies, register stub activities and sub-orchestrators in the test registry. You can use the client to raise events, suspend, resume, terminate, restart, rewind, query, and purge instances, and read history. Register entities in the same registry to test entity calls, signals, and critical sections. You can use the client to signal, get, query, and clean entities.

To connect a client or worker of the test's own, for example one with gRPC interceptors, or a worker in another process, give the host a TCP or Unix socket listener with `durabletasktest.WithListener`, such as one from `net.Listen("tcp", "127.0.0.1:0")`, and connect to `host.Address()`. With a nil registry, the host serves only the service and runs no worker of its own, so the workers that connect to it take all the work. Otherwise the host's worker accepts every work item by default, and a worker outside the host fails the work items it hasn't registered, so give both workers `client.WithAutoWorkItemFilters()`; `durabletasktest.WithWorkerOptions` passes it to the host's worker. Connections are plaintext. The host's own connections accept responses of up to 64 MiB; a client or worker that the test dials itself should set the same limit with `grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64 << 20))`.

`RewindInstance` enqueues recovery of a failed orchestration, preserving successful work and recursively recovering failed sub-orchestrations. Wait for completion to observe recovery. Outstanding timers retain their deadlines, and activities can run again if their results are unavailable. Purged children without retained results are recreated from their recorded inputs without their previous history; conflicting child IDs prevent rewind. Histories without a committed execution start (including an oversized initial work item) cannot be rewound. The same worker [history-safety limitations](./durabletaskscheduler/README.md#rewind) apply.

The in-memory service has these limits:

- Timers use the Go runtime clock. `testing/synctest`
  can advance timers without waiting in real time while the test goroutines are
  blocked. The `durabletasktest` tests include a 24-hour timer example.
- The service has no task hub name, so an instance query filtered by `TaskHubNames` returns `api.ErrFeatureNotSupported`.
- State is kept in memory only. It is discarded when the host closes.
- Requests and worker completions are limited to 4 MiB, as in DTS. Larger client requests fail with `ResourceExhausted`. An activity whose completion is larger fails once with the non-retriable error type `ActivityResponseTooLarge` instead of running again. An entity batch whose result is larger isn't applied: the entity's state is unchanged, its calls fail with the non-retriable error type `EntityResultTooLarge`, and its signals are dropped with a warning.
- An entity operation's input and the entity's state must fit together in a
  4 MiB work item. `SignalEntity` returns an error wrapping
  `api.ErrInvalidArgument` if a signal doesn't fit with the entity's current
  state. Operations that don't fit when they're dispatched, such as scheduled
  signals or signals sent after the state grew, are rejected: calls fail, and
  signals are dropped with a warning logged through `durabletasktest.WithLogger`
  and, for a host created with `durabletasktest.New`, the test log.

### Production backend parity

This guidance is for users and for the people and agents who write or review changes to the in-memory service (`internal/inmemory`) or `durabletasktest`.

The in-memory service aims to match the observable behavior of DTS as closely as possible, including surprising behavior and known quirks. Before you implement or review a behavior change, check how DTS behaves. Don't make in-memory tests pass by assuming guarantees that DTS doesn't provide.

Describe DTS behavior only as measured on the emulator or as documented. Don't cite service internals in docs, code comments, issues, or pull requests.

DTS behavior that is surprising enough to change as a fix also gets an emulator test in `tests/durabletaskscheduler`. By convention, these tests go in per-area files named `dts_parity_<area>_test.go`. Each test comment links the issue and the matching in-memory test. There are two kinds:

- **Behavior that the in-memory service copies.** The test asserts the current DTS behavior. If it fails after an emulator upgrade, update the in-memory service to match, not only the test.
- **DTS defects that the in-memory service deliberately doesn't copy.** The test asserts the defect, with a bounded wait. If it fails, DTS fixed the defect: remove the test and its entry from the divergence list below.

The emulator image is pinned by digest in two places: the service container in `.github/workflows/pr-validation.yml` and the `docker run` step in `.github/workflows/samples-e2e.yml`. Dependabot doesn't update either pin. Update both manually. A parity test that fails after a pin update is the expected signal, not flakiness.

Known intentional divergences from DTS are listed below. Each entry links its issue and the emulator test that asserts the DTS behavior.

- Rewinding a failed orchestration whose queued activity was canceled when it failed leaves it `RUNNING` on the DTS emulator, because the canceled activity isn't scheduled again. The in-memory service queues the activity again, so the rewind can complete. See [#223](https://github.com/microsoft/durabletask-go/issues/223) and `TestDTSDivergenceRewindAfterCanceledQueuedActivityStaysRunning` in [`tests/durabletaskscheduler/dts_parity_activity_queue_test.go`](tests/durabletaskscheduler/dts_parity_activity_queue_test.go).

## Development

### Clone the repository

```bash
git clone https://github.com/microsoft/durabletask-go
```

The protocol buffer definitions are in [`vendored/durabletask-protobuf/protos`](./vendored/durabletask-protobuf/protos). To get a new version from the upstream [microsoft/durabletask-protobuf](https://github.com/microsoft/durabletask-protobuf) repository, read [`vendored/durabletask-protobuf/README.md`](./vendored/durabletask-protobuf/README.md).

### Build the project

This project is a library. To build all of the packages, run this command in the project root:

```bash
go build ./...
```

### Generate the protobuf code

Run this command after you change the `.proto` file:

```bash
# NOTE: The .proto file must define: option go_package = "/internal/protos"
protoc --go_out=. --go-grpc_out=. -I vendored/durabletask-protobuf/protos orchestrator_service.proto
```

### Run the tests

The package tests are beside the code that they exercise. The `./tests` directory holds [black box tests](https://en.wikipedia.org/wiki/Black-box_testing). These tests find accidental changes to the public API. The `./tests` directory holds deterministic runtime tests that use hand-built histories. The `./tests/durabletaskscheduler` directory holds the end-to-end tests for a live scheduler.

Run the full suite with these commands:

```bash
go test ./... -count=1 -coverpkg=./api,./task,./client,./durabletaskscheduler,./durabletasktest,./exporthistory,./payload,./internal/contextprop,./internal/failure,./internal/grpcerrors,./internal/helpers,./internal/historyconv,./internal/inmemory,./internal/largepayload,./internal/tagcodec
(cd cmd/orchestratorvet && go test ./...)
(cd samples/distributedtracing && go test ./...)
```

The DTS tests and the Azurite tests skip themselves if their environment variables are empty. Read [Run the services locally](#run-the-services-locally) for these variables. PR validation runs the full suite against both services. It then runs the suite again with the race detector on the most recent supported Go version.

### Test doubles

This repository has no generated mock package. DTS is the only supported runtime, so the useful fakes are the generated gRPC surfaces. The tests use small hand-written fakes:

- The client tests embed `protos.UnimplementedTaskHubSidecarServiceServer`. They serve it over [`bufconn`](https://pkg.go.dev/google.golang.org/grpc/test/bufconn). Other client tests embed `protos.TaskHubSidecarServiceClient` and override only the RPCs under test. `TaskHubSidecarService` is the generated name of the DTS gRPC service. The name does not imply a sidecar deployment.
- The worker tests and the executor tests implement `task.Executor` and `task.EntityExecutor`.
- The orchestration tests supply hand-built histories to `task.NewTaskExecutor`.

### Check the orchestrators for replay hazards

DTS replays your orchestrator code from the history on each turn. Your orchestrator must therefore be deterministic and free of side effects.

`cmd/orchestratorvet` is a driver for the `orchestratorgo` analyzer. The driver is compatible with [`go vet`](https://pkg.go.dev/cmd/vet). The analyzer examines the orchestrators that a package registers with `task.TaskRegistry`.

```bash
cd cmd/orchestratorvet
go build -o ../../bin/orchestratorvet .
cd ../..
go vet -vettool=$PWD/bin/orchestratorvet ./...
```

The analyzer starts at each `AddOrchestrator`, `AddOrchestratorN`, `AddOrchestratorVersion`, and `AddOrchestratorNVersion` call that it can resolve. It then follows the call graph. The graph includes named functions and methods in the same package. It also includes resolvable function variables and nested function literals.

The analyzer reports these hazards:

- Wall-clock reads and host timers.
- Nondeterministic identifier sources and random sources.
- Unsafe parallelism and synchronization.
- Direct filesystem, network, process, and environment I/O.
- Replay-unsafe logging.
- Unbounded loops that it proves do not make progress.
- Task names that a complete registration set proves are missing.
- Registration forms that `task.TaskRegistry` rejects or that give an unstable name.

The analyzer supplies an `analysis.SuggestedFix` for `time.Now()` and for `go func() { ... }()`. The fixes change them to `ctx.CurrentTimeUtc` and `ctx.Go`. Both `gopls` and `go vet -fix` can apply these fixes. The other diagnostics have no fix, because no single rewrite is always correct.

The analyzer reports only the hazards that it proves. It stays silent for all other code. You can therefore enable it on an existing codebase without many diagnostics.

The analyzer ignores the files that end in `_test.go`. Tests frequently register invalid or nondeterministic orchestrators on purpose. To include these files, use the `-orchestratorgo.test-files` flag.

The analyzer does not examine activity bodies or entity bodies. It also ignores code that no registered orchestrator reaches.

For the full list of checks, the suggested fixes, the false-positive guards, and the limitations, read [`cmd/orchestratorvet/README.md`](cmd/orchestratorvet/README.md).

### Run the services locally

The DTS emulator supplies a local task hub. Use it for development and for the end-to-end tests. The blob payload tests and the history-export tests need Azurite. Start both services with any OCI runtime:

```bash
docker run -d -p 8080:8080 -p 8082:8082 \
  -e DTS_TASK_HUB_NAMES=default \
  mcr.microsoft.com/dts/dts-emulator:latest
docker run -d -p 10000:10000 mcr.microsoft.com/azure-storage/azurite:3.37.0
```

The end-to-end tests read these environment variables. The tests skip themselves if the variables are empty.

| Variable | Description |
| --- | --- |
| `DTS_CONNECTION_STRING` | A full connection string. This variable has priority over the two variables below. |
| `DTS_EMULATOR_ENDPOINT` | The gRPC endpoint of the emulator, for example `http://127.0.0.1:8080`. |
| `DTS_TASK_HUB` | The task hub name for `DTS_EMULATOR_ENDPOINT`. The default value is `default`. |
| `AZURITE_CONNECTION_STRING` | An Azure Storage connection string for the blob payload tests and the history-export tests. |

For `AZURITE_CONNECTION_STRING`, use the development credentials from the [Azurite documentation](https://learn.microsoft.com/azure/storage/common/storage-use-azurite#well-known-storage-account-and-key).

```bash
DTS_EMULATOR_ENDPOINT="http://127.0.0.1:8080" \
DTS_TASK_HUB="default" \
AZURITE_CONNECTION_STRING="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=<azurite-account-key>;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;" \
go test ./... -count=1
```

## Contributions

This project accepts contributions and suggestions. Most contributions need a Contributor License Agreement (CLA). The CLA declares that you have the right to give us the rights to your contribution. For more information, go to <https://cla.opensource.microsoft.com>.

When you send a pull request, a CLA bot examines the pull request. The bot tells you if you must supply a CLA. Obey the instructions from the bot. You supply the CLA one time only for all repositories that use our CLA.

This project uses the [Microsoft Open Source Code of Conduct](https://opensource.microsoft.com/codeofconduct/). For more information, read the [Code of Conduct FAQ](https://opensource.microsoft.com/codeofconduct/faq/). You can also send questions to [opencode@microsoft.com](mailto:opencode@microsoft.com).

## Trademarks

This project can contain trademarks or logos for projects, products, or services. You must obey [Microsoft's Trademark and Brand Guidelines](https://www.microsoft.com/legal/intellectualproperty/trademarks/usage/general) when you use Microsoft trademarks or logos. Do not use Microsoft trademarks or logos in a changed version of this project if the use causes confusion. Do not imply Microsoft sponsorship. Third-party trademarks and logos obey the policies of those third parties.

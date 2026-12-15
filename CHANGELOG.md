# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Changed

- Refreshed the vendored Durable Task protobuf contract to [`2dab0e7`](https://github.com/microsoft/durabletask-protobuf/commit/2dab0e72d0dea59c5c8c412dd03204a47b9aaf2f). It adds the sidecar extended-session RPCs and messages, `completionCount` on orchestration and entity completions, and tags on entity-started orchestrations. The worker doesn't use them yet.

- Azure Blob payload reads use independent `AllowAllContainersInConfiguredAccount` and `AdditionalAccountURLs` options, with endpoint-and-container defaults shared by native token and generic location reads. Additional accounts require identity authentication and exact service endpoints. V2 token queries and fragments are ignored when resolving existing references; new v2 tokens remain credential-free, and v1 reads remain supported.

- The `durabletasktest` in-memory service now assigns execution IDs for new, restarted, and continued-as-new executions as random UUIDs formatted as 32 lowercase hexadecimal characters, matching DTS and rewound executions, instead of dashed time-ordered UUIDv7 values.

- SDK-created DTS connections now keep an explicit endpoint port in the gRPC `:authority`, so `https://host:8443` sends `host:8443` instead of `host`. The port is also used for TLS hostname verification, credential audiences, and cookie scope. Endpoints without a port keep their previous `:authority`, except that an IPv6 literal is now sent in brackets (`[::1]`), so cookie scope can parse it.

### Added

- Added `api.ErrHistoryExecutionMismatch`. `GetOrchestrationHistory` errors that report a history whose `ExecutionStarted` events do not identify the requested execution now wrap it, so callers can use `errors.Is` instead of matching messages. The messages are unchanged.
- Added per-client cookie jars to SDK-managed DTS transports, shared across each worker's intake and separate completion connections, retries, and channel replacements. The existing pre-intake `Hello` seeds the jar; cookie scope and expiry rules are enforced without sharing state with independent clients or borrowed channels. Cookies supplied in outgoing metadata or per-call credentials override jar cookies with the same name.
- Added the `durabletasktest` package, which runs orchestrations, activities, and entities in a test process against an in-memory Durable Task service over an in-memory gRPC transport. It supports activities, sub-orchestrations, real-time timers, external events, continue-as-new, suspend/resume, terminate, restart, rewind, queries, purge, history, and durable entities, including scheduled signals, entity critical sections, and entity query and cleanup. Rewind preserves successful work and recursively recovers failed children, subject to the worker's history-safety limitations; outstanding activities may run again if their results are unavailable, and purged children without retained results are recreated without their previous history. Like DTS, the service limits requests and completions to 4 MiB; an activity completion over 4 MiB fails once with the non-retriable error type `ActivityResponseTooLarge`, and an entity batch result over 4 MiB isn't applied and fails its calls with the non-retriable error type `EntityResultTooLarge`.
- Added typed orchestration-local `task.NewChannel[T]` with buffered and unbuffered send/receive operations, cancellation-aware error forms, and `OnSend`/`OnReceive` cases for durable `Select`. Rendezvous selection commits both endpoints without performing losing operations. Channel waits yield to the existing scheduler and replay reconstructs their state. Channel-only waits with no pending durable work or external event receiver fail with `task.ErrOrchestrationDeadlock`; detection is conservative and channels do not support close. Added `ctx.IsCanceled()` to inspect applied durable scope cancellation.
- Added required completion-transport isolation to gRPC workers: one intake and three dedicated completion/abandon connections by default, with a configurable 1–8 completion budget and bounded generation-safe retirement. `WithWorkerCompletionConnections(0)` is invalid. Borrowed workers and client listeners require separate caller-owned channels via `WithWorkerCompletionTransports`; owning factories must return distinct connections and non-nil closers for every invocation.
- Added `ResourceId` connection-string support for every DTS authentication mode and optional `AuthorityHost` configuration for SDK-created DefaultAzure, WorkloadIdentity, Environment, and InteractiveBrowser credentials. Caller-supplied credentials own their authority; managed identity and developer-tool cloud configuration remain separate.
- Added a flat catalogue of directly runnable DTS samples with outcome assertions, owned-resource cleanup, and process-level E2E validation selected by sample name using Go's `-run` flag.
- Added the exported `task.CallActivityOption` type, per-activity tag options, completion-action tag propagation, and distinct activity and sub-orchestration action trace contexts.
- Added the top-level `durabletaskscheduler` transport package, a dedicated resilient gRPC worker, DTS emulator tests, and an environment-driven sample.
- Added advanced management APIs for bounded instance queries/listing, restart, and batch/filter purge polling.
- Restored `RewindInstance`, `api.RewindOptions`, and `api.WithRewindReason` with request validation and typed errors. Added Python-aligned worker history replacement for real failed-activity and recursive child recovery, preserving successful work and renewing execution identity. Rewind returns after enqueueing, not recovery; activity retry-policy histories with retry timers remain unsupported, matching the pinned Python algorithm. Added a focused rewind sample.
- Added orchestration tags to scheduling, metadata, queries, sub-orchestrations, continue-as-new, and restart.
- Added explicit worker capability advertisement and orchestration/activity name/version filters with local fallback enforcement.
- Added pluggable large-payload store/resolver support with size limits, SHA-256 integrity validation, memory/file implementations, and opt-in DTS capability advertisement.
- Added API-owned structured failure details, typed task and entity operation errors, stable cross-language error types, bounded panic stacks, nested causes, and custom error-property enrichment.
- Added centralized request/response gRPC error mapping that preserves both `errors.Is` categories and original gRPC status codes.
- Added version-keyed orchestrator and activity registrations, exact-match dispatch with controlled unversioned fallback, client/worker default versions, activity inheritance, registry-derived filters, and ContinueAsNew version migration.
- Added API-owned pluggable data conversion across orchestration, activity, entity, event, status, management, metadata, and ContinueAsNew payloads, with JSON as the compatibility default and raw API bypasses.
- Added API-owned orchestration history retrieval for the gRPC/DTS management clients, including bounded callback streaming, execution selection, native entity and rewind events, typed payload readers, converter integration, and large-payload hydration.
- Added Azure Blob large-payload storage with production Azure SDK configuration, gzip support, bounded and validated reads, legacy `blob:v1` reads, and interoperable self-describing .NET `blob:v2` tokens.
- Added DTS recurring interval schedules with create/get/list and per-schedule describe, update, pause, resume, and delete operations, durable execution-token state, worker registration/capability helpers, versions, tags, context, retries, and converter-aware inputs.
- Added deterministic long-timer splitting with a configurable three-day default across the gRPC and DTS workers. Histories written before splitting that contain one long timer remain replay-compatible after that timer reaches its logical deadline; changing the configured split interval between releases can still break affected in-flight orchestrations.
- Added failure-threshold-based gRPC channel recreation for the owned DTS management client, with long-poll deadline exemptions and in-flight protection.
- Expanded scheduled-task parity across boundary times, missed intervals, lifecycle transitions, stale tokens, no-op updates, typed client errors, and arbitrary text inputs.
- Hardened Azure Blob container initialization and deletion recovery under concurrency, and added bounded concurrent payload transformation with deterministic failure ordering.
- Added shared distributed-tracing test plumbing (`tests/tracingtree`), end-to-end W3C trace-context propagation coverage over the live Durable Task Scheduler emulator, and a regression guard that the Go worker emits no durable operation spans unless span emission is enabled.
- Expanded the `orchestratorgo` analyzer behind `cmd/orchestratorvet` from raw-goroutine detection into whole-package replay-hazard analysis of the orchestrators a package registers with `task.TaskRegistry`. It now reports wall-clock reads and host timers, nondeterministic UUID and random sources, unsafe parallelism and synchronization, direct filesystem/network/process/environment I/O, replay-unsafe logging, provably non-progressing unbounded loops, activity and sub-orchestration names a complete registration set proves are missing, and invalid or unstable registration forms. Analysis follows the call graph through same-package named helpers, methods, resolvable function variables, and nested literals, and reports nothing outside registered orchestrator reachability.
- Added `analysis.SuggestedFix` rewrites from `time.Now()` to `ctx.CurrentTimeUtc`, removing the `time` import when the rewritten call was its only use, and from an immediately invoked `go func() { ... }()` to `ctx.Go`, preserving the body and its comments verbatim. Both are applicable with `gopls` or `go vet -fix`.
- Added `cmd/orchestratorvet/README.md` documenting every analyzer check, its suggested fixes, its false-positive guardrails, and its limitations.
- Added benchmarks for analyzer scaling and allocations across orchestrator count and call-graph depth, for `task.TaskRegistry` orchestrator, activity, versioned, snapshot, and concurrent lookups, and for client work-item filter construction, wire conversion, validation, and per-work-item matching.
- Added the preview top-level `exporthistory` package, which exports terminal orchestration histories to Azure Blob Storage as gzip-compressed JSONL. It provides a public client for creating, getting, listing, and per-job create/describe/delete operations; batch and continuous jobs; the `ExportJob` durable entity with `Pending`/`Active`/`Failed`/`Completed` lifecycle transitions; durable checkpoints; terminal-status filters; a per-batch instance limit; per-instance failure collection with implicit job failure when a checkpoint batch fails; delete-and-recreate rules; and typed validation, not-found, invalid-transition, and operation errors carrying stable cross-language error types. Each `Create` mints a nonempty run-generation token and reserves a generation-specific orchestration ID before signaling Run. Only the current generation can mutate job state, though older work may briefly remain in flight. Recreation performs no destructive cleanup and retains previous generations' histories. `Delete` atomically captures the removed generation's ID, and client cleanup targets only that typed result, preserving concurrent recreations even with custom data converters. Read `ExportJobDescription.OrchestratorInstanceID` instead of the removed job-name-only `GetOrchestratorInstanceID` helper. Legacy export-job state and mixed .NET/older Go export workers are not supported. Exported objects are stored as opaque gzip files, named `.jsonl.gz` with content type `application/gzip` and no `Content-Encoding`, so a reader always receives exactly the bytes the object name promises. The system entity, orchestrators, and activities are registered unversioned, and `exporthistory.WithExportHistory()` keeps them routable under strict worker versioning. Destination writes go through a narrow `exporthistory.Store` interface with a production `AzureBlobHistoryStore` implementation that validates containers and prefixes, rejects account URLs carrying userinfo, a query string, or a fragment, and creates each container once. The package is preview: its API, the serialized `ExportJob` state, and its system task names may change without a major version bump, and extended sessions remain unsupported.
- Added `client.WithUnversionedActivityNames` and `task.WithUnversionedActivityNames`, the activity counterparts of the existing unversioned-orchestrator allow-lists. An activity inherits its caller's version, so a system component whose orchestration runs unversioned schedules unversioned activities that a strict-version worker would otherwise refuse to accept and would advertise under its own version.
- Added `task.IsCompleted`, a non-blocking check that reports whether an orchestration task has succeeded, failed, or been canceled, without consuming its result or advancing history. It observes completion at the current replay position: after `WhenAny` or `Select` wakes on a completion, only the selected task is guaranteed complete. It panics for nil or custom `Task` implementations, matching `OnTask`, and outside an orchestration coroutine, matching `Select`. The `Task` interface is unchanged.
- Added opt-in, replay-aware OpenTelemetry spans for orchestrations, activities, sub-orchestrations, and timers via `client.WithWorkerTracerProvider`, using the `Microsoft.DurableTask` instrumentation scope. The provider must use `tracing.WithIDGenerator` and `tracing.WithSampler`; otherwise the option fails with an error that wraps `tracing.ErrUnsupportedTracerProvider` and names the failed check. Each orchestration execution exports one logical `orchestration:<name>` SERVER span, reconstructed with its persisted identity after the backend accepts the execution's completion; replays and individual dispatches emit no spans. Durable Task Scheduler persists and forwards trace context but doesn't emit durable spans, so SDK tracing is the supported way to get them into an application's backend. Telemetry is best effort in both directions: retried or redelivered work can export duplicate spans, and spans can be lost when the backend accepts a completion but its reply is lost. Without the option, the worker only propagates W3C trace context. Scheduling an orchestration or signaling an entity now propagates an unsampled caller context, with its tracestate, instead of dropping it, so an unsampled caller no longer starts a new, independently sampled trace. The `durabletasktest` in-memory service persists the orchestration span identity between dispatches, as DTS does.
- Added opt-in client PRODUCER spans via `client.WithTracerProvider`, which accepts any provider: `create_orchestration:<name>[@(<version>)]` for `ScheduleNewOrchestration`, parenting the new orchestration, and `orchestration_event:<name>` for `RaiseEvent`. `durabletaskscheduler.NewClient` accepts trailing `client.TaskHubGrpcClientOption` values.
- With worker tracing enabled, `OrchestrationContext.SendEvent` emits an `orchestration_event:<name>` PRODUCER span under the sending orchestration's span when the dispatch is accepted; replayed sends emit nothing. A new send whose acknowledgement arrives in the same dispatch is exported with that dispatch. Event receipt emits no span because the event protocol carries no trace context.
- With worker tracing enabled, entities emit `entity:<name>:<operation>` spans with `durabletask.task.operation` (`call_entity` or `signal_entity`) and `durabletask.entity.operation` attributes. Entity operation executions emit SERVER (call) or CONSUMER (signal) spans that are exported only after the backend accepts the batch completion; each operation's span context is available to its handler through `EntityContext.Context()`, so application spans started from it nest under the operation span. The signals and orchestrations an operation starts carry that context, but Durable Task Scheduler doesn't currently forward it. Successful entity operations leave the span status unset. Orchestrations emit CLIENT spans for entity calls and PRODUCER spans for entity signals. Lock operations emit no spans. Entity execution spans are independent trace roots because V2 entity messages carry no trace context.
- Added the [tracing guide](tracing/README.md), with the span catalog, logical orchestration spans, service-side telemetry and duplicate guidance, limitations, and a tracing parity table for the .NET, Python, and JavaScript SDKs. Added an enabled-tracing DTS emulator test, and the `distributedtracing` sample now exports SDK durable spans and application spans to an OTLP collector.

### Removed

- Removed legacy entity work-item execution, state-elision handshakes, and legacy entity-operation trace forwarding. DTS workers accept only `EntityRequestV2`; the normalized entity batch representation remains internal.
- Removed the unsupported SDK methods `SkipGracefulOrchestrationTerminations`, `CreateTaskHub`, and `DeleteTaskHub`, along with `api.CreateTaskHubOptions`, `api.WithRecreateTaskHub`, and the lifecycle-only `client.ErrTaskHubExists` sentinel. Provision and delete task hubs through the Azure control plane or Azure CLI. `RestartInstance`, normal termination, instance purge, and entity maintenance remain supported; `client.ErrTaskHubNotFound` still identifies a configured task hub that does not exist.
- **Removed the sqlite and PostgreSQL storage backends** (`backend/sqlite` and `backend/postgres`) and the `modernc.org/sqlite` and `github.com/jackc/pgx/v5` dependencies. Durable Task Scheduler is now the only supported runtime, and this repository is the DTS Go SDK rather than an embeddable engine plus storage providers. Applications that hosted an embedded task hub must move to `durabletaskscheduler.NewClient` and `durabletaskscheduler.NewWorker`.
- **Removed the standalone local gRPC server** (root `main.go` and its `Dockerfile`), along with the `--port`/`--host`/`--db` commands and the `.NET` client-SDK integration-test instructions that targeted it.
- Removed the `samples/sequence` and `samples/heterogeneous` samples. The activity sequence is demonstrated by `samples/durabletaskscheduler`, and the heterogeneous sample only demonstrated routing between embedded task executor implementations, which has no Durable Task Scheduler equivalent.
- Removed the residual public `backend` package. Logging moved to `api`, executor and metric contracts moved to `task`, the missing-task-hub error moved to `client`, and worker-only entity conversion and abandon-delay contracts are now private to `client`.
- Removed the unused `api.ErrNotStarted`, `api.ErrNoFailures`, and `api.ErrIgnoreInstance` sentinels and the test-only exported `task.NewOrchestrationContext` constructor.
- Removed the embedded-backend integration harness under `./tests` and the SQLite-hosted generic gRPC suite under `./tests/grpc`. Their unique coverage was migrated to deterministic package tests (`client` task-hub management over a fake gRPC server, and `exporthistory.WithExportHistory` strict-version filter routing) and to the live `tests/durabletaskscheduler` suite.
- Removed the `POSTGRES_ENABLED` environment variable and the PostgreSQL service from PR validation.
- **Removed the task hub host and storage API from `backend`.** DTS owns durable state, dispatch, and recovery, so nothing in this SDK implements or hosts a task hub. Removed: the `Backend` storage interface and its `BackendUnwrapper`/`GetBackendCapability` capability interfaces (`OrchestrationQueryBackend`, `InstanceIDQueryBackend`, `RestartInstanceBackend`, `RewindInstanceBackend`, `PurgeInstancesBackend`, `SkipGracefulTerminationsBackend`, `EntityBackend`, `EntitySignalBackend`, `EntityQueryBackend`, `BacklogSnapshotProvider`); the server-side gRPC executor (`NewGrpcExecutor`, `IsDurableTaskGrpcRequest`, `WithOnGetWorkItemsConnectionCallback`, `WithStreamShutdownChannel`, `WithCurrentOrchestrationIDReusePolicyWire`, `WithTaskHubLifecycleManagement`); the embedded clients (`NewTaskHubClient`, `NewTaskHubManagementClient`, `TaskHubClient`, `EntityTaskHubClient`, `TaskHubManagementClient`, `TaskHubClientOption`, `WithDefaultVersion`, `WithDataConverter`); the local workers and task hub host (`NewTaskHubWorker`, `TaskHubWorker`, `NewTaskWorker`, `TaskWorker`, `TaskProcessor`, `NewOrchestrationWorker`, `NewActivityTaskWorker`, `NewEntityWorker`, `OrchestratorExecutor`, `ActivityExecutor`, `WorkerOptions`, `NewWorkerOptions`, `WithMaxParallelism`, `WithActivityConcurrencyLimit`, `WithWorkerMetrics`); the storage-side large-payload decorator (`NewLargePayloadBackend`); the work-item storage models (`WorkItem`, `OrchestrationWorkItem`, `ActivityWorkItem`, `EntityWorkItem`, `ErrNoWorkItems`); host-only entity and history helpers (`DescribeEntityMessage`, `EntityMessageDescriptor`, `NewEntitySignalEvent`, `NewEntitySignalMessage`, `NewEntityOperationResponseEvent`, `NewEntityLockGrantedEvent`, `DeterministicEntityRequestID`, `MarshalHistoryEvent`, `UnmarshalHistoryEvent`); the host reuse-policy plumbing (`OrchestrationIdReusePolicyOptions`, `WithOrchestrationIdReusePolicy`); and the storage-only sentinels (`ErrNotInitialized`, `ErrWorkItemLockLost`, `ErrBackendAlreadyStarted`, `ErrOperationAborted`, `ErrNilHistoryEvent`, `ErrNilEventTimestamp`, `ErrNotExecutionStarted`). Also removed `BacklogMetric`, `WorkerActivityMetric`, `WorkerActivityState`, and the `MetricsHooks.Backlog`/`MetricsHooks.WorkerActivity` fields, which only reported local queue and worker-loop state. Applications must use `durabletaskscheduler.NewClient` and `durabletaskscheduler.NewWorker`.
- Removed the generated `tests/mocks` package. Nothing depended on it once the embedded host was gone; tests now use small hand-written fakes over the generated gRPC surfaces and over `task.Executor`/`task.EntityExecutor`.
- Removed `backend.OrchestrationRuntimeState` and `backend.RebuildRewindHistory`, along with `backend.NewOrchestrationRuntimeState`, `backend.OrchestrationRuntimeSnapshot`, `backend.OrchestratorMessage`, `backend.EntityMessage`, and `backend.ErrDuplicateEvent`. These modelled the server side of an orchestration episode — folding orchestrator actions into history, routing the resulting messages, and rebuilding history for a rewind — which DTS performs service-side. Nothing in the SDK called them, and their central operations (`ApplyActions` and `RebuildRewindHistory`) took or returned types from an internal package, so no application outside this module could call them either.
- Removed `api.CreateOrchestrationAction`, `api.OrchestrationIdReusePolicy`, `api.WithOrchestrationIdReusePolicy`, the `api.REUSE_ID_ACTION_ERROR`/`IGNORE`/`TERMINATE` constants, `client.ErrUnsupportedOrchestrationIDReusePolicy`, and the internal legacy wire helpers. DTS now uses status-based deduplication and replacement semantics.
- Removed `HistoryLimitError.ProcessedEventsThisTurn`, `HistoryLimitError.MaxEventsPerTurn`, `HistoryLimitInfo.ProcessedEventsThisTurn`, `HistoryLimitInfo.MaxEventsPerTurn`, `HistoryLimitInfo.MaxEventsPerTurnExceeded`, and the redundant `HistoryLimitInfo.MaxHistoryEventsExceeded`. `MaxEventsPerTurn` is now a partial-consumption budget and no longer invokes `OnHistoryLimitExceeded`; use `MaxHistoryEvents` for history-limit policies.
- Removed always-on SDK-side orchestration, activity, timer, sub-orchestration, and orchestration-event span emission. Durable span emission is now off by default; the Go SDK propagates the caller's W3C trace context on orchestration starts and entity signals, and opt-in replay-aware SDK spans are available (see Added). Applications instrument their own caller and activity code with OpenTelemetry.

### Changed

- Activities, sub-orchestrations, and ContinueAsNew do not add owning-orchestration identity tags, aligning automatic tags with .NET. Activity work items supply the owning instance ID and the activity's own identity; orchestrator contexts use native history fields. User-tag inheritance, immutable context fields, namespace markers, and distributed tracing are preserved.
- DTS token audiences now default per options/client/worker instance to `https://durabletask.azure.us` when `REGION_NAME` starts with `usgov` or `usdod` (case-insensitively), otherwise `https://durabletask.io`. Explicit `Options.ResourceID` or connection-string `ResourceId` overrides the default without changing the endpoint or credential authority. Resource audiences normalize surrounding whitespace, trailing slashes, and one existing `/.default` suffix before token requests; values that normalize to empty are rejected. Audiences remain stable across token refreshes and reconnects. Government-region applications requiring the old audience must explicitly set `https://durabletask.io`.
- Restore DTS-provided activity trace parents on `ActivityContext.Context()`, preserving trace continuity for application instrumentation. When opt-in worker spans are enabled, the activity's SERVER span is active in that context instead.
- Missing-instance orchestration waits now return `api.ErrInstanceNotFound` immediately instead of retrying `NotFound` until the caller deadline.
- After a worker has started, it reconnects with bounded backoff after `Unauthenticated` or `PermissionDenied` stream and reconnect-handshake responses so refreshed credentials and propagated RBAC can recover without a process restart. The initial `Hello` remains fail-fast.
- Oversized orchestration responses are checked after large-payload externalization against the smaller of the 3.9 MiB worker safety bound and the configured gRPC send limit. The Go worker intentionally does not use the deprecated response-chunking fields; a response that still exceeds the effective limit now fails once with non-retriable `api.ErrorTypeOrchestratorResponseTooLarge` guidance instead of repeatedly hitting `ResourceExhausted`.
- `OrchestrationContext.Context()` now contains only persisted orchestration identity and context fields; host values, deadlines, cancellation, worker-local `task.WithContextFields`, and loggers are excluded from deterministic orchestrator code. Use `ctx.Logger()` for replay-safe orchestration logging.
- Activity and sub-orchestration retry options snapshot and normalize caller policies without mutation. A retry backoff that would carry the next attempt past `RetryTimeout` now stops the retries instead of creating that durable timer. The decision is made on the failure event from replayed history, so it is stable across replay and work-item redelivery. This is a replay-contract change: an in-flight orchestration that already recorded such a timer under an earlier release fails on replay, so drain instances that use `RetryTimeout` before upgrading.
- Activity and sub-orchestration retries preserve sub-millisecond intervals and fractional backoff delays instead of truncating to whole milliseconds. Positive delays smaller than one nanosecond use one nanosecond; overflow saturates at `MaxRetryInterval`. **Upgrade prerequisite:** affected in-flight instances must finish on the pre-fix worker/SDK before moving to the new implementation. If old and new workers run concurrently, routing must retain the old implementation for those histories. Older histories can contain differently rounded retry timers, or a failure with a sub-millisecond retry interval can already have stopped retrying and scheduled compensation work. The new retry decision can conflict with that persisted compensation action and fail replay, even when `RetryTimeout` is unset. Merely changing or pinning a version string does not restore the old implementation or retroactively version unversioned histories. Fresh histories and their redelivery use the same precise decisions; `IsReplaying` alone does not identify which SDK wrote a history.
- Corrected analyzer guidance to describe activities as at-least-once and require idempotency.

- Replaced legacy action-based orchestration ID reuse options with the current status-based `OrchestrationIDReusePolicy.DedupeStatuses` contract. Nil uses the DTS default, an empty set permits all reusable statuses, and listed statuses reject duplicate starts.
- `MaxEventsPerTurn` now sends `numEventsProcessed` for bounded partial event consumption, allowing DTS to redeliver the unprocessed work-item events instead of failing or continuing the orchestration as new.
- Every runnable sample now targets Durable Task Scheduler and is configured with `DTS_CONNECTION_STRING`. The shared `samples/internal/dtssample` helper owns their client and worker setup, except in `samples/exporthistory`, which needs its client before it can register the export system tasks.
- Removed the `submodules/durabletask-protobuf` git submodule. The `orchestrator_service.proto` file is now vendored under `vendored/durabletask-protobuf/protos/`, with the source provenance (URL, branch/ref, commit hash) tracked in `vendored/durabletask-protobuf/PROTO_SOURCE_COMMIT_HASH` and a helper script (`vendored/durabletask-protobuf/update-proto.sh`) for refreshing the proto from upstream.
- Refreshed the vendored Durable Task protobuf contract. Public orchestration ID reuse configuration is API-owned and maps deduplication statuses onto the wire contract's replaceable statuses.
- `exporthistory.AzureBlobStore` and `AzureBlobStoreOptions` are now `AzureBlobHistoryStore` and `AzureBlobHistoryStoreOptions`, distinguishing history-object storage from the large-payload `payload.AzureBlobStore`.
- `cmd/orchestratorvet` and the distributed-tracing sample now have nested Go modules. The analyzer keeps its existing install path while analyzer-only and sample-only modules are no longer direct SDK requirements.
- Orchestration metadata now includes execution ID, completion/scheduled timestamps, parent ID, failure details, and tags when provided by the service.
- Replaced protobuf failure details in public metadata with `api.FailureDetails`. `RetryPolicy.Handle` now receives deterministic `task.RetryContext`, and non-retriable or canceled failures bypass the handler.
- `FetchEntityMetadata` now returns `api.ErrInstanceNotFound` when the entity does not exist.
- Large-payload externalization now uses an inclusive threshold boundary to match the .NET Azure Blob payload extension.
- Same-name live external-event waiters now use the Durable Task .NET LIFO replay contract, while events buffered before a waiter remain FIFO. This replay-contract change can reassign events for in-flight orchestrations that already have multiple concurrent same-name waits, so drain those instances before upgrading.
- `durabletaskscheduler.Options.Validate` now rejects `ClientID`, `TenantID`, `TokenFilePath`, and `AdditionallyAllowedTenants` when `Authentication` is `None` or `TokenCredential`, because neither mode constructs an Azure Identity credential and the values can never be used. It also rejects a blank or newline-bearing `ResourceID`.
- `durabletaskscheduler.NewOptionsFromConnectionString` now rejects `Authentication=TokenCredential` with guidance to use `NewOptionsWithCredential`, instead of reporting it as a generic unsupported value.
- Documented that `client.NewTaskHubGrpcWorker` and `TaskHubGrpcClient.StartWorkItemListener` borrow the caller's connection and never replace or close it, so recovery from a permanently wedged channel requires `client.NewTaskHubGrpcWorkerWithConnectionFactory` or `durabletaskscheduler.NewWorker`.

### Fixed

- DTS workers now reconnect when abandonment cannot be confirmed, so a healthy intake stream cannot hold the delivery indefinitely. Other gRPC backends retain their existing behavior by default.
- Graceful worker shutdown and run-context cancellation now preserve the intake stream until accepted work and acknowledgements drain, instead of releasing their server leases early. New dispatch is rejected after intake stop; deadline cancellation and genuine lease-loss handling remain unchanged.
- Forced coroutine unloading no longer leaks durable actions or custom status from application defers: durable operations panic with `ErrTaskBlocked` before changing state. Normal-return defers remain awaitable across replay, and orchestration loggers suppress forced-unload output.
- Long durable timers no longer schedule another chunk when a trailing timer event is processed after the orchestration has finalized.
- DTS authentication now caches access tokens and immutable gRPC metadata, honors credential `RefreshOn` guidance, and coalesces concurrent refreshes and failures. Previously credentials such as `AzureCLICredential` were invoked for every RPC, serializing high-throughput workers behind external token acquisition.
- Disabled large-payload handling no longer builds transform closures, maps, and goroutines for ordinary payloads. Reserved payload-reference prefixes are still rejected when no store and resolver are configured.
- Worker completion and abandon RPCs do not retry `NotFound`. With stream recovery enabled (the DTS default), a completion `NotFound` triggers an abandonment attempt: a stale token and rejection before token lookup can have the same status. If abandonment is not acknowledged, the worker drains the stream. Workers without recovery retain their previous terminal `NotFound` behavior.
- The gRPC worker no longer deep-clones freshly owned orchestrator and entity executor results before adding transport fields and externalizing payloads.
- Streamed orchestration histories are now bounded before retention to 100,000 events and 64 MiB by default, with configurable limits up to the public history maxima.
- DTS connections use a 64 MiB receive limit for unary responses and individual stream chunks, with active-stream keepalive settings. `MaxSendMessageSize` defaults to zero, leaving outgoing message-size enforcement to the server and the gRPC-Go transport's own default maximum; positive values opt into a client-side send limit. The separate 3.9 MiB orchestration-response safety bound remains in place. Local message-size failures are non-retryable instead of entering a reconnect loop.
- gRPC worker reconnect delays now use bounded jitter to prevent synchronized reconnect storms while always remaining inside the configured `[baseDelay, maxDelay]` interval. Exponential growth still saturates instead of overflowing for very large configured maximums.
- A work item that the service delivers concurrently with the gRPC worker's silent-disconnect timeout is now processed instead of dropped. Previously the racing message was discarded without being abandoned, so the service considered it dispatched and it could only be redelivered after its lock expired.
- `client.WithMaxConcurrentOrchestrationWorkItems`, `WithMaxConcurrentActivityWorkItems`, and `WithMaxConcurrentEntityWorkItems` now reject limits above `math.MaxInt32`. Previously such a limit silently wrapped to a negative value in the 32-bit `GetWorkItems` fields advertised to the service.
- `client.WithTaskExecutorOptions` now rejects nil options instead of panicking when the worker builds its task executor.
- `client.WithWorkItemFilters` now rejects contradictory configurations that combine a `RejectAll*` flag with entries of the same kind, and rejects duplicate orchestration, activity, or entity filter names whose effective version sets would otherwise depend on iteration order.
- A redundant `ExecutionSuspended` event received while an orchestration is already suspended is now dropped instead of buffered. Previously the buffered suspend was replayed when the matching resume drained the buffer, immediately re-suspending the orchestration, so N suspends required N resumes.
- Terminating a suspended orchestration now completes it. The terminate event clears the suspended flag so the completion action is emitted, and a terminal completion event now takes precedence over the suspended flag when reporting runtime status. Previously such an instance stayed `SUSPENDED` forever and `WaitForOrchestrationCompletion` never returned.
- Termination now replaces a natural completion action when both become ready in the same orchestration turn. Previously the worker could emit two completion actions and repeatedly fail to persist the duplicate terminal event.
- `durabletaskscheduler` `Authentication=DefaultAzure` now applies `TenantID` and `AdditionallyAllowedTenants` to `DefaultAzureCredential`. Previously both were accepted from options and connection strings and then silently dropped, so tenant-scoped `DefaultAzure` configurations authenticated against the wrong tenant set.
- `durabletaskscheduler` identity fields are now trimmed for every authentication mode, and blank `AdditionallyAllowedTenants` entries are dropped. Previously only `ManagedIdentity` trimmed `ClientID`, so padded values reached Azure Identity verbatim.
- `durabletaskscheduler` token scopes now trim whitespace and all trailing slashes from `Options.ResourceID`. Previously only one trailing slash was removed and untrimmed values produced a malformed scope.
- The owned DTS management client now observes both unary and streaming RPC outcomes for channel recreation. Caller cancellation, caller deadlines, and expected instance-wait deadlines are neutral and no longer reset or poison an existing transport-failure streak.
- `TaskHubGrpcClient.ScheduleNewOrchestration` now sends the caller's W3C trace context on `CreateInstanceRequest`, so the orchestration and its durable work join the caller's trace. Previously every orchestration scheduled over gRPC or the Durable Task Scheduler began a disconnected root trace instead of joining the caller's trace.
- `ContinueAsNew` with `task.WithKeepUnprocessedEvents` no longer drops an external event that arrives in the same work item after the orchestrator returns while a `WaitForSingleEvent` for that name is still pending, such as the loser of a `WhenAny` with a timer. Previously the event completed the unreachable wait and was missing from the next execution. Applications that re-sent such events to work around the loss can now see both copies. A failed or terminated completion no longer carries events forward when `ContinueAsNew` was called earlier in the turn.
- Rejected rewind histories now identify the Go SDK's history-rewrite limitation instead of implying that DTS does not support rewind. The shared unsupported-feature error message is neutral about the source of the limitation; `errors.Is(err, api.ErrFeatureNotSupported)` and rewind safety checks are unchanged.
- The `durabletasktest` in-memory service now answers orchestration history reads as the DTS emulator does ([#222](https://github.com/microsoft/durabletask-go/issues/222)). A read that names a replaced or unknown execution streams the current execution's history instead of failing with `api.ErrInstanceNotFound`, so `GetOrchestrationHistory` fails with `api.ErrHistoryExecutionMismatch` as in production. A read of a nonexistent instance returns an empty history instead of `api.ErrInstanceNotFound`.

## [v0.6.0] - 2025-02-05

### Added

- Add API to set custom status ([#81](https://github.com/microsoft/durabletask-go/pull/81)) - by [@famarting](https://github.com/famarting)
- Add missing purge orchestration options ([#82](https://github.com/microsoft/durabletask-go/pull/82)) - by [@famarting](https://github.com/famarting)
- Add support for activity retry policies ([#83](https://github.com/microsoft/durabletask-go/pull/83)) - by [@famarting](https://github.com/famarting)
- Add support for sub-orchestration retry policies ([#84](https://github.com/microsoft/durabletask-go/pull/84)) - by [@famarting](https://github.com/famarting)
- Add postgres support ([#86](https://github.com/microsoft/durabletask-go/pull/86)) - by [@acx1729](https://github.com/acx1729)

### Changed

- Make WaitForOrchestrationXXX gRPC APIs resilient ([#80](https://github.com/microsoft/durabletask-go/pull/80)) - by [@famarting](https://github.com/famarting)
- Improve worker shutdown logic ([#77](https://github.com/microsoft/durabletask-go/pull/77)) - by [@famarting](https://github.com/famarting)
- Fix GetInstance gRPC API to return not found when instance is not found ([#87](https://github.com/microsoft/durabletask-go/pull/87)) - by [@cgillum](https://github.com/cgillum)
- Bump golang.org/x/crypto from 0.27.0 to 0.31.0 ([#91](https://github.com/microsoft/durabletask-go/pull/91)) - by [@dependabot](https://github.com/apps/dependabot)
- Bump golang.org/x/net from 0.25.0 to 0.33.0 ([#92](https://github.com/microsoft/durabletask-go/pull/92)) - by [@dependabot](https://github.com/apps/dependabot)

## [v0.5.0] - 2024-06-28

### Added

- Cascading Terminate and Purge support ([#47](https://github.com/microsoft/durabletask-go/pull/47) and [#63](https://github.com/microsoft/durabletask-go/pull/63)) - by [@shivamkm07](https://github.com/shivamkm07)
- Support for scheduled orchestration starts ([#60](https://github.dev/microsoft/durabletask-go/pull/60)) - by [@shivamkm07](https://github.com/shivamkm07)

### Changed

- Bump google.golang.org/grpc from 1.53.0 to 1.56.3 ([#39](https://github.com/microsoft/durabletask-go/pull/39))
- Updated durabletask-protobuf submodule to [`4207e1d`](https://github.com/microsoft/durabletask-protobuf/commit/4207e1dbd14cedc268f69c3befee60fcaad19367)
- Add retries to GetWorkItems stream connection ([#72](https://github.com/microsoft/durabletask-go/pull/72)) - by [@famarting](https://github.com/famarting)
- Fix orchestration hang caused by worker disconnect ([#61](https://github.com/microsoft/durabletask-go/pull/61))

## [v0.4.0] - 2023-12-18

### Changed

- Support reusing orchestration id ([#46](https://github.com/microsoft/durabletask-go/pull/46)) - contributed by [@kaibocai](https://github.com/kaibocai)

### Fixed

- Fix nil pointer dereference when consuming events ([#48](https://github.com/microsoft/durabletask-go/pull/48)) - contributed by [@impl](https://github.com/impl)

## [v0.3.1] - 2023-09-08

### Fixed

- Fixed another ticker memory leak ([#30](https://github.com/microsoft/durabletask-go/pull/30)) - contributed by [@DeepanshuA](https://github.com/DeepanshuA) and [@ItalyPaleAle](https://github.com/ItalyPaleAle)

### Changed

- Small tweak to IsDurableTaskGrpcRequest ([#29](https://github.com/microsoft/durabletask-go/pull/29)) - contributed by [@ItalyPaleAle](https://github.com/ItalyPaleAle)

## [v0.3.0] - 2023-07-13

This is a breaking change release that introduces the ability to run workflows in 
Go in an out-of-process worker process. It also contains various minor improvements.

### Added

- Added `client` package with `TaskHubGrpcClient` and related functions
- Added otel span events for external events, suspend, and resume operations
- Added termination support to task module
- Added sub-orchestration support to task module
- (Tests) Added test suite starter for Go-based orchestration execution logic

### Changed

- Renamed `WithJsonSerializableEventData` to `WithJsonEventPayload`
- Moved gRPC client and related functions from `api` package to `client` package
- Switched SQLite driver to pure-Go implementation (no CGO dependency) ([#17](https://github.com/microsoft/durabletask-go/pull/17)) - contributed by [@ItalyPaleAle](https://github.com/ItalyPaleAle)
- Orchestration metadata fetching now gets input and output data by default (previously had to opt-in)
- Removed "input" parameter from CallActivity APIs and replaced with options pattern
- Removed "reason" parameter from Termination APIs and replaced with options pattern
- Renamed api.WithJsonEventPayload to api.WithEventPayload
- Separate gRPC service registration from NewGrpcExecutor ([#26](https://github.com/microsoft/durabletask-go/pull/26)) - contributed by [@ItalyPaleAle](https://github.com/ItalyPaleAle)
- Default to using in-memory databases for sqlite backend ([#28](https://github.com/microsoft/durabletask-go/pull/28))
- Bump google.golang.org/grpc from 1.50.0 to 1.53.0 ([#23](https://github.com/microsoft/durabletask-go/pull/23))
- (Tests) Switched from `assert` to `require` in several tests to simplify code

### Fixed

- Timeout error propagation in gRPC client
- Various static analysis warnings

## [v0.2.4] - 2023-05-25

### Fixed

- Fix ticker memory leak - contributed by [@yaron2](https://github.com/yaron2)

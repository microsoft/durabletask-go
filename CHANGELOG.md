# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Preserve backend affinity across reconnects and completion connections with per-client and per-worker DTS cookie jars.
- Add `api.ErrHistoryExecutionMismatch` so callers can detect execution mismatches with `errors.Is`.

### Changed

- Use DTS-format execution IDs (32 lowercase hex characters) in `durabletasktest`.

### Fixed

- Recover DTS work when completion returns `NotFound` and abandonment cannot be confirmed.
- Preserve explicit ports and bracket IPv6 addresses in DTS gRPC authorities.
- Return empty history for missing instances and execution-mismatch errors for stale IDs in `durabletasktest`.
- Cancel undispatched activities when an orchestration finishes or restarts in `durabletasktest`.
- Discard activities scheduled in the same turn as `ContinueAsNew` in `durabletasktest`.

## [v1.0.0-beta5] - 2026-12-08

### Changed

- Use `Options.DataConverter` for both direct DTS calls and scheduled tasks.
- Prefer DTS `Options` over client options for configured large-payload settings and default versions.

### Fixed

- Reconnect DTS workers after unconfirmed abandonment so outstanding work can be redelivered.
- Keep heartbeat timeouts from interrupting a worker drain already in progress.
- Expose the worker tracer provider in entity handlers so application instrumentation can create child spans.
- Reduce replay overhead for workflows that don't replay event sends or entity signals.

## [v1.0.0-beta4] - 2026-12-01

### Added

- Add [`durabletasktest`](README.md#testing-orchestrations) for in-process tests of orchestrations, activities, entities, and rewind.
- Add `task.NewChannel[T]` for typed coroutine communication with durable `Select` and cancellation support.
- Add `ctx.IsCanceled()` to check whether durable cancellation has been applied.
- Add `task.IsCompleted` to check whether a task has finished without blocking.
- Add opt-in [OpenTelemetry spans](tracing/README.md) for client orchestration starts and event raises.
- Add opt-in, replay-aware spans for orchestrations, activities, sub-orchestrations, timers, event sends, and entities.
- Extend `orchestratorvet` replay checks to helpers in imported packages.
- Add [Azure Blob read options](durabletaskscheduler/README.md#large-payloads) for additional containers and approved account endpoints.

### Changed

- Require Go 1.26 or later.
- Scope Azure Blob payload reads to the configured endpoint and container by default.
- Leave the DTS gRPC send limit unset by default. Set `MaxSendMessageSize` to enforce a client-side limit.

### Fixed

- Preserve unsampled trace context when scheduling orchestrations or signaling entities.

## [v1.0.0-beta3] - 2026-10-12

### Changed

- Isolate gRPC completion and abandonment traffic from intake, with three completion connections by default for owned workers.
- Require `WithWorkerCompletionTransports` for workers and listeners that borrow gRPC connections.
- Stop adding automatic parent-orchestration tags to activities, sub-orchestrations, and `ContinueAsNew`, matching .NET.

### Fixed

- Keep intake open during graceful worker shutdown until accepted work and acknowledgements finish draining.

## [v1.0.0-beta2] - 2026-10-05

### Added

- Support `ResourceId` in DTS connection strings and `AuthorityHost` for supported SDK-created credentials.

### Changed

- Default the DTS token audience to `https://durabletask.azure.us` for `usgov` and `usdod` region prefixes.
  Set `ResourceID` explicitly to keep a different audience.

### Fixed

- Preserve late-arriving external events with `ContinueAsNew` and `task.WithKeepUnprocessedEvents`.
- Prevent forced coroutine cleanup from emitting durable work or changing custom status.
- Stop scheduling timer chunks after an orchestration finishes.
- Fix single-instance purge requests that did not target orchestrations.
- Explain when rewind rejects a history the Go worker cannot safely recover.

## [v1.0.0-beta.1] - 2026-09-14

**Breaking upgrade from v0.6.0.** Migrate embedded hosts to
[`durabletaskscheduler.NewClient` and `NewWorker`](README.md#connection-to-dts).
The old runtime remains available at the [legacy-backends tag](https://github.com/microsoft/durabletask-go/tree/legacy-backends).

### Added

- Add a Durable Task Scheduler (DTS) client and worker with connection strings, Azure authentication, and automatic reconnection.
- Add durable coroutines, cancellation scopes, wait groups, typed external-event channels, and selection.
- Add entity calls, scheduled signals, queries, and multi-entity locks.
  Avoid overlapping Go and .NET multi-entity lock sets because their acquisition orders differ.
- Add versioned task registrations, work-item filters, and `ContinueAsNew` version migration.
- Add orchestration and activity tags, including orchestration tag queries.
- Add recurring interval schedules and APIs to query, restart, and batch-purge orchestration instances.
- Restore [rewind](durabletaskscheduler/README.md#rewind) for supported failed histories, preserving successful work.
- Add custom data converters and large-payload stores, including interoperable Azure Blob references.
- Add typed execution-history reads and streaming with configurable event and byte limits.
- Add preview [`exporthistory`](exporthistory/README.md) to export terminal orchestration histories to Azure Blob Storage as gzip JSONL.
- Add structured errors for task and entity operation failures.
- Expand [`orchestratorvet`](cmd/orchestratorvet/README.md) with replay-hazard checks and suggested fixes.
- Add [runnable DTS samples](samples/README.md) for workflow and management scenarios.

### Changed

- Require Go 1.25 or later.
- Replace action-based instance ID reuse policies with status-based `DedupeStatuses`.
- Split long timers at a configurable interval. Keep the interval unchanged for in-flight histories.
- Honor `RetryTimeout` and preserve fractional retry delays. Drain affected runs on the old worker before upgrading.
- Deliver live external events to the newest same-name waiter, while buffered events stay FIFO.
  Drain runs with concurrent same-name waits before upgrading.
- Use `MaxEventsPerTurn` for partial event processing and `MaxHistoryEvents` for history-limit policies.
- Include execution and parent IDs, timestamps, tags, and `api.FailureDetails` in orchestration metadata.
- Pass a deterministic `task.RetryContext` to `RetryPolicy.Handle`.
- Limit `OrchestrationContext.Context()` to persisted values. Use `ctx.Logger()` for replay-safe logging.
- Propagate W3C trace context without emitting SDK durable spans.
- Offload payloads at the configured size threshold, not just above it.
- Require `NewOptionsWithCredential` to configure `TokenCredential` authentication.

### Removed

- Remove the `backend` package, embedded SQLite and PostgreSQL backends, and the standalone gRPC host.
- Remove SDK task hub creation and deletion APIs. Manage task hubs through Azure.
- Remove `SkipGracefulOrchestrationTerminations`; normal termination remains supported.
- Remove support for legacy entity work items; workers require V2 work items.

### Fixed

- Return `api.ErrInstanceNotFound` promptly for missing orchestration waits and entity metadata reads.
- Fail oversized orchestration responses with non-retriable `OrchestratorResponseTooLarge` after any payload offloading.
- Preserve `errors.Is` matching and gRPC status codes in mapped RPC errors.
- Handle repeated suspends and terminate orchestrations even when suspended or completing.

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

[Unreleased]: https://github.com/microsoft/durabletask-go/compare/v1.0.0-beta5...main
[v1.0.0-beta5]: https://github.com/microsoft/durabletask-go/compare/v1.0.0-beta4...v1.0.0-beta5
[v1.0.0-beta4]: https://github.com/microsoft/durabletask-go/compare/v1.0.0-beta3...v1.0.0-beta4
[v1.0.0-beta3]: https://github.com/microsoft/durabletask-go/compare/v1.0.0-beta2...v1.0.0-beta3
[v1.0.0-beta2]: https://github.com/microsoft/durabletask-go/compare/v1.0.0-beta.1...v1.0.0-beta2
[v1.0.0-beta.1]: https://github.com/microsoft/durabletask-go/compare/v0.6.0...v1.0.0-beta.1

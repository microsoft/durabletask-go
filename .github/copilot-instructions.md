# Copilot instructions

Rules for working in this repository. Each comes from a recurring review finding.

## In-memory backend

- Before you change or review `internal/inmemory` or `durabletasktest`, read [Production backend parity](../README.md#production-backend-parity). The in-memory service aims to match DTS behavior, including quirks.
- Describe DTS behavior only as measured on the emulator or as documented. Never cite service internals in code, comments, docs, issues, or pull requests.

## Durable correctness

- Instance IDs are reused by restart, ID-reuse policies, and continue-as-new, and rewind changes the execution ID. Fence results, locks, entity calls, and child ownership by execution ID and recorded parent, not by instance ID alone.
- Don't infer whether an action was committed from `IsReplaying`. Derive it from the matching history event.
- Replay runs orchestrator code again on every turn. Per-turn work that is O(history) or quadratic in pending operations multiplies; avoid it on the dispatch path.
- The 4 MiB limit applies to the whole serialized message. Measure the final envelope with `proto.Size`, including combined entity state and input, batched operations, retained history, and trace metadata. A preflight check must build the same envelope as dispatch.
- Never abandon a work item that can't fit. It is redelivered forever. Fail it non-retriably, as `OrchestratorResponseTooLarge` and `ActivityResponseTooLarge` do.
- Retry only idempotent RPCs. `RaiseEvent` has no idempotency key, so a retry after an ambiguous `UNAVAILABLE` duplicates it. Treat other client writes as non-idempotent unless shown otherwise. Keep the retry service config in `durabletaskscheduler/connection.go` limited to reads.
- Don't silently drop a signal, event, or result. Return an error, or make the drop observable in a log. Every path that frees capacity, including failure paths, must also wake waiting streams.
- Work-item filters have two meanings for an empty list. In SDK configuration (`WorkItemFilters`), an empty per-kind list means unrestricted, and rejecting all items uses a separate sentinel. On the wire, DTS treats a message with every list empty as unrestricted, but otherwise a kind with an empty list receives nothing. So the SDK sends no filters when any kind is unrestricted (`workItemFiltersToProto`) and filters locally, and `WithAutoWorkItemFilters` turns filters off entirely when the registry has a `"*"` handler. The in-memory matchers follow the wire meaning. Names and versions match case-insensitively. A new SDK-side matcher must agree with `matchesWorkItemFilters` in `client/grpc_worker_processor.go`; a new in-memory matcher must agree with `TestDTSParityEmptyWorkItemFilterKind`.
- Behavior that other SDKs observe on the same task hub must stay compatible with them. This includes entity lock order, tags, error types, and failure details. Where .NET and Python differ, as they do for entity lock order and rewind, follow Python and document the difference.

## Go

- `context.WithoutCancel` before a blocking open or handshake loses the caller's deadline. Keep cancellation through startup and detach only after success.
- Accepted worker processing intentionally outlives intake cancellation. Shutdown and cleanup paths need their own bounded context.
- `require` and `t.Fatal` end the test with `runtime.Goexit`, so deferred and `t.Cleanup` functions still run. Release locks, close release channels, and unblock handlers before you assert. Give cleanup that waits on a worker or server a bounded context, so a failing test fails instead of hanging.
- Continuation tokens encode the last returned key, not an offset into a recomputed result set.
- Don't change exported function signatures in stable packages. Callers that assign a function to a typed variable break even when call sites still compile. Preview packages such as `exporthistory` are exempt.
- Keep decoding formats written by earlier releases, such as history and tags. Tag writers must keep the `__durabletask.context.encoding=1` marker (`internal/tagcodec`).
- Add a regression test for each fix. Cover multi-turn and replay cases where state crosses turns.

## CI

- PR validation runs `go vet` with `cmd/orchestratorvet`, golangci-lint, and the full suite with `-race`. Markdown-only changes skip it.
- golangci-lint is pinned by the `version:` input in `.github/workflows/pr-validation.yml`, and Dependabot doesn't update it. Update it manually when a newer Go in the matrix breaks lint.
- GitHub Actions workflows declare least-privilege `permissions`, `contents: read` unless more is needed.

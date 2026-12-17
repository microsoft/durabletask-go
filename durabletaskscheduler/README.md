# Durable Task Scheduler SDK

The `durabletaskscheduler` package is the primary SDK surface for connecting Go
management clients and workers to Durable Task Scheduler (DTS).

## Configuration

Use a connection string from the environment:

```bash
export DTS_CONNECTION_STRING='Endpoint=https://<scheduler-host>;TaskHub=<task-hub>;Authentication=DefaultAzure'
go run ./samples/durabletaskscheduler
```

For the local DTS emulator:

```bash
export DTS_CONNECTION_STRING='Endpoint=http://127.0.0.1:8080;TaskHub=default;Authentication=None'
go run ./samples/durabletaskscheduler
```

Connection strings support the Azure Identity modes that have Go equivalents:
`DefaultAzure`, `ManagedIdentity`, `WorkloadIdentity`, `Environment`,
`AzureCLI`, `AzurePowerShell`, `InteractiveBrowser`, and `None`. Keys and
`Authentication` values are case-insensitive, surrounding whitespace is trimmed,
empty segments are skipped, and a repeated key uses its last value. Only the
first `=` in a segment separates the key from the value, so values may contain
`=`. Unknown keys, malformed segments, and a missing or blank `Endpoint`,
`TaskHub`, or `Authentication` are rejected. `VisualStudio` and
`VisualStudioCode` have no Go equivalent, and `TokenCredential` is programmatic
only: both are rejected with guidance to use `NewOptionsWithCredential` with any
`azcore.TokenCredential`. Plaintext `http://` endpoints are accepted only with
`Authentication=None`, which also requires `AllowInsecureConnection`.

Authentication-specific keys are `ClientID`, `TenantID`, `TokenFilePath`, and
the comma-separated `AdditionallyAllowedTenants`. Each mode consumes only the
fields Azure Identity for Go supports for it:

| Authentication | ClientID | TenantID | TokenFilePath | AdditionallyAllowedTenants |
| --- | --- | --- | --- | --- |
| `DefaultAzure` | ignored | used | ignored | used |
| `ManagedIdentity` | used | ignored | ignored | ignored |
| `WorkloadIdentity` | used | used | used | used |
| `Environment` | ignored | ignored | ignored | ignored |
| `AzureCLI` | ignored | used | ignored | used |
| `AzurePowerShell` | ignored | used | ignored | used |
| `InteractiveBrowser` | used | used | ignored | used |
| `None` | rejected | rejected | rejected | rejected |
| `TokenCredential` | rejected | rejected | rejected | rejected |

`Environment` gets its identity settings from the `AZURE_*` environment variables, and
`WorkloadIdentity` falls back to them for any field left unset. Fields are
trimmed before use and blank `AdditionallyAllowedTenants` entries are dropped.
`None` and `TokenCredential` construct no Azure Identity credential, so
supplying identity fields for them fails validation instead of being silently
ignored.

Access tokens are requested for `Options.ResourceID`, also available as the
`ResourceId` connection-string key. This is a **token audience URI**, not an Azure
Resource Manager resource path. An explicit nonempty value overrides the default.
An omitted or exactly empty value selects `https://durabletask.azure.us` when
`REGION_NAME` starts with `usgov` or `usdod`, case-insensitively; otherwise it
selects `https://durabletask.io`. This intentionally changes the default for
government-region hosts. Set `ResourceId=https://durabletask.io` explicitly to
retain the public audience there. Substring matches such as `notusgov` and
`notusdod`, and other regions such as `chinaeast2`, retain the public default.
The service endpoint is never used to infer the audience.

`NewOptions`, `NewOptionsWithCredential`, and `NewOptionsFromConnectionString`
resolve the default when each options instance is created. A hand-built `Options`
value, or one whose `ResourceID` is reset to `""`, resolves it when `NewClient` or
`NewWorker` is called. The selected audience is retained across token refreshes,
management-channel recreation, worker reconnects, and compatibility listeners.
Later changes to the environment or caller's options do not change a running
client or worker.

Normalization trims surrounding whitespace and trailing `/` characters, removes
**one** existing `/.default` suffix (case-insensitively), then trims trailing `/`
characters again. The token request appends `/.default`; custom URI casing is
preserved. For example, `https://durabletask.azure.us//.DEFAULT//` requests
`https://durabletask.azure.us/.default`, and
`api://CustomAudience/resource/.DEFAULT/` requests
`api://CustomAudience/resource/.default`. Whitespace-only values, `///`,
`/.default`, and `/.DEFAULT///` are rejected, including in connection strings.
The options retain the input's suffix so validation and reconnects cannot
accidentally strip meaningful URI segments by normalizing an already-normalized
value again.

Resource audience, credential authority/cloud, and service endpoint are separate.
Neither `ResourceID` nor `REGION_NAME` changes the endpoint or authority.
For SDK-created credentials, optional `Options.AuthorityHost` (or connection-string
`AuthorityHost`) forwards an HTTPS authority URL through Azure Identity's
`ClientOptions.Cloud.ActiveDirectoryAuthorityHost`. It is supported by
`DefaultAzure`, `WorkloadIdentity`, `Environment`, and `InteractiveBrowser`.
Omission preserves Azure Identity's defaults, including `AZURE_AUTHORITY_HOST`.
An explicit value overrides that environment setting.

For `Authentication=TokenCredential`, configure authority on the supplied
credential itself; `GetToken` has no per-request authority override. `None`,
`TokenCredential`, `ManagedIdentity`, `AzureCLI`, and `AzurePowerShell` reject a
nonempty `AuthorityHost` instead of silently ignoring it. Managed identity uses
the hosting environment's identity endpoint, not an Entra authority override.
Developer-tool credentials require the tool's own cloud configuration (including
when used within `DefaultAzure`); `AuthorityHost` does not configure those tools.

### Azure Government example

Configure the actual scheduler endpoint separately from the token audience and
credential authority:

```go
credential, err := azidentity.NewDefaultAzureCredential(&azidentity.DefaultAzureCredentialOptions{
    ClientOptions: azcore.ClientOptions{Cloud: cloud.AzureGovernment},
})
if err != nil {
    return err
}
options := durabletaskscheduler.NewOptionsWithCredential(endpoint, taskHub, credential)
options.ResourceID = durabletaskscheduler.GovernmentResourceID
// Pass these options to NewClient and NewWorker. Do not set AuthorityHost:
// the supplied credential already owns its authority configuration.
```

The Azure imports are `github.com/Azure/azure-sdk-for-go/sdk/azcore`,
`github.com/Azure/azure-sdk-for-go/sdk/azcore/cloud`, and
`github.com/Azure/azure-sdk-for-go/sdk/azidentity`. For SDK-created credentials,
the equivalent connection string is:

```text
Endpoint=https://<government-scheduler-host>;TaskHub=<hub>;Authentication=DefaultAzure;ResourceId=https://durabletask.azure.us;AuthorityHost=https://login.microsoftonline.us/
```

The [authentication sample](../samples/authentication) exercises both
connection-string and caller-created credentials, including government-cloud
configuration.

### Token and connection lifecycle

Token acquisition failures are surfaced as retriable `Unavailable`
gRPC errors. Tokens and immutable authorization metadata are cached until the
credential's `RefreshOn` time (or five minutes before expiry), and concurrent
refreshes are coalesced. Every RPC carries `taskhub` and `x-user-agent` metadata; worker
connections add `workerid`. `Options.UserAgent` and `Options.WorkerID` override
the generated values and are rejected if they contain leading/trailing
whitespace or newlines. Unset worker IDs default to
`<hostname>,<pid>,<uuid>`.

`Options.HelloTimeout` (default 30 seconds) bounds the fail-fast `Hello`
handshake for both `NewClient` and the worker connection factory; the caller's
context still applies when it is shorter. Client channels use a default gRPC
service config that retries `UNAVAILABLE` for the idempotent `Hello` handshake
and read-only RPCs up to five attempts with a 50 ms initial backoff, 250 ms cap,
and multiplier 2. Mutations such as `RaiseEvent`, `SignalEntity`, and instance
lifecycle operations are not automatically retried: a failed acknowledgement
can follow a successful service-side change. Worker channels do not use this
policy, because the worker owns its own reconnect loop.

Each `NewClient` and `NewWorker` owns a separate standard HTTP cookie jar.
The worker's existing `Hello` handshake finishes before `GetWorkItems` starts,
so cookies received during the handshake are available to intake, completion,
abandonment, and retry requests, including on separate completion connections.
The jar survives channel replacement but is never shared with another client or
worker, even when they use the same `Options`. Response headers and trailers
update the jar; domain, path, expiry, and `Secure` rules apply to the configured
endpoint and the full RPC path. An authority override to another origin does not
send or store SDK cookies. Cookies you set in outgoing context metadata or
`grpc.PerRPCCredentials` call options take precedence over jar cookies with the
same name. The SDK merges cookies inside the transport without evaluating caller
credentials twice or changing their security requirements, errors, or other
metadata.
Borrowed or custom channels are not given the SDK-owned jar.

Incoming gRPC messages are bounded to 64 MiB by default through
`Options.MaxReceiveMessageSize`, providing generous headroom for unary responses
and individual stream chunks. The limit applies to each message, not the total
stream; the total streamed history limit is separate. By default,
`Options.MaxSendMessageSize` is zero and the SDK does not set a transport send
limit, leaving message-size enforcement to the server. The gRPC-Go transport's
own default maximum (approximately 2 GiB) still applies. A positive
`Options.MaxSendMessageSize` opts into an explicit client-side send limit.

The worker retains a separate 3.9 MiB safety bound for orchestration,
activity, and entity completions, regardless of the default transport send
behavior. When a positive `Options.MaxSendMessageSize` is lower, that
configured send limit becomes the bound instead. The worker validates each
completion after large-payload externalization. An orchestration response that
still exceeds the bound fails the orchestration once with
`OrchestratorResponseTooLarge`, and the failure still releases any entity locks
the orchestration holds. If those unlocks don't all fit in the bound, the
worker sends the ones that fit and logs an error; run `CleanEntityStorage` to
release the rest. The Go worker can't rewind an orchestration whose locks it
released this way, and a rewind whose replacement history doesn't fit fails
without releasing locks. An oversized activity result fails the activity once
with the non-retriable `ActivityResponseTooLarge`. An oversized entity batch
result isn't applied: the entity state is unchanged and its signals are dropped
with an error log. Each call that the entity failed keeps its own failure,
including its retryability, when those failures fit in the bound; every other
call fails with the non-retriable `EntityResultTooLarge`. If the failures don't
fit, every call fails with `EntityResultTooLarge`, without the message or
timings. If inline state is still too large, the worker stores it with the
configured large-payload store, even below the store's threshold. If the
entity's state and the routing of its
operations still exceed the bound, no result for the batch can fit: the worker
logs an error and sends the result anyway. It may still succeed if the
transport limit is higher than the bound; if the send is rejected, the batch
runs again. Without these checks DTS would reject the completion and the work item
would run again indefinitely. The legacy
`isPartial`/`chunkIndex` response fields are deprecated; the Go worker does not
use them because validation against the current DTS emulator did not provide a
portable chunking path. Configure large-payload storage or reduce per-turn
fan-out instead. Active streams
use a two-minute keepalive with a 20-second acknowledgement timeout; set
`Options.KeepaliveTime` to zero to disable it. The timeout is ignored while
keepalive is disabled. Values below 30 seconds are rejected to avoid
aggressive-ping disconnects.

`NewClient` creates and owns a management connection; call `Close` when done.
Options created with `NewOptions`, `NewOptionsFromConnectionString`, or
`NewOptionsWithCredential` recreate the channel after five consecutive
`Unavailable` responses (or unexpected `DeadlineExceeded` responses), with a
30-second minimum interval. Successful and application-level responses reset
the counter, while caller cancellation/deadlines and expected deadlines from
instance start/completion long polls do not count. Configure the thresholds with
`Options.ChannelRecreateFailureThreshold` and
`Options.ChannelRecreateMinInterval`. Authentication, interceptors, large
payload settings, and data conversion are preserved across replacements.
A hand-built `Options` value with a zero failure threshold disables recreation.

`client.NewTaskHubGrpcClient`, `client.NewTaskHubGrpcWorker`, and
`TaskHubGrpcClient.StartWorkItemListener` are lower-level APIs that borrow the
caller's `grpc.ClientConnInterface`; they never replace or close it.
`NewWorker` owns its channels, recreates them after transient disconnects, and
closes retired channels after their in-flight completions drain.
`client.NewTaskHubGrpcWorkerWithConnectionFactory` provides the same lifecycle.
Its factory must return distinct connections with non-nil ownership closers.
Use an owning configuration to recover from a permanently wedged
channel. After a worker has started, `Unauthenticated` and `PermissionDenied`
stream or reconnect-handshake responses are retried with backoff so token
refresh and RBAC propagation can recover without restarting the worker. See
`client.NewTaskHubGrpcWorker` for the full ownership contract.

#### Completion isolation

Workers use one intake connection and a separate bounded group for completion
and abandonment. Owned workers default to three completion connections, plus
intake. `client.WithWorkerCompletionConnections(n)` tunes that budget from 1
through 8; zero is invalid and there is no shared-transport mode. Three is a
starting point, not a universal optimum or a guarantee of higher persisted
throughput.

```go
// One logical worker, one intake, three completion connections by default.
worker, err := durabletaskscheduler.NewWorker(options, registry, logger)
// A smaller transport budget does not change execution limits.
worker, err = durabletaskscheduler.NewWorker(options, registry, logger,
    durabletaskclient.WithWorkerCompletionConnections(1))
```

The worker still has one identity, executor, Hello handshake, and GetWorkItems
stream per generation. Only the three completion RPCs and three abandon RPCs
are round-robin routed to the additional connections; all other calls, including
streamed history, stay on intake. Transport isolation does not change execution
limits, retry policies, or large-payload processing.

Every DTS connection uses the same prepared options, credential, worker ID,
TLS, token audience, metadata, interceptors, and message limits. DTS connections
must become transport-ready within the group setup
timeout (`WithWorkerHelloTimeout`); only intake performs Hello, with its existing
Hello timeout. This readiness stage now applies to every owned worker.
Completion-channel authentication failures are reported by the RPC, not
hidden by falling back to intake. A custom factory must honor cancellation and
return a distinct connection with a distinct non-nil ownership closer for each call.
Custom connection wrappers are responsible for their own transport readiness.

`client.NewTaskHubGrpcWorker` and `TaskHubGrpcClient.StartWorkItemListener`
require `client.WithWorkerCompletionTransports(completionConnections...)`.
The supplied 1–8 transports must be separate from intake and each other, with
equivalent authentication and worker metadata. The caller owns readiness,
recovery, and closing; the worker neither constructs nor closes these channels.
Their explicit count determines the borrowed worker's budget. If
`WithWorkerCompletionConnections(n)` is also supplied, it must match that count.
Borrowed transport slices are snapshotted. Owning factories reject this borrowed
option rather than silently ignoring it.

```go
// All connections are created/configured/closed by the caller.
worker, err := durabletaskclient.NewTaskHubGrpcWorker(intake, registry, logger,
    durabletaskclient.WithWorkerCompletionTransports(completion1, completion2))
```

Accepted work retains its original generation's connections until completion
or abandonment finishes. At most two groups (active and draining) are live:
repeated disconnects wait for the older group to drain before creating another.
This can delay recovery when old work is slow. Shutdown stops new dispatch but
keeps the lease-owning intake stream alive until accepted work and
acknowledgements drain. Received items still waiting for an execution slot are
abandoned before their intake lease is released. Silence does not terminate
intake after a graceful stop. Receipt is registered before work is passed to
dispatch. A delivery racing closed intake is not dispatched or abandoned again:
closing the stream releases its lease on the server.
Only then is the stream canceled and its group retired; a real stream failure
can still invalidate leases. The shutdown deadline cancels processing and
completion RPCs. As before,
entity abandonment uses its independent, bounded retry context. `Wait` joins
processing and retirement after a timed-out shutdown. Factories and application
handlers must cooperate with cancellation, and ownership closers must return
promptly.

DTS workers (including `Client.StartWorkItemListener`) reconnect if they cannot
confirm abandonment, even if health pings keep arriving. They stop dispatching
from the affected stream and give other accepted work up to 30 seconds from
the first recovery request to settle. A later heartbeat timeout cannot cut
that drain short; if the heartbeat timeout already canceled the stream, a
later settlement failure does not start a drain. Disconnect releases
outstanding leases for redelivery without canceling handlers. A long-running
activity may overlap its retry, but both count against the same worker-wide
activity limit, even when they belong to different stream generations.
An acknowledged abandonment leaves intake open. A completion `NotFound` can
mean a stale token, but the call can also be rejected before the backend checks
the delivery. With recovery enabled, the worker attempts abandonment rather
than assuming the lease was released. If abandonment also returns `NotFound`,
the worker drains and reconnects. Neither RPC retries `NotFound` on the same
delivery. If the error persists, check the task hub and the worker identity's
access. Without recovery, `NotFound` retains its existing terminal behavior.
Generic gRPC workers can opt in with
`client.WithWorkerReconnectOnUnconfirmedAbandonment(true)` only if their backend
releases deliveries on disconnect and rejects stale completion tokens.

Workers can be upgraded or rolled back independently: recovery changes neither
the wire protocol nor orchestration history. A worker only releases leases on
its own stream; another worker of either version can receive the redelivery.
An older worker can still hold an unsettled delivery until its stream ends.
During a rolling restart, graceful shutdown takes precedence over the 30-second
recovery timer. Activities with external side effects should be idempotent.

Even on a healthy stream, a completion can fail the same way on every delivery.
For example, if an activity result or entity batch is too large to send, the
worker can abandon the delivery successfully and DTS can dispatch it again.
The RPC retry limit applies to one delivery, not to how many times the work
can execute. Reconnecting or increasing retries won't make the result smaller.
Look for repeated completion errors for the same logical work; reduce the
result size or configure large-payload externalization for size errors. For
external writes, use an idempotency key stable across deliveries, not the
completion token. See [the oversized-completion issue](https://github.com/microsoft/durabletask-go/issues/202).

Reconnect and RPC retry delays stay within `[baseDelay, maxDelay]`. Repeated
settlement reconnects back off until a completion or abandonment succeeds;
health pings alone do not reset that backoff. For other disconnects, a stream
that delivers at least one message before it ends restarts the schedule at the
base delay; a stream
that stays silent past `WithWorkerSilentDisconnectTimeout` before its first
message is treated as poisoned and keeps escalating.

`Options.MaximumTimerInterval` defaults to three days. Longer durable timers
are split into deterministic sequential timer actions that retain the original
deadline. Histories written before splitting remain compatible once the original
logical timer deadline fires. Changing the interval between two splitting
configurations is replay-breaking for affected in-flight orchestrations.

### Advanced management

`TaskHubGrpcClient` exposes bounded `QueryInstances` and `ListInstanceIDs`
operations with opaque continuation tokens, plus `RestartInstance`, `RewindInstance`, and
batch/filter `PurgeInstances`. Queries
can filter locally by exact tag key/value pairs when the current wire contract
does not carry tag filters.

The SDK does not expose skip-graceful-termination operations.
Use `TerminateOrchestration` for normal
orchestration termination.

`GetOrchestrationHistory` returns API-owned history records with validated event
and approximate byte caps. `StreamOrchestrationHistory` invokes a callback in
service order without retaining the history in memory. Both preserve execution identity,
timestamps, failures, tags, context fields, rewind markers, and native entity
events. Serialized payloads remain raw until a `ReadInput`, `ReadResult`, or
`ReadData` helper applies the configured data converter.

The current DTS emulator supports query, restart, and batch purge, but has known
service limitations: filtered purge can complete without deleting matches, and
`ListInstanceIds` can omit matching IDs. The emulator integration tests record
these limitations explicitly.

### Rewind

`RewindInstance(ctx, id, api.WithRewindReason("dependency repaired"))` enqueues
recovery of a **failed** orchestration. It rejects empty IDs and entity IDs.
Missing instances, invalid states, unsupported services, and cancellation retain
the existing `errors.Is` categories (`api.ErrInstanceNotFound`,
`api.ErrInvalidState`, `api.ErrFeatureNotSupported`, and context errors).
Cancellation stops enqueueing, not recovery that the service already accepted.

Recovery is a two-step worker/service operation. Before executing user code, the
worker sends `RewindOrchestrationAction.NewHistory`: failed activity schedules and
results, failed child results, and terminal completion records are removed.
Successful history and failed child creation records are retained. The start
record receives a new execution ID; a rewound child's parent execution ID is
updated. DTS persists this history, recursively rewinds failed children, and
wakes the leaf for ordinary replay. Successful activities are replayed from their
results rather than executed again.

This follows the standalone Python SDK's
[`_build_rewind_result`](https://github.com/microsoft/durabletask-python/blob/a6c18f24a230332d143d05e8798fbfdd951d868c/durabletask/worker.py#L2346-L2447),
not the incomplete standalone .NET worker implementation. An accepted RPC alone
does not prove recovery. Poll for a changed execution ID and successful final
status/output; `WaitForOrchestrationCompletion` can initially return the old
failed execution. The [runnable sample](../samples/rewind) demonstrates this and
cleans up only its own instance.

**Limitations:** the Go worker conservatively rejects replacement history when
anything other than orchestration lifecycle markers follows the first failed
activity or child operation. This includes handled failures followed by more
work, retry timers, and some concurrent executions. Removing those failures
could prevent retained downstream work from replaying. The worker reports the
unsupported history in its logs without emitting replacement history; the
instance may retain its original failure metadata. Enqueue success does not
imply that this worker-side validation succeeded. This guard is not a
general proof of replay safety and does not infer whether a failure was handled.
These history rejections describe a Go SDK limitation, not a lack of rewind
support in DTS. They retain the `api.ErrFeatureNotSupported` error category.
Rewind does not repair unchanged failing application code. Replacement history
uses the normal large-payload handling and orchestration response-size bound;
oversized responses fail explicitly rather than being silently truncated.

### Worker routing and capabilities

Use `client.WithTaskVersioning` for `None`, `Strict`, or `CurrentOrOlder`
acceptance and `Reject` or `Fail` mismatch handling. `VersioningOptions.DefaultVersion`
is applied to sub-orchestrations. When `Options.Versioning` is set, its default
also applies to top-level starts made by the DTS client.

Registrations use `AddOrchestratorNVersion` and `AddActivityNVersion`. Exact
name/version matches win. Unversioned fallback is allowed only for a logical
name with no versioned registrations. Activities inherit their parent
orchestration version unless explicitly overridden, including an explicit
unversioned `""` override. ContinueAsNew can migrate with
`task.WithContinueAsNewVersion`, including to
`task.UnversionedTaskVersion`.

The current DTS service accepts numeric versions in
`Major[.Minor[.Patch]]` form. The Go registry also supports case-insensitive
opaque version strings, but DTS applications should use numeric versions such as
`"1.0"` and `"2.0"`.

Use `client.WithAutoWorkItemFilters()` to derive filters from the registry, or
`client.WithWorkItemFilters` for an explicit override. Local enforcement is a
fallback for services that ignore the filter request. `CurrentOrOlder` ranges
cannot be represented by the protocol filter, so automatic filters advertise
only registered versions at or below the worker version, including an explicit
empty version for unversioned registrations. An unversioned-only handler also
advertises the current worker version and a compatible configured default version,
which it can resolve through fallback.
Register every older version that the worker should receive; unversioned
fallback does not advertise an open range.
Auto-generated filters reject task kinds with no registrations and validate
that strict worker versions can resolve every advertised logical name.
A wildcard (`"*"`) orchestrator, activity or entity leaves its kind
unrestricted: the worker handles every work item of that kind like an
unfiltered worker, including its version policy, and skips the strict-version
check for that kind. Don't combine a wildcard handler with automatic filters if
you rely on filters to route versions of that kind between workers.
DTS can't leave one kind unrestricted, so filters with any unrestricted kind,
automatic or explicit (a nil list), are not sent. The worker applies them
locally instead and abandons nonmatching work items after a short delay so
another worker can take them.
Capability advertisement is explicit: history streaming is enabled by default,
while scheduled tasks use `durabletaskscheduler.WithScheduledTasks()`. Streamed
history accumulation is bounded to 100,000 events and 64 MiB by default; use
`client.WithMaxStreamedHistoryEvents` and
`client.WithMaxStreamedHistoryBytes` to choose different bounded limits. These
are per-work-item limits, so size worker concurrency with the aggregate memory
budget in mind. Exceeding either limit delays and abandons the work item until
the worker is reconfigured with a larger bounded limit.

### Recurring scheduled tasks

> **Mixed-SDK constraint:** this surface uses Go SDK-owned system entity and
> orchestrator names and state. Use it only in Go-only task hubs; interoperability
> with .NET workers sharing those system names and state is not defined.

Scheduled tasks use recurring UTC intervals, not cron expressions. Register the
system entity and orchestrators before creating the worker:

```go
registry := task.NewTaskRegistry()
registry.AddOrchestratorNVersion("Backup", "1.0", backup)
durabletaskscheduler.RegisterScheduledTasksWithDefaultVersion(registry, "1.0")

worker, _ := durabletaskscheduler.NewWorker(
    options,
    registry,
    logger,
    durabletaskscheduler.WithScheduledTasks(),
    client.WithAutoWorkItemFilters(),
)
```

Create and manage schedules through the DTS client:

```go
schedules := schedulerClient.ScheduledTasks()
handle, _ := schedules.Create(ctx, durabletaskscheduler.ScheduleCreationOptions{
    ScheduleID:              "nightly-backup",
    OrchestrationName:       "Backup",
    TypedOrchestrationInput: backupRequest,
    Interval:                24 * time.Hour,
    StartAt:                 firstRun,
    StartImmediatelyIfLate:  true,
    Tags:                    map[string]string{"team": "storage"},
    ContextFields:           api.ContextFields{"tenant": "north"},
})

description, _ := handle.Describe(ctx)
_ = handle.Pause(ctx)
_ = handle.Update(ctx, durabletaskscheduler.ScheduleUpdateOptions{Interval: &newInterval})
_ = handle.Resume(ctx)
_ = handle.Delete(ctx)
```

`Get` returns `nil, nil` for a missing schedule. `List` is continuation-based;
status and creation-time filters are applied after each entity page, so pages
can be underfilled. Schedule operations return typed errors compatible with
`errors.Is` and `errors.As`. A fixed target instance ID prevents overlapping
runs. Fixed target instance IDs cannot be combined with a retry policy because
each retry requires a distinct durable instance. Tags, context fields, and
retry policies use an internal launch
orchestrator because the entity-start wire action cannot carry them directly.
Explicit work-item filters must include the `Schedule` entity and both system
orchestrators; auto filters include them from the registry.

### Data converters

Set `Options.DataConverter` to configure one `api.DataConverter` for the DTS
client and worker. The default is `api.JSONDataConverter`. Conversion happens
before large-payload externalization and after hydration. Converter errors are
returned; the SDK never retries a payload with JSON. Raw input/output APIs and
serialized metadata fields bypass conversion. Converter identity is not stored
by the protocol, so deployments must retain backward decoding compatibility.

### Large payloads

Large payload support uses an opaque, integrity-checked reference encoded in
the existing string payload fields. Production DTS workloads should configure
the same Azure Blob store for every management client and worker:

```go
store, err := payload.NewAzureBlobStore(payload.AzureBlobStoreOptions{
    ConnectionString: os.Getenv("AzureWebJobsStorage"),
    Container:        "durabletask-payloads",
})
if err != nil {
    return err
}
options.LargePayloads = &api.LargePayloadOptions{
    Store:            store,
    Resolver:         store,
}
```

`payload.NewAzureBlobStore` emits the same self-describing
`blob:v2:<absolute-blob-url>` token as the .NET SDK and can read legacy .NET
`blob:v1` tokens. `payload.NewMemoryStore` is only for tests and single-process
experiments because references are lost on restart. `payload.NewFileStore`
requires every client and worker to share the same durable filesystem path;
container-local or other ephemeral storage is not safe.
A reference that a memory store can't find fails its work item permanently (see
below). A file that a file store can't find is retried, because the share may be
temporarily unavailable.

Identity authentication uses `AccountURL` plus an `azcore.TokenCredential`.
By default, reads are restricted to the configured
storage endpoint and container. This excludes both other accounts and other
containers in the same account.

Two independent options widen read access:

| Option | Default | Scope |
| --- | --- | --- |
| `AllowAllContainersInConfiguredAccount` | `false` | Every container at the exact primary account endpoint, using its configured identity, key, or SAS authentication |
| `AdditionalAccountURLs` | Empty | Every container at each listed absolute HTTPS Blob account service endpoint, using the primary `AccountURL`'s `azcore.TokenCredential` |

The additional list does not widen the primary container scope. Set the boolean
as well to read every container across both primary and additional accounts.
Additional accounts require identity authentication; connection-string
authentication with a nonempty additional list fails at construction. Storage
RBAC, key, and SAS permissions still apply, and a failed request never falls back
to another account or credential. Use narrowly permissioned credentials.

Endpoints match scheme, case-insensitive hostname, effective port, and the
case-sensitive account path for SDK-recognized IP-style endpoints such as
Azurite. Different ports or account paths require separate additional entries.
Hostname-only entries, wildcards, container/blob paths, userinfo, query strings,
fragments, and a repeated primary endpoint are rejected in the additional list.
Equivalent additional entries are deduplicated. Policy is captured at construction.
HTTP primary endpoints require `AllowInsecureHTTP`; additional endpoints must
always use HTTPS. Redirects are not followed.

The same policy applies to `Resolve`, `ResolveToken`, token validation, and
client/worker hydration. Legacy `blob:v1` tokens always select the primary
account and honor its container option. Uploads always use the primary account
and configured container and emit credential-free `blob:v2` tokens. Existing
v2 token queries and fragments are ignored, including SAS, snapshot, and version
parameters; only configured authentication is used. Userinfo is rejected.
Literal backslashes in blob names are preserved (v1 `\` and v2 `%5C` select
the same name); they are not treated as path separators. Slash-separated
dot-segment traversal is rejected, and constructed SDK destinations must retain
the authorized account, container, and exact blob name.
The samples leave both broader-access options unset.

Changing storage location does not rewrite existing references. Migrate
payloads/references explicitly, keep a store configured for the original location,
or opt into the appropriate read scope: the boolean for other containers at the
same primary endpoint, or `AdditionalAccountURLs` for identity reads from an
original account at a different endpoint. The SDK does not implement blob deletion
or dashboard authentication; these options do not configure external service behavior.

Azure Blob defaults match .NET: 256 KiB inclusive threshold, 10 MiB maximum, gzip
enabled, eight exponential retries, and the `durabletask-payloads` container.
Tokens are treated as untrusted: userinfo, unapproved destinations,
malformed or traversing paths, oversized downloads, and invalid integrity
metadata are rejected. Go-written blobs include size, SHA-256, and content-MD5
integrity data; .NET blobs without that metadata remain readable.

Workers advertise `LARGE_PAYLOADS` only when `LargePayloads` is configured.
Resolver implementations must treat reference locations as untrusted and enforce
their own scheme/account/path allow lists.

A worker retries a work item whose payloads it can't store or read because of
a transient error. It waits before abandoning the work item. A payload error that
would repeat on every retry fails the work item once with the non-retriable
error type `LargePayloadPermanentFailure`, as the .NET, Java, and Python SDKs do.
Permanent errors are a payload above `MaxPayloadBytes`, a malformed, disallowed,
or missing reference (such as a deleted blob), an integrity mismatch,
and Azure Blob 4xx responses other than 408, 409, and 429 (for example, 403
when the identity lacks a storage role). An orchestration fails and keeps the
entity unlocks it already emitted. An activity fails. An entity batch keeps the
entity's previous state, discards its actions, and fails its operations, because
DTS redelivers a batch that fails as a whole. Other store errors are retried.
The worker checks work-item filters and configured rejection policies
(`VersionFailureReject` and `OrchestratorNotFoundReject`) before resolving
external payloads. It may need to stream history first to identify the
orchestration. A
custom store reports a permanent error by wrapping `api.ErrLargePayloadTooLarge`,
`api.ErrLargePayloadReference`, or `api.ErrLargePayloadIntegrity`.

## Worker lifecycle

Use `Start` for background execution or `Run` for blocking execution. `Shutdown`
stops intake, allows in-flight execution and completion RPCs to drain, and
cancels them only if the shutdown context expires.

## Feature matrix

| Feature | Status |
| --- | --- |
| Schedule, bounded query/list, and wait for orchestrations | Supported |
| Tags on schedule, metadata, query, sub-orchestration, continue-as-new, and restart | Supported; distinct from immutable context fields |
| Restart and batch/filter purge | Supported; see emulator limitations above |
| Rewind API and failed activity/child recovery | Supported with a rewind-capable DTS service; enqueue-only API, Python-aligned worker history replacement; see [limitations](#rewind) |
| Raise events, suspend/resume, terminate, and single-instance purge | Supported |
| Orchestration and activity execution | Supported |
| Bounded orchestration/activity/entity concurrency | Supported |
| Work-item filters for orchestrations, activities, and entities | Supported |
| Completion tokens and abandon RPCs | Supported |
| Oversized orchestration responses | Blob-externalized before send; residual responses above the effective limit fail once with non-retriable guidance |
| Health pings, silent-disconnect detection, auth/RBAC recovery, and channel recreation | Supported |
| Public orchestration history | Supported through buffered and callback-streaming API-owned records |
| Version-aware registry dispatch and controlled unversioned fallback | Supported |
| Default versions, activity inheritance, and ContinueAsNew migration | Supported; DTS must honor `newVersion` |
| Name/version work-item filters | Supported, auto-generated or explicit, advertised, and locally enforced |
| Pluggable application data conversion | Supported with shared client/worker configuration; default is JSON |
| Recurring interval schedules | Supported in Go-only task hubs; mixed-SDK interoperability for the SDK-owned system entity state is not defined |
| Scheduled-task capability | Supported; register system tasks and opt in with `durabletaskscheduler.WithScheduledTasks()` |
| Azure Blob `blob:v2` payloads | Supported with connection-string or identity authentication and .NET-compatible gzip/token semantics |
| Large-payload capability | Supported and advertised only when a store/resolver is configured |
| Durable entities | Supported: V2 work items, scheduled signals, calls, queries, and critical sections |
| Status-based instance-ID deduplication and replacement | Supported through `api.OrchestrationIDReusePolicy.DedupeStatuses` |
| History export jobs (preview) | Buffers each complete history in worker memory and writes `api.HistoryEvent` JSON/JSONL; the schema version defaults to preview value `1.0` and is caller-configurable, so assess memory and schema compatibility before enabling |
| Sandbox worker profiles | Not implemented |

The V2 protobuf does not carry per-operation trace context or request time to an
entity worker. DTS sends entity state on every work item; a null state means the
entity does not exist. Entity-emitted actions cannot inherit per-operation trace
context.

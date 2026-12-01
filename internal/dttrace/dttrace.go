package dttrace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/microsoft/durabletask-go/internal/helpers"
	"github.com/microsoft/durabletask-go/internal/protos"
)

// ScopeName is the instrumentation scope name, matching the Durable Task .NET,
// JavaScript, and Java SDKs.
const ScopeName = "Microsoft.DurableTask"

// Attribute keys shared with the other Durable Task SDKs.
const (
	AttrType        = attribute.Key("durabletask.type")
	AttrName        = attribute.Key("durabletask.task.name")
	AttrVersion     = attribute.Key("durabletask.task.version")
	AttrInstanceID  = attribute.Key("durabletask.task.instance_id")
	AttrExecutionID = attribute.Key("durabletask.task.execution_id")
	AttrStatus      = attribute.Key("durabletask.task.status")
	AttrTaskID      = attribute.Key("durabletask.task.task_id")
	AttrFireAt      = attribute.Key("durabletask.fire_at")
)

const (
	typeOrchestration = "orchestration"
	typeActivity      = "activity"
	typeTimer         = "timer"
	typeEntity        = "entity"
)

// ErrUnsupportedTracerProvider reports a provider that cannot reconstruct spans
// with persisted IDs and sampling decisions, which would otherwise export a
// disconnected span tree.
var ErrUnsupportedTracerProvider = errors.New(
	"durabletask tracing requires an OpenTelemetry SDK tracer provider configured with " +
		"tracing.WithIDGenerator and tracing.WithSampler")

// Tracer emits Durable Task spans through a validated tracer provider.
type Tracer struct {
	provider trace.TracerProvider
	tracer   trace.Tracer
}

// NewTracer validates that provider honors persisted span IDs and answers
// sampling queries.
func NewTracer(provider trace.TracerProvider) (*Tracer, error) {
	if provider == nil {
		return nil, errors.New("tracer provider cannot be nil")
	}
	tracer := provider.Tracer(ScopeName)
	if err := checkReconstruction(tracer); err != nil {
		return nil, err
	}
	return &Tracer{provider: provider, tracer: tracer}, nil
}

// checkReconstruction starts a probe span under an unsampled parent. The
// Durable Task sampler drops the probe before any span processor sees it. Any
// other sampler that records the probe has it ended immediately, so a rejected
// provider never keeps a started span.
func checkReconstruction(tracer trace.Tracer) error {
	want := RandomSpanID()
	parent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: RandomTraceID(),
		SpanID:  RandomSpanID(),
		Remote:  true,
	})
	query := &samplingQuery{}
	ctx := context.WithValue(withIDOverride(context.Background(), trace.TraceID{}, want), samplingQueryKey{}, query)
	_, span := tracer.Start(trace.ContextWithRemoteSpanContext(ctx, parent), "durabletask.probe")
	if span.IsRecording() {
		span.End()
	}
	var problems []string
	if !query.answered {
		problems = append(problems, "its top-level sampler is not tracing.WithSampler")
	}
	if span.SpanContext().SpanID() != want {
		problems = append(problems, "its ID generator is not tracing.WithIDGenerator")
	}
	if len(problems) > 0 {
		return fmt.Errorf("%w: %s", ErrUnsupportedTracerProvider, strings.Join(problems, "; "))
	}
	return nil
}

// spanRoot is the identity and sampling of a reconstructed root span.
type spanRoot struct {
	spanContext trace.SpanContext
	// sampling is the sampler result reserved for the span. When nil, the
	// result is derived from spanContext's sampled flag and tracestate.
	sampling *sdktrace.SamplingResult
}

// reconstructionContext returns a private context that starts a span with a
// persisted identity: a child of parent when it is valid, otherwise a root
// span with root's trace ID and its already-decided sampling result.
func reconstructionContext(parent trace.SpanContext, root spanRoot, spanID trace.SpanID) context.Context {
	ctx := withIDOverride(context.Background(), root.spanContext.TraceID(), spanID)
	if parent.IsValid() {
		return trace.ContextWithRemoteSpanContext(ctx, parent)
	}
	if root.sampling != nil {
		return withSamplingOverride(ctx, *root.sampling)
	}
	return withSamplingOverride(ctx, samplingResultFor(root.spanContext))
}

// emit reconstructs and ends one span with a persisted identity and timestamps.
// root is used only when parent is invalid and the span is a trace root.
func (t *Tracer) emit(
	name string,
	kind trace.SpanKind,
	parent trace.SpanContext,
	root spanRoot,
	spanID trace.SpanID,
	start, end time.Time,
	attrs []attribute.KeyValue,
	failure *protos.TaskFailureDetails,
	links ...trace.Link,
) {
	if end.Before(start) {
		end = start
	}
	ctx := reconstructionContext(parent, root, spanID)
	_, span := t.tracer.Start(ctx, name,
		trace.WithSpanKind(kind),
		trace.WithTimestamp(start),
		trace.WithAttributes(attrs...),
		trace.WithLinks(links...),
	)
	if failure != nil {
		span.SetStatus(codes.Error, failure.GetErrorMessage())
	}
	span.End(trace.WithTimestamp(end))
}

// SpanName formats task span names like the other Durable Task SDKs.
func SpanName(kind, name, version string) string {
	if version == "" {
		return kind + ":" + name
	}
	return kind + ":" + name + "@(" + version + ")"
}

func taskAttributes(kind, name, version, instanceID string) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		AttrType.String(kind),
		AttrName.String(name),
		AttrInstanceID.String(instanceID),
	}
	if version != "" {
		attrs = append(attrs, AttrVersion.String(version))
	}
	return attrs
}

// Activity holds the trace state of one activity work item. Its SERVER span
// starts only when the executor is about to produce a result, so work the
// executor rejects back to the backend exports nothing.
type Activity struct {
	tracer *Tracer
	name   string
	attrs  []attribute.KeyValue
	parent trace.SpanContext
	span   trace.Span
}

// NewActivity prepares the SERVER span for one activity work item, parented by
// the persisted scheduling span. It returns nil when parent is unusable.
func (t *Tracer) NewActivity(
	name, version, instanceID string,
	taskID int32,
	parent *protos.TraceContext,
) *Activity {
	parentContext := helpers.SpanContextFromTraceContext(parent)
	if !parentContext.IsValid() {
		return nil
	}
	return &Activity{
		tracer: t,
		name:   SpanName(typeActivity, name, version),
		attrs: append(taskAttributes(typeActivity, name, version, instanceID),
			AttrTaskID.Int(int(taskID))),
		parent: parentContext,
	}
}

type activityKey struct{}

// WithActivity attaches an activity trace to an executor call.
func WithActivity(ctx context.Context, activity *Activity) context.Context {
	if activity == nil {
		return ctx
	}
	return context.WithValue(ctx, activityKey{}, activity)
}

// StartActivitySpan starts the span of the activity trace attached to ctx and
// returns ctx with that span active, so application spans nest under it.
func StartActivitySpan(ctx context.Context) context.Context {
	activity, _ := ctx.Value(activityKey{}).(*Activity)
	if activity == nil || activity.span != nil {
		return ctx
	}
	_, activity.span = activity.tracer.tracer.Start(
		trace.ContextWithRemoteSpanContext(context.Background(), activity.parent),
		activity.name,
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(activity.attrs...),
	)
	return trace.ContextWithSpan(ctx, activity.span)
}

// End ends the activity span with the executor's outcome. Delivering that
// outcome to the backend is transport work and does not change the span.
// Durable failures are reported as errors even though the executor returns
// them as failure events without a Go error.
func (a *Activity) End(result *protos.HistoryEvent, err error) {
	if a == nil || a.span == nil {
		return
	}
	switch {
	case err != nil:
		a.span.SetStatus(codes.Error, err.Error())
	case result.GetTaskCompleted() != nil:
		a.span.SetAttributes(AttrStatus.String("Completed"))
	case result.GetTaskFailed() != nil:
		a.span.SetAttributes(AttrStatus.String("Failed"))
		a.span.SetStatus(codes.Error, result.GetTaskFailed().GetFailureDetails().GetErrorMessage())
	default:
		a.span.SetStatus(codes.Error, "activity executor returned an unknown task result")
	}
	a.span.End()
	a.span = nil
}

type orchestrationKey struct{}

// WithOrchestration attaches an orchestration trace to an executor call.
func WithOrchestration(ctx context.Context, orchestration *Orchestration) context.Context {
	return context.WithValue(ctx, orchestrationKey{}, orchestration)
}

// OrchestrationFromContext returns the orchestration trace for an executor call.
func OrchestrationFromContext(ctx context.Context) *Orchestration {
	orchestration, _ := ctx.Value(orchestrationKey{}).(*Orchestration)
	return orchestration
}

type scheduledTask struct {
	kind      string
	name      string
	version   string
	scheduled trace.SpanContext
	start     time.Time
}

type createdTimer struct {
	start  time.Time
	fireAt *timestamppb.Timestamp
}

type pendingSpan struct {
	name   string
	kind   trace.SpanKind
	spanID trace.SpanID
	// scheduled is the persisted scheduling span context of an operation, or
	// invalid for spans that always belong to the current execution's trace.
	scheduled trace.SpanContext
	start     time.Time
	end       time.Time
	attrs     []attribute.KeyValue
	failure   *protos.TaskFailureDetails
}

// Orchestration holds one dispatch's replay-aware trace state. The logical
// orchestration span is never live: its persisted identity is restored on each
// dispatch and the span is reconstructed only when the execution completes.
type Orchestration struct {
	tracer      *Tracer
	instanceID  string
	name        string
	version     string
	executionID string
	started     bool
	parent      trace.SpanContext
	spanID      trace.SpanID
	start       time.Time
	scheduled   map[int32]scheduledTask
	// failedChildren holds the creation event IDs of sub-orchestrations whose
	// failure is in this dispatch's history, so their CLIENT span was exported.
	failedChildren map[int32]struct{}
	timers         map[int32]createdTimer
	newSends       map[int32]pendingSpan
	entityCalls    map[string]entityCall
	entitySignals  map[int32]entitySignal
	// history is this dispatch's past and new events. The acknowledgement
	// sets are built from it only when a replayed send or signal needs them.
	history       [][]*protos.HistoryEvent
	acksLoaded    bool
	acceptedSends map[int32]struct{}
	entityAcks    map[entitySignalKey]struct{}
	pending       []pendingSpan
	responseTime  time.Time
	emitted       bool

	logicalOnce sync.Once
	logical     trace.SpanContext
	// rootSampling is the sampler result reserved for a root orchestration
	// span in this dispatch, reused when the span is reconstructed.
	rootSampling *sdktrace.SamplingResult
}

// StartOrchestration restores the persisted orchestration span identity, or
// reserves one on the first dispatch of an execution. A rewind that carries a
// new parent trace context reparents the orchestration, as in the .NET SDK.
func (t *Tracer) StartOrchestration(
	instanceID string,
	persisted *protos.OrchestrationTraceContext,
	eventLists ...[]*protos.HistoryEvent,
) *Orchestration {
	o := &Orchestration{
		tracer:     t,
		instanceID: instanceID,
		scheduled:  make(map[int32]scheduledTask),
		timers:     make(map[int32]createdTimer),
		history:    eventLists,
	}
	for _, events := range eventLists {
		for _, event := range events {
			if started := event.GetExecutionStarted(); started != nil {
				o.started = true
				o.name = started.GetName()
				o.version = started.GetVersion().GetValue()
				o.executionID = started.GetOrchestrationInstance().GetExecutionId().GetValue()
				o.parent = helpers.SpanContextFromTraceContext(started.GetParentTraceContext())
			}
			if rewound := event.GetExecutionRewound(); rewound != nil {
				if parent := helpers.SpanContextFromTraceContext(rewound.GetParentTraceContext()); parent.IsValid() {
					o.parent = parent
				}
			}
			if failed := event.GetSubOrchestrationInstanceFailed(); failed != nil {
				if o.failedChildren == nil {
					o.failedChildren = make(map[int32]struct{})
				}
				o.failedChildren[failed.TaskScheduledId] = struct{}{}
			}
		}
	}
	if spanID, ok := parseSpanID(persisted.GetSpanID().GetValue()); ok && persisted.GetSpanStartTime() != nil {
		o.spanID = spanID
		o.start = persisted.GetSpanStartTime().AsTime()
	} else {
		o.spanID = RandomSpanID()
		o.start = time.Now()
	}
	return o
}

func parseSpanID(value string) (trace.SpanID, bool) {
	var spanID trace.SpanID
	if len(value) != hex.EncodedLen(len(spanID)) {
		return spanID, false
	}
	if _, err := hex.Decode(spanID[:], []byte(value)); err != nil {
		return trace.SpanID{}, false
	}
	return spanID, spanID.IsValid()
}

// Enabled reports whether this dispatch belongs to a traceable execution.
func (o *Orchestration) Enabled() bool {
	return o != nil && o.started
}

// SpanContext returns the non-recording logical orchestration span context.
// An execution scheduled with trace context joins that trace. Otherwise the
// orchestration is the root of its own trace, whose ID is derived from the
// persisted span identity so every dispatch and worker agrees on it.
func (o *Orchestration) SpanContext() trace.SpanContext {
	if !o.Enabled() {
		return trace.SpanContext{}
	}
	o.logicalOnce.Do(func() {
		if o.parent.IsValid() {
			o.logical = o.parent.WithSpanID(o.spanID).WithRemote(true)
			return
		}
		var logical trace.SpanContext
		logical, o.rootSampling = o.tracer.rootSpanContext(
			rootTraceID(o.instanceID, o.executionID, o.spanID),
			o.spanID,
			SpanName(typeOrchestration, o.name, o.version),
			trace.SpanKindServer,
			o.attributes(),
		)
		o.logical = logical.WithRemote(true)
	})
	return o.logical
}

// rootSpanContext asks the provider's sampler for a root span's sampling
// result. The Durable Task sampler drops the query span, so it never records,
// reaches span processors, or exports. Zero IDs reserve new IDs from the
// provider's base ID generator. The result is reused when the span is
// reconstructed in the same dispatch. Across dispatches, the decision is only
// stable for samplers whose root decision depends on the trace ID.
func (t *Tracer) rootSpanContext(
	traceID trace.TraceID,
	spanID trace.SpanID,
	name string,
	kind trace.SpanKind,
	attrs []attribute.KeyValue,
) (trace.SpanContext, *sdktrace.SamplingResult) {
	query := &samplingQuery{}
	ctx := context.WithValue(withIDOverride(context.Background(), traceID, spanID), samplingQueryKey{}, query)
	_, span := t.tracer.Start(ctx, name,
		trace.WithNewRoot(),
		trace.WithSpanKind(kind),
		trace.WithAttributes(attrs...),
	)
	var flags trace.TraceFlags
	if query.answered && query.result.Decision == sdktrace.RecordAndSample {
		flags = trace.FlagsSampled
	}
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    span.SpanContext().TraceID(),
		SpanID:     span.SpanContext().SpanID(),
		TraceFlags: flags,
		TraceState: query.result.Tracestate,
	})
	if !query.answered {
		return spanContext, nil
	}
	result := query.result
	result.Attributes = slices.Clone(result.Attributes)
	return spanContext, &result
}

// rootTraceID derives a stable trace ID for an orchestration execution that
// was scheduled without trace context.
func rootTraceID(instanceID, executionID string, spanID trace.SpanID) trace.TraceID {
	hash := sha256.New()
	hash.Write([]byte(instanceID))
	hash.Write([]byte{0})
	hash.Write([]byte(executionID))
	hash.Write([]byte{0})
	hash.Write(spanID[:])
	var traceID trace.TraceID
	copy(traceID[:], hash.Sum(nil))
	if !traceID.IsValid() {
		traceID[len(traceID)-1] = 1
	}
	return traceID
}

func (o *Orchestration) attributes() []attribute.KeyValue {
	attrs := taskAttributes(typeOrchestration, o.name, o.version, o.instanceID)
	if o.executionID != "" {
		attrs = append(attrs, AttrExecutionID.String(o.executionID))
	}
	return attrs
}

// Observe records one consumed history event. Completions consumed as new
// queue a reconstructed span; replayed completions only drop correlation.
func (o *Orchestration) Observe(event *protos.HistoryEvent, replaying bool) {
	if !o.Enabled() || event == nil {
		return
	}
	timestamp := eventTime(event)
	switch {
	case event.GetTaskScheduled() != nil:
		scheduled := event.GetTaskScheduled()
		o.schedule(event.EventId, scheduledTask{
			kind:    typeActivity,
			name:    scheduled.GetName(),
			version: scheduled.GetVersion().GetValue(),
			start:   timestamp,
		}, scheduled.GetParentTraceContext())
	case event.GetSubOrchestrationInstanceCreated() != nil:
		created := event.GetSubOrchestrationInstanceCreated()
		o.schedule(event.EventId, scheduledTask{
			kind:    typeOrchestration,
			name:    created.GetName(),
			version: created.GetVersion().GetValue(),
			start:   timestamp,
		}, created.GetParentTraceContext())
	case event.GetTaskCompleted() != nil:
		o.complete(event.GetTaskCompleted().TaskScheduledId, timestamp, replaying, nil)
	case event.GetTaskFailed() != nil:
		failed := event.GetTaskFailed()
		o.complete(failed.TaskScheduledId, timestamp, replaying, failureOrDefault(failed.FailureDetails))
	case event.GetSubOrchestrationInstanceCompleted() != nil:
		o.complete(event.GetSubOrchestrationInstanceCompleted().TaskScheduledId, timestamp, replaying, nil)
	case event.GetSubOrchestrationInstanceFailed() != nil:
		failed := event.GetSubOrchestrationInstanceFailed()
		o.complete(failed.TaskScheduledId, timestamp, replaying, failureOrDefault(failed.FailureDetails))
	case event.GetTimerCreated() != nil:
		o.timers[event.EventId] = createdTimer{start: timestamp, fireAt: event.GetTimerCreated().GetFireAt()}
	case event.GetTimerFired() != nil:
		o.fireTimer(event.GetTimerFired(), timestamp, replaying)
	case event.GetEntityOperationCalled() != nil:
		o.callEntity(event.EventId, event.GetEntityOperationCalled(), timestamp)
	case event.GetEntityOperationCompleted() != nil:
		o.completeEntity(event.GetEntityOperationCompleted().RequestId, timestamp, replaying, nil)
	case event.GetEntityOperationFailed() != nil:
		failed := event.GetEntityOperationFailed()
		o.completeEntity(failed.RequestId, timestamp, replaying, failureOrDefault(failed.FailureDetails))
	}
}

func failureOrDefault(details *protos.TaskFailureDetails) *protos.TaskFailureDetails {
	if details == nil {
		return &protos.TaskFailureDetails{}
	}
	return details
}

// eventTime returns an event's timestamp, or the zero time when it has none.
func eventTime(event *protos.HistoryEvent) time.Time {
	if event.GetTimestamp() == nil {
		return time.Time{}
	}
	return event.GetTimestamp().AsTime()
}

// spanTimes fills timestamps missing from history: a missing end is the
// current time and a missing start collapses onto the end.
func spanTimes(start, end time.Time) (time.Time, time.Time) {
	if end.IsZero() {
		end = time.Now()
	}
	if start.IsZero() {
		start = end
	}
	return start, end
}

func (o *Orchestration) schedule(eventID int32, task scheduledTask, traceContext *protos.TraceContext) {
	spanContext := helpers.SpanContextFromTraceContext(traceContext)
	if !spanContext.IsValid() {
		return
	}
	task.scheduled = spanContext
	o.scheduled[eventID] = task
}

func (o *Orchestration) complete(taskID int32, end time.Time, replaying bool, failure *protos.TaskFailureDetails) {
	task, ok := o.scheduled[taskID]
	if !ok {
		return
	}
	delete(o.scheduled, taskID)
	if replaying {
		return
	}
	attrs := append(taskAttributes(task.kind, task.name, task.version, o.instanceID),
		AttrTaskID.Int(int(taskID)))
	start, end := spanTimes(task.start, end)
	span := pendingSpan{
		name:      SpanName(task.kind, task.name, task.version),
		kind:      trace.SpanKindClient,
		spanID:    task.scheduled.SpanID(),
		scheduled: task.scheduled,
		start:     start,
		end:       end,
		attrs:     attrs,
		failure:   failure,
	}
	o.pending = append(o.pending, span)
}

func (o *Orchestration) fireTimer(fired *protos.TimerFiredEvent, end time.Time, replaying bool) {
	timer, ok := o.timers[fired.TimerId]
	if !ok {
		return
	}
	delete(o.timers, fired.TimerId)
	if replaying {
		return
	}
	attrs := []attribute.KeyValue{
		AttrType.String(typeTimer),
		AttrName.String(o.name),
		AttrInstanceID.String(o.instanceID),
		AttrTaskID.Int(int(fired.TimerId)),
	}
	fireAt := timer.fireAt
	if fireAt == nil {
		fireAt = fired.GetFireAt()
	}
	if fireAt != nil {
		attrs = append(attrs, AttrFireAt.String(fireAt.AsTime().UTC().Format(time.RFC3339Nano)))
	}
	start, end := spanTimes(timer.start, end)
	o.pending = append(o.pending, pendingSpan{
		name:   SpanName(typeOrchestration, o.name, "") + ":timer",
		kind:   trace.SpanKindInternal,
		spanID: RandomSpanID(),
		start:  start,
		end:    end,
		attrs:  attrs,
	})
}

// eventSpan builds an "orchestration_event" PRODUCER span for a send. Each
// SendEvent action exports one such span with the accepted response that
// first carries or consumes it:
//
//   - A new send recorded by RecordSendEvent and still in the response exports
//     with that response. This is the normal path.
//   - A new send whose EventSent is consumed in the same dispatch is queued by
//     ConfirmSendEvent and exports with the response. DTS normally delivers
//     EventSent as a past event of a later dispatch, so this is defensive.
//   - A send issued while replaying that is still in the response exports
//     unless an EventSent with its ID appears anywhere in the request, which
//     proves an earlier accepted response already exported it, for example
//     when a backend delivers the acknowledgement as a new event and the turn
//     budget defers it. DTS delivers EventSent as a past event instead.
//   - A replayed send whose EventSent is consumed exports nothing.
func (o *Orchestration) eventSpan(name, target string, at time.Time) pendingSpan {
	attrs := taskAttributes(typeEvent, name, "", o.instanceID)
	if o.executionID != "" {
		attrs = append(attrs, AttrExecutionID.String(o.executionID))
	}
	if target != "" {
		attrs = append(attrs, AttrEventTargetInstanceID.String(target))
	}
	return pendingSpan{
		name:   SpanName(typeOrchestrationEvent, name, ""),
		kind:   trace.SpanKindProducer,
		spanID: RandomSpanID(),
		start:  at,
		end:    at,
		attrs:  attrs,
	}
}

// RecordSendEvent creates the span for a send made outside replay, timestamped
// when the orchestrator sends the event. The span is exported only if the
// dispatch's response is accepted.
func (o *Orchestration) RecordSendEvent(action *protos.OrchestratorAction, replaying bool) {
	if !o.Enabled() || replaying {
		return
	}
	if o.newSends == nil {
		o.newSends = make(map[int32]pendingSpan)
	}
	sent := action.GetSendEvent()
	o.newSends[action.Id] = o.eventSpan(sent.GetName(), sent.GetInstance().GetInstanceId(), time.Now())
}

// ConfirmSendEvent queues a send only after the replay engine validates its
// history match. An acknowledgement of a send from an earlier dispatch emits
// nothing: that send was already exported with its accepted response.
func (o *Orchestration) ConfirmSendEvent(eventID int32, replaying bool) {
	if !o.Enabled() {
		return
	}
	if span, ok := o.newSends[eventID]; ok && !replaying {
		o.pending = append(o.pending, span)
	}
	delete(o.newSends, eventID)
}

// loadAcks indexes the send and entity-signal acknowledgements anywhere in
// this dispatch's history. An acknowledgement proves acceptance even when the
// turn budget or a suspension prevents the replay engine from consuming it in
// this dispatch.
func (o *Orchestration) loadAcks() {
	if o.acksLoaded {
		return
	}
	o.acksLoaded = true
	for _, events := range o.history {
		for _, event := range events {
			if event.GetEventSent() != nil {
				if o.acceptedSends == nil {
					o.acceptedSends = make(map[int32]struct{})
				}
				o.acceptedSends[event.EventId] = struct{}{}
			}
			if signaled := event.GetEntityOperationSignaled(); signaled != nil {
				if o.entityAcks == nil {
					o.entityAcks = make(map[entitySignalKey]struct{})
				}
				o.entityAcks[entitySignalKey{eventID: event.EventId, requestID: signaled.RequestId}] = struct{}{}
			}
		}
	}
}

// sendSpan returns the span for a SendEvent action left in an accepted
// response, or false when an earlier response already exported it.
func (o *Orchestration) sendSpan(action *protos.OrchestratorAction) (pendingSpan, bool) {
	if span, ok := o.newSends[action.Id]; ok {
		return span, true
	}
	o.loadAcks()
	if _, ok := o.acceptedSends[action.Id]; ok {
		return pendingSpan{}, false
	}
	at := o.responseTime
	if at.IsZero() {
		at = time.Now()
	}
	sent := action.GetSendEvent()
	return o.eventSpan(sent.GetName(), sent.GetInstance().GetInstanceId(), at), true
}

// PrepareResponse persists the orchestration span identity on response and
// assigns scheduling span IDs to new activity and sub-orchestration actions.
// Continue-as-new and rewind responses carry a fresh identity so the next
// execution never reuses this execution's span.
func (o *Orchestration) PrepareResponse(response *protos.OrchestratorResponse) {
	if response == nil || !o.Enabled() {
		return
	}
	o.responseTime = time.Now()
	spanID, start := o.spanID, o.start
	if startsNewExecution(response) {
		spanID, start = RandomSpanID(), o.responseTime
	}
	response.OrchestrationTraceContext = &protos.OrchestrationTraceContext{
		SpanID:        wrapperspb.String(spanID.String()),
		SpanStartTime: timestamppb.New(start),
	}
	logical := o.SpanContext().WithRemote(false)
	for _, action := range response.Actions {
		switch {
		case action.GetRewindOrchestration() != nil:
			o.renewFailedChildren(action.GetRewindOrchestration())
		case action.GetScheduleTask() != nil && action.GetScheduleTask().ParentTraceContext == nil:
			action.GetScheduleTask().ParentTraceContext =
				helpers.TraceContextFromSpanContext(logical.WithSpanID(RandomSpanID()))
		case action.GetCreateSubOrchestration() != nil && action.GetCreateSubOrchestration().ParentTraceContext == nil:
			action.GetCreateSubOrchestration().ParentTraceContext =
				helpers.TraceContextFromSpanContext(logical.WithSpanID(RandomSpanID()))
		}
	}
}

func startsNewExecution(response *protos.OrchestratorResponse) bool {
	for _, action := range response.Actions {
		if action.GetRewindOrchestration() != nil {
			return true
		}
		if complete := action.GetCompleteOrchestration(); complete != nil &&
			complete.OrchestrationStatus == protos.OrchestrationStatus_ORCHESTRATION_STATUS_CONTINUED_AS_NEW {
			return true
		}
	}
	return false
}

// renewFailedChildren gives each failed sub-orchestration retained by a rewind
// a fresh scheduling span ID in its original trace. Its old CLIENT span was
// already exported with an error, so reusing the persisted identity would
// export the same span ID twice. Children that never failed keep their
// identity because their CLIENT span has not been exported yet.
func (o *Orchestration) renewFailedChildren(rewind *protos.RewindOrchestrationAction) {
	for i, event := range rewind.GetNewHistory() {
		created := event.GetSubOrchestrationInstanceCreated()
		if created == nil {
			continue
		}
		if _, failed := o.failedChildren[event.EventId]; !failed {
			continue
		}
		scheduled := helpers.SpanContextFromTraceContext(created.GetParentTraceContext())
		if !scheduled.IsValid() {
			continue
		}
		event = proto.CloneOf(event)
		event.GetSubOrchestrationInstanceCreated().ParentTraceContext =
			helpers.TraceContextFromSpanContext(scheduled.WithSpanID(RandomSpanID()))
		rewind.NewHistory[i] = event
	}
}

// Emit exports spans for a response the backend accepted. Call it only after
// the completion succeeds so abandoned work never exports telemetry. Only the
// first call exports; later calls do nothing.
func (o *Orchestration) Emit(response *protos.OrchestratorResponse) {
	if !o.Enabled() || o.emitted {
		return
	}
	o.emitted = true
	logical := o.SpanContext()
	for _, action := range response.GetActions() {
		switch {
		case action.GetSendEvent() != nil:
			if span, ok := o.sendSpan(action); ok {
				o.pending = append(o.pending, span)
			}
		case action.GetSendEntityMessage().GetEntityOperationSignaled() != nil:
			if span, ok := o.signalSpan(action); ok {
				o.pending = append(o.pending, span)
			}
		}
	}
	for _, span := range o.pending {
		switch {
		case span.scheduled.IsValid() && span.scheduled.TraceID() != logical.TraceID():
			// An operation retained across a rewind that moved the
			// orchestration to a new trace stays in the trace that scheduled
			// it, where its activity span is parented, and links to the new
			// orchestration span.
			o.tracer.emit(span.name, span.kind, trace.SpanContext{}, spanRoot{spanContext: span.scheduled}, span.spanID,
				span.start, span.end, span.attrs, span.failure, trace.Link{SpanContext: logical})
		default:
			o.tracer.emit(span.name, span.kind, logical, spanRoot{}, span.spanID,
				span.start, span.end, span.attrs, span.failure)
		}
	}
	o.pending = nil

	var complete *protos.CompleteOrchestrationAction
	for _, action := range response.GetActions() {
		if action.GetCompleteOrchestration() != nil {
			complete = action.GetCompleteOrchestration()
		}
	}
	if complete == nil {
		return
	}
	attrs := append(o.attributes(), AttrStatus.String(statusName(complete.OrchestrationStatus)))
	var failure *protos.TaskFailureDetails
	if complete.OrchestrationStatus == protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED {
		failure = failureOrDefault(complete.FailureDetails)
	}
	o.tracer.emit(SpanName(typeOrchestration, o.name, o.version), trace.SpanKindServer,
		o.parent, spanRoot{spanContext: logical, sampling: o.rootSampling}, o.spanID, o.start, time.Now(), attrs, failure)
}

func statusName(status protos.OrchestrationStatus) string {
	switch status {
	case protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED:
		return "Completed"
	case protos.OrchestrationStatus_ORCHESTRATION_STATUS_FAILED:
		return "Failed"
	case protos.OrchestrationStatus_ORCHESTRATION_STATUS_TERMINATED:
		return "Terminated"
	case protos.OrchestrationStatus_ORCHESTRATION_STATUS_CONTINUED_AS_NEW:
		return "ContinuedAsNew"
	default:
		return status.String()
	}
}

// Package dttrace implements replay-aware Durable Task OpenTelemetry spans.
package dttrace

import (
	"context"
	"encoding/binary"
	"math/rand/v2"
	"slices"
	"sync/atomic"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// idOverrideKey is only placed on short-lived contexts used to reconstruct a
// span whose identity was persisted by an earlier dispatch. The override is
// consumed before span processors receive the reconstruction context.
type idOverrideKey struct{}

type idOverride struct {
	traceID trace.TraceID
	spanID  trace.SpanID
	used    atomic.Bool
}

// withIDOverride requests spanID for the next span. traceID is used only for
// root spans; child spans always inherit their parent's trace ID.
func withIDOverride(ctx context.Context, traceID trace.TraceID, spanID trace.SpanID) context.Context {
	return context.WithValue(ctx, idOverrideKey{}, &idOverride{traceID: traceID, spanID: spanID})
}

// IDGenerator wraps an application ID generator so the SDK can reconstruct
// spans with persisted IDs. Ordinary spans always use the base generator.
type IDGenerator struct {
	Base sdktrace.IDGenerator
}

// NewIDs implements sdktrace.IDGenerator.
func (g IDGenerator) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	if override, ok := ctx.Value(idOverrideKey{}).(*idOverride); ok &&
		override.traceID.IsValid() && override.spanID.IsValid() && override.used.CompareAndSwap(false, true) {
		return override.traceID, override.spanID
	}
	if g.Base != nil {
		return g.Base.NewIDs(ctx)
	}
	return RandomTraceID(), RandomSpanID()
}

// NewSpanID implements sdktrace.IDGenerator.
func (g IDGenerator) NewSpanID(ctx context.Context, traceID trace.TraceID) trace.SpanID {
	if override, ok := ctx.Value(idOverrideKey{}).(*idOverride); ok &&
		override.spanID.IsValid() && override.used.CompareAndSwap(false, true) {
		return override.spanID
	}
	if g.Base != nil {
		return g.Base.NewSpanID(ctx, traceID)
	}
	return RandomSpanID()
}

// samplingQueryKey marks a span start that only asks the sampler for its
// decision. Like the ID override, it is only placed on private contexts.
type samplingQueryKey struct{}

type samplingQuery struct {
	answered bool
	result   sdktrace.SamplingResult
}

// samplingOverrideKey carries a sampling result that was already decided for
// a reconstructed span, so the base sampler is not consulted again.
type samplingOverrideKey struct{}

// samplingOverride applies to the first sampler call only, so a context that
// outlives the reconstructed span cannot force decisions for other spans.
type samplingOverride struct {
	result sdktrace.SamplingResult
	used   bool
}

// withSamplingOverride makes the next span started from ctx use result,
// including its decision (RecordOnly too), tracestate, and attributes.
func withSamplingOverride(ctx context.Context, result sdktrace.SamplingResult) context.Context {
	result.Attributes = slices.Clone(result.Attributes)
	return context.WithValue(ctx, samplingOverrideKey{}, &samplingOverride{result: result})
}

// samplingResultFor derives a sampling result from a span context's sampled
// flag and tracestate, for spans whose original result was not kept.
func samplingResultFor(spanContext trace.SpanContext) sdktrace.SamplingResult {
	result := sdktrace.SamplingResult{Decision: sdktrace.Drop, Tracestate: spanContext.TraceState()}
	if spanContext.IsSampled() {
		result.Decision = sdktrace.RecordAndSample
	}
	return result
}

// Sampler wraps an application sampler so the SDK can learn a reconstructed
// root span's sampling decision without starting a recording span, and can
// reconstruct that span later with the same decision.
type Sampler struct {
	Base sdktrace.Sampler
}

// ShouldSample implements sdktrace.Sampler. Sampling queries record the base
// decision without recording a span; reconstruction can reuse that decision.
func (s Sampler) ShouldSample(parameters sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if parameters.ParentContext != nil {
		if override, ok := parameters.ParentContext.Value(samplingOverrideKey{}).(*samplingOverride); ok && !override.used {
			override.used = true
			return override.result
		}
	}
	result := s.base().ShouldSample(parameters)
	if parameters.ParentContext != nil {
		if query, ok := parameters.ParentContext.Value(samplingQueryKey{}).(*samplingQuery); ok {
			query.answered = true
			query.result = result
			return sdktrace.SamplingResult{Decision: sdktrace.Drop, Tracestate: result.Tracestate}
		}
	}
	return result
}

// Description implements sdktrace.Sampler.
func (s Sampler) Description() string {
	return "DurableTaskSampler{" + s.base().Description() + "}"
}

func (s Sampler) base() sdktrace.Sampler {
	if s.Base == nil {
		return sdktrace.ParentBased(sdktrace.AlwaysSample())
	}
	return s.Base
}

// RandomSpanID returns a non-zero random span ID.
func RandomSpanID() trace.SpanID {
	var spanID trace.SpanID
	for !spanID.IsValid() {
		binary.BigEndian.PutUint64(spanID[:], rand.Uint64())
	}
	return spanID
}

// RandomTraceID returns a non-zero random trace ID.
func RandomTraceID() trace.TraceID {
	var traceID trace.TraceID
	for !traceID.IsValid() {
		binary.BigEndian.PutUint64(traceID[:8], rand.Uint64())
		binary.BigEndian.PutUint64(traceID[8:], rand.Uint64())
	}
	return traceID
}

package dttrace

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type spanStartHook func(context.Context, sdktrace.ReadWriteSpan)

func (hook spanStartHook) OnStart(ctx context.Context, span sdktrace.ReadWriteSpan) {
	hook(ctx, span)
}

func (spanStartHook) OnEnd(sdktrace.ReadOnlySpan)      {}
func (spanStartHook) Shutdown(context.Context) error   { return nil }
func (spanStartHook) ForceFlush(context.Context) error { return nil }

func TestIDOverrideIsConsumedBeforeProcessorStartsSpans(t *testing.T) {
	for _, parented := range []bool{false, true} {
		name := "root reconstruction"
		if parented {
			name = "child reconstruction"
		}
		t.Run(name, func(t *testing.T) {
			reservedTrace, reservedSpan := RandomTraceID(), RandomSpanID()
			var processorContext context.Context
			var processorRoot, processorChild trace.SpanContext
			var tracer trace.Tracer
			recorder := tracetest.NewSpanRecorder()
			hook := spanStartHook(func(ctx context.Context, span sdktrace.ReadWriteSpan) {
				if span.Name() != "reconstructed" {
					return
				}
				processorContext = ctx
				_, root := tracer.Start(ctx, "processor-root", trace.WithNewRoot())
				processorRoot = root.SpanContext()
				root.End()
				_, child := tracer.Start(trace.ContextWithSpanContext(ctx, span.SpanContext()), "processor-child")
				processorChild = child.SpanContext()
				child.End()
			})
			provider := sdktrace.NewTracerProvider(
				sdktrace.WithIDGenerator(IDGenerator{}),
				sdktrace.WithSampler(sdktrace.AlwaysSample()),
				sdktrace.WithSpanProcessor(hook),
				sdktrace.WithSpanProcessor(recorder),
			)
			t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
			tracer = provider.Tracer("test")
			ctx := context.Background()
			if parented {
				ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
					TraceID: reservedTrace, SpanID: RandomSpanID(),
				}))
			}
			_, reconstructed := tracer.Start(withIDOverride(ctx, reservedTrace, reservedSpan), "reconstructed")
			reconstructed.End()
			require.Equal(t, reservedTrace, reconstructed.SpanContext().TraceID())
			require.Equal(t, reservedSpan, reconstructed.SpanContext().SpanID())
			require.NotNil(t, processorContext)
			require.NotEqual(t, reservedTrace, processorRoot.TraceID())
			require.NotEqual(t, reservedSpan, processorRoot.SpanID())
			require.Equal(t, reservedTrace, processorChild.TraceID())
			require.NotEqual(t, reservedSpan, processorChild.SpanID())
			var childParent trace.SpanContext
			for _, span := range recorder.Ended() {
				if span.Name() == "processor-child" {
					childParent = span.Parent()
				}
			}
			require.Equal(t, reconstructed.SpanContext(), childParent)

			// A processor may retain its context and use it after reconstruction.
			_, later := tracer.Start(processorContext, "later-root", trace.WithNewRoot())
			defer later.End()
			require.NotEqual(t, reservedTrace, later.SpanContext().TraceID())
			require.NotEqual(t, reservedSpan, later.SpanContext().SpanID())
		})
	}
}

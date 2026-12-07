// Package observabilitytest installs an in-memory span recorder as the
// process-global tracer provider for tests.
package observabilitytest

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// Recorder collects the spans ended since Install. It replaces the global
// tracer provider, so tests using it must not run in parallel.
type Recorder struct {
	recorder *tracetest.SpanRecorder
	provider *sdktrace.TracerProvider
	previous oteltrace.TracerProvider
}

// Install makes a fresh span recorder the global tracer provider until the test ends.
func Install(t testing.TB) *Recorder {
	t.Helper()
	recorder := &Recorder{recorder: tracetest.NewSpanRecorder()}
	recorder.provider = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder.recorder))
	recorder.previous = otel.GetTracerProvider()
	otel.SetTracerProvider(recorder.provider)
	t.Cleanup(func() {
		_ = recorder.provider.Shutdown(context.Background())
		otel.SetTracerProvider(recorder.previous)
	})
	return recorder
}

func (r *Recorder) Ended() []sdktrace.ReadOnlySpan {
	return r.recorder.Ended()
}

func (r *Recorder) Named(name string) []sdktrace.ReadOnlySpan {
	var matched []sdktrace.ReadOnlySpan
	for _, span := range r.Ended() {
		if span.Name() == name {
			matched = append(matched, span)
		}
	}
	return matched
}

func Attribute(span sdktrace.ReadOnlySpan, key string) (string, bool) {
	for _, item := range span.Attributes() {
		if string(item.Key) == key {
			return item.Value.AsString(), true
		}
	}
	return "", false
}

// IntAttribute returns an INT64 span attribute; ok is false when the key is absent.
func IntAttribute(span sdktrace.ReadOnlySpan, key string) (int64, bool) {
	for _, item := range span.Attributes() {
		if string(item.Key) == key {
			return item.Value.AsInt64(), true
		}
	}
	return 0, false
}

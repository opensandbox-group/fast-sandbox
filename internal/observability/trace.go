package observability

import (
	"context"
	"crypto/rand"
	"net/http"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"k8s.io/klog/v2"
)

const (
	instrumentationName = "fast-sandbox"

	ExecutionModeAttribute  = "fast_sandbox.execution_mode"
	ExecutionModeBackground = "background"
)

// BackgroundExecutionAttr tags spans that run detached from an admitting
// request's synchronous lifetime while still continuing its trace, so APM UIs
// and trace-latency analyzers can separate background work from synchronous
// API duration.
func BackgroundExecutionAttr() attribute.KeyValue {
	return attribute.String(ExecutionModeAttribute, ExecutionModeBackground)
}

// suppressedTracer hands out no-op spans under a WithoutTracing context.
var suppressedTracer = noop.NewTracerProvider().Tracer(instrumentationName)

var wirePropagator = propagation.NewCompositeTextMapPropagator(
	propagation.TraceContext{},
)

type identityContextKey struct{}

type tracingSuppressedKey struct{}

// WithoutTracing returns a context under which Start records nothing locally
// and outbound propagation emits a valid unsampled W3C traceparent
// (trace-flags=00), so periodic traffic and background reconciles do not
// trigger new root traces in downstream services using ParentBased sampling.
func WithoutTracing(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() || sc.IsSampled() {
		ctx = trace.ContextWithSpanContext(ctx, unsampledSpanContext())
	}
	return context.WithValue(ctx, tracingSuppressedKey{}, true)
}

func unsampledSpanContext() trace.SpanContext {
	var traceID trace.TraceID
	var spanID trace.SpanID
	_, _ = rand.Read(traceID[:])
	_, _ = rand.Read(spanID[:])
	// Guarantee non-zero W3C IDs even if rand.Read ever returned all zeros.
	if !traceID.IsValid() {
		traceID[len(traceID)-1] = 1
	}
	if !spanID.IsValid() {
		spanID[len(spanID)-1] = 1
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID,
		SpanID:  spanID,
	})
}

// Identity contains high-cardinality lifecycle fences that belong in traces
// and structured logs, never Prometheus labels.
type Identity struct {
	RequestID          string
	Namespace          string
	SandboxName        string
	SandboxUID         string
	FastletPodUID      string
	InstanceGeneration int64
	AssignmentAttempt  int64
	RouteGeneration    int64
	TargetPort         uint32
}

// Start creates a span through the process-global OpenTelemetry provider. The
// default provider is a no-op, allowing deployments to install an SDK/exporter
// without coupling core packages to one collector implementation.
func Start(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	return start(ctx, name, trace.SpanKindInternal, attributes...)
}

func StartClient(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	return start(ctx, name, trace.SpanKindClient, attributes...)
}

func StartServer(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	return start(ctx, name, trace.SpanKindServer, attributes...)
}

func start(ctx context.Context, name string, kind trace.SpanKind, attributes ...attribute.KeyValue) (context.Context, trace.Span) { //nolint:spancheck // start helpers return the span; callers end it via observability.End
	if suppressed, _ := ctx.Value(tracingSuppressedKey{}).(bool); suppressed {
		_, span := suppressedTracer.Start(ctx, name) //nolint:spancheck // no-op span: nothing to end
		return ctx, span                             //nolint:spancheck // keep unsampled SpanContext on ctx for outbound InjectHTTP
	}
	if identity, ok := ctx.Value(identityContextKey{}).(Identity); ok {
		attributes = append(attributes, identityAttributes(identity)...)
	}
	ctx, span := otel.Tracer(instrumentationName).Start(ctx, name, //nolint:spancheck // start helpers return the span; callers end it via observability.End
		trace.WithSpanKind(kind),
		trace.WithAttributes(attributes...),
	)
	return ctx, span //nolint:spancheck // callers end the span via observability.End
}

func End(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// DetachRequest returns a context that keeps only the lifecycle identity of
// ctx: none of its request-scoped values, spans, or cancellation. Long-lived
// work starts from it so it never pins the request that started it.
func DetachRequest(ctx context.Context) context.Context {
	return WithIdentity(context.Background(), IdentityFromContext(ctx))
}

// InheritTrace returns ctx carrying the active span of from, so spans started
// under it join from's trace while ctx keeps its own cancellation and values.
func InheritTrace(ctx context.Context, from context.Context) context.Context {
	return trace.ContextWithSpan(ctx, trace.SpanFromContext(from))
}

// IdentityFromContext returns the lifecycle identity attached by WithIdentity,
// or its zero value.
func IdentityFromContext(ctx context.Context) Identity {
	identity, _ := ctx.Value(identityContextKey{}).(Identity)
	return identity
}

// WithIdentity enriches both the active span and the logger stored in context.
func WithIdentity(ctx context.Context, identity Identity) context.Context {
	existing, hasExisting := ctx.Value(identityContextKey{}).(Identity)
	if hasExisting {
		identity = mergeIdentity(existing, identity)
	}
	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		if attributes := identityAttributes(identity); len(attributes) > 0 {
			span.SetAttributes(attributes...)
		}
	}
	ctx = context.WithValue(ctx, identityContextKey{}, identity)
	// Append only newly added or changed fields to klog so nested WithIdentity
	// calls across RPC, manager, and runtime layers do not emit duplicate keys.
	if values := identityLogValues(diffIdentity(existing, identity)); len(values) > 0 {
		ctx = klog.NewContext(ctx, klog.FromContext(ctx).WithValues(values...))
	}
	return ctx
}

func ExtractHTTP(ctx context.Context, header http.Header) context.Context {
	return wirePropagator.Extract(ctx, propagation.HeaderCarrier(header))
}

func InjectHTTP(ctx context.Context, header http.Header) {
	inject(ctx, propagation.HeaderCarrier(header))
}

// TraceContext pairs the W3C fields that must travel together for a later
// trigger to continue a request trace faithfully: the traceparent and the
// vendor tracestate that rode with it. Persisting one without the other would
// silently strip vendor sampling and routing state from the continued subtree.
type TraceContext struct {
	Parent string
	State  string
}

// TraceFromContext returns the W3C trace context of the active span: an
// unsampled one under WithoutTracing, like every other outbound carrier. It
// serves channels that are neither headers nor metadata, such as an intent
// persisted for a later trigger.
func TraceFromContext(ctx context.Context) TraceContext {
	carrier := propagation.HeaderCarrier{}
	inject(ctx, carrier)
	return TraceContext{Parent: carrier.Get("traceparent"), State: carrier.Get("tracestate")}
}

// ContinueTrace makes spans started under the result join the trace that
// from names, with its tracestate, even when ctx is suppressed by
// WithoutTracing; identity and logger values are kept. A parent that is
// missing, malformed, or unsampled leaves ctx untouched so the sampling
// decision made at the originating request still stands.
func ContinueTrace(ctx context.Context, from TraceContext) context.Context {
	extracted := wirePropagator.Extract(ctx, propagation.HeaderCarrier{"Traceparent": {from.Parent}, "Tracestate": {from.State}})
	sc := trace.SpanContextFromContext(extracted)
	if !sc.IsValid() || !sc.IsRemote() || !sc.IsSampled() {
		return ctx
	}
	ctx = context.WithValue(ctx, tracingSuppressedKey{}, false)
	return trace.ContextWithSpanContext(ctx, sc)
}

func inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	if suppressed, _ := ctx.Value(tracingSuppressedKey{}).(bool); suppressed {
		sc := trace.SpanContextFromContext(ctx)
		if !sc.IsValid() || sc.IsSampled() {
			ctx = trace.ContextWithSpanContext(ctx, unsampledSpanContext())
		}
	}
	wirePropagator.Inject(ctx, carrier)
}

// StartHTTPServer extracts an upstream W3C context before starting a server span.
func StartHTTPServer(request *http.Request, component string) (*http.Request, trace.Span) {
	ctx := ExtractHTTP(request.Context(), request.Header)
	ctx, span := StartServer(ctx, component+" "+request.Method,
		attribute.String("http.request.method", request.Method),
		attribute.String("url.path", request.URL.Path),
		attribute.String("server.component", component),
	)
	return request.WithContext(ctx), span
}

func identityAttributes(identity Identity) []attribute.KeyValue {
	attributes := make([]attribute.KeyValue, 0, 9)
	if identity.RequestID != "" {
		attributes = append(attributes, attribute.String("fast_sandbox.request_id", identity.RequestID))
	}
	if identity.Namespace != "" {
		attributes = append(attributes, attribute.String("fast_sandbox.namespace", identity.Namespace))
	}
	if identity.SandboxName != "" {
		attributes = append(attributes, attribute.String("fast_sandbox.sandbox_name", identity.SandboxName))
	}
	if identity.SandboxUID != "" {
		attributes = append(attributes, attribute.String("fast_sandbox.sandbox_uid", identity.SandboxUID))
	}
	if identity.FastletPodUID != "" {
		attributes = append(attributes, attribute.String("fast_sandbox.fastlet_pod_uid", identity.FastletPodUID))
	}
	if identity.InstanceGeneration > 0 {
		attributes = append(attributes, attribute.Int64("fast_sandbox.instance_generation", identity.InstanceGeneration))
	}
	if identity.AssignmentAttempt > 0 {
		attributes = append(attributes, attribute.Int64("fast_sandbox.assignment_attempt", identity.AssignmentAttempt))
	}
	if identity.RouteGeneration > 0 {
		attributes = append(attributes, attribute.Int64("fast_sandbox.route_generation", identity.RouteGeneration))
	}
	if identity.TargetPort > 0 {
		attributes = append(attributes, attribute.Int64("fast_sandbox.target_port", int64(identity.TargetPort)))
	}
	return attributes
}

func identityLogValues(identity Identity) []any {
	values := make([]any, 0, 18)
	if identity.RequestID != "" {
		values = append(values, "request_id", identity.RequestID)
	}
	if identity.Namespace != "" {
		values = append(values, "namespace", identity.Namespace)
	}
	if identity.SandboxName != "" {
		values = append(values, "sandbox_name", identity.SandboxName)
	}
	if identity.SandboxUID != "" {
		values = append(values, "sandbox_uid", identity.SandboxUID)
	}
	if identity.FastletPodUID != "" {
		values = append(values, "fastlet_pod_uid", identity.FastletPodUID)
	}
	if identity.InstanceGeneration > 0 {
		values = append(values, "instance_generation", identity.InstanceGeneration)
	}
	if identity.AssignmentAttempt > 0 {
		values = append(values, "assignment_attempt", identity.AssignmentAttempt)
	}
	if identity.RouteGeneration > 0 {
		values = append(values, "route_generation", identity.RouteGeneration)
	}
	if identity.TargetPort > 0 {
		values = append(values, "target_port", identity.TargetPort)
	}
	return values
}

func mergeIdentity(existing, update Identity) Identity {
	if update.RequestID == "" {
		update.RequestID = existing.RequestID
	}
	if update.Namespace == "" {
		update.Namespace = existing.Namespace
	}
	if update.SandboxName == "" {
		update.SandboxName = existing.SandboxName
	}
	if update.SandboxUID == "" {
		update.SandboxUID = existing.SandboxUID
	}
	if update.FastletPodUID == "" {
		update.FastletPodUID = existing.FastletPodUID
	}
	if update.InstanceGeneration <= 0 {
		update.InstanceGeneration = existing.InstanceGeneration
	}
	if update.AssignmentAttempt <= 0 {
		update.AssignmentAttempt = existing.AssignmentAttempt
	}
	if update.RouteGeneration <= 0 {
		update.RouteGeneration = existing.RouteGeneration
	}
	if update.TargetPort == 0 {
		update.TargetPort = existing.TargetPort
	}
	return update
}

func diffIdentity(existing, merged Identity) Identity {
	var diff Identity
	if merged.RequestID != existing.RequestID {
		diff.RequestID = merged.RequestID
	}
	if merged.Namespace != existing.Namespace {
		diff.Namespace = merged.Namespace
	}
	if merged.SandboxName != existing.SandboxName {
		diff.SandboxName = merged.SandboxName
	}
	if merged.SandboxUID != existing.SandboxUID {
		diff.SandboxUID = merged.SandboxUID
	}
	if merged.FastletPodUID != existing.FastletPodUID {
		diff.FastletPodUID = merged.FastletPodUID
	}
	if merged.InstanceGeneration != existing.InstanceGeneration {
		diff.InstanceGeneration = merged.InstanceGeneration
	}
	if merged.AssignmentAttempt != existing.AssignmentAttempt {
		diff.AssignmentAttempt = merged.AssignmentAttempt
	}
	if merged.RouteGeneration != existing.RouteGeneration {
		diff.RouteGeneration = merged.RouteGeneration
	}
	if merged.TargetPort != existing.TargetPort {
		diff.TargetPort = merged.TargetPort
	}
	return diff
}

package observability

import (
	"context"
	"net/http"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"k8s.io/klog/v2"
)

const instrumentationName = "fast-sandbox"

// suppressedTracer hands out no-op spans under a WithoutTracing context.
var suppressedTracer = noop.NewTracerProvider().Tracer(instrumentationName)

var wirePropagator = propagation.NewCompositeTextMapPropagator(
	propagation.TraceContext{},
)

type identityContextKey struct{}

type tracingSuppressedKey struct{}

// WithoutTracing returns a context under which Start records nothing, so
// periodic traffic such as the heartbeat produces no span itself and the work
// it triggers does not reach the exporter either.
func WithoutTracing(ctx context.Context) context.Context {
	return context.WithValue(ctx, tracingSuppressedKey{}, true)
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
	return start(ctx, name, trace.SpanKindInternal, nil, attributes...)
}

// StartLinked creates an internal span linked to the W3C traceparent string
// when present and valid. Used at asynchronous CRD reconcile boundaries to
// connect controller work back to the initiating RPC without fusing lifetimes.
func StartLinked(ctx context.Context, name, traceparent string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	var links []trace.Link
	if linked := spanContextFromTraceparent(traceparent); linked.IsValid() {
		links = []trace.Link{{SpanContext: linked}}
	}
	return start(ctx, name, trace.SpanKindInternal, links, attributes...)
}

func StartClient(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	return start(ctx, name, trace.SpanKindClient, nil, attributes...)
}

func StartServer(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	return start(ctx, name, trace.SpanKindServer, nil, attributes...)
}

func start(ctx context.Context, name string, kind trace.SpanKind, links []trace.Link, attributes ...attribute.KeyValue) (context.Context, trace.Span) { //nolint:spancheck // start helpers return the span; callers end it via observability.End
	if suppressed, _ := ctx.Value(tracingSuppressedKey{}).(bool); suppressed {
		ctx, span := suppressedTracer.Start(ctx, name) //nolint:spancheck // no-op span: nothing to end
		return ctx, span                               //nolint:spancheck // no-op span: nothing to end
	}
	if identity, ok := ctx.Value(identityContextKey{}).(Identity); ok {
		identityAttributes, _ := identityFields(identity)
		attributes = append(attributes, identityAttributes...)
	}
	options := make([]trace.SpanStartOption, 0, 3)
	options = append(options, trace.WithSpanKind(kind), trace.WithAttributes(attributes...))
	if len(links) > 0 {
		options = append(options, trace.WithLinks(links...))
	}
	ctx, span := otel.Tracer(instrumentationName).Start(ctx, name, options...) //nolint:spancheck // start helpers return the span; callers end it via observability.End
	return ctx, span                                                           //nolint:spancheck // callers end the span via observability.End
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
	update := identity
	if existing, ok := ctx.Value(identityContextKey{}).(Identity); ok {
		identity = mergeIdentity(existing, identity)
	}
	attributes, _ := identityFields(identity)
	if len(attributes) > 0 {
		trace.SpanFromContext(ctx).SetAttributes(attributes...)
	}
	ctx = context.WithValue(ctx, identityContextKey{}, identity)
	_, values := identityFields(update)
	if len(values) > 0 {
		ctx = klog.NewContext(ctx, klog.FromContext(ctx).WithValues(values...))
	}
	return ctx
}

func ExtractHTTP(ctx context.Context, header http.Header) context.Context {
	return wirePropagator.Extract(ctx, propagation.HeaderCarrier(header))
}

func InjectHTTP(ctx context.Context, header http.Header) {
	wirePropagator.Inject(ctx, propagation.HeaderCarrier(header))
}

// TraceparentFromContext serializes the active span context as a W3C
// traceparent string, returning empty when ctx carries no valid span.
func TraceparentFromContext(ctx context.Context) string {
	if ctx == nil || !trace.SpanContextFromContext(ctx).IsValid() {
		return ""
	}
	carrier := propagation.MapCarrier{}
	wirePropagator.Inject(ctx, carrier)
	return carrier["traceparent"]
}

// ContextWithRemoteTraceparent attaches the parsed remote span context from a
// W3C traceparent string to ctx. Invalid or empty strings leave ctx unchanged.
func ContextWithRemoteTraceparent(ctx context.Context, traceparent string) context.Context {
	linked := spanContextFromTraceparent(traceparent)
	if !linked.IsValid() {
		return ctx
	}
	return trace.ContextWithRemoteSpanContext(ctx, linked)
}

func spanContextFromTraceparent(traceparent string) trace.SpanContext {
	if traceparent == "" {
		return trace.SpanContext{}
	}
	extracted := wirePropagator.Extract(context.Background(), propagation.MapCarrier{"traceparent": traceparent})
	return trace.SpanContextFromContext(extracted)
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

func identityFields(identity Identity) ([]attribute.KeyValue, []any) {
	attributes := make([]attribute.KeyValue, 0, 9)
	values := make([]any, 0, 18)
	addString := func(key string, value string) {
		if value == "" {
			return
		}
		attributes = append(attributes, attribute.String("fast_sandbox."+key, value))
		values = append(values, key, value)
	}
	addInt64 := func(key string, value int64) {
		if value <= 0 {
			return
		}
		attributes = append(attributes, attribute.Int64("fast_sandbox."+key, value))
		values = append(values, key, value)
	}
	addString("request_id", identity.RequestID)
	addString("namespace", identity.Namespace)
	addString("sandbox_name", identity.SandboxName)
	addString("sandbox_uid", identity.SandboxUID)
	addString("fastlet_pod_uid", identity.FastletPodUID)
	addInt64("instance_generation", identity.InstanceGeneration)
	addInt64("assignment_attempt", identity.AssignmentAttempt)
	addInt64("route_generation", identity.RouteGeneration)
	if identity.TargetPort > 0 {
		attributes = append(attributes, attribute.Int64("fast_sandbox.target_port", int64(identity.TargetPort)))
		values = append(values, "target_port", identity.TargetPort)
	}
	return attributes, values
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

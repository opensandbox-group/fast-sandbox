package observability

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"

	"fast-sandbox/internal/observability/observabilitytest"
)

func TestStartHTTPServerContinuesW3CTraceAndRecordsIdentity(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(previous)
	})

	request := httptest.NewRequest("POST", "http://fastlet/api/v2/fastlet/ensure", nil)
	request.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	request, span := StartHTTPServer(request, "fastlet")
	request = request.WithContext(WithIdentity(request.Context(), Identity{
		RequestID: "request-a", SandboxUID: "uid-a", AssignmentAttempt: 2, RouteGeneration: 3,
	}))
	InjectHTTP(request.Context(), request.Header)
	span.End()

	ended := recorder.Ended()
	require.Len(t, ended, 1)
	require.Equal(t, oteltrace.SpanKindServer, ended[0].SpanKind())
	require.Equal(t, "4bf92f3577b34da6a3ce929d0e0e4736", ended[0].SpanContext().TraceID().String())
	require.Equal(t, "00f067aa0ba902b7", ended[0].Parent().SpanID().String())
	attributes := map[string]any{}
	for _, item := range ended[0].Attributes() {
		attributes[string(item.Key)] = item.Value.AsInterface()
	}
	require.Equal(t, "request-a", attributes["fast_sandbox.request_id"])
	require.Equal(t, "uid-a", attributes["fast_sandbox.sandbox_uid"])
	require.Equal(t, int64(2), attributes["fast_sandbox.assignment_attempt"])
	require.Equal(t, int64(3), attributes["fast_sandbox.route_generation"])
	require.NotEmpty(t, request.Header.Get("traceparent"))
}

func TestDetachRequestKeepsIdentityButNeitherTraceNorCancellation(t *testing.T) {
	spans := observabilitytest.Install(t)
	request, cancelRequest := context.WithCancel(context.Background())
	request, caller := Start(request, "caller")
	request = WithIdentity(request, Identity{SandboxUID: "uid-a"})
	detached, cancelDetached := context.WithCancel(DetachRequest(request))
	_, span := Start(detached, "detached")
	cancelRequest()
	caller.End()
	span.End()

	ended := spans.Ended()
	require.Len(t, ended, 2)
	require.Equal(t, "caller", ended[0].Name())
	require.Equal(t, "detached", ended[1].Name())
	require.NotEqual(t, ended[0].SpanContext().TraceID(), ended[1].SpanContext().TraceID(), "detached work must start a new root trace")
	require.False(t, ended[1].Parent().IsValid())
	uid, ok := observabilitytest.Attribute(ended[1], "fast_sandbox.sandbox_uid")
	require.True(t, ok, "lifecycle identity survives detachment")
	require.Equal(t, "uid-a", uid)
	require.Equal(t, Identity{SandboxUID: "uid-a"}, IdentityFromContext(detached))
	require.NoError(t, detached.Err(), "the request's cancellation must not reach detached work")
	cancelDetached()
	require.ErrorIs(t, detached.Err(), context.Canceled, "detached work keeps its own cancellation")
}

func TestInheritTraceJoinsTheDonorTraceAndKeepsItsOwnCancellation(t *testing.T) {
	spans := observabilitytest.Install(t)
	request, cancelRequest := context.WithCancel(context.Background())
	request, caller := Start(request, "caller")
	worker, cancelWorker := context.WithCancel(context.Background())
	worker, span := Start(InheritTrace(worker, request), "worker")
	caller.End()
	span.End()

	ended := spans.Ended()
	require.Len(t, ended, 2)
	require.Equal(t, ended[0].SpanContext().TraceID(), ended[1].SpanContext().TraceID())
	require.Equal(t, ended[0].SpanContext().SpanID(), ended[1].Parent().SpanID())
	cancelRequest()
	require.NoError(t, worker.Err(), "the request's cancellation must not reach the worker")
	cancelWorker()
	require.ErrorIs(t, worker.Err(), context.Canceled, "the worker keeps its own cancellation")
}

func TestWithoutTracingSuppressesEverySpanBeneathIt(t *testing.T) {
	spans := observabilitytest.Install(t)
	suppressed := WithIdentity(WithoutTracing(context.Background()), Identity{SandboxUID: "uid-a"})
	ctx, outer := Start(suppressed, "outer")
	ctx, inner := StartClient(ctx, "inner")
	inner.End()
	End(outer, errors.New("still safe to end"))
	request := httptest.NewRequest("POST", "http://fastlet/api/v2/fastlet/heartbeat", nil).WithContext(suppressed)
	_, server := StartHTTPServer(request, "fastlet")
	server.End()

	require.Empty(t, spans.Ended(), "no span started under a suppressed context may be recorded")
	require.Equal(t, Identity{SandboxUID: "uid-a"}, IdentityFromContext(ctx), "identity still flows")
	ctx, traced := Start(WithoutTracing(context.Background()), "also suppressed")
	traced.End()
	require.Empty(t, spans.Ended())
	_, live := Start(context.Background(), "live")
	live.End()
	require.Len(t, spans.Named("live"), 1, "suppression is scoped to the context it is set on")
}

func TestStartLinkedAndRemoteTraceparentRoundTrip(t *testing.T) {
	spans := observabilitytest.Install(t)
	require.Empty(t, TraceparentFromContext(context.Background()))

	callerCtx, caller := Start(context.Background(), "fastpath.caller")
	tp := TraceparentFromContext(callerCtx)
	caller.End()
	require.NotEmpty(t, tp)

	_, linked := StartLinked(context.Background(), "controller.reconcile", tp)
	linked.End()
	recorded := spans.Named("controller.reconcile")
	require.Len(t, recorded, 1)
	require.NotEqual(t, caller.SpanContext().TraceID(), recorded[0].SpanContext().TraceID(), "linked reconcile keeps its own trace")
	require.Len(t, recorded[0].Links(), 1)
	require.Equal(t, caller.SpanContext().TraceID(), recorded[0].Links()[0].SpanContext.TraceID())
	require.Equal(t, caller.SpanContext().SpanID(), recorded[0].Links()[0].SpanContext.SpanID())

	remoteCtx := ContextWithRemoteTraceparent(context.Background(), tp)
	_, child := Start(remoteCtx, "controller.snapshot.trigger")
	child.End()
	triggered := spans.Named("controller.snapshot.trigger")
	require.Len(t, triggered, 1)
	require.Equal(t, caller.SpanContext().TraceID(), triggered[0].SpanContext().TraceID())
	require.Equal(t, caller.SpanContext().SpanID(), triggered[0].Parent().SpanID())
}

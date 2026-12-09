package observability

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
	"k8s.io/klog/v2"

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

func TestWithoutTracingPropagatesUnsampledTraceparentAcrossHTTP(t *testing.T) {
	spans := observabilitytest.Install(t)
	suppressed := WithoutTracing(context.Background())
	clientCtx, clientSpan := StartClient(suppressed, "fastlet.client /api/v2/fastlet/inspect")
	outbound := httptest.NewRequest("POST", "http://fastlet/api/v2/fastlet/inspect", nil)
	InjectHTTP(clientCtx, outbound.Header)
	End(clientSpan, nil)

	tp := outbound.Header.Get("Traceparent")
	require.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-00$`, tp, "WithoutTracing must inject a valid unsampled W3C traceparent")

	// Downstream server receiving the unsampled traceparent respects ParentBased
	// sampling and does not start a new root trace or record child spans.
	downstreamReq := httptest.NewRequest("POST", "http://fastlet/api/v2/fastlet/inspect", nil)
	downstreamReq.Header.Set("Traceparent", tp)
	downstreamReq, serverSpan := StartHTTPServer(downstreamReq, "fastlet")
	_, childSpan := Start(downstreamReq.Context(), "fastlet.inspect")
	End(childSpan, nil)
	End(serverSpan, nil)

	require.False(t, serverSpan.SpanContext().IsSampled())
	require.Empty(t, spans.Ended(), "unsampled traceparent must suppress downstream spans under ParentBased sampling")
}

func TestTraceFromContextFollowsSamplingDecision(t *testing.T) {
	observabilitytest.Install(t)
	recordedCtx, recorded := Start(context.Background(), "caller")
	require.Equal(t, fmt.Sprintf("00-%s-%s-01", recorded.SpanContext().TraceID(), recorded.SpanContext().SpanID()), TraceFromContext(recordedCtx).Parent)
	recorded.End()
	require.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-00$`, TraceFromContext(WithoutTracing(context.Background())).Parent, "a suppressed caller must not opt a later trigger into sampling")
}

func TestContinueTraceResumesPersistedTraceUnderSuppression(t *testing.T) {
	spans := observabilitytest.Install(t)
	// The request arrived with vendor state. A direct Fast-Path hop carries
	// both W3C fields downstream, and so must a persisted trigger.
	incoming := httptest.NewRequest("POST", "http://fastpath/fastpath.v2.FastPathService/CreateSandboxSnapshot", nil)
	incoming.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	incoming.Header.Set("Tracestate", "vendor=abc")
	requestCtx, request := Start(ExtractHTTP(incoming.Context(), incoming.Header), "grpc.server CreateSandboxSnapshot")
	persisted := TraceFromContext(requestCtx)
	request.End()
	require.Equal(t, "vendor=abc", persisted.State)

	// A Controller reconcile runs under WithoutTracing; the trigger must still
	// continue the request that created the intent, with its state and identity.
	reconcile := WithIdentity(WithoutTracing(context.Background()), Identity{SandboxUID: "uid-a"})
	triggerCtx, trigger := Start(ContinueTrace(reconcile, persisted), "fastlet.client snapshots/create")
	outbound := httptest.NewRequest("POST", "http://fastlet/api/v2/fastlet/snapshots/create", nil)
	InjectHTTP(triggerCtx, outbound.Header)
	trigger.End()
	recorded := spans.Named("fastlet.client snapshots/create")
	require.Len(t, recorded, 1)
	require.Equal(t, request.SpanContext().TraceID(), recorded[0].SpanContext().TraceID())
	require.Equal(t, request.SpanContext().SpanID(), recorded[0].Parent().SpanID())
	require.Equal(t, "vendor=abc", recorded[0].SpanContext().TraceState().String(), "the continued subtree keeps the vendor state")
	require.Equal(t, Identity{SandboxUID: "uid-a"}, IdentityFromContext(triggerCtx))
	require.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`, outbound.Header.Get("Traceparent"), "downstream calls from the trigger are sampled again")
	require.Equal(t, "vendor=abc", outbound.Header.Get("Tracestate"))
}

func TestContinueTraceKeepsSuppressionWithoutSampledParent(t *testing.T) {
	spans := observabilitytest.Install(t)
	unsampled := TraceFromContext(WithoutTracing(context.Background()))
	for name, parent := range map[string]TraceContext{
		"missing": {}, "malformed": {Parent: "not-a-traceparent"}, "unsampled": unsampled,
	} {
		t.Run(name, func(t *testing.T) {
			reconcile := WithIdentity(WithoutTracing(context.Background()), Identity{SandboxUID: "uid-a"})
			ctx, span := Start(ContinueTrace(reconcile, parent), "fastlet.client snapshots/create")
			span.End()
			require.Empty(t, spans.Ended())
			require.Equal(t, Identity{SandboxUID: "uid-a"}, IdentityFromContext(ctx), "identity still flows")
		})
	}
	plain, span := Start(ContinueTrace(context.Background(), TraceContext{}), "plain")
	span.End()
	require.Len(t, spans.Named("plain"), 1, "a context that was never suppressed is returned unchanged")
	require.False(t, oteltrace.SpanContextFromContext(plain).IsRemote())
}

type recordedLogEntry struct {
	msg string
	kvs []any
}

type capturingLogSink struct {
	kvs     []any
	entries *[]recordedLogEntry
}

func (s *capturingLogSink) Init(logr.RuntimeInfo) {}
func (s *capturingLogSink) Enabled(int) bool      { return true }
func (s *capturingLogSink) Info(_ int, msg string, keysAndValues ...any) {
	all := append(append([]any(nil), s.kvs...), keysAndValues...)
	*s.entries = append(*s.entries, recordedLogEntry{msg: msg, kvs: all})
}
func (s *capturingLogSink) Error(_ error, msg string, keysAndValues ...any) {
	all := append(append([]any(nil), s.kvs...), keysAndValues...)
	*s.entries = append(*s.entries, recordedLogEntry{msg: msg, kvs: all})
}
func (s *capturingLogSink) WithValues(keysAndValues ...any) logr.LogSink {
	return &capturingLogSink{
		kvs:     append(append([]any(nil), s.kvs...), keysAndValues...),
		entries: s.entries,
	}
}
func (s *capturingLogSink) WithName(string) logr.LogSink { return s }

func TestWithIdentityDeduplicatesRepeatedKlogFields(t *testing.T) {
	var entries []recordedLogEntry
	baseLogger := logr.New(&capturingLogSink{entries: &entries}).WithValues("custom", "keep")
	ctx := klog.NewContext(context.Background(), baseLogger)

	shared := Identity{
		RequestID:          "req-1",
		Namespace:          "tenant-a",
		SandboxName:        "sb-1",
		SandboxUID:         "uid-1",
		FastletPodUID:      "pod-1",
		InstanceGeneration: 2,
		AssignmentAttempt:  3,
		RouteGeneration:    4,
	}
	// Simulate nested rpc_server -> SandboxManager -> Driver WithIdentity calls.
	ctx = WithIdentity(ctx, shared)
	ctx = WithIdentity(ctx, shared)
	ctx = WithIdentity(ctx, Identity{
		Namespace:          shared.Namespace,
		SandboxName:        shared.SandboxName,
		SandboxUID:         shared.SandboxUID,
		FastletPodUID:      shared.FastletPodUID,
		InstanceGeneration: shared.InstanceGeneration,
		AssignmentAttempt:  shared.AssignmentAttempt,
		RouteGeneration:    shared.RouteGeneration,
	})
	klog.FromContext(ctx).Info("published")

	require.Len(t, entries, 1)
	counts := map[string]int{}
	values := map[string]any{}
	for i := 0; i+1 < len(entries[0].kvs); i += 2 {
		key := entries[0].kvs[i].(string)
		counts[key]++
		values[key] = entries[0].kvs[i+1]
	}
	require.Equal(t, map[string]int{
		"custom":              1,
		"request_id":          1,
		"namespace":           1,
		"sandbox_name":        1,
		"sandbox_uid":         1,
		"fastlet_pod_uid":     1,
		"instance_generation": 1,
		"assignment_attempt":  1,
		"route_generation":    1,
	}, counts, "repeated nested WithIdentity calls must emit each key once")
	require.Equal(t, "keep", values["custom"])

	// Newly added and updated identity fields must still be appended.
	ctx = WithIdentity(ctx, Identity{RouteGeneration: 5, TargetPort: 8080})
	klog.FromContext(ctx).Info("updated")
	require.Len(t, entries, 2)
	updatedCounts := map[string]int{}
	latest := map[string]any{}
	for i := 0; i+1 < len(entries[1].kvs); i += 2 {
		key := entries[1].kvs[i].(string)
		updatedCounts[key]++
		latest[key] = entries[1].kvs[i+1]
	}
	require.Equal(t, 1, updatedCounts["namespace"])
	require.Equal(t, 1, updatedCounts["target_port"])
	require.Equal(t, uint32(8080), latest["target_port"])
	require.Equal(t, int64(5), latest["route_generation"])
	require.Equal(t, "keep", latest["custom"])
}

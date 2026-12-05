package reconciler

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	oteltrace "go.opentelemetry.io/otel/trace"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
)

func TestContinueStateTraceMatchesTargetAndRespectsSampling(t *testing.T) {
	_ = observabilitytest.Install(t)

	incoming := httptest.NewRequest("POST", "http://fastpath/fastpath.v2.FastPathService/PauseSandbox", nil)
	incoming.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	incoming.Header.Set("Tracestate", "vendor=abc")
	reqCtx, reqSpan := observability.Start(observability.ExtractHTTP(incoming.Context(), incoming.Header), "grpc.server PauseSandbox")
	persisted := observability.TraceFromContext(reqCtx)
	reqSpan.End()

	sandbox := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sbx-trace",
			Namespace: "default",
			Annotations: map[string]string{
				assignment.AnnotationTraceParent: persisted.Parent,
				assignment.AnnotationTraceState:  persisted.State,
				assignment.AnnotationTraceTarget: string(apiv1alpha2.SandboxStatePaused),
			},
		},
	}

	suppressed := observability.WithoutTracing(context.Background())

	// Matching target continues the sampled request trace.
	pausedCtx := continueStateTrace(suppressed, sandbox, apiv1alpha2.SandboxStatePaused)
	sc := oteltrace.SpanContextFromContext(pausedCtx)
	require.True(t, sc.IsSampled())
	require.Equal(t, reqSpan.SpanContext().TraceID(), sc.TraceID())
	require.Equal(t, reqSpan.SpanContext().SpanID(), sc.SpanID())
	require.Equal(t, "vendor=abc", sc.TraceState().String())

	// Mismatched target stays suppressed so an earlier Pause trace cannot leak into Resume.
	resumedCtx := continueStateTrace(suppressed, sandbox, apiv1alpha2.SandboxStateRunning)
	require.False(t, oteltrace.SpanContextFromContext(resumedCtx).IsSampled())

	// Missing annotations stay suppressed.
	empty := &apiv1alpha2.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "sbx-empty", Namespace: "default"}}
	require.False(t, oteltrace.SpanContextFromContext(continueStateTrace(suppressed, empty, apiv1alpha2.SandboxStatePaused)).IsSampled())
}

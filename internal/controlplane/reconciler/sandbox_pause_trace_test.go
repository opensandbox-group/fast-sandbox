package reconciler

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	oteltrace "go.opentelemetry.io/otel/trace"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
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

type traceCapturingFastlet struct {
	*controllerFastlet
	inspectSpanContexts []oteltrace.SpanContext
	deleteSpanContexts  []oteltrace.SpanContext
}

func (f *traceCapturingFastlet) InspectSnapshot(ctx context.Context, ip string, request *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error) {
	f.inspectSpanContexts = append(f.inspectSpanContexts, oteltrace.SpanContextFromContext(ctx))
	return f.controllerFastlet.InspectSnapshot(ctx, ip, request)
}

func (f *traceCapturingFastlet) DeleteSnapshot(ctx context.Context, ip string, request *fastletapi.DeleteSnapshotRequest) (*fastletapi.DeleteSnapshotResponse, error) {
	f.deleteSpanContexts = append(f.deleteSpanContexts, oteltrace.SpanContextFromContext(ctx))
	return f.controllerFastlet.DeleteSnapshot(ctx, ip, request)
}

func seedPublishingSandboxWithPauseTrace(t *testing.T, annotations map[string]string) (*SandboxReconciler, *traceCapturingFastlet, *apiv1alpha2.Sandbox) {
	t.Helper()
	reconciler, _, baseFastlet, sandbox := newControllerHarness(t)
	tracedFastlet := &traceCapturingFastlet{controllerFastlet: baseFastlet}
	reconciler.Orchestrator.FastletClient = tracedFastlet

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	if len(annotations) > 0 {
		if current.Annotations == nil {
			current.Annotations = map[string]string{}
		}
		for k, v := range annotations {
			current.Annotations[k] = v
		}
	}
	require.NoError(t, reconciler.Update(context.Background(), current))

	now := metav1.Now()
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status = apiv1alpha2.SandboxStatus{
		Runtime: apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePublishing, Generation: 1, PauseAttempt: 1,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:       "ckpt-pub-trace",
				ManifestRef:        "oci://registry.example/ckpt@sha256:abc",
				ArtifactDigest:     "sha256:abc",
				SizeBytes:          1024,
				PausedAt:           &now,
				FastletName:        "fastlet-a",
				FastletPodUID:      "pod-a",
				PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
				RuntimeInstanceID:  "runtime-a",
				InstanceGeneration: 1,
				AssignmentAttempt:  1,
			},
		},
		DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneUnavailable, RouteGeneration: 2},
	}
	require.NoError(t, reconciler.Status().Update(context.Background(), current))
	return reconciler, tracedFastlet, current
}

func makeSampledPauseTrace(t *testing.T) (oteltrace.SpanContext, map[string]string) {
	t.Helper()
	incoming := httptest.NewRequest("POST", "http://fastpath/fastpath.v2.FastPathService/PauseSandbox", nil)
	incoming.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	incoming.Header.Set("Tracestate", "vendor=abc")
	reqCtx, reqSpan := observability.Start(observability.ExtractHTTP(incoming.Context(), incoming.Header), "grpc.server PauseSandbox")
	persisted := observability.TraceFromContext(reqCtx)
	reqSC := reqSpan.SpanContext()
	reqSpan.End()
	return reqSC, map[string]string{
		assignment.AnnotationTraceParent: persisted.Parent,
		assignment.AnnotationTraceState:  persisted.State,
		assignment.AnnotationTraceTarget: string(apiv1alpha2.SandboxStatePaused),
	}
}

func TestReconcilePublishingPauseFinalizeContinuesPauseTrace(t *testing.T) {
	spans := observabilitytest.Install(t)
	pauseSC, annotations := makeSampledPauseTrace(t)
	reconciler, fastlet, sandbox := seedPublishingSandboxWithPauseTrace(t, annotations)

	// Intermediate Publishing poll must stay under WithoutTracing (no poll noise).
	fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		Phase:           fastletapi.SnapshotPhasePublishing,
		LocalConsumable: true,
	}
	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Len(t, fastlet.inspectSpanContexts, 1)
	require.False(t, fastlet.inspectSpanContexts[0].IsSampled(), "intermediate ObserveCheckpoint polls must remain unsampled")
	require.Empty(t, spans.Named("reconciler.pause.finalize"))

	// Terminal Succeeded transition continues the Pause trace and wraps cleanup.
	fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		Phase:          fastletapi.SnapshotPhaseSucceeded,
		ManifestRef:    "oci://registry.example/ckpt@sha256:final",
		ArtifactDigest: "sha256:final",
		SizeBytes:      2048,
	}
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)

	updated := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePaused, updated.Status.Runtime.State)
	require.Equal(t, apiv1alpha2.CheckpointPublishStatePublished, updated.Status.Runtime.Checkpoint.PublishState)

	require.Len(t, fastlet.inspectSpanContexts, 2)
	require.False(t, fastlet.inspectSpanContexts[1].IsSampled(), "ObserveCheckpoint poll stays unsampled even on terminal phase")

	finalized := spans.Named("reconciler.pause.finalize")
	require.Len(t, finalized, 1)
	require.Equal(t, pauseSC.TraceID(), finalized[0].SpanContext().TraceID())
	require.Equal(t, pauseSC.SpanID(), finalized[0].Parent().SpanID())
	require.Equal(t, "vendor=abc", finalized[0].SpanContext().TraceState().String())
	ckptID, ok := observabilitytest.Attribute(finalized[0], "fast_sandbox.checkpoint_id")
	require.True(t, ok)
	require.Equal(t, "ckpt-pub-trace", ckptID)
	sbName, ok := observabilitytest.Attribute(finalized[0], "fast_sandbox.sandbox_name")
	require.True(t, ok)
	require.Equal(t, sandbox.Name, sbName)

	require.Len(t, fastlet.deleteSpanContexts, 1)
	require.True(t, fastlet.deleteSpanContexts[0].IsSampled())
	require.Equal(t, pauseSC.TraceID(), fastlet.deleteSpanContexts[0].TraceID())
	require.Equal(t, finalized[0].SpanContext().SpanID(), fastlet.deleteSpanContexts[0].SpanID(),
		"DeleteCheckpoint cleanup must nest under reconciler.pause.finalize")
}

func TestReconcilePublishingPauseLossContinuesPauseTrace(t *testing.T) {
	t.Run("snapshot-failed-and-unconfirmed-remotely", func(t *testing.T) {
		spans := observabilitytest.Install(t)
		pauseSC, annotations := makeSampledPauseTrace(t)
		reconciler, fastlet, sandbox := seedPublishingSandboxWithPauseTrace(t, annotations)
		reconciler.ProbeRemoteCheckpoint = func(context.Context, *apiv1alpha2.Sandbox, *apiv1alpha2.CheckpointStatus) (bool, error) {
			return false, nil
		}
		fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
			Phase:   fastletapi.SnapshotPhaseFailed,
			Message: "registry upload failed",
		}

		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)

		updated := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, updated.Status.Runtime.State)

		require.Len(t, fastlet.deleteSpanContexts, 1)
		require.True(t, fastlet.deleteSpanContexts[0].IsSampled())
		require.Equal(t, pauseSC.TraceID(), fastlet.deleteSpanContexts[0].TraceID())

		lost := spans.Named("reconciler.pause.publish_lost")
		require.Len(t, lost, 1)
		require.Equal(t, pauseSC.TraceID(), lost[0].SpanContext().TraceID())
		require.Equal(t, pauseSC.SpanID(), lost[0].Parent().SpanID())
		require.Equal(t, "vendor=abc", lost[0].SpanContext().TraceState().String())
		reason, ok := observabilitytest.Attribute(lost[0], "fast_sandbox.reason")
		require.True(t, ok)
		require.Equal(t, ReasonCheckpointPublishLost, reason)
		ckptID, ok := observabilitytest.Attribute(lost[0], "fast_sandbox.checkpoint_id")
		require.True(t, ok)
		require.Equal(t, "ckpt-pub-trace", ckptID)
		require.Empty(t, spans.Named("reconciler.pause.finalize"))
	})

	t.Run("not-found-promoted-via-remote-probe-emits-finalize", func(t *testing.T) {
		spans := observabilitytest.Install(t)
		pauseSC, annotations := makeSampledPauseTrace(t)
		reconciler, fastlet, sandbox := seedPublishingSandboxWithPauseTrace(t, annotations)
		reconciler.ProbeRemoteCheckpoint = func(context.Context, *apiv1alpha2.Sandbox, *apiv1alpha2.CheckpointStatus) (bool, error) {
			return true, nil
		}
		fastlet.snapshotInspectErr = &fastletapi.FastletError{Code: fastletapi.ErrorNotFound, Message: "task gone"}

		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)

		updated := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimePaused, updated.Status.Runtime.State)
		require.Empty(t, spans.Named("reconciler.pause.publish_lost"))
		finalized := spans.Named("reconciler.pause.finalize")
		require.Len(t, finalized, 1)
		require.Equal(t, pauseSC.TraceID(), finalized[0].SpanContext().TraceID())
		require.Equal(t, pauseSC.SpanID(), finalized[0].Parent().SpanID())
	})

	t.Run("transient-remote-probe-error-stays-suppressed", func(t *testing.T) {
		spans := observabilitytest.Install(t)
		_, annotations := makeSampledPauseTrace(t)
		reconciler, fastlet, sandbox := seedPublishingSandboxWithPauseTrace(t, annotations)
		reconciler.ProbeRemoteCheckpoint = func(context.Context, *apiv1alpha2.Sandbox, *apiv1alpha2.CheckpointStatus) (bool, error) {
			return false, errors.New("registry timeout")
		}
		fastlet.snapshotInspectErr = &fastletapi.FastletError{Code: fastletapi.ErrorNotFound, Message: "task gone"}

		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Empty(t, spans.Named("reconciler.pause.finalize"))
		require.Empty(t, spans.Named("reconciler.pause.publish_lost"))
	})
}

func TestReconcilePublishingPauseWithoutMatchingTraceStaysSuppressed(t *testing.T) {
	spans := observabilitytest.Install(t)
	reconciler, fastlet, sandbox := seedPublishingSandboxWithPauseTrace(t, nil)
	fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		Phase:          fastletapi.SnapshotPhaseSucceeded,
		ManifestRef:    "oci://registry.example/ckpt@sha256:final",
		ArtifactDigest: "sha256:final",
		SizeBytes:      2048,
	}

	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)

	updated := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePaused, updated.Status.Runtime.State)
	require.Empty(t, spans.Ended())
	require.Len(t, fastlet.deleteSpanContexts, 1)
	require.False(t, fastlet.deleteSpanContexts[0].IsSampled())
}

package sandbox

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace"
	oteltrace "go.opentelemetry.io/otel/trace"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func startCallerTrace(ctx context.Context) (context.Context, oteltrace.Span) {
	return observability.Start(ctx, "test caller")
}

func spansForTrace(spans *observabilitytest.Recorder, name string, traceID oteltrace.TraceID) []trace.ReadOnlySpan {
	var matched []trace.ReadOnlySpan
	for _, span := range spans.Named(name) {
		if span.SpanContext().TraceID() == traceID {
			matched = append(matched, span)
		}
	}
	return matched
}

type tracedSnapshotRuntime struct {
	*snapshotRuntime
	dumped chan struct{}
}

func (r *tracedSnapshotRuntime) CreateSnapshot(ctx context.Context, input *RuntimeSnapshotInput) (*SnapshotResult, error) {
	_, span := observability.Start(ctx, "test.runtime.snapshot")
	span.End()
	close(r.dumped)
	return r.snapshotRuntime.CreateSnapshot(ctx, input)
}

func TestSnapshotWorkerJoinsAdmittingRequestTrace(t *testing.T) {
	spans := observabilitytest.Install(t)
	runtime := &tracedSnapshotRuntime{snapshotRuntime: newSnapshotRuntime(), dumped: make(chan struct{})}
	manager := newSnapshotManager(t, runtime)
	ctx, caller := startCallerTrace(t.Context())
	defer caller.End()

	_, err := manager.CreateSnapshot(ctx, snapshotRequest("snap-trace"))
	require.NoError(t, err)
	select {
	case <-runtime.dumped:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot worker did not reach the dump")
	}
	require.Eventually(t, func() bool {
		return len(spans.Named("fastlet.snapshot.worker")) == 1
	}, 5*time.Second, 10*time.Millisecond)
	require.Empty(t, spans.Named("fastlet.snapshot.create"), "snapshot admission should not wrap fastlet POST 1:1")
	worker := spans.Named("fastlet.snapshot.worker")
	require.Len(t, worker, 1)
	require.Equal(t, caller.SpanContext().TraceID(), worker[0].SpanContext().TraceID(),
		"fastlet.snapshot.worker must continue the admitting CreateSnapshot trace")
	require.Equal(t, caller.SpanContext().SpanID(), worker[0].Parent().SpanID(),
		"fastlet.snapshot.worker must nest directly under the admitting request span")
	execMode, ok := observabilitytest.Attribute(worker[0], observability.ExecutionModeAttribute)
	require.True(t, ok, "fastlet.snapshot.worker must carry fast_sandbox.execution_mode")
	require.Equal(t, observability.ExecutionModeBackground, execMode)
	dump := spans.Named("test.runtime.snapshot")
	require.Len(t, dump, 1)
	require.Equal(t, caller.SpanContext().TraceID(), dump[0].SpanContext().TraceID())
	require.Equal(t, worker[0].SpanContext().SpanID(), dump[0].Parent().SpanID(),
		"runtime snapshot must nest under fastlet.snapshot.worker")
}

func newTestInfraManager(t *testing.T) *fastletinfra.Manager {
	t.Helper()
	storeRoot := t.TempDir()
	store, err := fastletinfra.NewArtifactStore(storeRoot, storeRoot)
	require.NoError(t, err)
	infra, err := fastletinfra.NewManagerWithConfig(fastletinfra.ManagerConfig{Store: store, Resolver: fastletinfra.NewPlatformResolver(nil)})
	require.NoError(t, err)
	return infra
}

type tracedBootRuntime struct {
	*asyncBootRuntime
	ensured chan struct{}
}

func (*tracedBootRuntime) GetAccessDescriptor(context.Context, fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "10.42.0.2"}, nil
}

func (r *tracedBootRuntime) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	_, span := observability.Start(ctx, "test.runtime.ensure")
	sandbox, err := r.asyncBootRuntime.MockRuntime.EnsureSandbox(ctx, input)
	span.End()
	select {
	case r.ensured <- struct{}{}:
	default:
	}
	return sandbox, err
}

func TestImageBootWorkerJoinsCreateRequestTrace(t *testing.T) {
	spans := observabilitytest.Install(t)
	runtime := &tracedBootRuntime{asyncBootRuntime: newAsyncBootRuntime(ImageDelivering), ensured: make(chan struct{}, 1)}
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-uid-a", InfraManager: newTestInfraManager(t)})
	require.NoError(t, err)
	require.NoError(t, manager.PrepareInfra(t.Context()))
	ctx, caller := startCallerTrace(t.Context())

	response, err := ensureSandboxForTest(ctx, manager, runtimeSpecForTest("sb-cold-trace", "sb-cold-trace", "img-cold-trace"))
	require.NoError(t, err)
	require.Equal(t, fastletapi.RuntimeStateCreating, response.Sandbox.Runtime.State, "the Create must return before the boot")
	// The Create request returns before the artifact arrives.
	caller.End()
	runtime.setDeliverStatus(ImageDelivered)
	waitForSandboxState(t, manager, "sb-cold-trace", func(s fastletapi.SandboxStatus) bool {
		return s.Runtime.State == fastletapi.RuntimeStateReady
	})
	<-runtime.ensured
	callerTrace := caller.SpanContext().TraceID()
	ensure := spans.Named("test.runtime.ensure")
	require.Len(t, ensure, 1)
	require.Equal(t, callerTrace, ensure[0].SpanContext().TraceID(),
		"the async boot must continue the trace of the Create request that parked it, even after that request returned")
	require.Equal(t, caller.SpanContext().SpanID(), ensure[0].Parent().SpanID(),
		"the async boot must nest directly under the request span that parked it")
	require.Empty(t, spans.Named("fastlet.create Sandbox"), "CreateSandbox should not add a 1:1 wrapper inside Fastlet")
	require.Empty(t, spans.Named("fastlet.data_plane.reconcile"), "data_plane.reconcile micro-step should not emit spans")
}

// tracedInspectRuntime implements RecoveryReconciler so the probe reaches it.
type tracedInspectRuntime struct {
	*admissionRuntime
	probed chan oteltrace.SpanContext
}

func (*tracedInspectRuntime) ReconcileSandbox(context.Context, fastletapi.SandboxIdentity) error {
	return nil
}

func (r *tracedInspectRuntime) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	select {
	case r.probed <- oteltrace.SpanContextFromContext(ctx):
	default:
	}
	return r.admissionRuntime.InspectSandbox(ctx, identity)
}

func TestInspectSandboxContextRunsRuntimeProbeOnCallerTrace(t *testing.T) {
	runtime := &tracedInspectRuntime{admissionRuntime: newAdmissionRuntime(), probed: make(chan oteltrace.SpanContext, 1)}
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"})
	require.NoError(t, err)
	_, err = ensureSandboxForTest(t.Context(), manager, runtimeSpecForTest("sb-inspect-trace", "sb-inspect-trace", "img-inspect"))
	require.NoError(t, err)
	ctx, caller := startCallerTrace(t.Context())
	defer caller.End()

	inspected, err := manager.InspectSandboxContext(ctx, &fastletapi.InspectSandboxRequest{
		Identity: fastletapi.SandboxIdentity{
			SandboxUID: "sb-inspect-trace", Namespace: "default", Name: "sb-inspect-trace",
			InstanceGeneration: 1, RuntimeInstanceID: "runtime-sb-inspect-trace", AssignmentAttempt: 1, RouteGeneration: 1, FastletPodUID: "pod-uid-a",
		},
	})
	require.NoError(t, err)
	require.Equal(t, fastletapi.RuntimeStateReady, inspected.Sandbox.Runtime.State)
	select {
	case probed := <-runtime.probed:
		require.Equal(t, caller.SpanContext().TraceID(), probed.TraceID(), "the runtime probe must not run on a detached context")
	case <-time.After(5 * time.Second):
		t.Fatal("inspect did not reach the runtime probe")
	}
}

type tracedDeleteRuntime struct {
	*admissionRuntime
	deleted chan struct{}
}

func (r *tracedDeleteRuntime) DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	_, span := observability.Start(ctx, "test.runtime.delete")
	err := r.admissionRuntime.DeleteSandbox(ctx, identity)
	span.End()
	select {
	case r.deleted <- struct{}{}:
	default:
	}
	return err
}

func TestDeleteWorkerJoinsDeleteRequestTrace(t *testing.T) {
	spans := observabilitytest.Install(t)
	runtime := &tracedDeleteRuntime{admissionRuntime: newAdmissionRuntime(), deleted: make(chan struct{}, 1)}
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"})
	require.NoError(t, err)
	_, err = ensureSandboxForTest(t.Context(), manager, runtimeSpecForTest("sb-delete-trace", "sb-delete-trace", "img-delete"))
	require.NoError(t, err)

	reqCtx, cancelReq := context.WithCancel(t.Context())
	ctx, caller := startCallerTrace(reqCtx)
	_, err = manager.DeleteSandboxContext(ctx, &fastletapi.DeleteSandboxRequest{
		Identity: fastletapi.SandboxIdentity{
			SandboxUID: "sb-delete-trace", Namespace: "default", Name: "sb-delete-trace",
			InstanceGeneration: 1, RuntimeInstanceID: "runtime-sb-delete-trace", AssignmentAttempt: 1, RouteGeneration: 1, FastletPodUID: "pod-uid-a",
		},
	})
	require.NoError(t, err)
	// Request ends and cancels before asyncDelete may finish.
	caller.End()
	cancelReq()

	select {
	case <-runtime.deleted:
	case <-time.After(5 * time.Second):
		t.Fatal("delete worker did not reach runtime deletion")
	}
	traceID := caller.SpanContext().TraceID()
	require.Eventually(t, func() bool {
		return len(spansForTrace(spans, "fastlet.delete.worker", traceID)) == 1
	}, 5*time.Second, 10*time.Millisecond)

	require.Empty(t, spansForTrace(spans, "fastlet.delete Sandbox", traceID))
	worker := spansForTrace(spans, "fastlet.delete.worker", traceID)
	require.Len(t, worker, 1)
	require.Equal(t, caller.SpanContext().SpanID(), worker[0].Parent().SpanID())
	execMode, ok := observabilitytest.Attribute(worker[0], observability.ExecutionModeAttribute)
	require.True(t, ok, "fastlet.delete.worker must carry fast_sandbox.execution_mode")
	require.Equal(t, observability.ExecutionModeBackground, execMode)

	for _, removed := range []string{"fastlet.delete.route_remove", "fastlet.delete.runtime_delete"} {
		require.Empty(t, spansForTrace(spans, removed, traceID), "%s wrapper/micro-step should not emit a span", removed)
	}
	runtimeDel := spansForTrace(spans, "test.runtime.delete", traceID)
	require.Len(t, runtimeDel, 1)
	require.Equal(t, worker[0].SpanContext().SpanID(), runtimeDel[0].Parent().SpanID())
}

func TestCreateSandboxHealthyStageSpansAreNotError(t *testing.T) {
	spans := observabilitytest.Install(t)
	manager, err := newTestSandboxManagerWithConfig(newAdmissionRuntime(), SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"})
	require.NoError(t, err)

	ctx, caller := startCallerTrace(t.Context())
	_, err = ensureSandboxForTest(ctx, manager, runtimeSpecForTest("sb-healthy-spans", "sb-healthy-spans", "img-healthy"))
	caller.End()
	require.NoError(t, err)

	traceID := caller.SpanContext().TraceID()
	callerSpans := spansForTrace(spans, "test caller", traceID)
	require.Len(t, callerSpans, 1)
	require.Equal(t, codes.Unset, callerSpans[0].Status().Code, "healthy create must not mark parent span error")
	for _, removed := range []string{
		"fastlet.create Sandbox",
		"fastlet.create.validation",
		"fastlet.create.admission",
		"fastlet.create.binding_registration",
		"fastlet.create.runtime_ensure",
	} {
		require.Empty(t, spansForTrace(spans, removed, traceID), "%s micro/wrapper stage should not emit a span", removed)
	}
}

func TestDeleteReaperJoinsDeleteRequestTraceAndTagsBackgroundMode(t *testing.T) {
	spans := observabilitytest.Install(t)
	rt := newReapingMockRuntime()
	rt.reapFinished = make(chan fastletapi.SandboxIdentity, 1)
	manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
		Capacity:       1,
		FastletPodUID:  "pod-uid-a",
		RoutePublisher: &admissionRoutePublisher{},
	})
	require.NoError(t, err)

	req := ensureRequest("sb-reap-trace", 1, 1)
	_, err = manager.CreateSandbox(t.Context(), req)
	require.NoError(t, err)

	reqCtx, cancelReq := context.WithCancel(t.Context())
	ctx, caller := startCallerTrace(reqCtx)
	resp, err := manager.DeleteSandboxContext(ctx, &fastletapi.DeleteSandboxRequest{
		Identity:      req.Identity,
		ReleasePaused: true,
	})
	require.NoError(t, err)
	require.True(t, resp.RuntimeReleased)
	caller.End()
	cancelReq()

	select {
	case <-rt.reapFinished:
	case <-time.After(5 * time.Second):
		t.Fatal("background reaper did not finish")
	}

	traceID := caller.SpanContext().TraceID()
	require.Eventually(t, func() bool {
		return len(spansForTrace(spans, "fastlet.delete.reaper", traceID)) == 1
	}, 5*time.Second, 10*time.Millisecond)

	reaper := spansForTrace(spans, "fastlet.delete.reaper", traceID)
	require.Len(t, reaper, 1)
	require.Equal(t, caller.SpanContext().SpanID(), reaper[0].Parent().SpanID())
	execMode, ok := observabilitytest.Attribute(reaper[0], observability.ExecutionModeAttribute)
	require.True(t, ok, "fastlet.delete.reaper must carry fast_sandbox.execution_mode")
	require.Equal(t, observability.ExecutionModeBackground, execMode)
}

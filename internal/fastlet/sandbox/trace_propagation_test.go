package sandbox

import (
	"context"
	"errors"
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

func requireChildOf(t *testing.T, spans *observabilitytest.Recorder, name string, parent oteltrace.Span) trace.ReadOnlySpan {
	t.Helper()
	matched := spans.Named(name)
	require.Len(t, matched, 1, "expected exactly one %q span, got %d", name, len(matched))
	require.Equal(t, parent.SpanContext().TraceID(), matched[0].SpanContext().TraceID(),
		"%s must continue the caller's trace instead of starting a detached root span", name)
	require.Equal(t, parent.SpanContext().SpanID(), matched[0].Parent().SpanID(), "%s must be a child of the request span", name)
	return matched[0]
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
	create := requireChildOf(t, spans, "fastlet.snapshot.create", caller)
	worker := spans.Named("fastlet.snapshot.worker")
	require.Len(t, worker, 1)
	require.Equal(t, caller.SpanContext().TraceID(), worker[0].SpanContext().TraceID(),
		"fastlet.snapshot.worker must continue the admitting CreateSnapshot trace")
	require.Equal(t, create.SpanContext().SpanID(), worker[0].Parent().SpanID(),
		"fastlet.snapshot.worker must nest under fastlet.snapshot.create")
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

func (*tracedBootRuntime) GetAccessDescriptor(string) (dataplane.AccessDescriptor, error) {
	return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "10.42.0.2"}, nil
}

func (r *tracedBootRuntime) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*SandboxMetadata, error) {
	_, span := observability.Start(ctx, "test.runtime.ensure")
	metadata, err := r.asyncBootRuntime.MockRuntime.EnsureSandbox(ctx, input)
	span.End()
	select {
	case r.ensured <- struct{}{}:
	default:
	}
	return metadata, err
}

func TestImageBootWorkerJoinsCreateRequestTrace(t *testing.T) {
	spans := observabilitytest.Install(t)
	runtime := &tracedBootRuntime{asyncBootRuntime: newAsyncBootRuntime(ImageDelivering), ensured: make(chan struct{}, 1)}
	manager, err := NewSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-uid-a", InfraManager: newTestInfraManager(t)})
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
	create := spans.Named("fastlet.create Sandbox")
	require.Len(t, create, 1)
	require.Equal(t, create[0].SpanContext().SpanID(), ensure[0].Parent().SpanID(), "the async boot must nest under the Create span that parked it")
	var reconciles []trace.ReadOnlySpan
	require.Eventually(t, func() bool {
		reconciles = spans.Named("fastlet.data_plane.reconcile")
		return len(reconciles) > 0
	}, 5*time.Second, 10*time.Millisecond, "the booted Sandbox still converges its data plane")
	for _, span := range reconciles {
		require.NotEqual(t, callerTrace, span.SpanContext().TraceID(), "convergence after a cold boot must not rejoin the parked request's trace")
	}
}

type noInfraAccessRuntime struct{ *admissionRuntime }

func (*noInfraAccessRuntime) GetAccessDescriptor(string) (dataplane.AccessDescriptor, error) {
	return dataplane.AccessDescriptor{}, errors.New("no Infra access in this test")
}

func TestDataPlaneReconcileJoinsRequestTraceOnlyWhileRequestOpen(t *testing.T) {
	spans := observabilitytest.Install(t)
	manager, err := NewSandboxManagerWithConfig(&noInfraAccessRuntime{newAdmissionRuntime()}, SandboxManagerConfig{
		Capacity: 1, FastletPodUID: "pod-uid-a", InfraManager: newTestInfraManager(t),
	})
	require.NoError(t, err)
	require.NoError(t, manager.PrepareInfra(t.Context()))
	t.Cleanup(func() {
		_, _ = deleteSandboxForTest(manager, "sb-data-plane-trace")
		require.Eventually(t, func() bool {
			manager.mu.RLock()
			defer manager.mu.RUnlock()
			return manager.sandboxes["sb-data-plane-trace"] == nil && manager.deleteWorkers["sb-data-plane-trace"] == nil
		}, 5*time.Second, 10*time.Millisecond)
	})
	request, cancelRequest := context.WithCancel(t.Context())
	ctx, caller := startCallerTrace(request)
	defer caller.End()

	_, err = ensureSandboxForTest(ctx, manager, runtimeSpecForTest("sb-data-plane-trace", "sb-data-plane-trace", "img-dp"))
	require.NoError(t, err)
	callerTrace := caller.SpanContext().TraceID()
	attached := func() int {
		count := 0
		for _, span := range spans.Named("fastlet.data_plane.reconcile") {
			if span.SpanContext().TraceID() == callerTrace {
				count++
			}
		}
		return count
	}
	require.Eventually(t, func() bool { return attached() >= 1 }, 5*time.Second, 10*time.Millisecond,
		"while the Create request is open its convergence attempts belong to its trace")

	cancelRequest()
	require.Eventually(t, func() bool {
		return len(spans.Named("fastlet.data_plane.reconcile")) > attached()
	}, 10*time.Second, 10*time.Millisecond, "retries after the request returned must record root spans instead of growing its trace")
	reconciles := spans.Named("fastlet.data_plane.reconcile")
	detachedAt := -1
	for index, span := range reconciles {
		if span.SpanContext().TraceID() != callerTrace {
			detachedAt = index
			break
		}
	}
	require.NotEqual(t, -1, detachedAt)
	for _, later := range reconciles[detachedAt:] {
		require.NotEqual(t, callerTrace, later.SpanContext().TraceID(), "no attempt may rejoin the request trace once it returned")
		sandboxUID, _ := observabilitytest.Attribute(later, "fast_sandbox.sandbox_uid")
		require.Equal(t, "sb-data-plane-trace", sandboxUID, "a detached attempt must still name its Sandbox")
	}
}

// Recovery has no request to inherit identity from: the convergence span of
// each recovered Sandbox must still carry that Sandbox's identity.
func TestDataPlaneReconcileFromRecoveryCarriesSandboxIdentity(t *testing.T) {
	spans := observabilitytest.Install(t)
	manager, err := NewSandboxManagerWithConfig(&noInfraAccessRuntime{newAdmissionRuntime()}, SandboxManagerConfig{
		Capacity: 1, FastletPodUID: "pod-uid-a", InfraManager: newTestInfraManager(t),
	})
	require.NoError(t, err)
	require.NoError(t, manager.PrepareInfra(t.Context()))
	metadata := terminalCallbackMetadata("sb-recovery", sandboxStateInfraPending)
	manager.sandboxes["sb-recovery"] = metadata

	// The attempt fails (no Infra access); only its span matters here.
	_ = manager.ReconcilePendingInfra(context.Background())

	reconciles := spans.Named("fastlet.data_plane.reconcile")
	require.Len(t, reconciles, 1)
	require.False(t, reconciles[0].Parent().IsValid(), "recovery convergence is a root span")
	sandboxUID, _ := observabilitytest.Attribute(reconciles[0], "fast_sandbox.sandbox_uid")
	require.Equal(t, "sb-recovery", sandboxUID)
}

// tracedInspectRuntime implements RecoveryReconciler so the probe reaches it.
type tracedInspectRuntime struct {
	*admissionRuntime
	probed chan oteltrace.SpanContext
}

func (*tracedInspectRuntime) ReconcileSandbox(context.Context, fastletapi.SandboxIdentity) error {
	return nil
}

func (r *tracedInspectRuntime) InspectSandbox(ctx context.Context, sandboxID string) (*SandboxMetadata, error) {
	select {
	case r.probed <- oteltrace.SpanContextFromContext(ctx):
	default:
	}
	return r.admissionRuntime.InspectSandbox(ctx, sandboxID)
}

func TestInspectSandboxContextRunsRuntimeProbeOnCallerTrace(t *testing.T) {
	runtime := &tracedInspectRuntime{admissionRuntime: newAdmissionRuntime(), probed: make(chan oteltrace.SpanContext, 1)}
	manager, err := NewSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"})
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

func (r *tracedDeleteRuntime) DeleteSandbox(ctx context.Context, sandboxID string) error {
	_, span := observability.Start(ctx, "test.runtime.delete")
	err := r.admissionRuntime.DeleteSandbox(ctx, sandboxID)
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
	manager, err := NewSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"})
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

	del := requireChildOf(t, spans, "fastlet.delete Sandbox", caller)
	worker := spansForTrace(spans, "fastlet.delete.worker", traceID)
	require.Len(t, worker, 1)
	require.Equal(t, del.SpanContext().SpanID(), worker[0].Parent().SpanID())

	for _, stage := range []string{"fastlet.delete.route_remove", "fastlet.delete.runtime_delete"} {
		recorded := spansForTrace(spans, stage, traceID)
		require.Len(t, recorded, 1, "expected one %s span", stage)
		require.Equal(t, worker[0].SpanContext().SpanID(), recorded[0].Parent().SpanID())
	}
	runtimeDel := spansForTrace(spans, "test.runtime.delete", traceID)
	require.Len(t, runtimeDel, 1)
	require.Equal(t, traceID, runtimeDel[0].SpanContext().TraceID())
}

func TestCreateSandboxHealthyStageSpansAreNotError(t *testing.T) {
	spans := observabilitytest.Install(t)
	manager, err := NewSandboxManagerWithConfig(newAdmissionRuntime(), SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"})
	require.NoError(t, err)

	ctx, caller := startCallerTrace(t.Context())
	_, err = ensureSandboxForTest(ctx, manager, runtimeSpecForTest("sb-healthy-spans", "sb-healthy-spans", "img-healthy"))
	caller.End()
	require.NoError(t, err)

	traceID := caller.SpanContext().TraceID()
	createSpans := spansForTrace(spans, "fastlet.create Sandbox", traceID)
	require.Len(t, createSpans, 1)
	require.Equal(t, codes.Unset, createSpans[0].Status().Code, "healthy create must not be marked error")
	require.Empty(t, createSpans[0].Events())
	for _, removed := range []string{
		"fastlet.create.validation",
		"fastlet.create.admission",
		"fastlet.create.binding_registration",
		"fastlet.create.runtime_ensure",
	} {
		require.Empty(t, spansForTrace(spans, removed, traceID), "%s micro/wrapper stage should stay metrics-only", removed)
	}

	// Verify validation failures still mark the create span as Error.
	errCtx, errCaller := startCallerTrace(t.Context())
	_, err = manager.CreateSandbox(errCtx, nil)
	errCaller.End()
	require.Error(t, err)
	failedCreate := spansForTrace(spans, "fastlet.create Sandbox", errCaller.SpanContext().TraceID())
	require.Len(t, failedCreate, 1)
	require.Equal(t, codes.Error, failedCreate[0].Status().Code)
}

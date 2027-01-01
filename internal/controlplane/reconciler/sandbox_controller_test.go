package reconciler

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	oteltrace "go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/janitor"
	"fast-sandbox/internal/nodecleanup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/fsimage"
)

type controllerRegistry struct {
	candidates  []placement.FastletInfo
	fastlets    map[placement.FastletID]placement.FastletInfo
	requiredErr error
}

func (r *controllerRegistry) TopK(request placement.CandidateRequest, k int) []placement.FastletInfo {
	candidates, err := r.SelectCandidates(request, k)
	if err != nil {
		return nil
	}
	return candidates
}

func (r *controllerRegistry) SelectCandidates(request placement.CandidateRequest, _ int) ([]placement.FastletInfo, error) {
	if request.Affinity.Mode == placement.AffinityRequired {
		if r.requiredErr != nil {
			return nil, r.requiredErr
		}
		for _, candidate := range r.candidates {
			if candidate.PodName == request.Affinity.FastletName && candidate.PodUID == request.Affinity.PodUID {
				return []placement.FastletInfo{candidate}, nil
			}
		}
		return nil, &placement.AffinityRejectionError{
			Reason:      placement.AffinityFastletGone,
			FastletName: request.Affinity.FastletName,
			PodUID:      request.Affinity.PodUID,
		}
	}
	selected := append([]placement.FastletInfo(nil), r.candidates...)
	if request.Affinity.Mode == placement.AffinityPreferred && request.Affinity.FastletName != "" {
		for index, candidate := range selected {
			if candidate.PodName == request.Affinity.FastletName &&
				(request.Affinity.PodUID == "" || candidate.PodUID == request.Affinity.PodUID) {
				if index > 0 {
					copy(selected[1:index+1], selected[:index])
					selected[0] = candidate
				}
				break
			}
		}
	}
	return selected, nil
}

func (r *controllerRegistry) GetFastletByID(id placement.FastletID) (placement.FastletInfo, bool) {
	value, ok := r.fastlets[id]
	return value, ok
}

func (*controllerRegistry) RecordFeedback(placement.FastletID, placement.LocalFeedback) {}

type controllerFastlet struct {
	mu                    sync.Mutex
	ensureErr             error
	inspectErr            error
	deleteErr             error
	ensurePhase           string
	runtimes              map[string]string
	ensureCall            int
	inspectCall           int
	deleteCall            int
	deleteAsync           bool
	deleteRuntimeReleased bool
	lastCreateRequest     *fastletapi.CreateSandboxRequest
	lastDeleteRequest     *fastletapi.DeleteSandboxRequest
	snapshotCreateErr     error
	snapshotCreateStatus  *fastletapi.SnapshotStatus
	snapshotInspectErr    error
	snapshotInspectPhase  fastletapi.SnapshotPhase
	snapshotInspectStatus *fastletapi.SnapshotStatus
	snapshotDeleteCall    int
	snapshotDeleteErr     error
	lastSnapshotDelete    *fastletapi.DeleteSnapshotRequest
	lastSnapshotInspect   *fastletapi.SnapshotIdentity
	snapshotCreateTrace   oteltrace.SpanContext
	activeCheckpointUID   string
}

func (f *controllerFastlet) CreateSandbox(_ context.Context, _ string, request *fastletapi.CreateSandboxRequest) (*fastletapi.CreateSandboxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensureCall++
	f.lastCreateRequest = request
	if f.ensureErr != nil {
		return &fastletapi.CreateSandboxResponse{}, f.ensureErr
	}
	phase := f.ensurePhase
	if phase == "" {
		phase = "running"
	}
	f.runtimes[request.Identity.SandboxUID] = phase
	status := controllerObservation(request.Identity.SandboxUID, phase)
	setControllerObservationIdentity(status, request.Identity)
	status.AcceptedGeneration = request.SpecGeneration
	status.AppliedGeneration = request.SpecGeneration
	return &fastletapi.CreateSandboxResponse{Disposition: fastletapi.CreateDispositionCreated, Sandbox: status}, nil
}

func (f *controllerFastlet) InspectSandbox(_ context.Context, _ string, request *fastletapi.InspectSandboxRequest) (*fastletapi.InspectSandboxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inspectCall++
	if f.inspectErr != nil {
		return nil, f.inspectErr
	}
	phase, ok := f.runtimes[request.Identity.SandboxUID]
	if !ok {
		failure := &fastletapi.FastletError{Code: fastletapi.ErrorNotFound, Message: "not found"}
		return &fastletapi.InspectSandboxResponse{Error: failure}, failure
	}
	status := controllerObservation(request.Identity.SandboxUID, phase)
	setControllerObservationIdentity(status, request.Identity)
	status.ActiveCheckpointUID = f.activeCheckpointUID
	return &fastletapi.InspectSandboxResponse{Sandbox: status}, nil
}

func (f *controllerFastlet) DeleteSandbox(_ context.Context, _ string, request *fastletapi.DeleteSandboxRequest) (*fastletapi.DeleteSandboxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteCall++
	if request != nil {
		copied := *request
		f.lastDeleteRequest = &copied
	}
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	if f.deleteAsync {
		if _, exists := f.runtimes[request.Identity.SandboxUID]; exists {
			f.runtimes[request.Identity.SandboxUID] = "terminating"
		}
		return &fastletapi.DeleteSandboxResponse{RuntimeReleased: false}, nil
	}
	delete(f.runtimes, request.Identity.SandboxUID)
	return &fastletapi.DeleteSandboxResponse{
		RuntimeReleased: f.deleteRuntimeReleased && request != nil && request.WaitMillis > 0,
	}, nil
}

func (f *controllerFastlet) ReconcileBindings(_ context.Context, _ string, request *fastletapi.ReconcileBindingsRequest) (*fastletapi.ReconcileBindingsResponse, error) {
	f.mu.Lock()
	phase := f.runtimes[request.Identity.SandboxUID]
	f.mu.Unlock()
	if phase == "" {
		phase = "running"
	}
	return &fastletapi.ReconcileBindingsResponse{Sandbox: &fastletapi.SandboxStatus{
		SandboxID:          request.Identity.SandboxUID,
		Runtime:            controllerObservation(request.Identity.SandboxUID, phase).Runtime,
		DataPlane:          controllerObservation(request.Identity.SandboxUID, phase).DataPlane,
		AcceptedGeneration: request.SpecGeneration, AppliedGeneration: request.SpecGeneration,
	}}, nil
}

func (f *controllerFastlet) CreateSnapshot(ctx context.Context, _ string, request *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snapshotCreateTrace = oteltrace.SpanContextFromContext(ctx)
	if f.snapshotCreateErr != nil {
		return &fastletapi.CreateSnapshotResponse{}, f.snapshotCreateErr
	}
	f.runtimes[request.Identity.Sandbox.SandboxUID] = "running"
	status := &fastletapi.SnapshotStatus{
		SnapshotID: "snap-" + request.Identity.SnapshotUID, Phase: fastletapi.SnapshotPhaseCreating,
	}
	if f.snapshotCreateStatus != nil {
		copied := *f.snapshotCreateStatus
		if copied.SnapshotID == "" {
			copied.SnapshotID = status.SnapshotID
		}
		status = &copied
	}
	return &fastletapi.CreateSnapshotResponse{
		Disposition: fastletapi.CreateDispositionCreated,
		Snapshot:    status,
	}, nil
}

func (f *controllerFastlet) InspectSnapshot(_ context.Context, _ string, request *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastSnapshotInspect = &request.Identity
	if f.snapshotInspectErr != nil {
		return &fastletapi.InspectSnapshotResponse{}, f.snapshotInspectErr
	}
	if f.snapshotInspectStatus != nil {
		observed := *f.snapshotInspectStatus
		return &fastletapi.InspectSnapshotResponse{Snapshot: &observed}, nil
	}
	phase := f.snapshotInspectPhase
	if phase == "" {
		phase = fastletapi.SnapshotPhaseSucceeded
	}
	return &fastletapi.InspectSnapshotResponse{Snapshot: &fastletapi.SnapshotStatus{
		SnapshotID: "snap-" + request.Identity.SnapshotUID, Phase: phase,
		ManifestRef: "s3://bucket/publish/abc123/manifest.json", ArtifactDigest: "deadbeef", SizeBytes: 42,
	}}, nil
}

func (f *controllerFastlet) DeleteSnapshot(_ context.Context, _ string, request *fastletapi.DeleteSnapshotRequest) (*fastletapi.DeleteSnapshotResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snapshotDeleteCall++
	if request != nil {
		copied := *request
		f.lastSnapshotDelete = &copied
	}
	if f.snapshotDeleteErr != nil {
		return nil, f.snapshotDeleteErr
	}
	return &fastletapi.DeleteSnapshotResponse{}, nil
}

func controllerObservation(sandboxID, phase string) *fastletapi.SandboxStatus {
	status := &fastletapi.SandboxStatus{SandboxID: sandboxID}
	switch phase {
	case "running":
		status.Runtime.State = fastletapi.RuntimeStateReady
		status.DataPlane.State = fastletapi.DataPlaneStateReady
	case "infra-pending", "route-pending":
		status.Runtime.State = fastletapi.RuntimeStateReady
		status.DataPlane.State = fastletapi.DataPlaneStatePublishing
	case "infra-unavailable", "route-unavailable":
		status.Runtime.State = fastletapi.RuntimeStateReady
		status.DataPlane.State = fastletapi.DataPlaneStateUnavailable
	case "failed":
		status.Runtime.State = fastletapi.RuntimeStateFailed
		status.Runtime.Message = "runtime exited unexpectedly"
		status.DataPlane.State = fastletapi.DataPlaneStateFailed
	case "failed-checkpoint-preserved":
		status.Runtime.State = fastletapi.RuntimeStateFailed
		status.Runtime.Message = "import vault state: unknown vault key id"
		status.Runtime.CheckpointPreserved = true
		status.DataPlane.State = fastletapi.DataPlaneStateFailed
	default:
		status.Runtime.State = fastletapi.RuntimeStateCreating
		status.DataPlane.State = fastletapi.DataPlaneStatePending
	}
	return status
}

func setControllerObservationIdentity(status *fastletapi.SandboxStatus, identity fastletapi.SandboxIdentity) {
	status.SandboxID = identity.SandboxUID
	status.InstanceGeneration = identity.InstanceGeneration
	status.RuntimeInstanceID = identity.RuntimeInstanceID
	status.AssignmentAttempt = identity.AssignmentAttempt
	status.RouteGeneration = identity.RouteGeneration
}

func TestDeclarativeCreateWithoutCapacityStaysPending(t *testing.T) {
	reconciler, registry, _, sandbox := newControllerHarness(t)
	registry.candidates = nil
	reconcileTwice(t, reconciler, sandbox.Name)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Empty(t, current.Status.Placement.FastletName)
	require.Equal(t, apiv1alpha2.RuntimePending, current.Status.Runtime.State)
}

func TestDeclarativeCreateReportsUnadmittableResourcesAndRecovers(t *testing.T) {
	reconciler, _, _, sandbox := newControllerHarness(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	pool.Spec.MaxSandboxesPerPod = 4
	pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(
		resource.MustParse("2"), resource.MustParse("4Gi"), resource.MustParse("2"), resource.MustParse("2"), 256,
	)
	pool.Spec.FastletTemplate.Spec.Containers = []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}}
	require.NoError(t, reconciler.Update(context.Background(), &pool))

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.Resources = &apiv1alpha2.SandboxResourceRequirements{Limits: apiv1alpha2.SandboxComputeResources{
		CPU: resource.MustParse("10"), Memory: resource.MustParse("20Gi"),
	}}
	require.NoError(t, reconciler.Update(context.Background(), current))
	reconcileTwice(t, reconciler, sandbox.Name)

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Empty(t, current.Status.Placement.FastletName)
	require.Equal(t, apiv1alpha2.RuntimePending, current.Status.Runtime.State)
	require.True(t, current.Status.HasCondition(
		apiv1alpha2.SandboxConditionResourceResolved, metav1.ConditionFalse, orchestration.ReasonLimitExceedsFastletBudget,
	))

	current.Spec.Resources.Limits = apiv1alpha2.SandboxComputeResources{
		CPU: resource.MustParse("2"), Memory: resource.MustParse("4Gi"),
	}
	require.NoError(t, reconciler.Update(context.Background(), current))
	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.True(t, current.Status.HasCondition(
		apiv1alpha2.SandboxConditionResourceResolved, metav1.ConditionTrue, "Resolved",
	))
}

func TestDeclarativeCreateUsesSharedV2Orchestrator(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	reconcileTwice(t, reconciler, sandbox.Name)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	require.NotEmpty(t, current.Status.Placement.FastletName)
	require.Equal(t, types.UID("pod-a"), current.Status.Placement.FastletPodUID)
	require.Equal(t, int64(1), current.Status.Placement.Attempt)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.Equal(t, apiv1alpha2.DataPlaneReady, current.Status.DataPlane.State)
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionResourceResolved, metav1.ConditionTrue, "Resolved"))
	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.ensureCall)
	fastlet.mu.Unlock()
}

func TestDeclarativeCreatePollsDataPlaneWithoutBlockingRuntimeReady(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	fastlet.ensurePhase = "infra-pending"

	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	result, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ObservationPollInterval, result.RequeueAfter)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.Equal(t, apiv1alpha2.DataPlanePublishing, current.Status.DataPlane.State)

	fastlet.ensurePhase = "running"
	fastlet.mu.Lock()
	fastlet.runtimes[string(current.UID)] = "running"
	fastlet.mu.Unlock()
	result, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ReadyRequeueInterval, result.RequeueAfter)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.DataPlaneReady, current.Status.DataPlane.State)
}

func TestExplicitCapacityRejectionPreservesDurableAssignmentAndAttemptFence(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	failure := &fastletapi.CreateCallError{Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects, Failure: &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Message: "full", Retryable: true}}
	fastlet.ensureErr = failure
	reconcileTwice(t, reconciler, sandbox.Name)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	require.NotEmpty(t, current.Status.Placement.FastletName)
	require.Equal(t, "fastlet-a", current.Status.Placement.FastletName)
	require.NotEmpty(t, current.Annotations["sandbox.fast.io/assignment"])
	require.Equal(t, int64(1), current.Status.Placement.Attempt)
	require.Equal(t, apiv1alpha2.RuntimePending, current.Status.Runtime.State)
}

func TestUnknownOutcomePreservesDurableAssignment(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	fastlet.ensureErr = errors.New("response lost")
	fastlet.inspectErr = errors.New("connection unavailable")
	reconcileTwice(t, reconciler, sandbox.Name)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	require.NotEmpty(t, current.Status.Placement.FastletName)
	require.Equal(t, "fastlet-a", current.Status.Placement.FastletName)
}

func TestTerminalRuntimeFailureIsDurableBeforeFastletRecordIsAcknowledged(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(t.Context(), current))
	current = seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	fastlet.runtimes[string(current.UID)] = "failed"

	// Model a Controller crash after reading Failed but before writing status:
	// the retained Fastlet record is still returned to the replacement process.
	observed, err := reconciler.Orchestrator.ObserveRuntime(t.Context(), current)
	require.NoError(t, err)
	require.Equal(t, fastletapi.RuntimeStateFailed, observed.Runtime.State)
	require.Equal(t, apiv1alpha2.RuntimeReady, getControllerSandbox(t, reconciler, sandbox.Name).Status.Runtime.State)

	restarted := &SandboxReconciler{Client: reconciler.Client, Scheme: reconciler.Scheme, Orchestrator: reconciler.Orchestrator}
	_, err = restarted.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, restarted, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
	fastlet.mu.Lock()
	require.Equal(t, 0, fastlet.ensureCall)
	require.Equal(t, 0, fastlet.deleteCall, "Fastlet record must survive until Failed status is durable")
	fastlet.mu.Unlock()

	// Model another crash after the CR write but before acknowledgement. The
	// next process deletes only the retained record and never Ensures G7 again.
	restarted = &SandboxReconciler{Client: reconciler.Client, Scheme: reconciler.Scheme, Orchestrator: reconciler.Orchestrator}
	_, err = restarted.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Equal(t, 0, fastlet.ensureCall)
	require.Equal(t, 1, fastlet.deleteCall)
	_, retained := fastlet.runtimes[string(current.UID)]
	fastlet.mu.Unlock()
	require.False(t, retained)

	_, err = restarted.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Equal(t, 0, fastlet.ensureCall, "NotFound after acknowledgement must not recreate the failed identity")
	fastlet.mu.Unlock()
}

func TestTerminalRuntimeFailureDoesNotCrossAssignmentFence(t *testing.T) {
	reconciler, _, _, sandbox := newControllerHarness(t)
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	old, err := assignment.AssignmentFromAnnotation(current)
	require.NoError(t, err)
	require.NotNil(t, old)
	observed := controllerObservation(string(current.UID), "failed")
	setControllerObservationIdentity(observed, fastletapi.SandboxIdentity{
		SandboxUID: string(current.UID), InstanceGeneration: old.InstanceGeneration,
		RuntimeInstanceID: old.RuntimeInstanceID, AssignmentAttempt: old.Attempt, RouteGeneration: old.RouteGeneration,
	})

	next := *old
	next.InstanceGeneration++
	next.Attempt++
	next.RouteGeneration++
	next.RuntimeInstanceID = "runtime-g8"
	require.NoError(t, assignment.SetAssignmentAnnotation(current, next))
	require.NoError(t, reconciler.Update(t.Context(), current))

	persisted, _, err := reconciler.persistTerminalRuntimeFailure(t.Context(), current, observed)
	require.NoError(t, err)
	require.False(t, persisted)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
}

func TestTerminalRuntimeFailureFencedAgainstConcurrentPauseCheckpoint(t *testing.T) {
	reconciler, _, _, sandbox := newControllerHarness(t)
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	ensureSnapshot := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	assign, err := assignment.AssignmentFromAnnotation(ensureSnapshot)
	require.NoError(t, err)
	require.NotNil(t, assign)

	observed := controllerObservation(string(ensureSnapshot.UID), "failed")
	setControllerObservationIdentity(observed, fastletapi.SandboxIdentity{
		SandboxUID: string(ensureSnapshot.UID), InstanceGeneration: assign.InstanceGeneration,
		RuntimeInstanceID: assign.RuntimeInstanceID, AssignmentAttempt: assign.Attempt, RouteGeneration: assign.RouteGeneration,
	})

	// Concurrently, FastPath Pause commits a newly captured Publishing checkpoint
	// on the same source assignment before runtime release.
	live := getControllerSandbox(t, reconciler, sandbox.Name)
	live.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, reconciler.Update(t.Context(), live))
	live = getControllerSandbox(t, reconciler, sandbox.Name)
	now := metav1.Now()
	live.Status.Runtime.State = apiv1alpha2.RuntimePublishing
	live.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
		CheckpointID:   "ckpt-concurrent-pause",
		ManifestRef:    "oci://r.example/ns/ckpt@sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		ArtifactDigest: "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		PausedAt:       &now,
		FastletName:    "fastlet-a",
		FastletPodUID:  "pod-a",
		PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
	}
	require.NoError(t, reconciler.Status().Update(t.Context(), live))

	persisted, prevPub, err := reconciler.persistTerminalRuntimeFailure(t.Context(), ensureSnapshot, observed)
	require.NoError(t, err)
	require.False(t, persisted, "stale ensure pass must not overwrite concurrently committed pause checkpoint")
	require.Nil(t, prevPub, "must not return newly committed pause checkpoint for upload cancellation")

	after := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePublishing, after.Status.Runtime.State)
	require.NotNil(t, after.Status.Runtime.Checkpoint)
	require.Equal(t, "ckpt-concurrent-pause", after.Status.Runtime.Checkpoint.CheckpointID)
}

func TestPodLostPolicyManualAndAutoRecreate(t *testing.T) {
	for _, testCase := range []struct {
		name   string
		policy apiv1alpha2.FailurePolicy
		auto   bool
	}{
		{name: "manual", policy: apiv1alpha2.FailurePolicyManual},
		{name: "auto", policy: apiv1alpha2.FailurePolicyAutoRecreate, auto: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			reconciler, registry, _, sandbox := newControllerHarness(t)
			now := time.Date(2026, 7, 29, 0, 0, 0, 0, time.UTC)
			reconciler.Now = func() time.Time { return now }
			placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
			current := getControllerSandbox(t, reconciler, sandbox.Name)
			current.Spec.FailurePolicy = testCase.policy
			current.Spec.RecoveryTimeoutSeconds = 1
			require.NoError(t, reconciler.Update(context.Background(), current))
			current = getControllerSandbox(t, reconciler, sandbox.Name)
			current = seedReadyControllerAssignment(t, reconciler, current, placementStatus)
			var fastletPod corev1.Pod
			require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &fastletPod))
			require.NoError(t, reconciler.Delete(context.Background(), &fastletPod))
			registry.fastlets = map[placement.FastletID]placement.FastletInfo{}
			registry.candidates = nil
			reconcileTwice(t, reconciler, sandbox.Name)
			current = getControllerSandbox(t, reconciler, sandbox.Name)
			require.NotNil(t, current.Status.Placement.Recovery)
			require.True(t, current.Status.Placement.Recovery.Deadline.Time.Equal(now.Add(time.Second)))
			now = now.Add(2 * time.Second)
			reconcileTwice(t, reconciler, sandbox.Name)
			current = getControllerSandbox(t, reconciler, sandbox.Name)
			if testCase.auto {
				require.Empty(t, current.Status.Placement.FastletName)
				require.Equal(t, int64(2), current.Status.Runtime.Generation)
			} else {
				require.NotEmpty(t, current.Status.Placement.FastletName)
				require.Equal(t, apiv1alpha2.RuntimeUnavailable, current.Status.Runtime.State)
				require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, orchestration.ReasonFastletPodLost))
			}
		})
	}
}

func TestRegistryMissDoesNotMeanFastletPodLost(t *testing.T) {
	reconciler, registry, _, sandbox := newControllerHarness(t)
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.FailurePolicy = apiv1alpha2.FailurePolicyAutoRecreate
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current = seedReadyControllerAssignment(t, reconciler, current, placementStatus)
	registry.fastlets = map[placement.FastletID]placement.FastletInfo{}

	reconcileTwice(t, reconciler, sandbox.Name)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.NotEmpty(t, current.Status.Placement.FastletName)
	require.Equal(t, int64(1), current.Status.Runtime.Generation)
	require.Equal(t, apiv1alpha2.RuntimeUnavailable, current.Status.Runtime.State)
	require.False(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, orchestration.ReasonFastletPodLost))
}

func TestReplacementPodWithSameNameCannotClaimOldAssignment(t *testing.T) {
	reconciler, registry, _, sandbox := newControllerHarness(t)
	now := time.Date(2026, 7, 29, 0, 0, 0, 0, time.UTC)
	reconciler.Now = func() time.Time { return now }
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.FailurePolicy = apiv1alpha2.FailurePolicyAutoRecreate
	current.Spec.RecoveryTimeoutSeconds = 1
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current = seedReadyControllerAssignment(t, reconciler, current, placementStatus)
	var oldPod corev1.Pod
	require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &oldPod))
	require.NoError(t, reconciler.Delete(context.Background(), &oldPod))
	replacement := oldPod.DeepCopy()
	replacement.ResourceVersion = ""
	replacement.UID = types.UID("pod-b")
	require.NoError(t, reconciler.Create(context.Background(), replacement))
	registry.fastlets = map[placement.FastletID]placement.FastletInfo{}
	registry.candidates = nil

	reconcileTwice(t, reconciler, sandbox.Name)
	now = now.Add(2 * time.Second)
	reconcileTwice(t, reconciler, sandbox.Name)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Empty(t, current.Status.Placement.FastletName)
	require.Equal(t, int64(2), current.Status.Runtime.Generation)
	require.Equal(t, int64(1), current.Status.Placement.Attempt)
}

func TestDeletionFinalizerWaitsForV2RuntimeDeletion(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current = seedReadyControllerAssignment(t, reconciler, current, placementStatus)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	fastlet.runtimes[string(current.UID)] = "running"
	require.NoError(t, reconciler.Delete(context.Background(), current))

	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.deleteCall)
	fastlet.mu.Unlock()
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	var deleted apiv1alpha2.Sandbox
	err = reconciler.Get(context.Background(), client.ObjectKeyFromObject(current), &deleted)
	require.True(t, apierrors.IsNotFound(err))
}

func TestResetDeletesOldRuntimeThenAdvancesGeneration(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	resetAt := metav1.NewTime(time.Date(2026, 11, 4, 12, 57, 50, 536117123, time.UTC))
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.ResetRevision = &resetAt
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current = seedReadyControllerAssignment(t, reconciler, current, placementStatus)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	fastlet.runtimes[string(current.UID)] = "running"

	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Empty(t, current.Status.Placement.FastletName)
	require.Equal(t, int64(2), current.Status.Runtime.Generation)
	require.NotNil(t, current.Status.Runtime.AcceptedResetRevision)
	require.True(t, resetAt.Time.Equal(current.Status.Runtime.AcceptedResetRevision.Time))
	for range 3 {
		_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
	}
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.Equal(t, int64(2), current.Status.Runtime.Generation)
	require.False(t, resetPending(current))
	require.Equal(t, 1, fastlet.deleteCall)
	require.Equal(t, 1, fastlet.ensureCall)
}

func TestStalePendingResetKeepsReplacementRuntime(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := t.Context()
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.ResetRevision = &metav1.Time{Time: time.Now().UTC()}
	require.NoError(t, reconciler.Update(ctx, current))
	stale := seedReadyControllerAssignment(t, reconciler, current, apiv1alpha2.PlacementStatus{
		FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1,
	})
	fastlet.runtimes[string(current.UID)] = "running"

	reconcileTwice(t, reconciler, sandbox.Name)
	ready := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, ready.Status.Runtime.State)
	require.False(t, resetPending(ready))
	require.Equal(t, 1, fastlet.deleteCall)

	// The informer still reports the pending reset after its replacement is running.
	require.True(t, resetPending(stale))
	_, err := reconciler.reconcileReset(ctx, reconciler.Orchestrator, stale)
	require.NoError(t, err)
	require.Equal(t, 1, fastlet.deleteCall)
	after := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, ready.Annotations[assignment.AnnotationAssignment], after.Annotations[assignment.AnnotationAssignment])
	require.Equal(t, ready.Status.Runtime, after.Status.Runtime)
}

func TestWithdrawnResetIsNotAccepted(t *testing.T) {
	reconciler, _, _, sandbox := newControllerHarness(t)
	stale := getControllerSandbox(t, reconciler, sandbox.Name)
	revision := metav1.Now()
	stale.Spec.ResetRevision = &revision
	// The reset was removed from the live spec before the status write.
	committed, err := reconciler.commitResetStatus(t.Context(), reconciler.Client, stale)
	require.NoError(t, err)
	require.False(t, committed)
	require.Nil(t, getControllerSandbox(t, reconciler, sandbox.Name).Status.Runtime.AcceptedResetRevision)
}

func TestFractionalResetAcknowledgementConvergesAfterJSONRoundTrip(t *testing.T) {
	for _, token := range []string{"2026-11-04T12:57:50.536117Z", "2026-11-04T12:57:50.536117123Z"} {
		t.Run(token, func(t *testing.T) {
			reconciler, _, _, sandbox := newControllerHarness(t)
			sandbox = getControllerSandbox(t, reconciler, sandbox.Name)
			// Raw CRD patches retain fractional seconds independently of the
			// typed status update. Keep that desired spec across the round trip.
			require.NoError(t, json.Unmarshal([]byte(`{"resetRevision":"`+token+`"}`), &sandbox.Spec))
			require.True(t, resetPending(sandbox))
			require.NoError(t, reconciler.Update(t.Context(), sandbox))
			_, err := reconciler.reconcileReset(context.Background(), reconciler.Orchestrator, sandbox)
			require.NoError(t, err)
			accepted := getControllerSandbox(t, reconciler, sandbox.Name)
			wireStatus, err := json.Marshal(accepted.Status)
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(wireStatus, &sandbox.Status))
			require.False(t, resetPending(sandbox), "acknowledged raw API reset must stop being pending")

			// A distinct revision in the same second still requests another reset.
			sandbox.Spec.ResetRevision = &metav1.Time{Time: sandbox.Spec.ResetRevision.Add(time.Nanosecond)}
			require.True(t, resetPending(sandbox))
		})
	}
}

func TestExpiredSandboxRecoversWhenExpireTimeIsExtended(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	now := time.Date(2026, 8, 29, 12, 0, 0, 0, time.UTC)
	reconciler.Now = func() time.Time { return now }
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	expiredAt := metav1.NewTime(now.Add(-time.Minute))
	current.Spec.ExpireTime = &expiredAt
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	fastlet.runtimes[string(current.UID)] = "running"

	// First pass requests deletion; the second observes the runtime gone and
	// commits the stopped state with the next instance generation.
	reconcileTwice(t, reconciler, sandbox.Name)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Empty(t, current.Status.Placement.FastletName)
	require.Equal(t, apiv1alpha2.RuntimeStopped, current.Status.Runtime.State)
	require.Equal(t, int64(2), current.Status.Runtime.Generation)

	extended := metav1.NewTime(now.Add(time.Hour))
	current.Spec.ExpireTime = &extended
	require.NoError(t, reconciler.Update(context.Background(), current))
	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.Equal(t, int64(2), current.Status.Runtime.Generation)
	require.NotEmpty(t, current.Status.Placement.FastletName)
}

func TestExpiredSandboxRecoversWithNewerResetRevision(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	now := time.Date(2026, 8, 29, 12, 0, 0, 0, time.UTC)
	reconciler.Now = func() time.Time { return now }
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	expiredAt := metav1.NewTime(now.Add(-time.Minute))
	current.Spec.ExpireTime = &expiredAt
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	fastlet.runtimes[string(current.UID)] = "running"
	reconcileTwice(t, reconciler, sandbox.Name)

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	resetAt := metav1.NewTime(now.Add(time.Minute))
	current.Spec.ResetRevision = &resetAt
	require.NoError(t, reconciler.Update(context.Background(), current))
	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.NotNil(t, current.Status.Runtime.AcceptedResetRevision)
	require.Equal(t, resetAt.Unix(), current.Status.Runtime.AcceptedResetRevision.Unix())
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.Equal(t, int64(2), current.Status.Runtime.Generation)
}

func TestReadyConditionReasonIsNeverUsedAsControllerState(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	fastlet.runtimes[string(current.UID)] = "running"
	condition := metav1.Condition{
		Type: apiv1alpha2.SandboxConditionReady, Status: metav1.ConditionFalse,
		Reason: orchestration.ReasonExpired, Message: "stale external diagnostic", LastTransitionTime: metav1.Now(),
	}
	current.Status.Conditions = []metav1.Condition{condition}
	require.NoError(t, reconciler.Status().Update(context.Background(), current))

	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.NotEmpty(t, current.Status.Placement.FastletName)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
}

func newControllerHarness(t *testing.T) (*SandboxReconciler, *controllerRegistry, *controllerFastlet, *apiv1alpha2.Sandbox) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default"},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeContainer, Capacity: apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1},
			MaxSandboxesPerPod: 8,
			SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
				resource.MustParse("1"), resource.MustParse("512Mi"), 256,
			),
			FastletTemplate: corev1.PodTemplateSpec{},
		},
	}
	sandbox := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sandbox-a", Namespace: "default", UID: types.UID("sandbox-uid-a")},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a"},
	}
	fastletPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "fastlet-a", Namespace: "default", UID: types.UID("pod-a"), Labels: map[string]string{"app": "sandbox-fastlet"},
	}}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(pool, sandbox, fastletPod).Build()
	candidate := placement.FastletInfo{
		ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-a", PodIP: "10.0.0.1", NodeName: "node-a",
		RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "container-runtime-profile-v1",
		ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1", InfraReady: true,
	}
	registry := &controllerRegistry{
		candidates: []placement.FastletInfo{candidate},
		fastlets:   map[placement.FastletID]placement.FastletInfo{"fastlet-a": candidate},
	}
	fastlet := &controllerFastlet{runtimes: make(map[string]string)}
	orchestrator := &orchestration.Orchestrator{Client: k8sClient, Registry: registry, FastletClient: fastlet}
	reconciler := &SandboxReconciler{Client: k8sClient, Scheme: scheme, Orchestrator: orchestrator}
	return reconciler, registry, fastlet, sandbox
}

func readyControllerStatus(placementStatus apiv1alpha2.PlacementStatus) apiv1alpha2.SandboxStatus {
	return apiv1alpha2.SandboxStatus{
		Placement: placementStatus,
		Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeReady, Generation: 1},
		DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneReady, RouteGeneration: 1},
	}
}

func seedReadyControllerAssignment(t *testing.T, reconciler *SandboxReconciler, current *apiv1alpha2.Sandbox, placementStatus apiv1alpha2.PlacementStatus) *apiv1alpha2.Sandbox {
	t.Helper()
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: current.Namespace, Name: current.Spec.PoolRef}, &pool))
	envelope := assignment.AssignmentEnvelope{
		Version:     assignment.AssignmentEnvelopeVersion,
		FastletName: placementStatus.FastletName, FastletPodUID: string(placementStatus.FastletPodUID), NodeName: "node-a",
		Attempt: placementStatus.Attempt, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "runtime-a",
		RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
	}
	require.NoError(t, assignment.SetAssignmentAnnotation(current, envelope))
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = getControllerSandbox(t, reconciler, current.Name)
	current.Status = readyControllerStatus(placementStatus)
	require.NoError(t, reconciler.Status().Update(context.Background(), current))
	return getControllerSandbox(t, reconciler, current.Name)
}

func reconcileTwice(t *testing.T, reconciler *SandboxReconciler, name string) {
	t.Helper()
	_, err := reconciler.Reconcile(context.Background(), requestFor(name))
	require.NoError(t, err)
	_, err = reconciler.Reconcile(context.Background(), requestFor(name))
	require.NoError(t, err)
}

func TestPauseCheckpointIDIsStableAndEpochScoped(t *testing.T) {
	sandbox := &apiv1alpha2.Sandbox{ObjectMeta: metav1.ObjectMeta{UID: types.UID("uid-1"), Generation: 3}}
	first := pauseCheckpointID(sandbox)
	require.Equal(t, first, pauseCheckpointID(sandbox), "the same attempt replays the same task id")

	sandbox.Status.Runtime.PauseAttempt = 2
	second := pauseCheckpointID(sandbox)
	require.NotEqual(t, first, second, "a new attempt must never reuse a retired task id")
	sandbox.Generation = 4
	require.NotEqual(t, second, pauseCheckpointID(sandbox), "a new spec generation gets a new task id")
}

func TestPauseReleasesRuntimeAndRecordsCheckpoint(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	fastlet.runtimes[string(current.UID)] = "running"
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, reconciler.Update(context.Background(), current))

	// Trigger (Pausing) -> observe Succeeded and persist the checkpoint ->
	// release the runtime -> mark Paused and drop the assignment.
	for i := 0; i < 4; i++ {
		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
	}
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.SandboxStatePaused, current.Spec.State)
	require.Equal(t, apiv1alpha2.RuntimePaused, current.Status.Runtime.State)
	require.NotNil(t, current.Status.Runtime.Checkpoint)
	require.Equal(t, "deadbeef", current.Status.Runtime.Checkpoint.ArtifactDigest)
	require.NotEmpty(t, current.Status.Runtime.Checkpoint.CheckpointID)
	require.Empty(t, current.Status.Placement.FastletName, "a paused Sandbox occupies no Fastlet placement")
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionTrue, "CheckpointPublished"))
	fastlet.mu.Lock()
	require.GreaterOrEqual(t, fastlet.deleteCall, 1, "the runtime is released after the checkpoint is durable")
	require.GreaterOrEqual(t, fastlet.snapshotDeleteCall, 1, "the node-local checkpoint task record is cleaned up")
	fastlet.mu.Unlock()
}

func TestResumeFromCheckpointCarriesRestoreAndClearsIt(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status = apiv1alpha2.SandboxStatus{
		Runtime: apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePaused, Generation: 1, PauseAttempt: 1,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID: "ckpt-1", ManifestRef: "s3://bucket/publish/abc/manifest.json", ArtifactDigest: "deadbeef",
			},
		},
		DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneUnavailable, RouteGeneration: 1},
	}
	require.NoError(t, reconciler.Status().Update(context.Background(), current))

	reconcileTwice(t, reconciler, sandbox.Name)
	fastlet.mu.Lock()
	request := fastlet.lastCreateRequest
	fastlet.mu.Unlock()
	require.NotNil(t, request)
	require.NotNil(t, request.Sandbox.Restore, "a resume must restore from the checkpoint instead of booting the image")
	require.Equal(t, "deadbeef", request.Sandbox.Restore.ArtifactDigest)
	require.Equal(t, "s3://bucket/publish/abc/manifest.json", request.Sandbox.Restore.ManifestRef)

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.Nil(t, current.Status.Runtime.Checkpoint, "a completed resume consumes the one-shot checkpoint")
	require.Zero(t, current.Status.Runtime.PauseAttempt)
	require.NotEmpty(t, current.Status.Placement.FastletName)
	require.False(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionTrue, "CheckpointPublished"))
}

func requestFor(name string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: name}}
}

func getControllerSandbox(t *testing.T, reconciler *SandboxReconciler, name string) *apiv1alpha2.Sandbox {
	t.Helper()
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: name}, &sandbox))
	return &sandbox
}

func TestResumePrefersCheckpointFastlet(t *testing.T) {
	reconciler, registry, _, sandbox := newControllerHarness(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	second := placement.FastletInfo{
		ID: "fastlet-b", PodName: "fastlet-b", PodUID: "pod-b", PodIP: "10.0.0.2", NodeName: "node-b",
		RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "container-runtime-profile-v1",
		ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1", InfraReady: true,
	}
	registry.candidates = append(registry.candidates, second)
	registry.fastlets[second.ID] = second

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status = apiv1alpha2.SandboxStatus{
		Runtime: apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePaused, Generation: 1, PauseAttempt: 1,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID: "ckpt-1", ManifestRef: "s3://bucket/publish/abc/manifest.json", ArtifactDigest: "deadbeef",
				FastletName: "fastlet-b", FastletPodUID: "pod-b",
			},
		},
		DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneUnavailable, RouteGeneration: 1},
	}
	require.NoError(t, reconciler.Status().Update(context.Background(), current))

	reconcileTwice(t, reconciler, sandbox.Name)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, "fastlet-b", current.Status.Placement.FastletName,
		"resume must prefer the Fastlet that captured the checkpoint")
	require.Equal(t, types.UID("pod-b"), current.Status.Placement.FastletPodUID)
}

func TestResumePublishingCheckpointRequiredAffinitySurfacesRejectionAndSucceeds(t *testing.T) {
	reconciler, registry, fastlet, sandbox := newControllerHarness(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	require.NoError(t, reconciler.Update(context.Background(), current))

	// Empty FastletName on a Publishing checkpoint fails closed consistently.
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status = apiv1alpha2.SandboxStatus{
		Runtime: apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePublishing, Generation: 1, PauseAttempt: 1,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID: "ckpt-pub", ManifestRef: "oci://r.example/ns/ckpt@sha256:abc", ArtifactDigest: "abc",
				PublishState: apiv1alpha2.CheckpointPublishStatePublishing,
			},
		},
		DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneUnavailable, RouteGeneration: 1},
	}
	require.NoError(t, reconciler.Status().Update(context.Background(), current))
	affinity, isResume := resumePlacementAffinity(current)
	require.True(t, isResume)
	require.Equal(t, placement.AffinityRequired, affinity.Mode)

	// Alive Pod missing from placement registry (e.g. awaiting first heartbeat)
	// surfaces retryable AffinityFastletGone without marking CheckpointPublishLost.
	require.NoError(t, reconciler.Create(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-b", Namespace: "default", UID: "pod-b"},
	}))
	current.Status.Runtime.Checkpoint.FastletName = "fastlet-b"
	current.Status.Runtime.Checkpoint.FastletPodUID = "pod-b"
	require.NoError(t, reconciler.Status().Update(context.Background(), current))
	res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, PauseRetryInterval, res.RequeueAfter)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeResuming, current.Status.Runtime.State)
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, string(placement.AffinityFastletGone)))
	require.Empty(t, current.Status.Placement.FastletName, "must never drift to fastlet-a")

	// Once fastlet-b appears, resume binds strictly to fastlet-b with LocalOnly=true.
	second := placement.FastletInfo{
		ID: "fastlet-b", PodName: "fastlet-b", PodUID: "pod-b", PodIP: "10.0.0.2", NodeName: "node-b",
		RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "container-runtime-profile-v1",
		ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1", InfraReady: true,
	}
	registry.candidates = append(registry.candidates, second)
	registry.fastlets[second.ID] = second

	reconcileTwice(t, reconciler, sandbox.Name)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.Equal(t, "fastlet-b", current.Status.Placement.FastletName)
	require.Equal(t, types.UID("pod-b"), current.Status.Placement.FastletPodUID)
	fastlet.mu.Lock()
	require.NotNil(t, fastlet.lastCreateRequest)
	require.True(t, fastlet.lastCreateRequest.Sandbox.LocalOnly)
	fastlet.mu.Unlock()
}

func TestReconcileRecoversFromMismatchedRequiredAffinityAssignment(t *testing.T) {
	reconciler, registry, fastlet, sandbox := newControllerHarness(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	pinned := placement.FastletInfo{
		ID: "fastlet-b", PodName: "fastlet-b", PodUID: "pod-b", PodIP: "10.0.0.2", NodeName: "node-b",
		RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "container-runtime-profile-v1",
		ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1", InfraReady: true,
	}
	registry.candidates = append(registry.candidates, pinned)
	registry.fastlets[pinned.ID] = pinned

	// Seed a Sandbox whose durable assignment points to fastlet-a while
	// AnnotationPlacementAffinity pins fastlet-b (with no runtime on fastlet-a).
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, assignment.SetPlacementAffinityAnnotation(current, assignment.PlacementAffinity{
		Mode:          assignment.PlacementAffinityModeRequired,
		FastletName:   "fastlet-b",
		FastletPodUID: "pod-b",
	}))
	wrongEnvelope, err := orchestration.AssignmentForCandidate(registry.candidates[0], 1, 1, 1, "runtime-wrong")
	require.NoError(t, err)
	require.NoError(t, assignment.SetAssignmentAnnotation(current, wrongEnvelope))
	require.NoError(t, reconciler.Update(context.Background(), current))

	// First reconcile detects the mismatch, CASes back to fastlet-b, and requeues immediately.
	res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.True(t, res.Requeue)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	envelope, err := assignment.AssignmentFromAnnotation(current)
	require.NoError(t, err)
	require.Equal(t, "fastlet-b", envelope.FastletName)

	// Next reconcile projects fastlet-b and brings the runtime Ready with LocalOnly=true.
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.Equal(t, "fastlet-b", current.Status.Placement.FastletName)
	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.ensureCall)
	require.True(t, fastlet.lastCreateRequest.Sandbox.LocalOnly)
	fastlet.mu.Unlock()
}

func TestActiveFastPathCreateProjectsStatusAndDefersRuntimeUntilRelease(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	release := reconciler.Orchestrator.BeginFastPathCreate(client.ObjectKeyFromObject(sandbox))
	defer release()
	reconcileTwice(t, reconciler, sandbox.Name)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	envelope, err := assignment.EffectiveAssignment(current)
	require.NoError(t, err)
	require.NotNil(t, envelope, "status must still converge for Fast-Path CAS")
	fastlet.mu.Lock()
	require.Equal(t, 0, fastlet.ensureCall)
	fastlet.mu.Unlock()
	release()
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.ensureCall)
	fastlet.mu.Unlock()
}

func TestActiveFastPathCreateProjectsAssignmentAfterPreviousPodLoss(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		name := "deleted"
		if replaced {
			name = "replaced"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			reconciler, registry, fastlet, sandbox := newControllerHarness(t)
			key := client.ObjectKeyFromObject(sandbox)
			release := reconciler.Orchestrator.BeginFastPathCreate(key)
			defer release()
			reconcileTwice(t, reconciler, sandbox.Name)
			current := getControllerSandbox(t, reconciler, sandbox.Name)
			previous, err := assignment.EffectiveAssignment(current)
			require.NoError(t, err)
			require.NotNil(t, previous)

			candidate := registry.candidates[0]
			candidate.ID, candidate.PodName, candidate.PodUID, candidate.PodIP = "fastlet-b", "fastlet-b", "pod-b", "10.0.0.2"
			registry.fastlets[candidate.ID] = candidate
			next, err := orchestration.AssignmentForCandidate(candidate, previous.Attempt+1, previous.InstanceGeneration, previous.RouteGeneration+1, "runtime-b")
			require.NoError(t, err)
			_, err = assignment.CASAssignmentAnnotation(ctx, reconciler.Client, key, *previous, next)
			require.NoError(t, err)

			var pod corev1.Pod
			require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Namespace: sandbox.Namespace, Name: previous.FastletName}, &pod))
			require.NoError(t, reconciler.Delete(ctx, &pod))
			if replaced {
				replacement := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
					Namespace: sandbox.Namespace, Name: previous.FastletName, UID: "replacement-pod",
				}}
				require.NoError(t, reconciler.Create(ctx, replacement))
			}
			target := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Namespace: sandbox.Namespace, Name: candidate.PodName, UID: types.UID(candidate.PodUID),
			}}
			require.NoError(t, reconciler.Create(ctx, target))

			result, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
			require.NoError(t, err)
			require.Equal(t, ObservationPollInterval, result.RequeueAfter)
			current = getControllerSandbox(t, reconciler, sandbox.Name)
			projected, err := assignment.EffectiveAssignment(current)
			require.NoError(t, err, "previous Pod loss must not block the active create's assignment projection")
			require.Equal(t, &next, projected)
			require.Nil(t, current.Status.Placement.Recovery)
			fastlet.mu.Lock()
			require.Equal(t, 0, fastlet.ensureCall)
			fastlet.mu.Unlock()

			release()
			_, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
			require.NoError(t, err)
			current = getControllerSandbox(t, reconciler, sandbox.Name)
			require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
			require.Equal(t, candidate.PodName, current.Status.Placement.FastletName)
			require.Nil(t, current.Status.Placement.Recovery)
			fastlet.mu.Lock()
			require.Equal(t, 1, fastlet.ensureCall)
			fastlet.mu.Unlock()
		})
	}
}

func TestDeletionUsesAssignmentWhenStatusIsEmptyOrStale(t *testing.T) {
	for _, state := range []string{"empty", "stale"} {
		t.Run(state, func(t *testing.T) {
			reconciler, _, fastlet, sandbox := newControllerHarness(t)
			current := getControllerSandbox(t, reconciler, sandbox.Name)
			current.Finalizers = []string{FinalizerName}
			require.NoError(t, reconciler.Update(context.Background(), current))
			current = seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1})
			if state == "empty" {
				current.Status = apiv1alpha2.SandboxStatus{}
			} else {
				current.Status.Placement.Attempt = 5
			}
			require.NoError(t, reconciler.Status().Update(context.Background(), current))
			fastlet.runtimes[string(current.UID)] = "running"
			require.NoError(t, reconciler.Delete(context.Background(), current))
			_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
			require.NoError(t, err)
			require.Equal(t, 1, fastlet.deleteCall)
			require.Empty(t, fastlet.runtimes)
		})
	}
}

func TestDeletionKeepsFinalizerWhileLiveFastletIsUnavailable(t *testing.T) {
	reconciler, registry, fastlet, sandbox := newControllerHarness(t)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1})
	fastlet.runtimes[string(current.UID)] = "running"
	candidate := registry.fastlets["fastlet-a"]
	delete(registry.fastlets, "fastlet-a")
	require.NoError(t, reconciler.Delete(context.Background(), current))
	result, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, DeletionPollInterval, result.RequeueAfter)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Contains(t, current.Finalizers, FinalizerName)
	require.Equal(t, 0, fastlet.deleteCall)
	registry.fastlets["fastlet-a"] = candidate
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Empty(t, fastlet.runtimes)
}

func TestDeletionDoesNotDropFinalizerOnUnknownInspectOutcome(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1})
	fastlet.inspectErr = errors.New("response lost")
	require.NoError(t, reconciler.Delete(context.Background(), current))
	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.Error(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Contains(t, current.Finalizers, FinalizerName)
	require.Equal(t, 1, fastlet.deleteCall, "Delete must fence a delayed Create before inspecting absence")
	fastlet.inspectErr = nil
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
}

func TestDeletionRetriesFailedDeleteWithoutReleasingFinalizer(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(context.Background(), current))
	current = seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1})
	fastlet.runtimes[string(current.UID)] = "running"
	fastlet.deleteErr = errors.New("runtime cleanup failed")
	require.NoError(t, reconciler.Delete(context.Background(), current))
	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.Error(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Contains(t, current.Finalizers, FinalizerName)
	require.NotEmpty(t, fastlet.runtimes)
	fastlet.deleteErr = nil
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Empty(t, fastlet.runtimes)
}

func (*controllerRegistry) ApplyHeartbeat(placement.FastletID, string, *fastletapi.HeartbeatResponse, time.Time) error {
	return nil
}
func (*controllerFastlet) Heartbeat(context.Context, string, *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
	return &fastletapi.HeartbeatResponse{}, nil
}

func TestSandboxReconcilerReleasesPlacementAffinityAfterSnapshotSucceeded(t *testing.T) {
	reconciler, registry, _, sandbox := newControllerHarness(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))

	manifestRef := "oci://registry.example/ns/templates@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-pub", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{Mode: apiv1alpha2.SandboxSnapshotModeFull},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
		},
	}
	require.NoError(t, reconciler.Create(context.Background(), snap))

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.Image = manifestRef
	current.Spec.FailurePolicy = apiv1alpha2.FailurePolicyAutoRecreate
	current.Spec.RecoveryTimeoutSeconds = 1
	require.NoError(t, assignment.SetPlacementAffinityAnnotation(current, assignment.PlacementAffinity{
		Mode:               assignment.PlacementAffinityModeRequired,
		FastletName:        "fastlet-a",
		FastletPodUID:      "pod-a",
		SourceSnapshotName: "snap-pub",
		SourceManifestRef:  manifestRef,
	}))
	require.NoError(t, reconciler.Update(context.Background(), current))

	// While snapshot is still Publishing, affinity annotation stays pinned.
	reconcileTwice(t, reconciler, sandbox.Name)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.NotEmpty(t, current.Annotations[assignment.AnnotationPlacementAffinity])

	// Once source snapshot transitions to Succeeded, reconcile clears AnnotationPlacementAffinity.
	snap.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseSucceeded
	require.NoError(t, reconciler.Update(context.Background(), snap))

	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Empty(t, current.Annotations[assignment.AnnotationPlacementAffinity], "bootstrap affinity must be released after source snapshot succeeds")

	// After producing Pod fastlet-a is lost under AutoRecreate, Sandbox freely schedules onto fastlet-b.
	second := placement.FastletInfo{
		ID: "fastlet-b", PodName: "fastlet-b", PodUID: "pod-b", PodIP: "10.0.0.2", NodeName: "node-b",
		RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "container-runtime-profile-v1",
		ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1", InfraReady: true,
	}
	registry.candidates = []placement.FastletInfo{second}
	registry.fastlets = map[placement.FastletID]placement.FastletInfo{second.ID: second}
	require.NoError(t, reconciler.Create(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-b", Namespace: "default", UID: "pod-b"},
	}))
	var oldPod corev1.Pod
	require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &oldPod))
	require.NoError(t, reconciler.Delete(context.Background(), &oldPod))

	now := time.Now()
	reconciler.Now = func() time.Time { return now }
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	now = now.Add(2 * time.Second)
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	reconcileTwice(t, reconciler, sandbox.Name)

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, "fastlet-b", current.Status.Placement.FastletName)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
}

func TestMapSnapshotToSandboxesEnqueuesPinnedSandboxesOnSucceeded(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))

	manifestRef := "oci://registry.example/ns/templates@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	pinnedA := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-pinned-a", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
	}
	require.NoError(t, assignment.SetPlacementAffinityAnnotation(pinnedA, assignment.PlacementAffinity{
		Mode:               assignment.PlacementAffinityModeRequired,
		FastletName:        "fastlet-a",
		FastletPodUID:      "pod-a",
		SourceSnapshotName: "snap-1",
		SourceManifestRef:  manifestRef,
	}))
	// Legacy annotation without explicit sourceManifestRef falls back to spec.image.
	pinnedLegacy := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-pinned-legacy", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
	}
	require.NoError(t, assignment.SetPlacementAffinityAnnotation(pinnedLegacy, assignment.PlacementAffinity{
		Mode:          assignment.PlacementAffinityModeRequired,
		FastletName:   "fastlet-a",
		FastletPodUID: "pod-a",
	}))
	unpinned := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-unpinned", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
	}
	otherNS := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-other-ns", Namespace: "other"},
		Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
	}
	require.NoError(t, assignment.SetPlacementAffinityAnnotation(otherNS, assignment.PlacementAffinity{
		Mode:              assignment.PlacementAffinityModeRequired,
		FastletName:       "fastlet-a",
		FastletPodUID:     "pod-a",
		SourceManifestRef: manifestRef,
	}))

	k8sClient := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&apiv1alpha2.Sandbox{}, SandboxPlacementAffinityManifestRefIndex, SandboxPlacementAffinityManifestRefIndexValues).
		WithObjects(pinnedA, pinnedLegacy, unpinned, otherNS).
		Build()
	reconciler := &SandboxReconciler{Client: k8sClient, Scheme: scheme}

	// Publishing snapshots do not trigger enqueue.
	publishingSnap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-1", Namespace: "default"},
		Status:     apiv1alpha2.SandboxSnapshotStatus{Phase: apiv1alpha2.SandboxSnapshotPhasePublishing, ManifestRef: manifestRef},
	}
	require.Empty(t, reconciler.mapSnapshotToSandboxes(context.Background(), publishingSnap))

	// Succeeded snapshot immediately enqueues only same-namespace Sandboxes carrying AnnotationPlacementAffinity for that manifestRef.
	succeededSnap := publishingSnap.DeepCopy()
	succeededSnap.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseSucceeded
	reqs := reconciler.mapSnapshotToSandboxes(context.Background(), succeededSnap)
	names := make([]string, 0, len(reqs))
	for _, req := range reqs {
		names = append(names, req.Namespace+"/"+req.Name)
	}
	require.ElementsMatch(t, []string{"default/sbx-pinned-a", "default/sbx-pinned-legacy"}, names)
}

func TestSandboxReconcilerRejectsDeclarativeVolumesFailClosed(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))

	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default"},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime:            apiv1alpha2.RuntimeContainer,
			Capacity:           apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1},
			MaxSandboxesPerPod: 4,
			SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
				resource.MustParse("500m"), resource.MustParse("512Mi"), 128,
			),
		},
	}
	cases := []struct {
		name           string
		volumes        []apiv1alpha2.SandboxVolumeSpec
		expectedReason string
	}{
		{
			name: "invalid_reserved_mount_path",
			volumes: []apiv1alpha2.SandboxVolumeSpec{{
				Name:      "bad",
				ClaimName: "claim-1",
				SizeBytes: apiv1alpha2.MinSandboxVolumeSize,
				Mounts:    []apiv1alpha2.SandboxVolumeMountSpec{{MountPath: "/proc"}},
			}},
			expectedReason: "InvalidVolumes",
		},
		{
			name: "valid_volumes_not_yet_supported",
			volumes: []apiv1alpha2.SandboxVolumeSpec{{
				Name:      "workspace",
				ClaimName: "claim-1",
				SizeBytes: apiv1alpha2.MinSandboxVolumeSize,
				Mounts:    []apiv1alpha2.SandboxVolumeMountSpec{{MountPath: "/mnt/workspace"}},
			}},
			expectedReason: "VolumesUnsupported",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sb := &apiv1alpha2.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "sb-" + tc.name,
					Namespace:  "default",
					UID:        types.UID("uid-" + tc.name),
					Generation: 1,
					Finalizers: []string{FinalizerName},
				},
				Spec: apiv1alpha2.SandboxSpec{
					Image:   "alpine:latest",
					PoolRef: "pool-a",
					Volumes: tc.volumes,
				},
			}
			k8sClient := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&apiv1alpha2.Sandbox{}).
				WithObjects(pool, sb).
				Build()
			candidate := placement.FastletInfo{
				ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-a", PodIP: "10.0.0.1",
				RuntimeName: apiv1alpha2.RuntimeContainer, InfraReady: true,
			}
			registry := &controllerRegistry{
				candidates: []placement.FastletInfo{candidate},
				fastlets:   map[placement.FastletID]placement.FastletInfo{candidate.ID: candidate},
			}
			fastlet := &controllerFastlet{}
			orch := &orchestration.Orchestrator{Client: k8sClient, Registry: registry, FastletClient: fastlet}
			reconciler := &SandboxReconciler{Client: k8sClient, Scheme: scheme, Orchestrator: orch}

			result, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
			require.NoError(t, err)
			require.Equal(t, DefaultRequeueInterval, result.RequeueAfter)

			var updated apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKeyFromObject(sb), &updated))
			require.Empty(t, updated.Status.Placement.FastletName)
			require.Equal(t, apiv1alpha2.RuntimePending, updated.Status.Runtime.State)
			require.True(t, updated.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, tc.expectedReason))
			require.Zero(t, fastlet.ensureCall)
		})
	}
}

func TestSandboxReconcilerObservesFastPathAdmittedVolumeSandbox(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.Volumes = []apiv1alpha2.SandboxVolumeSpec{{
		Name:      "workspace",
		ClaimName: "claim-1",
		SizeBytes: apiv1alpha2.MinSandboxVolumeSize,
		Mounts:    []apiv1alpha2.SandboxVolumeMountSpec{{MountPath: "/mnt/workspace"}},
	}}
	require.NoError(t, reconciler.Update(t.Context(), current))

	// FastPath assigned the Sandbox and returned once the Fastlet accepted the
	// Create, so the controller takes over while the runtime is still starting.
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current = seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	current.Status.Runtime.State = apiv1alpha2.RuntimeCreating
	current.Status.DataPlane.State = apiv1alpha2.DataPlanePending
	require.NoError(t, reconciler.Status().Update(t.Context(), current))
	fastlet.runtimes[string(current.UID)] = "running"

	_, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.False(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, "VolumesUnsupported"),
		"conditions: %+v", current.Status.Conditions)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
}

func TestSandboxReconcilerNotifiesOnFinalizerRemoval(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))

	now := metav1.Now()
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sb-del-hook",
			Namespace:         "default",
			UID:               "uid-del-hook",
			DeletionTimestamp: &now,
			Finalizers:        []string{FinalizerName},
		},
		Spec: apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a"},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(sb).Build()
	orch := &orchestration.Orchestrator{Client: k8sClient, Registry: &controllerRegistry{}, FastletClient: &controllerFastlet{}}

	var releasedNS, releasedName string
	var releasedUID types.UID
	rec := &SandboxReconciler{
		Client:       k8sClient,
		Scheme:       scheme,
		Orchestrator: orch,
		OnSandboxFinalizerRemoved: func(namespace, name string, uid types.UID) {
			releasedNS, releasedName, releasedUID = namespace, name, uid
		},
	}

	_, err := rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.NoError(t, err)
	require.Equal(t, "default", releasedNS)
	require.Equal(t, "sb-del-hook", releasedName)
	require.Equal(t, types.UID("uid-del-hook"), releasedUID)
}

type volumeControllerRegistry struct {
	controllerRegistry
	all []placement.FastletInfo
}

func (r *volumeControllerRegistry) GetAllFastlets() []placement.FastletInfo {
	return append([]placement.FastletInfo(nil), r.all...)
}

type volumeControllerFastlet struct {
	controllerFastlet
	reconcileMu    sync.Mutex
	reconcileCalls []fastletapi.ReconcileVolumeRequest
	reconcileIPs   []string
	reconcileErr   error
}

func (f *volumeControllerFastlet) ReconcileVolume(_ context.Context, ip string, req *fastletapi.ReconcileVolumeRequest) (*fastletapi.ReconcileVolumeResponse, error) {
	f.reconcileMu.Lock()
	defer f.reconcileMu.Unlock()
	f.reconcileIPs = append(f.reconcileIPs, ip)
	f.reconcileCalls = append(f.reconcileCalls, *req)
	if f.reconcileErr != nil {
		return nil, f.reconcileErr
	}
	return &fastletapi.ReconcileVolumeResponse{Reconciled: true}, nil
}

func TestUnassignedDeletingPausedSandboxReconcilesVolumesBeforeFinalizerAndTrackerRelease(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))

	now := metav1.Now()
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sb-paused-vol",
			Namespace:         "tenant-a",
			UID:               "uid-paused-vol",
			DeletionTimestamp: &now,
			Finalizers:        []string{FinalizerName},
		},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "alpine:latest",
			PoolRef: "pool-a",
			State:   apiv1alpha2.SandboxStatePaused,
			Volumes: []apiv1alpha2.SandboxVolumeSpec{
				{Name: "workspace", ClaimName: "claim-alpha"},
			},
		},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State: apiv1alpha2.RuntimePaused,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID: "cp-1",
					FastletName:  "fl-cp",
				},
			},
		},
	}

	var eventsMu sync.Mutex
	var events []string
	recordEvent := func(ev string) {
		eventsMu.Lock()
		events = append(events, ev)
		eventsMu.Unlock()
	}

	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(sb).Build()

	otherPoolFastlet := placement.FastletInfo{
		ID:           placement.NewFastletID("tenant-a", "fl-other-pool"),
		Namespace:    "tenant-a",
		PoolName:     "pool-b",
		PodName:      "fl-other-pool",
		PodIP:        "10.1.0.9",
		PodReady:     true,
		RuntimeReady: true,
		Capabilities: []string{fastletapi.CapabilityVolumeReconcile},
	}
	samePoolCPFastlet := placement.FastletInfo{
		ID:           placement.NewFastletID("tenant-a", "fl-cp"),
		Namespace:    "tenant-a",
		PoolName:     "pool-a",
		PodName:      "fl-cp",
		PodIP:        "10.1.0.2",
		PodReady:     true,
		RuntimeReady: true,
		Capabilities: []string{fastletapi.CapabilityVolumeReconcile},
	}

	reg := &volumeControllerRegistry{
		controllerRegistry: controllerRegistry{
			fastlets: map[placement.FastletID]placement.FastletInfo{
				otherPoolFastlet.ID: otherPoolFastlet,
			},
		},
		all: []placement.FastletInfo{otherPoolFastlet},
	}
	flClient := &volumeControllerFastlet{}
	orch := &orchestration.Orchestrator{Client: k8sClient, Registry: reg, FastletClient: flClient}

	releasingClosed := make(chan struct{})
	var closeOnce sync.Once
	var releasedNS, releasedName string
	var releasedUID types.UID
	rec := &SandboxReconciler{
		Client:       k8sClient,
		Scheme:       scheme,
		Orchestrator: orch,
		OnSandboxFinalizerRemoved: func(namespace, name string, uid types.UID) {
			releasedNS, releasedName, releasedUID = namespace, name, uid
			recordEvent("finalizer-removed")
			closeOnce.Do(func() { close(releasingClosed) })
		},
	}

	// Pass 1: only another pool has a Fastlet -> strictly retain finalizer and keep release hook uninvoked.
	res, err := rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.ErrorIs(t, err, orchestration.ErrNoCandidate)
	require.Equal(t, DeletionPollInterval, res.RequeueAfter)
	require.Empty(t, flClient.reconcileCalls)
	select {
	case <-releasingClosed:
		t.Fatal("OnSandboxFinalizerRemoved must not fire before volume reclamation succeeds")
	default:
	}

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKeyFromObject(sb), &persisted))
	require.Contains(t, persisted.Finalizers, FinalizerName)

	// Pass 2: same-pool checkpoint Fastlet appears but janitor returns an error -> still keep finalizer.
	reg.fastlets[samePoolCPFastlet.ID] = samePoolCPFastlet
	reg.all = append(reg.all, samePoolCPFastlet)
	flClient.reconcileErr = errors.New("janitor lock busy")

	res, err = rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.Error(t, err)
	require.Equal(t, DeletionPollInterval, res.RequeueAfter)
	require.Len(t, flClient.reconcileCalls, 1)
	require.Equal(t, "10.1.0.2", flClient.reconcileIPs[0])
	select {
	case <-releasingClosed:
		t.Fatal("OnSandboxFinalizerRemoved must not fire when volume reclamation fails")
	default:
	}

	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKeyFromObject(sb), &persisted))
	require.Contains(t, persisted.Finalizers, FinalizerName)

	// Pass 3: janitor volume reclamation succeeds -> finalizer removed and VolumeClaimTracker release hook fires.
	flClient.reconcileErr = nil
	res, err = rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)
	require.Len(t, flClient.reconcileCalls, 2)
	require.Equal(t, fastletapi.ReconcileVolumeRequest{
		Namespace:          "tenant-a",
		ClaimName:          "claim-alpha",
		ExpectedSandboxUID: "uid-paused-vol",
	}, flClient.reconcileCalls[1])

	err = k8sClient.Get(t.Context(), client.ObjectKeyFromObject(sb), &persisted)
	require.True(t, apierrors.IsNotFound(err), "Sandbox CR must be deleted once finalizer is removed; got err=%v", err)

	select {
	case <-releasingClosed:
	default:
		t.Fatal("OnSandboxFinalizerRemoved must fire after volume cleanup and finalizer removal")
	}
	require.Equal(t, "tenant-a", releasedNS)
	require.Equal(t, "sb-paused-vol", releasedName)
	require.Equal(t, types.UID("uid-paused-vol"), releasedUID)
	require.Equal(t, []string{"finalizer-removed"}, events)
}

type realJanitorForwardingFastlet struct {
	controllerFastlet
	reconciler *janitor.VolumeReconciler
}

func (f *realJanitorForwardingFastlet) ReconcileVolume(ctx context.Context, _ string, req *fastletapi.ReconcileVolumeRequest) (*fastletapi.ReconcileVolumeResponse, error) {
	err := f.reconciler.ReconcileVolume(ctx, nodecleanup.ReconcileVolumeRequest{
		Namespace:          req.Namespace,
		ClaimName:          req.ClaimName,
		ExpectedSandboxUID: req.ExpectedSandboxUID,
	})
	if err != nil {
		return nil, err
	}
	return &fastletapi.ReconcileVolumeResponse{Reconciled: true}, nil
}

func newRealVolumeStoreForControllerTest(t *testing.T, root string) *fsimage.Store {
	t.Helper()
	store, err := fsimage.NewStore(fsimage.StoreConfig{
		DriverKind: volumecatalog.DriverKindPOSIX,
		MountPath:  root,
		NodeName:   "node-a",
		Locker:     fsimage.NewOFDLocker(),
		Provision: fsimage.ProvisionOptions{
			FormatExt4: func(_ context.Context, path string, size int64) error {
				f, openErr := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
				if openErr != nil {
					return openErr
				}
				defer f.Close()
				if truncErr := f.Truncate(size); truncErr != nil {
					return truncErr
				}
				var sb [fsimage.Ext4SuperblockSize]byte
				binary.LittleEndian.PutUint16(sb[0x38:0x3A], 0xEF53)
				binary.LittleEndian.PutUint32(sb[0x60:0x64], 0x2000)
				binary.LittleEndian.PutUint32(sb[0x64:0x68], 0x0400)
				id := uuid.New()
				copy(sb[0x68:0x78], id[:])
				csum := ^crc32.Checksum(sb[:0x3FC], crc32.MakeTable(crc32.Castagnoli))
				binary.LittleEndian.PutUint32(sb[0x3FC:0x400], csum)
				_, writeErr := f.WriteAt(sb[:], fsimage.Ext4SuperblockOffset)
				return writeErr
			},
			ResizeExt4: func(_ context.Context, path string, size int64) error {
				return os.Truncate(path, size)
			},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestUnassignedDeletingResumingAndClearedCheckpointReclaimRealVolumes(t *testing.T) {
	cases := []struct {
		name         string
		runtimeState apiv1alpha2.RuntimeState
		generation   int64
		checkpoint   *apiv1alpha2.CheckpointStatus
	}{
		{
			name:         "resuming unassigned sandbox with checkpoint",
			runtimeState: apiv1alpha2.RuntimeResuming,
			generation:   apiv1alpha2.InitialInstanceGeneration,
			checkpoint:   &apiv1alpha2.CheckpointStatus{CheckpointID: "cp-1", FastletName: "fl-cp"},
		},
		{
			name:         "cleared checkpoint after PausedExpired or Reset",
			runtimeState: apiv1alpha2.RuntimePending,
			generation:   apiv1alpha2.InitialInstanceGeneration,
			checkpoint:   nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			fastletStore := newRealVolumeStoreForControllerTest(t, root)
			janitorStore := newRealVolumeStoreForControllerTest(t, root)

			owner := fastletapi.SandboxIdentity{
				Namespace:          "tenant-a",
				Name:               "sb-vol",
				SandboxUID:         "uid-vol-1",
				InstanceGeneration: 1,
				AssignmentAttempt:  1,
				RuntimeInstanceID:  "rt-1",
				FastletPodUID:      "pod-1",
			}
			_, err := fastletStore.Prepare(ctx, owner, volumecontract.VolumeRequest{
				ClaimName:           "claim-auto",
				DefaultFSUUID:       uuid.NewString(),
				SizeBytes:           4 << 20,
				CreateIfNotExists:   true,
				DeleteOnTermination: true,
			})
			require.NoError(t, err)
			_, err = fastletStore.SyncPause(ctx, owner, "claim-auto")
			require.NoError(t, err)

			scheme := runtime.NewScheme()
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, apiv1alpha2.AddToScheme(scheme))
			now := metav1.Now()
			sb := &apiv1alpha2.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "sb-vol",
					Namespace:         "tenant-a",
					UID:               "uid-vol-1",
					DeletionTimestamp: &now,
					Finalizers:        []string{FinalizerName},
				},
				Spec: apiv1alpha2.SandboxSpec{
					Image:   "alpine:latest",
					PoolRef: "pool-a",
					State:   apiv1alpha2.SandboxStateRunning,
					Volumes: []apiv1alpha2.SandboxVolumeSpec{
						{Name: "workspace", ClaimName: "claim-auto"},
					},
				},
				Status: apiv1alpha2.SandboxStatus{
					Runtime: apiv1alpha2.RuntimeStatus{
						State:      tc.runtimeState,
						Generation: tc.generation,
						Checkpoint: tc.checkpoint,
					},
				},
			}

			k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(sb).Build()
			volJanitor := janitor.NewVolumeReconcilerWithDriver(k8sClient, janitorStore, janitorStore.Close)

			fl := placement.FastletInfo{
				ID:           placement.NewFastletID("tenant-a", "fl-cp"),
				Namespace:    "tenant-a",
				PoolName:     "pool-a",
				PodName:      "fl-cp",
				PodIP:        "10.1.0.2",
				PodReady:     true,
				RuntimeReady: true,
				Capabilities: []string{fastletapi.CapabilityVolumeReconcile},
			}
			reg := &volumeControllerRegistry{
				controllerRegistry: controllerRegistry{
					fastlets: map[placement.FastletID]placement.FastletInfo{fl.ID: fl},
				},
				all: []placement.FastletInfo{fl},
			}
			orch := &orchestration.Orchestrator{
				Client:        k8sClient,
				Registry:      reg,
				FastletClient: &realJanitorForwardingFastlet{reconciler: volJanitor},
			}
			var finalizerHookFired bool
			rec := &SandboxReconciler{
				Client:       k8sClient,
				Scheme:       scheme,
				Orchestrator: orch,
				OnSandboxFinalizerRemoved: func(string, string, types.UID) {
					finalizerHookFired = true
				},
			}

			res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
			require.NoError(t, err)
			require.Zero(t, res.RequeueAfter)
			require.True(t, finalizerHookFired)

			var persisted apiv1alpha2.Sandbox
			err = k8sClient.Get(ctx, client.ObjectKeyFromObject(sb), &persisted)
			require.True(t, apierrors.IsNotFound(err))

			_, statErr := os.Stat(janitorStore.Layout().ClaimDir("tenant-a", "claim-auto"))
			require.ErrorIs(t, statErr, os.ErrNotExist, "autoDelete claimDir and lease must be fully reclaimed before finalizer removal")
		})
	}
}

func TestNeverAdmittedSandboxWithVolumesDeletesWithoutVolumeReconcileFastlet(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))

	now := metav1.Now()
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sb-never-admitted",
			Namespace:         "tenant-a",
			UID:               "uid-never-admitted",
			DeletionTimestamp: &now,
			Finalizers:        []string{FinalizerName},
		},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "alpine:latest",
			PoolRef: "pool-a",
			State:   apiv1alpha2.SandboxStateRunning,
			Volumes: []apiv1alpha2.SandboxVolumeSpec{
				{Name: "workspace", ClaimName: "claim-never-created"},
			},
		},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State:      apiv1alpha2.RuntimeFailed,
				Generation: 0,
				Message:    "spec.volumes is not yet supported",
			},
		},
	}

	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(sb).Build()
	// Registry has zero volumeReconcile-capable Fastlets.
	reg := &volumeControllerRegistry{}
	flClient := &volumeControllerFastlet{}
	orch := &orchestration.Orchestrator{Client: k8sClient, Registry: reg, FastletClient: flClient}

	var hookFired bool
	rec := &SandboxReconciler{
		Client:       k8sClient,
		Scheme:       scheme,
		Orchestrator: orch,
		OnSandboxFinalizerRemoved: func(string, string, types.UID) {
			hookFired = true
		},
	}

	res, err := rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)
	require.Empty(t, flClient.reconcileCalls, "never-admitted Sandbox must not dispatch volume orphan cleanup")
	require.True(t, hookFired)

	var persisted apiv1alpha2.Sandbox
	err = k8sClient.Get(t.Context(), client.ObjectKeyFromObject(sb), &persisted)
	require.True(t, apierrors.IsNotFound(err))
}

func TestDeletingAssignedRunningVolumeSandboxesAfterFastletPodLossReclaimsRWOAndContendedROXLeases(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	store203 := newRealVolumeStoreForControllerTest(t, root)
	store204 := newRealVolumeStoreForControllerTest(t, root)
	janitorStore := newRealVolumeStoreForControllerTest(t, root)

	// 1. Provision RWO claim p42-run-2 on node .204 (Running) and shared ROX claim p42-rox-shared across .203 and .204.
	rwo204ID := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "p42-run-2", SandboxUID: "uid-rwo-204",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-rwo-204", FastletPodUID: "pod-204",
	}
	_, err := store204.Prepare(ctx, rwo204ID, volumecontract.VolumeRequest{
		ClaimName: "p42-run-2", DefaultFSUUID: uuid.NewString(), SizeBytes: 4 << 20, CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, store204.MarkMounted(ctx, rwo204ID, "p42-run-2"))

	// Also test a FastPath-admitted RWO Sandbox whose Status was never projected before controller restart + Pod loss + delete.
	unprojected204ID := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "p42-run-3", SandboxUID: "uid-rwo-unprojected",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-rwo-3", FastletPodUID: "pod-204",
	}
	_, err = store204.Prepare(ctx, unprojected204ID, volumecontract.VolumeRequest{
		ClaimName: "p42-run-3", DefaultFSUUID: uuid.NewString(), SizeBytes: 4 << 20, CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, store204.MarkMounted(ctx, unprojected204ID, "p42-run-3"))

	seedROX := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "p42-rox-seed", SandboxUID: "uid-rox-seed",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-rox-seed", FastletPodUID: "pod-203",
	}
	_, err = store203.Prepare(ctx, seedROX, volumecontract.VolumeRequest{
		ClaimName: "p42-rox-shared", DefaultFSUUID: uuid.NewString(), SizeBytes: 4 << 20, CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, store203.MarkMounted(ctx, seedROX, "p42-rox-shared"))
	require.NoError(t, store203.Release(ctx, seedROX, "p42-rox-shared", volumecontract.ReleaseOptions{}))

	rox203ID := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "fsb-1705a2c6", SandboxUID: "uid-rox-203",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-rox-203", FastletPodUID: "pod-203",
	}
	_, err = store203.Prepare(ctx, rox203ID, volumecontract.VolumeRequest{ClaimName: "p42-rox-shared", ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, store203.MarkMounted(ctx, rox203ID, "p42-rox-shared"))

	rox204ID := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "fsb-1f0b6fd0", SandboxUID: "8a64fb7e-36b6-45d9-a6b0-48ef8fa0e46d",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-rox-204", FastletPodUID: "pod-204",
	}
	_, err = store204.Prepare(ctx, rox204ID, volumecontract.VolumeRequest{ClaimName: "p42-rox-shared", ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, store204.MarkMounted(ctx, rox204ID, "p42-rox-shared"))

	// 2. Force-delete .204's Fastlet Pod (kernel drops lock fds while rw.json and ro-<uid>.json remain Running).
	require.NoError(t, store204.Close())

	makeAssignedSandbox := func(name, uid, claimName string, readOnly, projectStatus bool) *apiv1alpha2.Sandbox {
		now := metav1.Now()
		sb := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "tenant-a",
				UID:               types.UID(uid),
				DeletionTimestamp: &now,
				Finalizers:        []string{FinalizerName},
			},
			Spec: apiv1alpha2.SandboxSpec{
				Image:   "alpine:latest",
				PoolRef: "pool-a",
				State:   apiv1alpha2.SandboxStateRunning,
				Volumes: []apiv1alpha2.SandboxVolumeSpec{{
					Name:      "workspace",
					ClaimName: claimName,
					Mounts:    []apiv1alpha2.SandboxVolumeMountSpec{{MountPath: "/mnt/data", ReadOnly: readOnly}},
				}},
			},
		}
		env := assignment.AssignmentEnvelope{
			Version:             assignment.AssignmentEnvelopeVersion,
			FastletName:         "fastlet-204",
			FastletPodUID:       "pod-204",
			NodeName:            "node-204",
			Attempt:             1,
			InstanceGeneration:  1,
			RouteGeneration:     1,
			RuntimeInstanceID:   "rt-" + name,
			RuntimeProfileHash:  "fc-profile-v1",
			ResourceProfileHash: "res-profile-v1",
			InfraRevision:       "infra-v1",
		}
		require.NoError(t, assignment.SetAssignmentAnnotation(sb, env))
		if projectStatus {
			sb.Status = readyControllerStatus(env.StatusPlacement())
		}
		return sb
	}

	sbRWO := makeAssignedSandbox("p42-run-2", rwo204ID.SandboxUID, "p42-run-2", false, true)
	sbUnprojected := makeAssignedSandbox("p42-run-3", unprojected204ID.SandboxUID, "p42-run-3", false, false)
	sbROX204 := makeAssignedSandbox("fsb-1f0b6fd0", rox204ID.SandboxUID, "p42-rox-shared", true, true)
	sbROX203 := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "fsb-1705a2c6",
			Namespace:  "tenant-a",
			UID:        types.UID(rox203ID.SandboxUID),
			Finalizers: []string{FinalizerName},
		},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "alpine:latest",
			PoolRef: "pool-a",
			State:   apiv1alpha2.SandboxStateRunning,
			Volumes: []apiv1alpha2.SandboxVolumeSpec{{
				Name:      "workspace",
				ClaimName: "p42-rox-shared",
				Mounts:    []apiv1alpha2.SandboxVolumeMountSpec{{MountPath: "/mnt/data", ReadOnly: true}},
			}},
		},
	}

	pod203 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-203", Namespace: "tenant-a", UID: "pod-203"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	// Replacement Pod on .204 has the same name "fastlet-204" with a brand new UID.
	pod204Replacement := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-204", Namespace: "tenant-a", UID: "pod-204-replacement"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}

	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&apiv1alpha2.Sandbox{}).
		WithObjects(sbRWO, sbUnprojected, sbROX204, sbROX203, pod203, pod204Replacement).
		Build()

	volJanitor := janitor.NewVolumeReconcilerWithDriver(k8sClient, janitorStore, janitorStore.Close)
	fl203 := placement.FastletInfo{
		ID:           placement.NewFastletID("tenant-a", "fastlet-203"),
		Namespace:    "tenant-a",
		PoolName:     "pool-a",
		PodName:      "fastlet-203",
		PodUID:       "pod-203",
		PodIP:        "10.1.0.203",
		PodReady:     true,
		RuntimeReady: true,
		Capabilities: []string{fastletapi.CapabilityVolumeReconcile},
	}
	// First start with no volumeReconcile-capable Fastlet Ready yet to verify retry resilience after assignment clear.
	reg := &volumeControllerRegistry{
		controllerRegistry: controllerRegistry{fastlets: map[placement.FastletID]placement.FastletInfo{}},
	}
	orch := &orchestration.Orchestrator{
		Client:        k8sClient,
		Registry:      reg,
		FastletClient: &realJanitorForwardingFastlet{reconciler: volJanitor},
	}
	released := make(map[types.UID]int)
	rec := &SandboxReconciler{
		Client:       k8sClient,
		Scheme:       scheme,
		Orchestrator: orch,
		OnSandboxFinalizerRemoved: func(_, _ string, uid types.UID) {
			released[uid]++
		},
	}

	// Pass 1 without a Ready volumeReconcile Fastlet: clears lost assignment, keeps finalizer, requeues on ErrNoCandidate.
	res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sbRWO)})
	require.ErrorIs(t, err, orchestration.ErrNoCandidate)
	require.Equal(t, DeletionPollInterval, res.RequeueAfter)
	require.Zero(t, released[sbRWO.UID])
	var midRWO apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(sbRWO), &midRWO))
	require.Contains(t, midRWO.Finalizers, FinalizerName)
	require.Empty(t, midRWO.Annotations[assignment.AnnotationAssignment])
	require.Empty(t, midRWO.Status.Placement.FastletName)

	// Register Ready fl-203 in pool-a and reconcile all three lost-Pod deleting Sandboxes (while sbROX203 stays Running with LOCK_SH!).
	reg.fastlets[fl203.ID] = fl203
	reg.all = []placement.FastletInfo{fl203}

	for _, sb := range []*apiv1alpha2.Sandbox{sbRWO, sbUnprojected, sbROX204} {
		res, err = rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
		require.NoError(t, err, "reconcile deletion for %s", sb.Name)
		require.Zero(t, res.RequeueAfter)
		require.Equal(t, 1, released[sb.UID], "finalizer release hook for %s", sb.Name)

		var gone apiv1alpha2.Sandbox
		getErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(sb), &gone)
		require.True(t, apierrors.IsNotFound(getErr), "expected %s CR deleted, got err=%v", sb.Name, getErr)
	}

	// Both RWO claims must immediately have 0 leases and meta.NeedsRecovery=true.
	for _, claim := range []string{"p42-run-2", "p42-run-3"} {
		inv, invErr := fsimage.ReadLeaseInventory(janitorStore.Layout().ClaimLeasesDir("tenant-a", claim))
		require.NoError(t, invErr)
		require.True(t, inv.Empty(), "expected 0 residual leases on %s", claim)
		meta, metaErr := fsimage.ReadMeta(janitorStore.Layout().ClaimMetaPath("tenant-a", claim))
		require.NoError(t, metaErr)
		require.True(t, meta.NeedsRecovery, "crashed Running RWO claim %s must be marked needsRecovery=true immediately", claim)
	}

	// p42-rox-shared must already have reclaimed ro-8a64fb7e...json while keeping live .203 reader's lease!
	roxInv, err := fsimage.ReadLeaseInventory(janitorStore.Layout().ClaimLeasesDir("tenant-a", "p42-rox-shared"))
	require.NoError(t, err)
	require.NotContains(t, roxInv.RO, rox204ID.SandboxUID, "killed .204 ROX lease must be reclaimed even while .203 holds LOCK_SH")
	require.Contains(t, roxInv.RO, rox203ID.SandboxUID)

	// After .203's ROX reader releases normally, 0 leases remain and a subsequent RWO mount succeeds immediately without 409 VOLUME::IN_USE.
	require.NoError(t, store203.Release(ctx, rox203ID, "p42-rox-shared", volumecontract.ReleaseOptions{}))
	roxInv, err = fsimage.ReadLeaseInventory(janitorStore.Layout().ClaimLeasesDir("tenant-a", "p42-rox-shared"))
	require.NoError(t, err)
	require.True(t, roxInv.Empty())

	nextWriter := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "p42-rwo-after-rox", SandboxUID: "uid-rwo-after-rox",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-after-rox", FastletPodUID: "pod-203",
	}
	prepared, err := store203.Prepare(ctx, nextWriter, volumecontract.VolumeRequest{ClaimName: "p42-rox-shared"})
	require.NoError(t, err)
	require.False(t, prepared.NeedsRecovery)
}

func TestDeletingVolumeSandboxWithInterruptedLostPodAssignmentClearConverges(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	crashedStore := newRealVolumeStoreForControllerTest(t, root)
	janitorStore := newRealVolumeStoreForControllerTest(t, root)

	owner := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "sb-interrupted", SandboxUID: "uid-interrupted",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-1", FastletPodUID: "pod-gone",
	}
	_, err := crashedStore.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName: "claim-interrupted", DefaultFSUUID: uuid.NewString(), SizeBytes: 4 << 20, CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, crashedStore.Close())

	now := metav1.Now()
	// Simulate crash right after RemoveAssignmentAnnotation succeeded, before clearAssignmentProjection cleared status.placement.
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sb-interrupted",
			Namespace:         "tenant-a",
			UID:               "uid-interrupted",
			DeletionTimestamp: &now,
			Finalizers:        []string{FinalizerName},
		},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "alpine:latest",
			PoolRef: "pool-a",
			State:   apiv1alpha2.SandboxStateRunning,
			Volumes: []apiv1alpha2.SandboxVolumeSpec{{Name: "ws", ClaimName: "claim-interrupted"}},
		},
		Status: readyControllerStatus(apiv1alpha2.PlacementStatus{
			FastletName:   "fastlet-gone",
			FastletPodUID: "pod-gone",
			Attempt:       1,
		}),
	}

	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(sb).Build()
	volJanitor := janitor.NewVolumeReconcilerWithDriver(k8sClient, janitorStore, janitorStore.Close)
	fl := placement.FastletInfo{
		ID: placement.NewFastletID("tenant-a", "fl-ready"), Namespace: "tenant-a", PoolName: "pool-a",
		PodName: "fl-ready", PodUID: "pod-ready", PodIP: "10.1.0.2", PodReady: true, RuntimeReady: true,
		Capabilities: []string{fastletapi.CapabilityVolumeReconcile},
	}
	reg := &volumeControllerRegistry{
		controllerRegistry: controllerRegistry{fastlets: map[placement.FastletID]placement.FastletInfo{fl.ID: fl}},
		all:                []placement.FastletInfo{fl},
	}
	orch := &orchestration.Orchestrator{
		Client:        k8sClient,
		Registry:      reg,
		FastletClient: &realJanitorForwardingFastlet{reconciler: volJanitor},
	}
	rec := &SandboxReconciler{Client: k8sClient, Scheme: scheme, Orchestrator: orch}

	res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)

	inv, err := fsimage.ReadLeaseInventory(janitorStore.Layout().ClaimLeasesDir("tenant-a", "claim-interrupted"))
	require.NoError(t, err)
	require.True(t, inv.Empty())
	meta, err := fsimage.ReadMeta(janitorStore.Layout().ClaimMetaPath("tenant-a", "claim-interrupted"))
	require.NoError(t, err)
	require.True(t, meta.NeedsRecovery)
}

func TestDeletingVolumeSandboxWithLostDeferredExpiredCleanupAndLiveCurrentAssignmentReclaimsVolume(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	crashedStore := newRealVolumeStoreForControllerTest(t, root)
	janitorStore := newRealVolumeStoreForControllerTest(t, root)

	// Earlier generation 1 on lost pod-old held claim-deferred and crashed before releasing.
	oldOwner := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "sb-deferred", SandboxUID: "uid-deferred",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-old", FastletPodUID: "pod-old",
	}
	_, err := crashedStore.Prepare(ctx, oldOwner, volumecontract.VolumeRequest{
		ClaimName: "claim-deferred", DefaultFSUUID: uuid.NewString(), SizeBytes: 4 << 20, CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, crashedStore.Close())

	oldEnv := assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-old", FastletPodUID: "pod-old",
		NodeName: "node-old", Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "rt-old",
		RuntimeProfileHash: "fc-profile-v1", ResourceProfileHash: "res-profile-v1", InfraRevision: "infra-v1",
	}
	oldRaw, err := assignment.EncodeAssignment(oldEnv)
	require.NoError(t, err)
	pendingRaw, err := json.Marshal([]expirationClaim{{
		Assignment:        oldRaw,
		Placement:         oldEnv.StatusPlacement(),
		RuntimeGeneration: 1,
		RouteGeneration:   1,
	}})
	require.NoError(t, err)

	newEnv := assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-live", FastletPodUID: "pod-live",
		NodeName: "node-live", Attempt: 2, InstanceGeneration: 2, RouteGeneration: 2, RuntimeInstanceID: "rt-live",
		RuntimeProfileHash: "fc-profile-v1", ResourceProfileHash: "res-profile-v1", InfraRevision: "infra-v1",
	}
	now := metav1.Now()
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sb-deferred",
			Namespace:         "tenant-a",
			UID:               "uid-deferred",
			DeletionTimestamp: &now,
			Finalizers:        []string{FinalizerName},
			Annotations: map[string]string{
				annotationExpirationCleanup: string(pendingRaw),
			},
		},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "alpine:latest",
			PoolRef: "pool-a",
			State:   apiv1alpha2.SandboxStateRunning,
			Volumes: []apiv1alpha2.SandboxVolumeSpec{{Name: "ws", ClaimName: "claim-deferred"}},
		},
		Status: apiv1alpha2.SandboxStatus{
			Placement: newEnv.StatusPlacement(),
			Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeCreating, Generation: 2},
			DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlanePending, RouteGeneration: 2},
		},
	}
	require.NoError(t, assignment.SetAssignmentAnnotation(sb, newEnv))

	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-live", Namespace: "tenant-a", UID: "pod-live"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(sb, livePod).Build()

	volJanitor := janitor.NewVolumeReconcilerWithDriver(k8sClient, janitorStore, janitorStore.Close)
	flLive := placement.FastletInfo{
		ID: placement.NewFastletID("tenant-a", "fastlet-live"), Namespace: "tenant-a", PoolName: "pool-a",
		PodName: "fastlet-live", PodUID: "pod-live", PodIP: "10.1.0.10", PodReady: true, RuntimeReady: true,
		RuntimeProfileHash: "fc-profile-v1", ResourceProfileHash: "res-profile-v1", InfraRevision: "infra-v1",
		Capabilities: []string{fastletapi.CapabilityVolumeReconcile},
	}
	reg := &volumeControllerRegistry{
		controllerRegistry: controllerRegistry{fastlets: map[placement.FastletID]placement.FastletInfo{flLive.ID: flLive}},
		all:                []placement.FastletInfo{flLive},
	}
	flClient := &realJanitorForwardingFastlet{
		controllerFastlet: controllerFastlet{
			runtimes:  map[string]string{"uid-deferred": "creating"},
			deleteErr: errors.New("live fastlet teardown still in progress"),
		},
		reconciler: volJanitor,
	}
	orch := &orchestration.Orchestrator{Client: k8sClient, Registry: reg, FastletClient: flClient}
	rec := &SandboxReconciler{Client: k8sClient, Scheme: scheme, Orchestrator: orch}

	// Pass 1: live Fastlet teardown fails transiently -> deferred Pod-lost claim is atomically replaced by durable volume-reconcile-pending marker.
	_, err = rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.Error(t, err)
	var mid apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(sb), &mid))
	require.Empty(t, mid.Annotations[annotationExpirationCleanup])
	require.True(t, lifecycle.VolumeReconcilePending(&mid))

	// Pass 2: live Fastlet teardown completes -> controller clears assignment, reclaims old volume lease, and drops finalizer.
	flClient.deleteErr = nil
	res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)

	inv, err := fsimage.ReadLeaseInventory(janitorStore.Layout().ClaimLeasesDir("tenant-a", "claim-deferred"))
	require.NoError(t, err)
	require.True(t, inv.Empty())
	meta, err := fsimage.ReadMeta(janitorStore.Layout().ClaimMetaPath("tenant-a", "claim-deferred"))
	require.NoError(t, err)
	require.True(t, meta.NeedsRecovery)
}

func TestDeletingVolumeSandboxWithLostDeferredCleanupSurvivesTwoStepClearAssignmentFailures(t *testing.T) {
	for _, failStep := range []string{"step1-annotation-patch", "step2-status-projection-patch"} {
		t.Run(failStep, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			crashedStore := newRealVolumeStoreForControllerTest(t, root)
			janitorStore := newRealVolumeStoreForControllerTest(t, root)

			oldOwner := fastletapi.SandboxIdentity{
				Namespace: "tenant-a", Name: "sb-fault", SandboxUID: "uid-fault",
				InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-old", FastletPodUID: "pod-old",
			}
			_, err := crashedStore.Prepare(ctx, oldOwner, volumecontract.VolumeRequest{
				ClaimName: "claim-fault", DefaultFSUUID: uuid.NewString(), SizeBytes: 4 << 20, CreateIfNotExists: true,
			})
			require.NoError(t, err)
			require.NoError(t, crashedStore.Close())

			oldEnv := assignment.AssignmentEnvelope{
				Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-old", FastletPodUID: "pod-old",
				NodeName: "node-old", Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "rt-old",
				RuntimeProfileHash: "fc-profile-v1", ResourceProfileHash: "res-profile-v1", InfraRevision: "infra-v1",
			}
			oldRaw, err := assignment.EncodeAssignment(oldEnv)
			require.NoError(t, err)
			pendingRaw, err := json.Marshal([]expirationClaim{{
				Assignment:        oldRaw,
				Placement:         oldEnv.StatusPlacement(),
				RuntimeGeneration: 1,
				RouteGeneration:   1,
			}})
			require.NoError(t, err)

			newEnv := assignment.AssignmentEnvelope{
				Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-live", FastletPodUID: "pod-live",
				NodeName: "node-live", Attempt: 2, InstanceGeneration: 2, RouteGeneration: 2, RuntimeInstanceID: "rt-live",
				RuntimeProfileHash: "fc-profile-v1", ResourceProfileHash: "res-profile-v1", InfraRevision: "infra-v1",
			}
			now := metav1.Now()
			sb := &apiv1alpha2.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "sb-fault",
					Namespace:         "tenant-a",
					UID:               "uid-fault",
					DeletionTimestamp: &now,
					Finalizers:        []string{FinalizerName},
					Annotations: map[string]string{
						annotationExpirationCleanup: string(pendingRaw),
					},
				},
				Spec: apiv1alpha2.SandboxSpec{
					Image:   "alpine:latest",
					PoolRef: "pool-a",
					State:   apiv1alpha2.SandboxStateRunning,
					Volumes: []apiv1alpha2.SandboxVolumeSpec{{Name: "ws", ClaimName: "claim-fault"}},
				},
				Status: apiv1alpha2.SandboxStatus{
					Placement: newEnv.StatusPlacement(),
					Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeCreating, Generation: 2},
					DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlanePending, RouteGeneration: 2},
				},
			}
			require.NoError(t, assignment.SetAssignmentAnnotation(sb, newEnv))

			livePod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "fastlet-live", Namespace: "tenant-a", UID: "pod-live"},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning},
			}

			injectedErr := errors.New("transient apiserver ClearAssignment patch failure")
			var injectActive atomic.Bool
			injectActive.Store(true)

			funcs := interceptor.Funcs{}
			if failStep == "step1-annotation-patch" {
				funcs.Patch = func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if _, ok := obj.(*apiv1alpha2.Sandbox); ok && patch.Type() == types.JSONPatchType && injectActive.CompareAndSwap(true, false) {
						return injectedErr
					}
					return c.Patch(ctx, obj, patch, opts...)
				}
			} else {
				funcs.SubResourcePatch = func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					if sbObj, ok := obj.(*apiv1alpha2.Sandbox); ok && subResourceName == "status" &&
						sbObj.Status.Placement.FastletName == "" && injectActive.CompareAndSwap(true, false) {
						return injectedErr
					}
					return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
				}
			}

			scheme := runtime.NewScheme()
			require.NoError(t, corev1.AddToScheme(scheme))
			require.NoError(t, apiv1alpha2.AddToScheme(scheme))
			k8sClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithStatusSubresource(&apiv1alpha2.Sandbox{}).
				WithObjects(sb, livePod).
				WithInterceptorFuncs(funcs).
				Build()

			volJanitor := janitor.NewVolumeReconcilerWithDriver(k8sClient, janitorStore, janitorStore.Close)
			flLive := placement.FastletInfo{
				ID: placement.NewFastletID("tenant-a", "fastlet-live"), Namespace: "tenant-a", PoolName: "pool-a",
				PodName: "fastlet-live", PodUID: "pod-live", PodIP: "10.1.0.10", PodReady: true, RuntimeReady: true,
				RuntimeProfileHash: "fc-profile-v1", ResourceProfileHash: "res-profile-v1", InfraRevision: "infra-v1",
				Capabilities: []string{fastletapi.CapabilityVolumeReconcile},
			}
			reg := &volumeControllerRegistry{
				controllerRegistry: controllerRegistry{fastlets: map[placement.FastletID]placement.FastletInfo{flLive.ID: flLive}},
				all:                []placement.FastletInfo{flLive},
			}
			flClient := &realJanitorForwardingFastlet{
				controllerFastlet: controllerFastlet{runtimes: map[string]string{"uid-fault": "creating"}},
				reconciler:        volJanitor,
			}
			orch := &orchestration.Orchestrator{Client: k8sClient, Registry: reg, FastletClient: flClient}
			rec := &SandboxReconciler{Client: k8sClient, Scheme: scheme, Orchestrator: orch}

			// Pass 1: deferred claim is popped, live Fastlet runtime is deleted, ClearAssignment fails mid-flight -> retain finalizer.
			res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
			require.ErrorIs(t, err, injectedErr)
			require.Equal(t, DeletionPollInterval, res.RequeueAfter)

			var mid apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(sb), &mid))
			require.Contains(t, mid.Finalizers, FinalizerName)
			require.Empty(t, mid.Annotations[annotationExpirationCleanup])
			require.True(t, lifecycle.VolumeReconcilePending(&mid))
			if failStep == "step2-status-projection-patch" {
				require.Empty(t, mid.Annotations[assignment.AnnotationAssignment])
				require.Equal(t, "fastlet-live", mid.Status.Placement.FastletName)
			}

			// Pass 2: converges cleanly without losing Pod-loss knowledge or wedging on ErrAssignmentAnnotationMissing.
			res, err = rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
			require.NoError(t, err)
			require.Zero(t, res.RequeueAfter)

			var gone apiv1alpha2.Sandbox
			require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(sb), &gone)))

			inv, err := fsimage.ReadLeaseInventory(janitorStore.Layout().ClaimLeasesDir("tenant-a", "claim-fault"))
			require.NoError(t, err)
			require.True(t, inv.Empty())
			meta, err := fsimage.ReadMeta(janitorStore.Layout().ClaimMetaPath("tenant-a", "claim-fault"))
			require.NoError(t, err)
			require.True(t, meta.NeedsRecovery)
		})
	}
}

func TestNonDeletingAutoRecreatePersistsVolumeReconcilePendingAcrossNewLiveGeneration(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	crashedStore := newRealVolumeStoreForControllerTest(t, root)
	janitorStore := newRealVolumeStoreForControllerTest(t, root)

	g1Owner := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "sb-auto-vol", SandboxUID: "uid-auto-vol",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-g1", FastletPodUID: "pod-old",
	}
	_, err := crashedStore.Prepare(ctx, g1Owner, volumecontract.VolumeRequest{
		ClaimName: "claim-auto-recreate", DefaultFSUUID: uuid.NewString(), SizeBytes: 4 << 20, CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, crashedStore.Close())

	g1Env := assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-old", FastletPodUID: "pod-old",
		NodeName: "node-old", Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "rt-g1",
		RuntimeProfileHash: "fc-profile-v1", ResourceProfileHash: "res-profile-v1", InfraRevision: "infra-v1",
	}
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "sb-auto-vol",
			Namespace:  "tenant-a",
			UID:        "uid-auto-vol",
			Finalizers: []string{FinalizerName},
		},
		Spec: apiv1alpha2.SandboxSpec{
			Image:                  "alpine:latest",
			PoolRef:                "pool-a",
			State:                  apiv1alpha2.SandboxStateRunning,
			FailurePolicy:          apiv1alpha2.FailurePolicyAutoRecreate,
			RecoveryTimeoutSeconds: 1,
			Volumes:                []apiv1alpha2.SandboxVolumeSpec{{Name: "ws", ClaimName: "claim-auto-recreate"}},
		},
		Status: readyControllerStatus(g1Env.StatusPlacement()),
	}
	require.NoError(t, assignment.SetAssignmentAnnotation(sb, g1Env))

	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-live", Namespace: "tenant-a", UID: "pod-live"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}

	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(sb, livePod).Build()

	volJanitor := janitor.NewVolumeReconcilerWithDriver(k8sClient, janitorStore, janitorStore.Close)
	flLive := placement.FastletInfo{
		ID: placement.NewFastletID("tenant-a", "fastlet-live"), Namespace: "tenant-a", PoolName: "pool-a",
		PodName: "fastlet-live", PodUID: "pod-live", PodIP: "10.1.0.10", PodReady: true, RuntimeReady: true,
		RuntimeProfileHash: "fc-profile-v1", ResourceProfileHash: "res-profile-v1", InfraRevision: "infra-v1",
		Capabilities: []string{fastletapi.CapabilityVolumeReconcile},
	}
	reg := &volumeControllerRegistry{
		controllerRegistry: controllerRegistry{fastlets: map[placement.FastletID]placement.FastletInfo{flLive.ID: flLive}},
		all:                []placement.FastletInfo{flLive},
	}
	flClient := &realJanitorForwardingFastlet{
		controllerFastlet: controllerFastlet{runtimes: map[string]string{}},
		reconciler:        volJanitor,
	}
	orch := &orchestration.Orchestrator{Client: k8sClient, Registry: reg, FastletClient: flClient}
	clock := time.Date(2026, 7, 29, 0, 0, 0, 0, time.UTC)
	rec := &SandboxReconciler{
		Client:       k8sClient,
		Scheme:       scheme,
		Orchestrator: orch,
		Now:          func() time.Time { return clock },
	}

	// Non-deleting AutoRecreate detects Pod loss, waits recovery deadline, then clears G1 and stamps volume-reconcile-pending.
	_, err = rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.NoError(t, err)
	clock = clock.Add(2 * time.Second)
	_, err = rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.NoError(t, err)

	var afterAuto apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(sb), &afterAuto))
	require.True(t, lifecycle.VolumeReconcilePending(&afterAuto))
	require.Empty(t, afterAuto.Status.Placement.FastletName)
	require.Equal(t, int64(2), afterAuto.Status.Runtime.Generation)

	// Simulate G2 assigned onto live fastlet-live before mounting/releasing G1's crashed volume, then user deletes Sandbox.
	g2Env := assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-live", FastletPodUID: "pod-live",
		NodeName: "node-live", Attempt: 2, InstanceGeneration: 2, RouteGeneration: 2, RuntimeInstanceID: "rt-g2",
		RuntimeProfileHash: "fc-profile-v1", ResourceProfileHash: "res-profile-v1", InfraRevision: "infra-v1",
	}
	require.NoError(t, assignment.SetAssignmentAnnotation(&afterAuto, g2Env))
	require.NoError(t, k8sClient.Update(ctx, &afterAuto))
	require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(sb), &afterAuto))
	afterAuto.Status.Placement = g2Env.StatusPlacement()
	afterAuto.Status.Runtime.State = apiv1alpha2.RuntimeCreating
	afterAuto.Status.DataPlane.RouteGeneration = 2
	require.NoError(t, k8sClient.Status().Update(ctx, &afterAuto))
	flClient.runtimes["uid-auto-vol"] = "creating"

	require.NoError(t, k8sClient.Delete(ctx, &afterAuto))
	res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)

	inv, err := fsimage.ReadLeaseInventory(janitorStore.Layout().ClaimLeasesDir("tenant-a", "claim-auto-recreate"))
	require.NoError(t, err)
	require.True(t, inv.Empty())
	meta, err := fsimage.ReadMeta(janitorStore.Layout().ClaimMetaPath("tenant-a", "claim-auto-recreate"))
	require.NoError(t, err)
	require.True(t, meta.NeedsRecovery)
}

func TestSandboxReconcilerScopesSyncDeleteWaitToVolumeSandboxes(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))

	newAssignedDeletingSandbox := func(name string, uid types.UID, volumes []apiv1alpha2.SandboxVolumeSpec) (*apiv1alpha2.Sandbox, *corev1.Pod, placement.FastletInfo) {
		env := assignment.AssignmentEnvelope{
			Version:             assignment.AssignmentEnvelopeVersion,
			FastletName:         "fastlet-a",
			FastletPodUID:       "pod-a",
			NodeName:            "node-a",
			Attempt:             1,
			InstanceGeneration:  1,
			RouteGeneration:     1,
			RuntimeInstanceID:   "rt-" + string(uid),
			RuntimeProfileHash:  "fc-profile-v1",
			ResourceProfileHash: "res-profile-v1",
			InfraRevision:       "infra-v1",
		}
		now := metav1.Now()
		sb := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "tenant-a",
				UID:               uid,
				Generation:        1,
				DeletionTimestamp: &now,
				Finalizers:        []string{FinalizerName},
			},
			Spec: apiv1alpha2.SandboxSpec{
				Image:   "alpine:latest",
				PoolRef: "pool-a",
				State:   apiv1alpha2.SandboxStateRunning,
				Volumes: volumes,
			},
			Status: readyControllerStatus(env.StatusPlacement()),
		}
		require.NoError(t, assignment.SetAssignmentAnnotation(sb, env))
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", Namespace: "tenant-a", UID: "pod-a"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		fl := placement.FastletInfo{
			ID:                  placement.NewFastletID("tenant-a", "fastlet-a"),
			Namespace:           "tenant-a",
			PoolName:            "pool-a",
			PodName:             "fastlet-a",
			PodUID:              "pod-a",
			PodIP:               "10.1.0.10",
			PodReady:            true,
			RuntimeReady:        true,
			RuntimeProfileHash:  "fc-profile-v1",
			ResourceProfileHash: "res-profile-v1",
			InfraRevision:       "infra-v1",
		}
		return sb, pod, fl
	}

	t.Run("non-volume Sandbox uses non-blocking DeleteRuntime with WaitMillis=0", func(t *testing.T) {
		sb, pod, fl := newAssignedDeletingSandbox("sb-plain", "uid-plain", nil)
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(sb, pod).Build()
		reg := &controllerRegistry{fastlets: map[placement.FastletID]placement.FastletInfo{fl.ID: fl}}
		flClient := &controllerFastlet{
			runtimes:    map[string]string{"uid-plain": "running"},
			deleteAsync: true,
		}
		var finalizerRemoved int
		rec := &SandboxReconciler{
			Client:       k8sClient,
			Scheme:       scheme,
			Orchestrator: &orchestration.Orchestrator{Client: k8sClient, Registry: reg, FastletClient: flClient},
			OnSandboxFinalizerRemoved: func(_, _ string, _ types.UID) {
				finalizerRemoved++
			},
		}

		res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
		require.NoError(t, err)
		require.Equal(t, DeletionPollInterval, res.RequeueAfter)
		require.NotNil(t, flClient.lastDeleteRequest)
		require.Zero(t, flClient.lastDeleteRequest.WaitMillis)
		require.False(t, flClient.lastDeleteRequest.ReleasePaused)
		require.Equal(t, 1, flClient.inspectCall)
		require.Zero(t, finalizerRemoved)

		// Once background Fastlet teardown finishes, the follow-up reconcile removes CleanupFinalizer.
		delete(flClient.runtimes, "uid-plain")
		res, err = rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
		require.NoError(t, err)
		require.Zero(t, res.RequeueAfter)
		require.Equal(t, 1, finalizerRemoved)
		var gone apiv1alpha2.Sandbox
		require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(sb), &gone)))
	})

	t.Run("volume Sandbox uses DeleteRuntimeAndWait and completes in one pass when released", func(t *testing.T) {
		vols := []apiv1alpha2.SandboxVolumeSpec{{Name: "work", ClaimName: "claim-a"}}
		sb, pod, fl := newAssignedDeletingSandbox("sb-vol", "uid-vol", vols)
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(sb, pod).Build()
		reg := &controllerRegistry{fastlets: map[placement.FastletID]placement.FastletInfo{fl.ID: fl}}
		flClient := &controllerFastlet{
			runtimes:              map[string]string{"uid-vol": "running"},
			deleteRuntimeReleased: true,
		}
		var finalizerRemovedUID types.UID
		rec := &SandboxReconciler{
			Client:       k8sClient,
			Scheme:       scheme,
			Orchestrator: &orchestration.Orchestrator{Client: k8sClient, Registry: reg, FastletClient: flClient},
			OnSandboxFinalizerRemoved: func(_, _ string, uid types.UID) {
				finalizerRemovedUID = uid
			},
		}

		res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(sb)})
		require.NoError(t, err)
		require.Zero(t, res.RequeueAfter)
		require.NotNil(t, flClient.lastDeleteRequest)
		require.Equal(t, orchestration.DefaultDeleteWaitMillis, flClient.lastDeleteRequest.WaitMillis)
		require.Zero(t, flClient.inspectCall, "RuntimeReleased=true must skip InspectSandbox polling")
		require.Equal(t, types.UID("uid-vol"), finalizerRemovedUID)
		var gone apiv1alpha2.Sandbox
		require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(sb), &gone)))
	})
}

type countingDurableGetClient struct {
	client.Client
	gets atomic.Int32
}

func (c *countingDurableGetClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.gets.Add(1)
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestReconcileDeletionSkipsUncachedDurableGetWhenStatusMatchesAssignment(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	counting := &countingDurableGetClient{Client: reconciler.Client}
	reconciler.Orchestrator.Client = counting

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(t.Context(), current))
	current = seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{
		FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1,
	})
	fastlet.runtimes[string(current.UID)] = "running"
	require.NoError(t, reconciler.Delete(t.Context(), current))

	counting.gets.Store(0)
	// Pass 1: runtime delete starts; Pass 2: runtime gone and finalizer removed.
	_, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)

	require.Zero(t, counting.gets.Load(), "reconcileDeletion must not issue uncached durableClient.Get when cached status matches assignment")
	var deleted apiv1alpha2.Sandbox
	err = reconciler.Get(t.Context(), client.ObjectKeyFromObject(current), &deleted)
	require.True(t, apierrors.IsNotFound(err))
}

func TestPlacementAffinityReleasesWhenCallerOCIManifestRefIsNonCanonical(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))

	const digest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	nonCanonicalRef := "oci://Registry.Example.COM/ns/snap:v1@" + digest
	canonicalRef := "oci://registry.example.com/ns/snap@" + digest

	sandbox := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sb-noncanonical",
			Namespace: "default",
			UID:       "uid-noncanonical",
		},
		Spec: apiv1alpha2.SandboxSpec{Image: nonCanonicalRef, PoolRef: "pool-a"},
	}
	require.NoError(t, assignment.SetPlacementAffinityAnnotation(sandbox, assignment.PlacementAffinity{
		Mode:              assignment.PlacementAffinityModeRequired,
		FastletName:       "fastlet-a",
		FastletPodUID:     "pod-a",
		SourceManifestRef: nonCanonicalRef,
	}))
	require.Equal(t, []string{canonicalRef}, SandboxPlacementAffinityManifestRefIndexValues(sandbox))

	snapshot := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-1", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:       apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			ManifestRef: "oci://REGISTRY.EXAMPLE.COM/ns/snap@" + digest,
		},
	}

	k8sClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&apiv1alpha2.Sandbox{}, SandboxPlacementAffinityManifestRefIndex, SandboxPlacementAffinityManifestRefIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
		WithObjects(sandbox, snapshot).
		Build()

	reconciler := &SandboxReconciler{Client: k8sClient, Scheme: scheme}
	reqs := reconciler.mapSnapshotToSandboxes(t.Context(), snapshot)
	require.Equal(t, []ctrl.Request{{NamespacedName: types.NamespacedName{Namespace: "default", Name: "sb-noncanonical"}}}, reqs)

	var current apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKeyFromObject(sandbox), &current))
	released, err := reconciler.releaseSatisfiedPlacementAffinity(t.Context(), &current)
	require.NoError(t, err)
	require.Empty(t, released.Annotations[assignment.AnnotationPlacementAffinity])
}

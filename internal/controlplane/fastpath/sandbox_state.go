package fastpath

// sandbox_state.go implements PauseSandbox/ResumeSandbox:
//   - PauseSandbox persists spec.state=Paused and synchronously drives the
//     checkpoint to its consumable point (Publishing with LocalConsumable=true,
//     or Succeeded on non-local paths), releases the source runtime and
//     assignment, and returns the finalized Publishing/Paused projection.
//   - ResumeSandbox validates placement synchronously, atomically commits
//     spec.state=Running with the new durable assignment, invokes Fastlet
//     CreateSandbox with CreateCompletionReady (supporting Top-K fallback for
//     Published checkpoints and fail-closed single-target restore for Publishing
//     checkpoints), projects observed status, and cancels superseded Publishing
//     uploads best-effort.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	oteltrace "go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/pkg/util/idgen"
)

var (
	errPauseSuperseded         = errors.New("Sandbox pause was superseded by a concurrent update")
	errResumeSupersededByPause = errors.New("Sandbox resume was superseded by a concurrent pause")
)

// defaultFastPathPauseTimeout caps synchronous PauseSandbox waiting when a
// caller provides no RPC deadline (e.g. Native/S3 pools or older Fastlets),
// preventing unbounded goroutine and FastPathPauseActive retention. On expiry
// the persisted spec.state=Paused is handed off to SandboxReconciler.
var defaultFastPathPauseTimeout = 2 * time.Minute

var pausePollBackoff = []time.Duration{
	50 * time.Millisecond,
	100 * time.Millisecond,
	250 * time.Millisecond,
	500 * time.Millisecond,
}

func (s *Server) PauseSandbox(ctx context.Context, request *fastpathv2.PauseSandboxRequest) (*fastpathv2.PauseSandboxResponse, error) {
	if request == nil || request.Sandbox == nil {
		return nil, status.Error(codes.InvalidArgument, "sandbox reference is required")
	}
	if request.RequestId != "" {
		if err := ValidateRequestID(request.RequestId); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	sandbox, err := s.sandboxFromReferenceAtGeneration(ctx, request.Sandbox, request.ExpectedGeneration)
	if err != nil {
		return nil, err
	}
	if sandbox.DeletionTimestamp != nil {
		return nil, status.Error(codes.FailedPrecondition, "Sandbox is being deleted")
	}
	ctx = observability.WithIdentity(ctx, observability.Identity{
		RequestID: request.RequestId, Namespace: sandbox.Namespace, SandboxName: sandbox.Name, SandboxUID: string(sandbox.UID),
	})
	// Idempotent fast return when the Sandbox is already released into
	// Publishing or Paused under spec.state=Paused and still within retention.
	if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused &&
		(sandbox.Status.Runtime.State == apiv1alpha2.RuntimePublishing || sandbox.Status.Runtime.State == apiv1alpha2.RuntimePaused) {
		if sandboxExpirationPending(sandbox, s.clockNow(), s.retentionConfig()) {
			return nil, status.Error(codes.FailedPrecondition, lifecycle.ErrExpired.Error())
		}
		if err := checkPauseExpectedGeneration(sandbox, request.RequestId, request.ExpectedGeneration); err != nil {
			return nil, err
		}
		return &fastpathv2.PauseSandboxResponse{Sandbox: s.sandboxInfoFromCRD(sandbox), Generation: sandbox.Generation}, nil
	}
	if sandboxExpirationPending(sandbox, s.clockNow(), s.retentionConfig()) {
		return nil, status.Error(codes.FailedPrecondition, lifecycle.ErrExpired.Error())
	}
	if err := s.validatePauseRuntimeReady(ctx, sandbox); err != nil {
		return nil, err
	}

	orchestrator, err := s.orchestrator()
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	releasePause := orchestrator.BeginFastPathPause(client.ObjectKeyFromObject(sandbox))
	defer releasePause()

	pauseCtx, cancelPause := context.WithTimeout(ctx, defaultFastPathPauseTimeout)
	defer cancelPause()

	updated, err := s.patchSandboxState(pauseCtx, sandbox, apiv1alpha2.SandboxStatePaused, request.RequestId, request.ExpectedGeneration, request.Sandbox.ExpectedUid, lifecycle.PauseOptions{Optimize: request.Optimize})
	if err != nil {
		return nil, err
	}
	if updated.Status.Runtime.State == apiv1alpha2.RuntimePublishing || updated.Status.Runtime.State == apiv1alpha2.RuntimePaused {
		return &fastpathv2.PauseSandboxResponse{Sandbox: s.sandboxInfoFromCRD(updated), Generation: updated.Generation}, nil
	}

	if updated.Status.Runtime.State != apiv1alpha2.RuntimePausing || updated.Status.Runtime.Checkpoint == nil {
		updated, err = s.captureAndPersistPauseCheckpoint(pauseCtx, orchestrator, updated)
		if err != nil {
			return nil, err
		}
	}

	finalized, err := s.releaseFastPathPausedRuntime(pauseCtx, orchestrator, updated)
	if err != nil {
		klog.FromContext(pauseCtx).Error(err, "Failed to release paused sandbox runtime")
		return nil, err
	}
	klog.FromContext(pauseCtx).Info("fastpath sandbox paused", "runtimeState", finalized.Status.Runtime.State)
	return &fastpathv2.PauseSandboxResponse{Sandbox: s.sandboxInfoFromCRD(finalized), Generation: finalized.Generation}, nil
}

func (s *Server) validatePauseRuntimeReady(ctx context.Context, sandbox *apiv1alpha2.Sandbox) error {
	switch sandbox.Status.Runtime.State {
	case apiv1alpha2.RuntimeStopped, apiv1alpha2.RuntimeFailed, apiv1alpha2.RuntimeStopping:
		return status.Errorf(codes.FailedPrecondition, "Sandbox runtime is %q; only a Ready runtime can be paused", sandbox.Status.Runtime.State)
	case apiv1alpha2.RuntimeReady:
		return nil
	case apiv1alpha2.RuntimePausing:
		if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused {
			return nil
		}
	}
	// The CR status is a lagging projection: confirm against the live
	// assigned Fastlet (mirroring CreateSandboxSnapshot) before rejecting.
	live, _, _, inspectErr := s.inspectAssignedSandbox(ctx, sandbox)
	if inspectErr != nil || live == nil || live.Runtime == nil || live.Runtime.State != fastpathv2.RuntimeState_RUNTIME_STATE_READY {
		return status.Errorf(codes.FailedPrecondition, "Sandbox runtime is %q; only a Ready runtime can be paused", sandbox.Status.Runtime.State)
	}
	return nil
}

func (s *Server) captureAndPersistPauseCheckpoint(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (*apiv1alpha2.Sandbox, error) {
	checkpointID := orchestration.PauseCheckpointID(sandbox)
	observed, callErr := orchestrator.CreateCheckpoint(ctx, sandbox, checkpointID)
	if callErr != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		// If a benign spec update (such as extending expireTime) incremented
		// metadata.generation while the pause was already in flight, adopt the
		// active checkpoint from the same PauseAttempt epoch instead of
		// rejecting and rolling back the in-flight pause.
		if activeID, activeObs, adopted := s.adoptActivePauseCheckpointOnCreateError(ctx, orchestrator, sandbox, checkpointID, callErr); adopted {
			checkpointID = activeID
			observed = activeObs
			callErr = nil
		}
	}
	if callErr != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		code, message, deterministic := pauseCheckpointRejection(callErr)
		if deterministic {
			s.rollbackPauseState(ctx, sandbox, false)
			return nil, status.Error(code, message)
		}
		return nil, status.Error(codes.Unavailable, message)
	}
	if !isPauseCheckpointTerminalOrConsumable(observed) {
		var waitErr error
		observed, waitErr = s.waitPauseCheckpointConsumable(ctx, orchestrator, sandbox, checkpointID)
		if waitErr != nil {
			return nil, waitErr
		}
	}
	if observed.Phase == fastletapi.SnapshotPhaseFailed {
		// Commit the generation-fenced rollback to Running BEFORE asking
		// Fastlet to thaw/delete the failed checkpoint so a concurrent waiter
		// cannot commit Checkpoint handoff behind a resumed source VM.
		if s.rollbackPauseState(ctx, sandbox, true) {
			if delErr := orchestrator.DeleteCheckpointWithCancel(ctx, sandbox, checkpointID, true); delErr != nil {
				var failure *fastletapi.FastletError
				if !errors.As(delErr, &failure) || failure.Code != fastletapi.ErrorNotFound {
					klog.FromContext(ctx).Error(delErr, "Failed checkpoint task cleanup deferred", "sandbox", sandbox.Name, "checkpointID", checkpointID)
				}
			}
		}
		return nil, failedPauseCheckpointError(observed)
	}

	publishState := apiv1alpha2.CheckpointPublishStatePublished
	if observed.Phase == fastletapi.SnapshotPhasePublishing && observed.LocalConsumable {
		publishState = apiv1alpha2.CheckpointPublishStatePublishing
	}
	return s.persistFastPathPauseCheckpoint(ctx, orchestrator, sandbox, checkpointID, observed, publishState)
}

func (s *Server) persistFastPathPauseCheckpoint(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
	checkpointID string,
	observed *fastletapi.SnapshotStatus,
	publishState apiv1alpha2.CheckpointPublishState,
) (*apiv1alpha2.Sandbox, error) {
	envelope, err := assignment.EffectiveAssignment(sandbox)
	if err != nil {
		return nil, grpcKubernetesError(err)
	}
	if envelope == nil {
		return nil, status.Error(codes.Unavailable, "Sandbox assignment is not ready")
	}
	now := metav1.Now()
	checkpoint := &apiv1alpha2.CheckpointStatus{
		CheckpointID:       checkpointID,
		ManifestRef:        observed.ManifestRef,
		ArtifactDigest:     observed.ArtifactDigest,
		SizeBytes:          observed.SizeBytes,
		PausedAt:           &now,
		FastletName:        envelope.FastletName,
		FastletPodUID:      types.UID(envelope.FastletPodUID),
		PublishState:       publishState,
		RuntimeInstanceID:  envelope.RuntimeInstanceID,
		InstanceGeneration: envelope.InstanceGeneration,
		AssignmentAttempt:  envelope.Attempt,
	}
	expectedPauseID := lifecycle.PauseID(sandbox)
	var supersededPublishing *apiv1alpha2.CheckpointStatus
	updated, err := s.patchSandboxStatus(ctx, client.ObjectKeyFromObject(sandbox), sandbox.UID, func(current *apiv1alpha2.Sandbox) error {
		if current.DeletionTimestamp != nil {
			return status.Error(codes.FailedPrecondition, "Sandbox is being deleted")
		}
		if current.Spec.State != apiv1alpha2.SandboxStatePaused ||
			resetRevisionAdvanced(sandbox, current) ||
			current.Status.Runtime.PauseAttempt != sandbox.Status.Runtime.PauseAttempt ||
			lifecycle.PauseID(current) != expectedPauseID {
			return errPauseSuperseded
		}
		return nil
	}, func(status *apiv1alpha2.SandboxStatus, generation int64) {
		if status.Runtime.Checkpoint != nil &&
			apiv1alpha2.NormalizeCheckpointPublishState(status.Runtime.Checkpoint.PublishState) == apiv1alpha2.CheckpointPublishStatePublishing &&
			status.Runtime.Checkpoint.CheckpointID != checkpointID {
			supersededPublishing = status.Runtime.Checkpoint.DeepCopy()
		}
		status.Runtime.Checkpoint = checkpoint.DeepCopy()
		if pausedExp := lifecycle.PausedExpiration(sandbox, s.retentionConfig()); pausedExp != nil {
			status.Runtime.PausedExpireTime = pausedExp
		}
		message := "Checkpoint is durable in the artifact store; releasing the runtime"
		suspendedReason := "CheckpointPublished"
		if publishState == apiv1alpha2.CheckpointPublishStatePublishing {
			message = "Checkpoint is locally consumable on the producing Fastlet; releasing the runtime"
			suspendedReason = "CheckpointLocalPublishing"
		}
		setFastPathSandboxStates(status, apiv1alpha2.RuntimePausing, apiv1alpha2.DataPlaneUnavailable, message)
		setFastPathSandboxCondition(status, orchestration.ConditionReady, metav1.ConditionFalse, generation, "Pausing", message)
		setFastPathSandboxCondition(status, apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, generation, suspendedReason, message)
	})
	if err != nil {
		return nil, s.handlePersistPauseCheckpointError(ctx, orchestrator, sandbox, checkpointID, err)
	}
	if supersededPublishing != nil {
		cancelTarget := sandbox.DeepCopy()
		cancelTarget.Status.Runtime.Checkpoint = supersededPublishing
		if delErr := orchestrator.DeleteCheckpointWithCancel(ctx, cancelTarget, supersededPublishing.CheckpointID, true); delErr != nil {
			var failure *fastletapi.FastletError
			if !errors.As(delErr, &failure) || failure.Code != fastletapi.ErrorNotFound {
				klog.FromContext(ctx).Error(delErr, "Superseded publishing checkpoint upload cancellation deferred",
					"sandbox", sandbox.Name, "checkpointID", supersededPublishing.CheckpointID)
			}
		}
	}
	return updated, nil
}

func resetRevisionAdvanced(before, current *apiv1alpha2.Sandbox) bool {
	if current.Spec.ResetRevision == nil {
		return false
	}
	return before.Spec.ResetRevision == nil || current.Spec.ResetRevision.After(before.Spec.ResetRevision.Time)
}

func (s *Server) adoptActivePauseCheckpointOnCreateError(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
	requestedCheckpointID string,
	createErr error,
) (string, *fastletapi.SnapshotStatus, bool) {
	var failure *fastletapi.FastletError
	if !errors.As(createErr, &failure) ||
		(failure.Code != fastletapi.ErrorSnapshotInProgress && failure.Code != fastletapi.ErrorRuntimeUnavailable) {
		return "", nil, false
	}
	runtimeObs, obsErr := orchestrator.ObserveRuntime(ctx, sandbox)
	if obsErr != nil || runtimeObs == nil || runtimeObs.ActiveCheckpointUID == "" || runtimeObs.ActiveCheckpointUID == requestedCheckpointID {
		return "", nil, false
	}
	if !orchestration.MatchesActivePauseAttempt(sandbox, runtimeObs.ActiveCheckpointUID) {
		return "", nil, false
	}
	observed, inspectErr := orchestrator.ObserveCheckpoint(ctx, sandbox, runtimeObs.ActiveCheckpointUID)
	if inspectErr != nil || observed == nil {
		return "", nil, false
	}
	return runtimeObs.ActiveCheckpointUID, observed, true
}

func (s *Server) handlePersistPauseCheckpointError(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpointID string, err error) error {
	if errors.Is(err, errPauseSuperseded) || apierrors.IsNotFound(err) || status.Code(err) == codes.Aborted || status.Code(err) == codes.FailedPrecondition {
		// Pause was canceled, deleted, or superseded by a recreated object
		// before committing checkpoint persistence. When superseded on a live
		// Sandbox, advance status.runtime.pauseAttempt via CAS BEFORE thawing
		// so no stalled waiter can commit this checkpoint across a
		// Paused -> Running -> Paused ABA cycle.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		allowThaw := true
		if errors.Is(err, errPauseSuperseded) {
			allowThaw = s.advancePauseAttemptFence(cleanupCtx, sandbox)
		}
		if allowThaw {
			if delErr := orchestrator.DeleteCheckpointWithCancel(cleanupCtx, sandbox, checkpointID, true); delErr != nil {
				var failure *fastletapi.FastletError
				if !errors.As(delErr, &failure) || failure.Code != fastletapi.ErrorNotFound {
					klog.FromContext(ctx).Error(delErr, "Superseded pause checkpoint cleanup deferred", "sandbox", sandbox.Name, "checkpointID", checkpointID)
				}
			}
		}
		if errors.Is(err, errPauseSuperseded) {
			return status.Error(codes.Aborted, errPauseSuperseded.Error())
		}
		if apierrors.IsNotFound(err) {
			return grpcKubernetesError(err)
		}
		return err
	}
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return grpcKubernetesError(err)
}

func (s *Server) waitPauseCheckpointConsumable(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpointID string) (*fastletapi.SnapshotStatus, error) {
	for attempt := 0; ; attempt++ {
		if err := waitPausePollTick(ctx, attempt); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		observed, obsErr := orchestrator.ObserveCheckpoint(ctx, sandbox, checkpointID)
		if obsErr != nil {
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			code, message, deterministic := pauseCheckpointRejection(obsErr)
			if deterministic {
				s.rollbackPauseState(ctx, sandbox, false)
				return nil, status.Error(code, message)
			}
			continue
		}
		if isPauseCheckpointTerminalOrConsumable(observed) {
			return observed, nil
		}
	}
}

func (s *Server) releaseFastPathPausedRuntime(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (*apiv1alpha2.Sandbox, error) {
	checkpoint := sandbox.Status.Runtime.Checkpoint
	if checkpoint == nil {
		return nil, status.Error(codes.FailedPrecondition, "Sandbox pause checkpoint is missing")
	}
	publishState := apiv1alpha2.NormalizeCheckpointPublishState(checkpoint.PublishState)
	updated, err := s.deleteFastPathPausedRuntime(ctx, orchestrator, sandbox, checkpoint, publishState)
	if err != nil {
		return nil, err
	}
	cleared, err := orchestrator.ClearAssignment(ctx, updated, false)
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return s.recoverConcurrentPauseRelease(ctx, sandbox, err)
	}
	if cleared.UID != sandbox.UID {
		return nil, status.Errorf(codes.Aborted, "Sandbox UID changed: expected %s, current %s", sandbox.UID, cleared.UID)
	}
	return s.finalizeFastPathPausedStatus(ctx, orchestrator, cleared, sandbox.UID, checkpoint, publishState)
}

// A failed JSON Patch test can produce a generic 422. Field validation
// failures must still surface even if another writer completed the pause.
func mayBePauseReleaseConflict(err error) bool {
	if apierrors.IsConflict(err) {
		return true
	}
	var apiStatus apierrors.APIStatus
	if !apierrors.IsInvalid(err) || !errors.As(err, &apiStatus) {
		return false
	}
	details := apiStatus.Status().Details
	return details == nil || len(details.Causes) == 0
}

func (s *Server) recoverConcurrentPauseRelease(ctx context.Context, paused *apiv1alpha2.Sandbox, clearErr error) (*apiv1alpha2.Sandbox, error) {
	if !mayBePauseReleaseConflict(clearErr) || paused.Annotations[assignment.AnnotationAssignment] == "" {
		return nil, grpcKubernetesError(clearErr)
	}
	key := client.ObjectKeyFromObject(paused)
	for attempt := 0; ; attempt++ {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return nil, grpcKubernetesError(clearErr)
		}
		if current.Annotations[assignment.AnnotationAssignment] == paused.Annotations[assignment.AnnotationAssignment] {
			return nil, grpcKubernetesError(clearErr)
		}
		if !samePauseRelease(paused, &current) || sandboxExpirationPending(&current, s.clockNow(), s.retentionConfig()) {
			return nil, status.Error(codes.Aborted, errPauseSuperseded.Error())
		}
		runtime := current.Status.Runtime
		placement := current.Status.Placement
		if placement.FastletName == "" && placement.FastletPodUID == "" {
			state := apiv1alpha2.NormalizeCheckpointPublishState(runtime.Checkpoint.PublishState)
			if runtime.State == apiv1alpha2.RuntimePaused && state == apiv1alpha2.CheckpointPublishStatePublished {
				return &current, nil
			}
			if runtime.State == apiv1alpha2.RuntimePublishing && state == apiv1alpha2.CheckpointPublishStatePublishing &&
				paused.Status.Runtime.Checkpoint.PublishState == state {
				return &current, nil
			}
		}
		// The controller removes the annotation before clearing placement and
		// publishing the final state. Only wait across that gap, without writing.
		if runtime.State != apiv1alpha2.RuntimePausing || attempt >= len(pausePollBackoff) {
			break
		}
		if err := waitPausePollTick(ctx, attempt); err != nil {
			return nil, status.FromContextError(err).Err()
		}
	}
	return nil, status.Error(codes.Aborted, clearErr.Error())
}

func samePauseRelease(paused, current *apiv1alpha2.Sandbox) bool {
	pauseID := lifecycle.PauseID(paused)
	checkpoint := current.Status.Runtime.Checkpoint
	return paused.UID != "" && current.UID == paused.UID && current.DeletionTimestamp == nil &&
		current.Spec.State == apiv1alpha2.SandboxStatePaused && !resetRevisionAdvanced(paused, current) &&
		pauseID != "" && lifecycle.PauseID(current) == pauseID &&
		current.Status.Runtime.PauseAttempt == paused.Status.Runtime.PauseAttempt &&
		checkpoint != nil && checkpoint.CheckpointID != "" && checkpoint.CheckpointID == paused.Status.Runtime.Checkpoint.CheckpointID &&
		current.Annotations[assignment.AnnotationAssignment] == ""
}

func (s *Server) deleteFastPathPausedRuntime(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpoint *apiv1alpha2.CheckpointStatus, publishState apiv1alpha2.CheckpointPublishState) (*apiv1alpha2.Sandbox, error) {
	envelope, err := assignment.AssignmentFromAnnotation(sandbox)
	if err != nil {
		return nil, grpcKubernetesError(err)
	}
	if envelope == nil {
		return sandbox, nil
	}
	// Mirror reconciler.ensureRuntimeDeleted: project the active assignment
	// into status before ClearAssignment so Attempt and RouteGeneration
	// advance even when PauseSandbox runs right after CreateSandbox.
	if sandbox.Status.Placement.FastletName == "" {
		projected, projErr := assignment.ProjectAssignmentToStatus(ctx, s.K8sClient, client.ObjectKeyFromObject(sandbox))
		if projErr != nil {
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return nil, grpcKubernetesError(projErr)
		}
		if projected.UID != sandbox.UID {
			return nil, status.Errorf(codes.Aborted, "Sandbox UID changed: expected %s, current %s", sandbox.UID, projected.UID)
		}
		sandbox = projected
	}
	if err := waitFastPathRuntimeDeleted(ctx, orchestrator, sandbox); err != nil {
		return nil, err
	}
	if publishState == apiv1alpha2.CheckpointPublishStatePublished {
		if delErr := orchestrator.DeleteCheckpoint(ctx, sandbox, checkpoint.CheckpointID); delErr != nil {
			var failure *fastletapi.FastletError
			if !errors.As(delErr, &failure) || failure.Code != fastletapi.ErrorNotFound {
				klog.FromContext(ctx).Error(delErr, "Checkpoint task cleanup deferred", "sandbox", sandbox.Name, "checkpointID", checkpoint.CheckpointID)
			}
		}
	}
	return sandbox, nil
}

func waitFastPathRuntimeDeleted(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) error {
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := waitPausePollTick(ctx, attempt-1); err != nil {
				return status.FromContextError(err).Err()
			}
		}
		released, delErr := orchestrator.DeletePausedRuntime(ctx, sandbox)
		if delErr != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			if errors.Is(delErr, orchestration.ErrAssignedFastletUnavailable) {
				return status.Error(codes.Unavailable, delErr.Error())
			}
			continue
		}
		if released {
			return nil
		}
		gone, inspectErr := orchestrator.RuntimeGone(ctx, sandbox)
		if gone {
			return nil
		}
		if inspectErr == nil {
			continue
		}
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		if errors.Is(inspectErr, orchestration.ErrAssignedFastletUnavailable) {
			return status.Error(codes.Unavailable, inspectErr.Error())
		}
	}
}

func (s *Server) finalizeFastPathPausedStatus(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	cleared *apiv1alpha2.Sandbox,
	expectedUID types.UID,
	checkpoint *apiv1alpha2.CheckpointStatus,
	publishState apiv1alpha2.CheckpointPublishState,
) (*apiv1alpha2.Sandbox, error) {
	checkpointID := ""
	if checkpoint != nil {
		checkpointID = checkpoint.CheckpointID
	}
	finalized, err := s.patchSandboxStatus(ctx, client.ObjectKeyFromObject(cleared), expectedUID, func(current *apiv1alpha2.Sandbox) error {
		if current.DeletionTimestamp != nil {
			return status.Error(codes.FailedPrecondition, "Sandbox is being deleted")
		}
		if checkpointID != "" && (current.Status.Runtime.Checkpoint == nil || current.Status.Runtime.Checkpoint.CheckpointID != checkpointID) {
			return status.Error(codes.Aborted, "Sandbox checkpoint was cleared or replaced by a concurrent reset or resume")
		}
		switch current.Status.Runtime.State {
		case apiv1alpha2.RuntimePausing, apiv1alpha2.RuntimePublishing, apiv1alpha2.RuntimePaused:
			return nil
		default:
			return status.Errorf(codes.Aborted, "Sandbox transitioned to %q during pause release", current.Status.Runtime.State)
		}
	}, func(status *apiv1alpha2.SandboxStatus, generation int64) {
		if pausedExp := lifecycle.PausedExpiration(cleared, s.retentionConfig()); pausedExp != nil {
			status.Runtime.PausedExpireTime = pausedExp
		}
		if publishState == apiv1alpha2.CheckpointPublishStatePublishing {
			message := "Checkpoint is locally consumable while uploading to the artifact store; runtime released"
			setFastPathSandboxStates(status, apiv1alpha2.RuntimePublishing, apiv1alpha2.DataPlaneUnavailable, message)
			setFastPathSandboxCondition(status, orchestration.ConditionReady, metav1.ConditionFalse, generation, "Publishing", message)
			setFastPathSandboxCondition(status, apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, generation, "CheckpointLocalPublishing", message)
			return
		}
		message := "Sandbox is paused; set spec.state=Running to resume from the checkpoint"
		setFastPathSandboxStates(status, apiv1alpha2.RuntimePaused, apiv1alpha2.DataPlaneUnavailable, message)
		setFastPathSandboxCondition(status, orchestration.ConditionReady, metav1.ConditionFalse, generation, "Suspended", message)
		setFastPathSandboxCondition(status, apiv1alpha2.SandboxConditionSuspended, metav1.ConditionTrue, generation, "CheckpointPublished", message)
	})
	if err != nil {
		if publishState == apiv1alpha2.CheckpointPublishStatePublishing && checkpoint != nil && orchestrator != nil &&
			(apierrors.IsNotFound(err) || status.Code(err) == codes.Aborted || status.Code(err) == codes.FailedPrecondition) {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			cancelTarget := cleared.DeepCopy()
			cancelTarget.Status.Runtime.Checkpoint = checkpoint.DeepCopy()
			if delErr := orchestrator.DeleteCheckpointWithCancel(cleanupCtx, cancelTarget, checkpoint.CheckpointID, true); delErr != nil {
				var failure *fastletapi.FastletError
				if !errors.As(delErr, &failure) || failure.Code != fastletapi.ErrorNotFound {
					klog.FromContext(ctx).Error(delErr, "Orphaned publishing checkpoint upload cancellation deferred",
						"sandbox", cleared.Name, "checkpointID", checkpoint.CheckpointID)
				}
			}
		}
		if status.Code(err) != codes.Unknown {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, grpcKubernetesError(err)
	}
	return finalized, nil
}

// rollbackPauseState reverts spec.state back to Running via generation-fenced
// CAS when checkpoint capture fails deterministically before the source VM is
// released, and advances status.runtime.pauseAttempt before returning true.
// Returns true only when durable Kubernetes state confirms this pause
// checkpoint was abandoned without committing Status.Runtime.Checkpoint and
// PauseAttempt has moved past paused.Status.Runtime.PauseAttempt (fencing
// concurrent or ABA-stalled waiters from committing handoff after thaw).
func (s *Server) rollbackPauseState(ctx context.Context, paused *apiv1alpha2.Sandbox, grantGrace bool) bool {
	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	key := client.ObjectKeyFromObject(paused)
	abandoned := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(rollbackCtx, key, &current); err != nil {
			abandoned = false
			return client.IgnoreNotFound(err)
		}
		if current.UID != paused.UID || current.DeletionTimestamp != nil || current.Status.Runtime.Checkpoint != nil {
			abandoned = false
			return nil
		}
		if current.Spec.State != apiv1alpha2.SandboxStatePaused {
			abandoned = true
			return nil
		}
		if current.Generation != paused.Generation {
			abandoned = false
			return nil
		}
		lifecycle.ApplyPauseRollback(&current, s.clockNow(), s.retentionConfig(), grantGrace)
		if current.Annotations != nil {
			delete(current.Annotations, assignment.AnnotationTraceParent)
			delete(current.Annotations, assignment.AnnotationTraceState)
			delete(current.Annotations, assignment.AnnotationTraceTarget)
			delete(current.Annotations, assignment.AnnotationPauseFence)
		}
		if err := s.K8sClient.Update(rollbackCtx, &current); err != nil {
			return err
		}
		abandoned = true
		return nil
	})
	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to roll back Sandbox spec.state after deterministic pause rejection", "sandbox", paused.Name)
		return false
	}
	if !abandoned {
		return false
	}
	return s.advancePauseAttemptFence(rollbackCtx, paused)
}

// advancePauseAttemptFence durably advances status.runtime.pauseAttempt past
// paused.Status.Runtime.PauseAttempt via Status CAS (without committing a
// checkpoint) so no concurrent or ABA-stalled FastPath waiter can commit the
// abandoned checkpoint after Fastlet thaws the source VM.
func (s *Server) advancePauseAttemptFence(ctx context.Context, paused *apiv1alpha2.Sandbox) bool {
	key := client.ObjectKeyFromObject(paused)
	fenced := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			fenced = false
			return client.IgnoreNotFound(err)
		}
		if current.UID != paused.UID || current.DeletionTimestamp != nil || current.Status.Runtime.Checkpoint != nil {
			fenced = false
			return nil
		}
		if current.Status.Runtime.PauseAttempt != paused.Status.Runtime.PauseAttempt {
			fenced = true
			return nil
		}
		if current.Status.Runtime.PauseAttempt < 1 {
			current.Status.Runtime.PauseAttempt = 1
		}
		current.Status.Runtime.PauseAttempt++
		current.Status.Runtime.PausedExpireTime = nil
		if err := s.K8sClient.Status().Update(ctx, &current); err != nil {
			return err
		}
		fenced = true
		return nil
	})
	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to advance PauseAttempt abandonment fence before checkpoint thaw", "sandbox", paused.Name)
		return false
	}
	return fenced
}

func isPauseCheckpointTerminalOrConsumable(observed *fastletapi.SnapshotStatus) bool {
	if observed == nil {
		return false
	}
	switch observed.Phase {
	case fastletapi.SnapshotPhaseSucceeded, fastletapi.SnapshotPhaseFailed:
		return true
	case fastletapi.SnapshotPhasePublishing:
		return observed.LocalConsumable
	default:
		return false
	}
}

// pauseCheckpointRejection classifies Fastlet CreateCheckpoint/ObserveCheckpoint
// errors on the synchronous FastPath RPC. Deterministic rejections roll
// spec.state back to Running before runtime release: unlike the declarative
// reconciler (which waits on ErrorSnapshotInProgress until a concurrent dump
// window closes), the synchronous RPC surfaces ErrorSnapshotInProgress
// immediately as FailedPrecondition (mirroring CreateSandboxSnapshot) so
// callers do not block behind an unrelated snapshot.
func pauseCheckpointRejection(err error) (codes.Code, string, bool) {
	var failure *fastletapi.FastletError
	if !errors.As(err, &failure) {
		return codes.Unavailable, err.Error(), false
	}
	switch failure.Code {
	case fastletapi.ErrorSnapshotUnsupported:
		return codes.Unimplemented, failure.Error(), true
	case fastletapi.ErrorSnapshotInProgress:
		return codes.FailedPrecondition, failure.Error(), true
	case fastletapi.ErrorNotFound:
		return codes.NotFound, failure.Error(), true
	case fastletapi.ErrorConflict, fastletapi.ErrorStaleAssignment, fastletapi.ErrorStaleGeneration, fastletapi.ErrorGenerationFenced:
		return codes.Aborted, failure.Error(), true
	default:
		return codes.Unavailable, failure.Error(), false
	}
}

func failedPauseCheckpointError(observed *fastletapi.SnapshotStatus) error {
	message := "Sandbox checkpoint failed"
	reason := ""
	if observed != nil {
		reason = observed.Reason
		if observed.Message != "" {
			message = observed.Message
		}
	}
	switch reason {
	case "InsufficientStorage":
		return status.Error(codes.ResourceExhausted, message)
	case string(fastletapi.ErrorSnapshotUnsupported):
		return status.Error(codes.Unimplemented, message)
	case string(fastletapi.ErrorSnapshotInProgress):
		return status.Error(codes.FailedPrecondition, message)
	case string(fastletapi.ErrorNotFound):
		return status.Error(codes.NotFound, message)
	case string(fastletapi.ErrorConflict), string(fastletapi.ErrorStaleAssignment), string(fastletapi.ErrorStaleGeneration), string(fastletapi.ErrorGenerationFenced):
		return status.Error(codes.Aborted, message)
	default:
		return status.Error(codes.Internal, message)
	}
}

func waitPausePollTick(ctx context.Context, attempt int) error {
	delay := pausePollBackoff[min(attempt, len(pausePollBackoff)-1)]
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *Server) patchSandboxStatus(
	ctx context.Context,
	key client.ObjectKey,
	expectedUID types.UID,
	validate func(*apiv1alpha2.Sandbox) error,
	mutate func(*apiv1alpha2.SandboxStatus, int64),
) (*apiv1alpha2.Sandbox, error) {
	var result *apiv1alpha2.Sandbox
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			return err
		}
		if expectedUID != "" && current.UID != expectedUID {
			return status.Errorf(codes.Aborted, "Sandbox UID changed: expected %s, current %s", expectedUID, current.UID)
		}
		if validate != nil {
			if err := validate(&current); err != nil {
				return err
			}
		}
		before := current.DeepCopy().Status
		mutate(&current.Status, current.Generation)
		current.Status.ObservedGeneration = current.Generation
		if reflect.DeepEqual(before, current.Status) {
			result = current.DeepCopy()
			return nil
		}
		if err := s.K8sClient.Status().Update(ctx, &current); err != nil {
			return err
		}
		result = current.DeepCopy()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func setFastPathSandboxStates(status *apiv1alpha2.SandboxStatus, runtimeState apiv1alpha2.RuntimeState, dataPlaneState apiv1alpha2.DataPlaneState, message string) {
	now := metav1.Now()
	if status.Runtime.State != runtimeState || status.Runtime.Message != message || status.Runtime.LastTransitionTime == nil {
		status.Runtime.LastTransitionTime = &now
	}
	status.Runtime.State, status.Runtime.Message = runtimeState, message
	if status.DataPlane.State != dataPlaneState || status.DataPlane.Message != message || status.DataPlane.LastTransitionTime == nil {
		status.DataPlane.LastTransitionTime = &now
	}
	status.DataPlane.State, status.DataPlane.Message = dataPlaneState, message
}

func setFastPathSandboxCondition(status *apiv1alpha2.SandboxStatus, condType string, condStatus metav1.ConditionStatus, generation int64, reason, message string) {
	apiMeta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type: condType, Status: condStatus, Reason: reason, Message: message,
		ObservedGeneration: generation, LastTransitionTime: metav1.Now(),
	})
}

type resumeLifecycleSnapshot struct {
	expireTime *metav1.Time
	pause      string
	hasPause   bool
	resume     string
	hasResume  bool
	grace      string
	hasGrace   bool
}

func snapshotResumeLifecycle(sandbox *apiv1alpha2.Sandbox) resumeLifecycleSnapshot {
	snap := resumeLifecycleSnapshot{
		expireTime: sandbox.Spec.ExpireTime.DeepCopy(),
	}
	if sandbox.Annotations != nil {
		snap.pause, snap.hasPause = sandbox.Annotations[lifecycle.AnnotationPause]
		snap.resume, snap.hasResume = sandbox.Annotations[lifecycle.AnnotationResume]
		snap.grace, snap.hasGrace = sandbox.Annotations[lifecycle.AnnotationPauseGraceApplied]
	}
	return snap
}

func restoreAnnotation(annotations map[string]string, key, value string, present bool) {
	if present {
		annotations[key] = value
		return
	}
	delete(annotations, key)
}

type acceptedResume struct {
	sandbox        *apiv1alpha2.Sandbox
	candidates     []placement.FastletInfo
	assignment     assignment.AssignmentEnvelope
	parameters     orchestration.RuntimeParameters
	affinity       placement.FastletAffinity
	priorLifecycle resumeLifecycleSnapshot
}

func (s *Server) durableSandboxFromReference(ctx context.Context, reference *fastpathv2.SandboxReference, expectedGeneration int64) (*apiv1alpha2.Sandbox, error) {
	if reference == nil {
		return nil, status.Error(codes.InvalidArgument, "sandbox reference is required")
	}
	if expectedGeneration < 0 {
		return nil, status.Error(codes.InvalidArgument, "expected_generation cannot be negative")
	}
	if reference.NamespacedName == nil || reference.NamespacedName.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "namespaced_name.name is required")
	}
	namespace := reference.NamespacedName.Namespace
	if namespace == "" {
		namespace = s.defaultNamespace()
	}
	var sandbox apiv1alpha2.Sandbox
	if err := s.K8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: reference.NamespacedName.Name}, &sandbox); err != nil {
		return nil, grpcKubernetesError(err)
	}
	if err := checkReferenceUID(&sandbox, reference.ExpectedUid); err != nil {
		return nil, err
	}
	return &sandbox, nil
}

func sandboxResetPending(sandbox *apiv1alpha2.Sandbox) bool {
	if sandbox == nil || sandbox.Spec.ResetRevision == nil {
		return false
	}
	return sandbox.Status.Runtime.AcceptedResetRevision == nil ||
		sandbox.Spec.ResetRevision.After(sandbox.Status.Runtime.AcceptedResetRevision.Time)
}

func sandboxExpirationPending(sandbox *apiv1alpha2.Sandbox, now time.Time, cfg lifecycle.RetentionConfig) bool {
	if sandbox == nil {
		return false
	}
	return sandbox.Annotations[lifecycle.AnnotationExpiration] != "" ||
		lifecycle.PausedExpired(sandbox) ||
		lifecycle.Expired(sandbox, now, cfg)
}

func validateResumePreconditions(sandbox *apiv1alpha2.Sandbox, request *fastpathv2.ResumeSandboxRequest, now time.Time, cfg lifecycle.RetentionConfig) (alreadyRunning bool, err error) {
	if sandbox.DeletionTimestamp != nil {
		return false, status.Error(codes.FailedPrecondition, "Sandbox is being deleted")
	}
	// Terminal runtimes (including Failed/CheckpointPublishLost/Stopped) cannot
	// be resumed; surface an explicit error rather than flipping spec.state into
	// a silent no-op.
	if err := checkResumableRuntimeState(sandbox.Status.Runtime.State); err != nil {
		return false, err
	}
	if sandboxResetPending(sandbox) {
		return false, status.Error(codes.FailedPrecondition, "Sandbox reset is pending; cannot resume from the previous checkpoint")
	}
	// Recognize replays of an already-accepted Resume BEFORE rejecting on
	// pre-update generation or revalidating the explicit deadline against the
	// current clock.
	if sandbox.Spec.State != apiv1alpha2.SandboxStatePaused {
		return true, nil
	}
	if err := checkExpectedGeneration(sandbox, request.ExpectedGeneration); err != nil {
		return false, err
	}
	if sandboxExpirationPending(sandbox, now, cfg) {
		return false, status.Error(codes.FailedPrecondition, "Sandbox paused checkpoint retention has expired")
	}
	checkpoint := sandbox.Status.Runtime.Checkpoint
	if checkpoint == nil {
		if sandbox.Status.Runtime.State == apiv1alpha2.RuntimePaused || sandbox.Status.Runtime.State == apiv1alpha2.RuntimePublishing {
			return false, status.Error(codes.FailedPrecondition, "Sandbox has no recorded checkpoint; resume is impossible, use resetRevision to start a fresh instance")
		}
		// A retry for an older checkpoint must not cancel a new pause during capture.
		if request.ExpectedCheckpointId != "" {
			return false, status.Errorf(codes.Aborted, "checkpoint changed: expected %s, no checkpoint recorded", request.ExpectedCheckpointId)
		}
		if request.ExpiresAtUnixSeconds != nil {
			return false, status.Error(codes.FailedPrecondition, "explicit resume deadline requires a recorded checkpoint")
		}
	} else if request.ExpectedCheckpointId != "" && request.ExpectedCheckpointId != checkpoint.CheckpointID {
		return false, status.Errorf(codes.Aborted, "checkpoint changed: expected %s, current %s", request.ExpectedCheckpointId, checkpoint.CheckpointID)
	}
	if request.ExpiresAtUnixSeconds != nil {
		if *request.ExpiresAtUnixSeconds <= 0 || !time.Unix(*request.ExpiresAtUnixSeconds, 0).After(now) {
			return false, status.Error(codes.InvalidArgument, lifecycle.ErrInvalidResumeDeadline.Error())
		}
	}
	return false, nil
}

func (s *Server) ResumeSandbox(ctx context.Context, request *fastpathv2.ResumeSandboxRequest) (*fastpathv2.ResumeSandboxResponse, error) {
	started := time.Now()
	if request == nil || request.Sandbox == nil {
		return nil, status.Error(codes.InvalidArgument, "sandbox reference is required")
	}
	if request.RequestId != "" {
		if err := ValidateRequestID(request.RequestId); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	sandbox, err := s.durableSandboxFromReference(ctx, request.Sandbox, request.ExpectedGeneration)
	if err != nil {
		return nil, err
	}
	ctx = observability.WithIdentity(ctx, observability.Identity{
		RequestID: request.RequestId, Namespace: sandbox.Namespace, SandboxName: sandbox.Name, SandboxUID: string(sandbox.UID),
	})
	alreadyRunning, err := validateResumePreconditions(sandbox, request, s.clockNow(), s.retentionConfig())
	if err != nil {
		return nil, err
	}
	if alreadyRunning {
		return s.handleResumeAlreadyRunning(sandbox, request)
	}
	existingEnvelope, envErr := assignment.AssignmentFromAnnotation(sandbox)
	if envErr != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "read Sandbox assignment: %v", envErr)
	}
	// Pre-release pause-cancel (no checkpoint yet, runtime still releasing in
	// Pausing, or live assignment still present) or unconfigured orchestrator:
	// commit the desired-state and lifecycle transition without issuing a new placement.
	if sandbox.Status.Runtime.Checkpoint == nil || sandbox.Status.Runtime.State == apiv1alpha2.RuntimePausing || existingEnvelope != nil || s.Orchestrator == nil {
		updated, patchErr := s.commitResumeSandbox(ctx, sandbox, request)
		if patchErr != nil {
			return nil, patchErr
		}
		klog.FromContext(ctx).Info("fastpath sandbox resume requested")
		return &fastpathv2.ResumeSandboxResponse{Sandbox: s.sandboxInfoFromCRD(updated), Generation: updated.Generation}, nil
	}
	return s.executeFastPathResume(ctx, s.Orchestrator, sandbox, request, started)
}

func (s *Server) executeFastPathResume(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
	request *fastpathv2.ResumeSandboxRequest,
	started time.Time,
) (*fastpathv2.ResumeSandboxResponse, error) {
	releaseResume := orchestrator.BeginFastPathResume(client.ObjectKeyFromObject(sandbox))
	defer releaseResume()

	// Repair a lingering status-only placement projection left by a crash
	// between annotation removal and status clearing before writing a new
	// assignment.
	if sandbox.Status.Placement.FastletName != "" {
		cleared, clearErr := orchestrator.ClearAssignment(ctx, sandbox, false)
		if clearErr != nil {
			return nil, grpcKubernetesError(clearErr)
		}
		if cleared.UID != sandbox.UID {
			return nil, status.Errorf(codes.Aborted, "Sandbox UID changed: expected %s, current %s", sandbox.UID, cleared.UID)
		}
		sandbox = cleared
	}

	pool, err := s.getPool(ctx, sandbox.Namespace, sandbox.Spec.PoolRef)
	if err != nil {
		return nil, err
	}
	resuming := sandbox.DeepCopy()
	resuming.Spec.State = apiv1alpha2.SandboxStateRunning
	parameters, err := fastPathRuntimeParameters(pool, resuming)
	if err != nil {
		return nil, grpcResumeAffinityError(err)
	}
	orchestrator.UseCompatibleFastlets(&parameters, pool)
	if err := assignment.ValidateResolvedResourceAnnotations(resuming, pool.Spec.SandboxResources.Hash(), parameters.ResolvedResources); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	affinity := fastPathResumeAffinity(resuming.Status.Runtime.Checkpoint)
	candidates, err := s.selectFastletsForResume(orchestrator, resuming, parameters, affinity)
	if err != nil {
		return nil, err
	}

	committed, envelope, priorLifecycle, needsRestore, err := s.commitResumeIntentAndAssignment(ctx, sandbox, pool, parameters, candidates[0], request)
	if err != nil {
		return nil, err
	}
	if !needsRestore {
		klog.FromContext(ctx).Info("fastpath sandbox resume requested")
		return &fastpathv2.ResumeSandboxResponse{Sandbox: s.sandboxInfoFromCRD(committed), Generation: committed.Generation}, nil
	}

	accepted := &acceptedResume{
		sandbox:        committed,
		candidates:     candidates,
		assignment:     envelope,
		parameters:     parameters,
		affinity:       affinity,
		priorLifecycle: priorLifecycle,
	}
	runtimeStarted := time.Now()
	observed, err := s.provisionResumedRuntime(ctx, orchestrator, accepted)
	if err != nil {
		return nil, err
	}
	if observed.Runtime.State == fastletapi.RuntimeStateFailed && observed.Runtime.CheckpointPreserved {
		msg := strings.TrimSpace(observed.Runtime.Message)
		if msg == "" {
			msg = "Sandbox resume aborted before VM launch"
		}
		if rbErr := s.rollbackRejectedResume(ctx, orchestrator, accepted, errors.New(msg)); rbErr != nil {
			return nil, rbErr
		}
		return nil, status.Error(codes.FailedPrecondition, msg)
	}
	updated, prevPublishing, err := s.projectFastPathResumeStatus(ctx, orchestrator, accepted.sandbox, accepted.assignment, observed)
	if err != nil {
		return nil, err
	}
	cancelSupersededResumeUpload(ctx, orchestrator, updated, prevPublishing)
	klog.FromContext(ctx).Info("fastpath sandbox resumed",
		"runtimeState", updated.Status.Runtime.State, "fastlet", accepted.assignment.FastletName,
		"total", time.Since(started).String(), "runtime", time.Since(runtimeStarted).String())
	if observed.Runtime.State == fastletapi.RuntimeStateReady {
		return &fastpathv2.ResumeSandboxResponse{Sandbox: s.sandboxInfoFromFastlet(updated, observed), Generation: updated.Generation}, nil
	}
	return &fastpathv2.ResumeSandboxResponse{Sandbox: s.sandboxInfoFromCRD(updated), Generation: updated.Generation}, nil
}

func cancelSupersededResumeUpload(ctx context.Context, orchestrator *orchestration.Orchestrator, updated *apiv1alpha2.Sandbox, prevPublishing *apiv1alpha2.CheckpointStatus) {
	if prevPublishing == nil {
		return
	}
	cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	cancelTarget := updated.DeepCopy()
	cancelTarget.Status.Runtime.Checkpoint = prevPublishing
	if cancelErr := orchestrator.DeleteCheckpointWithCancel(cancelCtx, cancelTarget, prevPublishing.CheckpointID, true); cancelErr != nil {
		var failure *fastletapi.FastletError
		if !errors.As(cancelErr, &failure) || failure.Code != fastletapi.ErrorNotFound {
			klog.FromContext(ctx).Error(cancelErr, "Superseded publishing checkpoint upload cancellation deferred",
				"sandbox", updated.Name, "checkpointID", prevPublishing.CheckpointID)
		}
	}
}

func fastPathResumeAffinity(checkpoint *apiv1alpha2.CheckpointStatus) placement.FastletAffinity {
	if checkpoint == nil {
		return placement.FastletAffinity{}
	}
	if apiv1alpha2.NormalizeCheckpointPublishState(checkpoint.PublishState) == apiv1alpha2.CheckpointPublishStatePublishing {
		return placement.FastletAffinity{
			Mode:        placement.AffinityRequired,
			FastletName: checkpoint.FastletName,
			PodUID:      string(checkpoint.FastletPodUID),
		}
	}
	if checkpoint.FastletName == "" {
		return placement.FastletAffinity{}
	}
	return placement.FastletAffinity{
		Mode:        placement.AffinityPreferred,
		FastletName: checkpoint.FastletName,
		PodUID:      string(checkpoint.FastletPodUID),
	}
}

func (s *Server) selectFastletsForResume(
	orchestrator *orchestration.Orchestrator,
	resuming *apiv1alpha2.Sandbox,
	parameters orchestration.RuntimeParameters,
	affinity placement.FastletAffinity,
) ([]placement.FastletInfo, error) {
	rankedFastlets, err := orchestrator.FastPathCandidatesWithAffinity(resuming, string(resuming.UID), parameters, nil, affinity)
	if err != nil {
		return nil, grpcResumeAffinityError(err)
	}
	rankedFastlets = compatibleCandidates(rankedFastlets, parameters.FastletRevision)
	if len(rankedFastlets) == 0 {
		if affinity.Mode == placement.AffinityRequired {
			return nil, status.Error(codes.FailedPrecondition, "required Fastlet does not have the current Pool compatibility revision")
		}
		return nil, status.Error(codes.ResourceExhausted, "no Fastlet has the current Pool compatibility revision")
	}
	return rankedFastlets, nil
}

// commitResumeIntentAndAssignment atomically commits spec.state=Running, the
// new durable assignment annotation, resolved resource annotations, and the
// cleanup finalizer in one fenced Kubernetes Update.
func (s *Server) commitResumeIntentAndAssignment(
	ctx context.Context,
	initial *apiv1alpha2.Sandbox,
	pool *apiv1alpha2.SandboxPool,
	parameters orchestration.RuntimeParameters,
	candidate placement.FastletInfo,
	request *fastpathv2.ResumeSandboxRequest,
) (*apiv1alpha2.Sandbox, assignment.AssignmentEnvelope, resumeLifecycleSnapshot, bool, error) {
	runtimeInstanceID, err := idgen.GenerateRequestID()
	if err != nil {
		return nil, assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, status.Errorf(codes.Internal, "generate runtime instance ID: %v", err)
	}
	key := client.ObjectKeyFromObject(initial)
	var (
		committed      apiv1alpha2.Sandbox
		envelope       assignment.AssignmentEnvelope
		priorLifecycle resumeLifecycleSnapshot
		needsRestore   bool
	)
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			return err
		}
		nextEnvelope, prior, restore, mutated, prepErr := s.prepareResumeCommit(ctx, &current, initial.UID, pool, parameters, candidate, runtimeInstanceID, request, s.clockNow())
		if prepErr != nil {
			return prepErr
		}
		if mutated {
			if err := s.K8sClient.Update(ctx, &current); err != nil {
				return err
			}
		}
		committed, envelope, priorLifecycle, needsRestore = current, nextEnvelope, prior, restore
		return nil
	})
	if err != nil {
		if status.Code(err) != codes.Unknown {
			return nil, assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, err
		}
		if ctx.Err() != nil {
			return nil, assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, status.FromContextError(ctx.Err()).Err()
		}
		return nil, assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, grpcKubernetesError(err)
	}
	return &committed, envelope, priorLifecycle, needsRestore, nil
}

func (s *Server) prepareResumeCommit(
	ctx context.Context,
	current *apiv1alpha2.Sandbox,
	expectedUID types.UID,
	pool *apiv1alpha2.SandboxPool,
	parameters orchestration.RuntimeParameters,
	candidate placement.FastletInfo,
	runtimeInstanceID string,
	request *fastpathv2.ResumeSandboxRequest,
	now time.Time,
) (envelope assignment.AssignmentEnvelope, prior resumeLifecycleSnapshot, needsRestore, mutated bool, err error) {
	if current.UID != expectedUID {
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, status.Errorf(codes.Aborted, "Sandbox UID changed: expected %s, current %s", expectedUID, current.UID)
	}
	if err := checkReferenceUID(current, request.Sandbox.ExpectedUid); err != nil {
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, err
	}
	cfg := s.retentionConfig()
	alreadyRunning, err := validateResumePreconditions(current, request, now, cfg)
	if err != nil {
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, err
	}
	if alreadyRunning {
		if _, err := s.handleResumeAlreadyRunning(current, request); err != nil {
			return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, err
		}
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, nil
	}
	existingEnvelope, envErr := assignment.AssignmentFromAnnotation(current)
	if envErr != nil {
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, status.Errorf(codes.FailedPrecondition, "read Sandbox assignment: %v", envErr)
	}
	prior = snapshotResumeLifecycle(current)
	checkpoint := current.Status.Runtime.Checkpoint
	if err := s.applyResumeCheckpointTransition(current, request, now, cfg); err != nil {
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, err
	}
	if err := applyPauseFenceAnnotation(current, apiv1alpha2.SandboxStateRunning, request.RequestId); err != nil {
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, err
	}
	applyStateTraceAnnotations(ctx, current, apiv1alpha2.SandboxStateRunning)
	if checkpoint == nil || current.Status.Runtime.State == apiv1alpha2.RuntimePausing || existingEnvelope != nil {
		return assignment.AssignmentEnvelope{}, prior, false, true, nil
	}
	if apiv1alpha2.NormalizeCheckpointPublishState(checkpoint.PublishState) == apiv1alpha2.CheckpointPublishStatePublishing &&
		(candidate.PodName != checkpoint.FastletName || candidate.PodUID != string(checkpoint.FastletPodUID)) {
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, status.Error(codes.Aborted, "Sandbox checkpoint changed concurrently during resume")
	}
	if err := validateResumeResourceIntent(current, pool, parameters); err != nil {
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, err
	}
	attempt := max(current.Status.Placement.Attempt, checkpoint.AssignmentAttempt) + 1
	generation := max(current.Status.Runtime.Generation, checkpoint.InstanceGeneration, apiv1alpha2.InitialInstanceGeneration)
	routeGeneration := max(current.Status.DataPlane.RouteGeneration, int64(1))
	desired, envBuildErr := orchestration.AssignmentForCandidate(candidate, attempt, generation, routeGeneration, runtimeInstanceID)
	if envBuildErr != nil {
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, status.Errorf(codes.FailedPrecondition, "invalid Fastlet candidate: %v", envBuildErr)
	}
	if !slices.Contains(current.Finalizers, assignment.CleanupFinalizer) {
		current.Finalizers = append(current.Finalizers, assignment.CleanupFinalizer)
	}
	if err := assignment.SetAssignmentAnnotation(current, desired); err != nil {
		return assignment.AssignmentEnvelope{}, resumeLifecycleSnapshot{}, false, false, status.Errorf(codes.Internal, "encode assignment: %v", err)
	}
	assignment.ProjectResolvedResourceAnnotations(current, pool.Spec.SandboxResources.Hash(), parameters.ResolvedResources)
	return desired, prior, true, true, nil
}

func validateResumeResourceIntent(current *apiv1alpha2.Sandbox, pool *apiv1alpha2.SandboxPool, selected orchestration.RuntimeParameters) error {
	resolvedParams, err := fastPathRuntimeParameters(pool, current)
	if err != nil {
		return grpcResumeAffinityError(err)
	}
	if err := assignment.ValidateResolvedResourceAnnotations(current, pool.Spec.SandboxResources.Hash(), resolvedParams.ResolvedResources); err != nil {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if !reflect.DeepEqual(resolvedParams.ResolvedResources, selected.ResolvedResources) {
		return status.Error(codes.Aborted, "Sandbox resources changed concurrently during resume")
	}
	return nil
}

func (s *Server) provisionResumedRuntime(ctx context.Context, orchestrator *orchestration.Orchestrator, accepted *acceptedResume) (*fastletapi.SandboxStatus, error) {
	tried := make(map[placement.FastletID]struct{})
	requiredAffinity := hasRequiredResumeAffinity(accepted)
	for index := 0; index < len(accepted.candidates) && len(tried) < maxCreateCandidateAttempts; index++ {
		candidate := accepted.candidates[index]
		if _, duplicate := tried[candidate.ID]; duplicate {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		tried[candidate.ID] = struct{}{}
		if index > 0 {
			orchestration.RecordTopKRetry("attempt")
			if err := s.advanceResumeAssignment(ctx, orchestrator, accepted, candidate); err != nil {
				return nil, err
			}
		}
		response, callErr := orchestrator.CreateRuntimeOnCandidateWithCompletion(
			ctx, accepted.sandbox, candidate, accepted.assignment, fastletapi.CreateCompletionReady, accepted.parameters,
		)
		if callErr == nil && response != nil && response.Sandbox != nil {
			return response.Sandbox, nil
		}
		if callErr == nil {
			return nil, status.Error(codes.Unavailable, "Fastlet Create returned no Sandbox observation; Sandbox resume intent is persisted for Controller recovery")
		}
		retryNext, err := s.handleResumeCandidateFailure(ctx, orchestrator, accepted, candidate, index, tried, callErr, requiredAffinity)
		if !retryNext {
			return nil, err
		}
	}
	return nil, status.Error(codes.ResourceExhausted, orchestration.ErrNoCandidate.Error())
}

func (s *Server) handleResumeCandidateFailure(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	accepted *acceptedResume,
	candidate placement.FastletInfo,
	index int,
	tried map[placement.FastletID]struct{},
	callErr error,
	requiredAffinity bool,
) (bool, error) {
	if ctx.Err() != nil {
		return false, status.FromContextError(ctx.Err()).Err()
	}
	if requiredAffinity {
		return false, s.handleRequiredAffinityResumeFailure(ctx, orchestrator, accepted, callErr)
	}
	if orchestration.IsTerminalSandboxActionFailure(callErr) {
		return false, status.Errorf(codes.FailedPrecondition, "Sandbox Action failed: %v", callErr)
	}
	if !orchestration.IsCandidateRejection(callErr) && !errors.Is(callErr, orchestration.ErrLocalReservationConflict) {
		return false, status.Errorf(codes.Unavailable, "Sandbox resume intent is persisted and Controller will retry: %v", callErr)
	}
	if isNodeRuntimeUnavailableRejection(callErr) && candidate.NodeName != "" {
		accepted.candidates = pruneCandidatesOnNode(accepted.candidates, index, candidate.NodeName)
	}
	hasBudget := len(tried) < maxCreateCandidateAttempts
	if index+1 == len(accepted.candidates) && hasBudget {
		if err := s.refreshResumeCandidates(orchestrator, accepted, candidate, tried); err != nil {
			return false, err
		}
	}
	if index+1 < len(accepted.candidates) && hasBudget {
		orchestration.RecordTopKRetry("candidate_rejected")
		klog.FromContext(ctx).Info("fastlet resume candidate rejected; advancing to the next candidate",
			"fastlet", candidate.ID, "sandbox", accepted.sandbox.Name, "err", callErr)
		return true, nil
	}
	if err := s.rollbackRejectedResume(ctx, orchestrator, accepted, callErr); err != nil {
		return false, err
	}
	return false, status.Errorf(codes.ResourceExhausted, "all Fastlet candidates rejected admission: %v", callErr)
}

func hasRequiredResumeAffinity(accepted *acceptedResume) bool {
	if accepted == nil {
		return false
	}
	if _, required, err := orchestration.RequiredAffinity(accepted.sandbox); err == nil {
		return required
	}
	return accepted.affinity.Mode == placement.AffinityRequired
}

func (s *Server) handleRequiredAffinityResumeFailure(ctx context.Context, orchestrator *orchestration.Orchestrator, accepted *acceptedResume, callErr error) error {
	if orchestration.IsTerminalSandboxActionFailure(callErr) {
		if fastletapi.CreateDispositionFromError(callErr) == fastletapi.CreateDispositionRejectedBeforeSideEffects {
			if err := s.rollbackRejectedResume(ctx, orchestrator, accepted, callErr); err != nil {
				return err
			}
		}
		return status.Errorf(codes.FailedPrecondition, "Sandbox Action failed: %v", callErr)
	}
	var affinityErr *placement.AffinityRejectionError
	if errors.As(callErr, &affinityErr) {
		if err := s.rollbackRejectedResume(ctx, orchestrator, accepted, callErr); err != nil {
			return err
		}
		return grpcAffinityRejectionError(affinityErr)
	}
	var failure *fastletapi.FastletError
	if !errors.As(callErr, &failure) {
		return status.Errorf(codes.Unavailable, "Sandbox resume intent is persisted and Controller will retry: %v", callErr)
	}
	rejectedBeforeSideEffects := fastletapi.CreateDispositionFromError(callErr) == fastletapi.CreateDispositionRejectedBeforeSideEffects
	code, msg, matched := classifyRequiredAffinityFastletError(failure, callErr, rejectedBeforeSideEffects)
	if !matched {
		return status.Errorf(codes.Unavailable, "Sandbox resume intent is persisted and Controller will retry: %v", callErr)
	}
	if rejectedBeforeSideEffects {
		if err := s.rollbackRejectedResume(ctx, orchestrator, accepted, callErr); err != nil {
			return err
		}
	}
	return status.Error(code, msg)
}

func (s *Server) refreshResumeCandidates(
	orchestrator *orchestration.Orchestrator,
	accepted *acceptedResume,
	candidate placement.FastletInfo,
	tried map[placement.FastletID]struct{},
) error {
	parameters := orchestration.RuntimeParameters{
		RuntimeName: candidate.RuntimeName, RuntimeProfileHash: accepted.assignment.RuntimeProfileHash,
		ResourceProfileHash: accepted.assignment.ResourceProfileHash, InfraRevision: accepted.assignment.InfraRevision,
		FastletRevision: candidate.FastletRevision,
		ResourceMode:    accepted.parameters.ResourceMode,
		ResourceDemand:  accepted.parameters.ResourceDemand,
	}
	if accepted.parameters.PoolUID != "" {
		parameters = accepted.parameters
	}
	more, selectionErr := orchestrator.FastPathCandidatesMatching(accepted.sandbox, string(accepted.sandbox.UID), parameters, tried)
	if selectionErr != nil && !errors.Is(selectionErr, orchestration.ErrNoCandidate) {
		return status.Errorf(codes.Unavailable, "candidate refresh failed; resume intent retained: %v", selectionErr)
	}
	more = compatibleCandidates(more, parameters.FastletRevision)
	remaining := maxCreateCandidateAttempts - len(tried)
	if len(more) > remaining {
		more = more[:remaining]
	}
	accepted.candidates = append(accepted.candidates, more...)
	return nil
}

func (s *Server) advanceResumeAssignment(ctx context.Context, orchestrator *orchestration.Orchestrator, accepted *acceptedResume, candidate placement.FastletInfo) error {
	// Tombstone the rejected candidate identity on Fastlet before replacing or
	// cleaning up AnnotationAssignment so a split-role controller retry cannot
	// concurrently admit a duplicate runtime on the previous candidate.
	if err := s.fenceRejectedResumeAssignmentOnFastlet(ctx, orchestrator, accepted); err != nil {
		return status.Errorf(codes.Unavailable, "rejected resume candidate %s could not be fenced on Fastlet; Sandbox resume intent is persisted for Controller recovery: %v", accepted.assignment.FastletName, err)
	}
	runtimeInstanceID, err := idgen.GenerateRequestID()
	if err != nil {
		return status.Errorf(codes.Internal, "generate runtime instance ID: %v", err)
	}
	next, err := orchestration.AssignmentForCandidate(
		candidate, accepted.assignment.Attempt+1, accepted.assignment.InstanceGeneration, accepted.assignment.RouteGeneration+1, runtimeInstanceID,
	)
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "invalid Fastlet candidate: %v", err)
	}
	sandbox, err := s.casResumeAssignment(ctx, accepted, next)
	if err != nil {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		if status.Code(err) != codes.Unknown {
			return err
		}
		if errors.Is(err, assignment.ErrAssignmentProjectionConflict) {
			return status.Errorf(codes.Aborted, "assignment status projection did not converge: %v", err)
		}
		return status.Errorf(codes.Aborted, "assignment changed concurrently: %v", err)
	}
	accepted.sandbox, accepted.assignment = sandbox, next
	return nil
}

func (s *Server) casResumeAssignment(ctx context.Context, accepted *acceptedResume, next assignment.AssignmentEnvelope) (*apiv1alpha2.Sandbox, error) {
	sandbox, err := s.casResumeAssignmentAttempt(ctx, accepted, next)
	if !errors.Is(err, assignment.ErrAssignmentProjectionConflict) {
		return sandbox, err
	}
	waitCtx, cancel := context.WithTimeout(ctx, assignmentProjectionWaitTimeout)
	defer cancel()
	err = (wait.Backoff{
		Duration: 10 * time.Millisecond, Factor: 2, Jitter: .1, Cap: 200 * time.Millisecond, Steps: 32,
	}).DelayFunc().Until(waitCtx, true, true, func(ctx context.Context) (bool, error) {
		var attemptErr error
		sandbox, attemptErr = s.casResumeAssignmentAttempt(ctx, accepted, next)
		if errors.Is(attemptErr, assignment.ErrAssignmentProjectionConflict) {
			return false, nil
		}
		return attemptErr == nil, attemptErr
	})
	if ctx.Err() != nil {
		err = ctx.Err()
	} else if errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("projection did not converge within %s: %w", assignmentProjectionWaitTimeout, assignment.ErrAssignmentProjectionConflict)
	}
	return sandbox, err
}

// casResumeAssignmentAttempt advances AnnotationAssignment to the next fallback
// candidate only while the Running resume intent, spec generation, and
// checkpoint lineage remain intact. Without this fence, a concurrent spec
// update back to Paused could clear ResumeCheckpoint and make the fallback
// candidate boot a fresh image instead of restoring the checkpoint.
func (s *Server) casResumeAssignmentAttempt(ctx context.Context, accepted *acceptedResume, next assignment.AssignmentEnvelope) (*apiv1alpha2.Sandbox, error) {
	if err := accepted.assignment.Validate(); err != nil {
		return nil, fmt.Errorf("invalid expected assignment: %w", err)
	}
	nextValue, err := assignment.EncodeAssignment(next)
	if err != nil {
		return nil, err
	}
	key := client.ObjectKeyFromObject(accepted.sandbox)
	expectedCheckpointID := ""
	if accepted.sandbox.Status.Runtime.Checkpoint != nil {
		expectedCheckpointID = accepted.sandbox.Status.Runtime.Checkpoint.CheckpointID
	}
	var result *apiv1alpha2.Sandbox
	err = retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			return err
		}
		if err := s.validateResumeCandidateSwitch(&current, accepted, expectedCheckpointID); err != nil {
			return err
		}
		before := current.DeepCopy()
		if current.Annotations == nil {
			current.Annotations = make(map[string]string)
		}
		current.Annotations[assignment.AnnotationAssignment] = nextValue
		if err := s.K8sClient.Patch(ctx, &current, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		result = current.DeepCopy()
		return nil
	})
	if err != nil {
		s.cleanupSupersededRejectedResumeAssignment(ctx, accepted, err)
	}
	return result, err
}

func (s *Server) validateResumeCandidateSwitch(current *apiv1alpha2.Sandbox, accepted *acceptedResume, expectedCheckpointID string) error {
	if current.UID != accepted.sandbox.UID {
		return status.Errorf(codes.Aborted, "Sandbox UID changed: expected %s, current %s", accepted.sandbox.UID, current.UID)
	}
	if current.DeletionTimestamp != nil {
		return assignment.ErrSandboxDeleting
	}
	if current.Spec.State != apiv1alpha2.SandboxStateRunning {
		return status.Error(codes.Aborted, "Sandbox resume was superseded by a concurrent pause")
	}
	if current.Generation != accepted.sandbox.Generation {
		return status.Errorf(codes.Aborted, "Sandbox generation changed during resume: expected %d, current %d", accepted.sandbox.Generation, current.Generation)
	}
	if sandboxResetPending(current) || resetRevisionAdvanced(accepted.sandbox, current) {
		return status.Error(codes.Aborted, "Sandbox resume was superseded by a concurrent reset")
	}
	if sandboxExpirationPending(current, s.clockNow(), s.retentionConfig()) {
		return status.Error(codes.FailedPrecondition, "Sandbox desired lifetime expired and cannot be resumed; use resetRevision to start a fresh instance")
	}
	if current.Status.Runtime.Checkpoint == nil ||
		(expectedCheckpointID != "" && current.Status.Runtime.Checkpoint.CheckpointID != expectedCheckpointID) {
		return status.Error(codes.Aborted, "Sandbox checkpoint changed concurrently during resume")
	}
	annotated, err := assignment.AssignmentFromAnnotation(current)
	if err != nil {
		return err
	}
	if annotated == nil || *annotated != accepted.assignment {
		return assignment.ErrAssignmentAnnotationChanged
	}
	if _, err := assignment.EffectiveAssignment(current); err != nil {
		return err
	}
	return nil
}

func placementMatchesEnvelope(p apiv1alpha2.PlacementStatus, expected assignment.AssignmentEnvelope) bool {
	return p.FastletName == expected.FastletName &&
		string(p.FastletPodUID) == expected.FastletPodUID &&
		p.Attempt == expected.Attempt
}

// resumePlacementAllowsCleanup allows rolling back or cleaning up a rejected
// resume assignment both when status.placement is still unprojected and when a
// split-role controller already projected the exact same assignment before the
// Fastlet rejected admission.
func resumePlacementAllowsCleanup(current *apiv1alpha2.Sandbox, expected assignment.AssignmentEnvelope) bool {
	if current == nil {
		return false
	}
	switch current.Status.Runtime.State {
	case apiv1alpha2.RuntimeReady, apiv1alpha2.RuntimeFailed, apiv1alpha2.RuntimeStopped, apiv1alpha2.RuntimeStopping:
		return false
	}
	if current.Status.Placement.FastletName == "" {
		return true
	}
	return placementMatchesEnvelope(current.Status.Placement, expected)
}

// persistConsumedResumeFences durably records the consumed Attempt and next
// RouteGeneration in status before removing a rejected or superseded
// AnnotationAssignment. Fastlet's Action Manager retires (InstanceGeneration,
// Attempt, RouteGeneration) on create cleanup even when returning
// RejectedBeforeSideEffects, so omitting this write would cause the next
// resume to reuse a retired tuple and fail permanently with
// ErrorGenerationFenced.
func (s *Server) persistConsumedResumeFences(
	ctx context.Context,
	accepted *acceptedResume,
	validate func(*apiv1alpha2.Sandbox) bool,
) (bool, error) {
	key := client.ObjectKeyFromObject(accepted.sandbox)
	proceed := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			if apierrors.IsNotFound(err) {
				proceed = false
				return nil
			}
			return err
		}
		if current.UID != accepted.sandbox.UID || current.DeletionTimestamp != nil ||
			!resumePlacementAllowsCleanup(&current, accepted.assignment) ||
			!resumeAssignmentMatches(&current, accepted.assignment) ||
			(validate != nil && !validate(&current)) {
			proceed = false
			return nil
		}
		wantAttempt := max(current.Status.Placement.Attempt, accepted.assignment.Attempt)
		wantGeneration := max(current.Status.Runtime.Generation, accepted.assignment.InstanceGeneration, apiv1alpha2.InitialInstanceGeneration)
		wantRouteGen := max(current.Status.DataPlane.RouteGeneration, accepted.assignment.RouteGeneration+1)
		if current.Status.Placement.FastletName == "" &&
			current.Status.Placement.Attempt == wantAttempt &&
			current.Status.Runtime.Generation == wantGeneration &&
			current.Status.DataPlane.RouteGeneration == wantRouteGen {
			proceed = true
			return nil
		}
		before := current.DeepCopy()
		current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: wantAttempt}
		current.Status.Runtime.Generation = wantGeneration
		current.Status.DataPlane.RouteGeneration = wantRouteGen
		if err := s.K8sClient.Status().Patch(ctx, &current, client.MergeFrom(before)); err != nil {
			return err
		}
		proceed = true
		return nil
	})
	return proceed, err
}

// cleanupSupersededRejectedResumeAssignment persists consumed fences and
// removes the proven-rejected candidate's unprojected assignment annotation
// when a concurrent pause supersedes a fallback switch, so the Paused Sandbox
// is not left with an orphaned assignment annotation or retired fence tuple.
func (s *Server) cleanupSupersededRejectedResumeAssignment(ctx context.Context, accepted *acceptedResume, switchErr error) {
	if status.Code(switchErr) != codes.Aborted && status.Code(switchErr) != codes.FailedPrecondition {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	proceed, fenceErr := s.persistConsumedResumeFences(cleanupCtx, accepted, func(current *apiv1alpha2.Sandbox) bool {
		return current.Spec.State == apiv1alpha2.SandboxStatePaused
	})
	if fenceErr != nil {
		klog.FromContext(ctx).V(2).Info("fence persistence for rejected resume assignment deferred", "sandbox", accepted.sandbox.Name, "err", fenceErr)
		return
	}
	if !proceed {
		return
	}
	key := client.ObjectKeyFromObject(accepted.sandbox)
	if _, _, err := assignment.RemoveAssignmentAnnotation(cleanupCtx, s.K8sClient, key, accepted.assignment); err != nil {
		klog.FromContext(ctx).V(2).Info("cleanup of rejected resume assignment deferred", "sandbox", accepted.sandbox.Name, "err", err)
	}
}

func resumeAssignmentMatches(current *apiv1alpha2.Sandbox, expected assignment.AssignmentEnvelope) bool {
	envelope, err := assignment.AssignmentFromAnnotation(current)
	return err == nil && envelope != nil && *envelope == expected
}

// fenceRejectedResumeAssignmentOnFastlet sends Delete + RuntimeGone to the
// assigned Fastlet so the consumed assignment identity is tombstoned before
// AnnotationAssignment is discarded or replaced. Even when this RPC observed
// RejectedBeforeSideEffects, a split-role controller could have concurrently
// retried Create for the same identity and succeeded; tombstoning on Fastlet
// proves no runtime remains and permanently fences delayed Creates.
func (s *Server) fenceRejectedResumeAssignmentOnFastlet(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	accepted *acceptedResume,
) error {
	if orchestrator == nil || accepted == nil || accepted.sandbox == nil {
		return nil
	}
	target := accepted.sandbox.DeepCopy()
	if err := assignment.SetAssignmentAnnotation(target, accepted.assignment); err != nil {
		return err
	}
	if err := orchestrator.DeleteRuntime(ctx, target); err != nil {
		return err
	}
	gone, err := orchestrator.RuntimeGone(ctx, target)
	if err != nil {
		return err
	}
	if !gone {
		return errors.New("rejected resume runtime is not yet gone on Fastlet")
	}
	return nil
}

// rollbackRejectedResume tombstones the rejected identity on Fastlet, persists
// consumed fences, reverts spec.state=Paused, and removes the uncommitted
// assignment annotation when every attempted Fastlet rejected admission.
// Fenced by Fastlet tombstone, UID, generation, exact assignment envelope, and
// matching (or empty) status.placement so concurrent creates or updates are
// never orphaned or clobbered.
func (s *Server) rollbackRejectedResume(ctx context.Context, orchestrator *orchestration.Orchestrator, accepted *acceptedResume, rejection error) error {
	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if fenceErr := s.fenceRejectedResumeAssignmentOnFastlet(rollbackCtx, orchestrator, accepted); fenceErr != nil {
		return status.Errorf(codes.Unavailable, "resume rejected and Fastlet fence failed; Sandbox resume intent is persisted for Controller recovery: rejection=%v fence=%v", rejection, fenceErr)
	}
	proceed, fenceErr := s.persistConsumedResumeFences(rollbackCtx, accepted, func(current *apiv1alpha2.Sandbox) bool {
		return current.Generation == accepted.sandbox.Generation && current.Spec.State == apiv1alpha2.SandboxStateRunning
	})
	if fenceErr != nil {
		return status.Errorf(codes.Unavailable, "resume rejected and fence persistence failed: rejection=%v rollback=%v", rejection, fenceErr)
	}
	if !proceed {
		return nil
	}
	key := client.ObjectKeyFromObject(accepted.sandbox)
	rolledBack := false
	needsStatusCleanup := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(rollbackCtx, key, &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != accepted.sandbox.UID || current.DeletionTimestamp != nil ||
			current.Generation != accepted.sandbox.Generation ||
			current.Spec.State != apiv1alpha2.SandboxStateRunning ||
			!resumePlacementAllowsCleanup(&current, accepted.assignment) ||
			!resumeAssignmentMatches(&current, accepted.assignment) {
			return nil
		}
		needsStatusCleanup = current.Status.Placement.FastletName != "" ||
			(current.Status.Runtime.Checkpoint != nil &&
				current.Status.Runtime.State != apiv1alpha2.RuntimePaused &&
				current.Status.Runtime.State != apiv1alpha2.RuntimePublishing)
		current.Spec.State = apiv1alpha2.SandboxStatePaused
		current.Spec.ExpireTime = accepted.priorLifecycle.expireTime.DeepCopy()
		if current.Annotations == nil {
			current.Annotations = map[string]string{}
		}
		restoreAnnotation(current.Annotations, lifecycle.AnnotationPause, accepted.priorLifecycle.pause, accepted.priorLifecycle.hasPause)
		restoreAnnotation(current.Annotations, lifecycle.AnnotationResume, accepted.priorLifecycle.resume, accepted.priorLifecycle.hasResume)
		restoreAnnotation(current.Annotations, lifecycle.AnnotationPauseGraceApplied, accepted.priorLifecycle.grace, accepted.priorLifecycle.hasGrace)
		delete(current.Annotations, assignment.AnnotationAssignment)
		delete(current.Annotations, assignment.AnnotationTraceParent)
		delete(current.Annotations, assignment.AnnotationTraceState)
		delete(current.Annotations, assignment.AnnotationTraceTarget)
		if err := s.K8sClient.Update(rollbackCtx, &current); err != nil {
			return err
		}
		rolledBack = true
		return nil
	})
	if err != nil {
		return status.Errorf(codes.Unavailable, "resume rejected and intent rollback failed: rejection=%v rollback=%v", rejection, err)
	}
	if rolledBack && needsStatusCleanup {
		s.finalizeRejectedResumeStatus(rollbackCtx, accepted)
	}
	return nil
}

// finalizeRejectedResumeStatus clears any status.placement re-projected by a
// split-role controller between fence persistence and intent rollback, and
// restores Paused/Publishing runtime state when the rejected attempt had moved
// status to Pending/Resuming.
func (s *Server) finalizeRejectedResumeStatus(ctx context.Context, accepted *acceptedResume) {
	key := client.ObjectKeyFromObject(accepted.sandbox)
	_ = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != accepted.sandbox.UID || current.DeletionTimestamp != nil ||
			current.Spec.State != apiv1alpha2.SandboxStatePaused {
			return nil
		}
		env, envErr := assignment.AssignmentFromAnnotation(&current)
		if envErr != nil {
			return envErr
		}
		if env != nil {
			return nil
		}
		before := current.DeepCopy()
		changed := false
		if current.Status.Placement.FastletName != "" && placementMatchesEnvelope(current.Status.Placement, accepted.assignment) {
			current.Status.Placement = apiv1alpha2.PlacementStatus{
				Attempt: max(current.Status.Placement.Attempt, accepted.assignment.Attempt),
			}
			current.Status.Runtime.Generation = max(current.Status.Runtime.Generation, accepted.assignment.InstanceGeneration, apiv1alpha2.InitialInstanceGeneration)
			current.Status.DataPlane.RouteGeneration = max(current.Status.DataPlane.RouteGeneration, accepted.assignment.RouteGeneration+1)
			changed = true
		}
		if ckpt := current.Status.Runtime.Checkpoint; ckpt != nil &&
			(current.Status.Runtime.State == apiv1alpha2.RuntimePending || current.Status.Runtime.State == apiv1alpha2.RuntimeResuming) {
			targetState := apiv1alpha2.RuntimePaused
			if apiv1alpha2.NormalizeCheckpointPublishState(ckpt.PublishState) == apiv1alpha2.CheckpointPublishStatePublishing {
				targetState = apiv1alpha2.RuntimePublishing
			}
			setFastPathSandboxStates(&current.Status, targetState, apiv1alpha2.DataPlaneUnavailable, "Sandbox resume rejected before runtime side effects; remaining paused")
			if current.Status.Runtime.PausedExpireTime == nil {
				current.Status.Runtime.PausedExpireTime = lifecycle.PausedExpiration(&current, s.retentionConfig())
			}
			changed = true
		}
		if !changed {
			return nil
		}
		return s.K8sClient.Status().Patch(ctx, &current, client.MergeFrom(before))
	})
}

// projectFastPathResumeStatus projects the new placement, fences, and observed
// Fastlet state into Sandbox status in one fenced Status().Update. When the
// runtime is Ready it clears the one-shot checkpoint and returns any superseded
// Publishing checkpoint for best-effort upload cancellation.
func (s *Server) projectFastPathResumeStatus(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	resumed *apiv1alpha2.Sandbox,
	expectedAssignment assignment.AssignmentEnvelope,
	observed *fastletapi.SandboxStatus,
) (*apiv1alpha2.Sandbox, *apiv1alpha2.CheckpointStatus, error) {
	var prevPublishing *apiv1alpha2.CheckpointStatus
	updated, err := s.patchSandboxStatus(ctx, client.ObjectKeyFromObject(resumed), resumed.UID, func(current *apiv1alpha2.Sandbox) error {
		if current.DeletionTimestamp != nil {
			return status.Error(codes.FailedPrecondition, "Sandbox is being deleted")
		}
		switch current.Status.Runtime.State {
		case apiv1alpha2.RuntimeFailed, apiv1alpha2.RuntimeStopped, apiv1alpha2.RuntimeStopping:
			return status.Errorf(codes.Aborted, "Sandbox transitioned to terminal state %q during resume", current.Status.Runtime.State)
		}
		if current.Spec.State == apiv1alpha2.SandboxStatePaused {
			return errResumeSupersededByPause
		}
		if sandboxResetPending(current) || resetRevisionAdvanced(resumed, current) {
			return status.Error(codes.Aborted, "Sandbox resume was superseded by a concurrent reset")
		}
		if sandboxExpirationPending(current, s.clockNow(), s.retentionConfig()) {
			return status.Error(codes.Aborted, "Sandbox expired during resume")
		}
		curEnvelope, envErr := assignment.AssignmentFromAnnotation(current)
		if envErr != nil || curEnvelope == nil || *curEnvelope != expectedAssignment {
			return status.Error(codes.Aborted, "Sandbox assignment changed concurrently during resume")
		}
		return nil
	}, func(status *apiv1alpha2.SandboxStatus, generation int64) {
		prevPublishing = nil
		status.Placement = expectedAssignment.StatusPlacement()
		status.Runtime.Generation = expectedAssignment.InstanceGeneration
		status.DataPlane.RouteGeneration = expectedAssignment.RouteGeneration
		setFastPathSandboxCondition(status, apiv1alpha2.SandboxConditionResourceResolved, metav1.ConditionTrue, generation,
			"Resolved", "Sandbox resources are admissible under the Pool policy")

		projectionTarget := resumed.DeepCopy()
		projectionTarget.Generation = generation
		orchestration.ProjectObservedStatus(status, projectionTarget, observed)
		prevPublishing = applyFastPathResumeObservation(status, generation, observed)
	})
	if err != nil {
		if errors.Is(err, errResumeSupersededByPause) {
			s.cleanupSupersededRestoredRuntime(ctx, orchestrator, resumed, expectedAssignment)
			return nil, nil, status.Error(codes.Aborted, errResumeSupersededByPause.Error())
		}
		if status.Code(err) != codes.Unknown {
			return nil, nil, err
		}
		if ctx.Err() != nil {
			return nil, nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, nil, grpcKubernetesError(err)
	}
	return updated, prevPublishing, nil
}

func applyFastPathResumeObservation(status *apiv1alpha2.SandboxStatus, generation int64, observed *fastletapi.SandboxStatus) *apiv1alpha2.CheckpointStatus {
	var prevPublishing *apiv1alpha2.CheckpointStatus
	switch observed.Runtime.State {
	case fastletapi.RuntimeStateReady:
		prevPublishing = takePublishingCheckpoint(status)
		clearResumeCheckpoint(status)
		setFastPathSandboxCondition(status, apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, generation,
			"Resumed", "Sandbox resumed from its checkpoint")
	case fastletapi.RuntimeStateFailed:
		// Preserve RuntimeFailed projected by ProjectObservedStatus and clear
		// status.Runtime.Checkpoint so CheckpointActive() stays consistent and
		// any Publishing upload is canceled (pre-launch EnsureSandbox failures
		// return an RPC error and keep the checkpoint intact for retry).
		prevPublishing = takePublishingCheckpoint(status)
		clearResumeCheckpoint(status)
		msg := strings.TrimSpace(observed.Runtime.Message)
		if msg == "" {
			msg = "Sandbox resume from checkpoint failed"
		}
		setFastPathSandboxCondition(status, apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, generation,
			"ResumeFailed", msg)
	default:
		setFastPathSandboxStates(status, apiv1alpha2.RuntimeResuming, apiv1alpha2.DataPlanePending, "Sandbox is resuming from its checkpoint")
		setFastPathSandboxCondition(status, apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, generation,
			"Resuming", "Sandbox is resuming from its checkpoint")
	}
	return prevPublishing
}

func takePublishingCheckpoint(status *apiv1alpha2.SandboxStatus) *apiv1alpha2.CheckpointStatus {
	if status.Runtime.Checkpoint == nil {
		return nil
	}
	if apiv1alpha2.NormalizeCheckpointPublishState(status.Runtime.Checkpoint.PublishState) != apiv1alpha2.CheckpointPublishStatePublishing {
		return nil
	}
	return status.Runtime.Checkpoint.DeepCopy()
}

func clearResumeCheckpoint(status *apiv1alpha2.SandboxStatus) {
	status.Runtime.Checkpoint = nil
	status.Runtime.PauseAttempt = 0
	status.Runtime.PausedExpireTime = nil
}

// cleanupSupersededRestoredRuntime best-effort deletes the newly restored VM
// and clears its assignment (advancing fences) when a concurrent spec.state=Paused
// supersedes a FastPath restore before status projection. If cleanup is
// incomplete or this process crashes, reconcilePause finishes tearing down any
// remaining assignment annotation on RuntimePaused/RuntimePublishing.
func (s *Server) cleanupSupersededRestoredRuntime(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	resumed *apiv1alpha2.Sandbox,
	expectedAssignment assignment.AssignmentEnvelope,
) {
	if orchestrator == nil {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	key := client.ObjectKeyFromObject(resumed)
	var current apiv1alpha2.Sandbox
	if err := s.K8sClient.Get(cleanupCtx, key, &current); err != nil {
		return
	}
	if current.UID != resumed.UID || current.Spec.State != apiv1alpha2.SandboxStatePaused ||
		(current.Status.Runtime.State != apiv1alpha2.RuntimePaused && current.Status.Runtime.State != apiv1alpha2.RuntimePublishing) ||
		!resumeAssignmentMatches(&current, expectedAssignment) {
		return
	}
	if err := orchestrator.DeleteRuntime(cleanupCtx, &current); err != nil {
		klog.FromContext(ctx).V(2).Info("superseded resumed runtime deletion deferred to reconciler", "sandbox", current.Name, "err", err)
		return
	}
	gone, err := orchestrator.RuntimeGone(cleanupCtx, &current)
	if err != nil || !gone {
		return
	}
	// Persist the consumed Attempt and next RouteGeneration before removing
	// AnnotationAssignment because Status.Placement.FastletName is still empty
	// (ClearAssignment's clearAssignmentProjection skips fence updates when
	// Status.Placement.FastletName == "").
	proceed, fenceErr := s.persistConsumedResumeFences(cleanupCtx, &acceptedResume{sandbox: resumed, assignment: expectedAssignment}, func(live *apiv1alpha2.Sandbox) bool {
		return live.Spec.State == apiv1alpha2.SandboxStatePaused
	})
	if fenceErr != nil || !proceed {
		return
	}
	if _, err := orchestrator.ClearAssignment(cleanupCtx, &current, false); err != nil {
		klog.FromContext(ctx).V(2).Info("superseded resumed assignment cleanup deferred to reconciler", "sandbox", current.Name, "err", err)
	}
}

func grpcResumeAffinityError(err error) error {
	var affinityErr *placement.AffinityRejectionError
	if errors.As(err, &affinityErr) {
		switch affinityErr.Reason {
		case placement.AffinityFastletFull:
			return status.Error(codes.ResourceExhausted, affinityErr.Error())
		case placement.AffinityFastletNotReady:
			return status.Error(codes.Unavailable, affinityErr.Error())
		case placement.AffinityFastletGone, placement.AffinityFastletIncompatible:
			return status.Error(codes.FailedPrecondition, affinityErr.Error())
		default:
			return status.Error(codes.FailedPrecondition, affinityErr.Error())
		}
	}
	var resolutionErr *orchestration.SandboxResourceResolutionError
	if errors.As(err, &resolutionErr) {
		return status.Error(codes.InvalidArgument, resolutionErr.Error())
	}
	if errors.Is(err, orchestration.ErrNoCandidate) {
		return status.Error(codes.ResourceExhausted, err.Error())
	}
	if apierrors.IsNotFound(err) {
		return grpcKubernetesError(err)
	}
	return status.Error(codes.FailedPrecondition, err.Error())
}

// checkPauseExpectedGeneration allows an idempotent PauseSandbox replay when
// spec.state=Paused was already committed by the same request_id from
// expectedGeneration (which incremented metadata.generation to G+1).
func checkPauseExpectedGeneration(sandbox *apiv1alpha2.Sandbox, requestID string, expectedGeneration int64) error {
	if err := checkExpectedGeneration(sandbox, expectedGeneration); err == nil {
		return nil
	} else if assignment.MatchesPauseFence(sandbox, requestID, expectedGeneration) {
		return nil
	} else {
		return err
	}
}

func applyPauseFenceAnnotation(current *apiv1alpha2.Sandbox, state apiv1alpha2.SandboxState, requestID string) error {
	if state == apiv1alpha2.SandboxStatePaused && requestID != "" && current.Generation > 0 {
		encodedFence, err := assignment.EncodePauseFence(assignment.PauseFence{
			RequestID:     requestID,
			PreGeneration: current.Generation,
		})
		if err != nil {
			return err
		}
		if current.Annotations == nil {
			current.Annotations = map[string]string{}
		}
		current.Annotations[assignment.AnnotationPauseFence] = encodedFence
		return nil
	}
	if current.Annotations != nil {
		delete(current.Annotations, assignment.AnnotationPauseFence)
	}
	return nil
}

func applyStateTraceAnnotations(ctx context.Context, current *apiv1alpha2.Sandbox, state apiv1alpha2.SandboxState) {
	if oteltrace.SpanContextFromContext(ctx).IsSampled() {
		requestTrace := observability.TraceFromContext(ctx)
		if current.Annotations == nil {
			current.Annotations = map[string]string{}
		}
		current.Annotations[assignment.AnnotationTraceParent] = requestTrace.Parent
		if requestTrace.State != "" {
			current.Annotations[assignment.AnnotationTraceState] = requestTrace.State
		} else {
			delete(current.Annotations, assignment.AnnotationTraceState)
		}
		current.Annotations[assignment.AnnotationTraceTarget] = string(state)
		return
	}
	if current.Annotations != nil {
		delete(current.Annotations, assignment.AnnotationTraceParent)
		delete(current.Annotations, assignment.AnnotationTraceState)
		delete(current.Annotations, assignment.AnnotationTraceTarget)
	}
}

// patchSandboxState compare-and-set patches spec.state, fenced by the
// optional expected generation and UID. A no-op patch (state already
// desired) still returns the current object, which makes both RPCs replay
// safe.
func (s *Server) patchSandboxState(ctx context.Context, sandbox *apiv1alpha2.Sandbox, state apiv1alpha2.SandboxState, requestID string, expectedGeneration int64, expectedUID string, pauseOpts lifecycle.PauseOptions) (*apiv1alpha2.Sandbox, error) {
	key := client.ObjectKeyFromObject(sandbox)
	var updated apiv1alpha2.Sandbox
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			return err
		}
		if err := checkReferenceUID(&current, expectedUID); err != nil {
			return err
		}
		changed, err := s.applyDesiredStateTransition(&current, state, requestID, expectedGeneration, pauseOpts)
		if err != nil {
			return err
		}
		if !changed {
			updated = current
			return nil
		}
		if err := applyPauseFenceAnnotation(&current, state, requestID); err != nil {
			return err
		}
		applyStateTraceAnnotations(ctx, &current, state)
		if err := s.K8sClient.Update(ctx, &current); err != nil {
			return err
		}
		updated = current
		return nil
	})
	if err != nil {
		if status.Code(err) != codes.Unknown {
			return nil, err
		}
		return nil, grpcKubernetesError(err)
	}
	return &updated, nil
}

func (s *Server) applyDesiredStateTransition(current *apiv1alpha2.Sandbox, state apiv1alpha2.SandboxState, requestID string, expectedGeneration int64, pauseOpts lifecycle.PauseOptions) (bool, error) {
	if state == apiv1alpha2.SandboxStatePaused {
		if err := checkPauseExpectedGeneration(current, requestID, expectedGeneration); err != nil {
			return false, err
		}
		now := s.clockNow()
		cfg := s.retentionConfig()
		if sandboxExpirationPending(current, now, cfg) {
			return false, status.Error(codes.FailedPrecondition, lifecycle.ErrExpired.Error())
		}
		if current.Spec.State == apiv1alpha2.SandboxStatePaused && current.Annotations[lifecycle.AnnotationPause] != "" {
			return false, nil
		}
		if _, err := lifecycle.AcceptPauseWithOptions(current, requestID, now, cfg, pauseOpts); err != nil {
			if errors.Is(err, lifecycle.ErrExpired) {
				return false, status.Error(codes.FailedPrecondition, err.Error())
			}
			return false, err
		}
		return true, nil
	}
	if err := checkExpectedGeneration(current, expectedGeneration); err != nil {
		return false, err
	}
	if current.Spec.State == state {
		return false, nil
	}
	current.Spec.State = state
	return true, nil
}

package fastpath

// sandbox_state.go implements PauseSandbox/ResumeSandbox:
//   - PauseSandbox persists spec.state=Paused and synchronously drives the
//     checkpoint to its consumable point (Publishing with LocalConsumable=true,
//     or Succeeded on non-local paths), releases the source runtime and
//     assignment, and returns the finalized Publishing/Paused projection.
//   - ResumeSandbox validates hard-affinity placement synchronously for
//     Publishing checkpoints before committing spec.state=Running.

import (
	"context"
	"errors"
	"reflect"
	"time"

	oteltrace "go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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
)

var errPauseSuperseded = errors.New("Sandbox pause was superseded by a concurrent update")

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
		if sandbox.Annotations[lifecycle.AnnotationExpiration] != "" || lifecycle.Expired(sandbox, s.currentTime(), s.retentionConfig()) {
			return nil, status.Error(codes.FailedPrecondition, lifecycle.ErrExpired.Error())
		}
		if err := checkPauseExpectedGeneration(sandbox, request.RequestId, request.ExpectedGeneration); err != nil {
			return nil, err
		}
		return &fastpathv2.PauseSandboxResponse{Sandbox: s.sandboxInfoFromCRD(sandbox), Generation: sandbox.Generation}, nil
	}
	if sandbox.Annotations[lifecycle.AnnotationExpiration] != "" || lifecycle.Expired(sandbox, s.currentTime(), s.retentionConfig()) {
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

	updated, err := s.patchSandboxState(pauseCtx, sandbox, apiv1alpha2.SandboxStatePaused, request.RequestId, request.ExpectedGeneration, request.Sandbox.ExpectedUid)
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
		return nil, grpcKubernetesError(err)
	}
	if cleared.UID != sandbox.UID {
		return nil, status.Errorf(codes.Aborted, "Sandbox UID changed: expected %s, current %s", sandbox.UID, cleared.UID)
	}
	return s.finalizeFastPathPausedStatus(ctx, orchestrator, cleared, sandbox.UID, checkpoint, publishState)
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
		lifecycle.ApplyPauseRollback(&current, s.currentTime(), s.retentionConfig(), grantGrace)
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

func (s *Server) ResumeSandbox(ctx context.Context, request *fastpathv2.ResumeSandboxRequest) (*fastpathv2.ResumeSandboxResponse, error) {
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
	// Terminal runtimes (including Failed/CheckpointPublishLost/Stopped) cannot
	// be resumed; surface an explicit error rather than flipping spec.state into
	// a silent no-op.
	switch sandbox.Status.Runtime.State {
	case apiv1alpha2.RuntimeFailed, apiv1alpha2.RuntimeStopped, apiv1alpha2.RuntimeStopping:
		return nil, status.Errorf(codes.FailedPrecondition, "Sandbox runtime is %q and cannot be resumed; use resetRevision to start a fresh instance", sandbox.Status.Runtime.State)
	}
	// Recognize replays of an already-accepted Resume BEFORE rejecting on
	// pre-update generation or revalidating the explicit deadline against the
	// current clock.
	if sandbox.Spec.State != apiv1alpha2.SandboxStatePaused {
		return s.handleResumeAlreadyRunning(sandbox, request)
	}
	if err := checkExpectedGeneration(sandbox, request.ExpectedGeneration); err != nil {
		return nil, err
	}
	now := s.currentTime()
	if sandbox.Annotations[lifecycle.AnnotationExpiration] != "" || lifecycle.Expired(sandbox, now, s.retentionConfig()) {
		return nil, status.Error(codes.FailedPrecondition, "Sandbox paused checkpoint retention has expired")
	}
	// Once released (Paused or Publishing), resuming requires the recorded
	// checkpoint. Before release a checkpoint may not exist yet and Resume
	// simply cancels the pause.
	if (sandbox.Status.Runtime.State == apiv1alpha2.RuntimePaused || sandbox.Status.Runtime.State == apiv1alpha2.RuntimePublishing) &&
		sandbox.Status.Runtime.Checkpoint == nil {
		return nil, status.Error(codes.FailedPrecondition, "Sandbox has no recorded checkpoint; resume is impossible, use resetRevision to start a fresh instance")
	}
	checkpoint := sandbox.Status.Runtime.Checkpoint
	if checkpoint != nil && request.ExpectedCheckpointId != "" && request.ExpectedCheckpointId != checkpoint.CheckpointID {
		return nil, status.Errorf(codes.Aborted, "checkpoint changed: expected %s, current %s", request.ExpectedCheckpointId, checkpoint.CheckpointID)
	}
	if checkpoint == nil && request.ExpiresAtUnixSeconds != nil {
		return nil, status.Error(codes.FailedPrecondition, "explicit resume deadline requires a recorded checkpoint")
	}
	if request.ExpiresAtUnixSeconds != nil {
		if *request.ExpiresAtUnixSeconds <= 0 || !time.Unix(*request.ExpiresAtUnixSeconds, 0).After(now) {
			return nil, status.Error(codes.InvalidArgument, lifecycle.ErrInvalidResumeDeadline.Error())
		}
	}
	// Synchronous hard-affinity precheck for Publishing checkpoints: reject
	// before mutating spec.state so the Sandbox stays cleanly in Publishing.
	if checkpoint != nil &&
		apiv1alpha2.NormalizeCheckpointPublishState(checkpoint.PublishState) == apiv1alpha2.CheckpointPublishStatePublishing &&
		s.Orchestrator != nil {
		if err := s.Orchestrator.CheckResumeAffinity(ctx, sandbox); err != nil {
			return nil, grpcResumeAffinityError(err)
		}
	}
	updated, err := s.commitResumeSandbox(ctx, sandbox, request)
	if err != nil {
		return nil, err
	}
	klog.FromContext(ctx).Info("fastpath sandbox resume requested")
	return &fastpathv2.ResumeSandboxResponse{Sandbox: s.sandboxInfoFromCRD(updated), Generation: updated.Generation}, nil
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
func (s *Server) patchSandboxState(ctx context.Context, sandbox *apiv1alpha2.Sandbox, state apiv1alpha2.SandboxState, requestID string, expectedGeneration int64, expectedUID string) (*apiv1alpha2.Sandbox, error) {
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
		changed, err := s.applyDesiredStateTransition(&current, state, requestID, expectedGeneration)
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

func (s *Server) applyDesiredStateTransition(current *apiv1alpha2.Sandbox, state apiv1alpha2.SandboxState, requestID string, expectedGeneration int64) (bool, error) {
	if state == apiv1alpha2.SandboxStatePaused {
		if err := checkPauseExpectedGeneration(current, requestID, expectedGeneration); err != nil {
			return false, err
		}
		now := s.currentTime()
		cfg := s.retentionConfig()
		if current.Annotations[lifecycle.AnnotationExpiration] != "" || lifecycle.Expired(current, now, cfg) {
			return false, status.Error(codes.FailedPrecondition, lifecycle.ErrExpired.Error())
		}
		if current.Spec.State == apiv1alpha2.SandboxStatePaused && current.Annotations[lifecycle.AnnotationPause] != "" {
			return false, nil
		}
		if _, err := lifecycle.AcceptPause(current, requestID, now, cfg); err != nil {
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

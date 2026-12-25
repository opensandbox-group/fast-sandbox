package reconciler

import (
	"context"
	"encoding/json"
	"errors"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
)

const annotationExpirationCleanup = lifecycle.AnnotationExpirationCleanup

type expirationClaim struct {
	Assignment        string                        `json:"assignment,omitempty"`
	Placement         apiv1alpha2.PlacementStatus   `json:"placement"`
	RuntimeGeneration int64                         `json:"runtimeGeneration"`
	RouteGeneration   int64                         `json:"routeGeneration"`
	Checkpoint        *apiv1alpha2.CheckpointStatus `json:"checkpoint,omitempty"`
	PausedExpired     bool                          `json:"pausedExpired,omitempty"`
}

func (r *SandboxReconciler) claimExpiration(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (*expirationClaim, string, error) {
	durable := r.durableClient(orchestrator)
	var claim *expirationClaim
	var encoded string
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return err
		}
		if current.UID != sandbox.UID {
			return nil
		}
		encoded = current.Annotations[lifecycle.AnnotationExpiration]
		if encoded != "" {
			claim = &expirationClaim{}
			if err := json.Unmarshal([]byte(encoded), claim); err != nil {
				return err
			}
			*sandbox = current
			return nil
		}
		if current.DeletionTimestamp != nil || resetPending(&current) || !lifecycle.Expired(&current, r.now(), r.retentionConfig()) {
			return nil
		}
		if current.Status.Runtime.State == apiv1alpha2.RuntimeStopped &&
			current.Annotations[assignment.AnnotationAssignment] == "" &&
			current.Status.Runtime.Checkpoint == nil &&
			current.Status.Runtime.PausedExpireTime == nil {
			return nil
		}
		claim = &expirationClaim{
			Assignment:        current.Annotations[assignment.AnnotationAssignment],
			Placement:         current.Status.Placement,
			RuntimeGeneration: current.Status.Runtime.Generation,
			RouteGeneration:   current.Status.DataPlane.RouteGeneration,
			Checkpoint:        current.Status.Runtime.Checkpoint.DeepCopy(),
			PausedExpired:     current.Annotations[lifecycle.AnnotationPause] != "" || current.Spec.State == apiv1alpha2.SandboxStatePaused || lifecycle.LegacyPausedCheckpoint(&current),
		}
		value, err := json.Marshal(claim)
		if err != nil {
			return err
		}
		encoded = string(value)
		if current.Annotations == nil {
			current.Annotations = make(map[string]string)
		}
		current.Annotations[lifecycle.AnnotationExpiration] = encoded
		if err := durable.Update(ctx, &current); err != nil {
			claim = nil
			return err
		}
		*sandbox = current
		return nil
	})
	return claim, encoded, err
}

func expirationTarget(sandbox *apiv1alpha2.Sandbox, claim *expirationClaim) (*apiv1alpha2.Sandbox, error) {
	target := sandbox.DeepCopy()
	if target.Annotations == nil {
		target.Annotations = make(map[string]string)
	}
	if claim.Assignment == "" {
		delete(target.Annotations, assignment.AnnotationAssignment)
	} else {
		target.Annotations[assignment.AnnotationAssignment] = claim.Assignment
	}
	target.Status.Placement = claim.Placement
	target.Status.Runtime.Generation = claim.RuntimeGeneration
	target.Status.DataPlane.RouteGeneration = claim.RouteGeneration
	target.Status.Runtime.Checkpoint = claim.Checkpoint.DeepCopy()
	envelope, err := assignment.AssignmentFromAnnotation(target)
	if err != nil {
		return nil, err
	}
	if envelope != nil {
		target.Status.Placement = apiv1alpha2.PlacementStatus{
			FastletName:   envelope.FastletName,
			FastletPodUID: types.UID(envelope.FastletPodUID),
			Attempt:       envelope.Attempt,
		}
		target.Status.Runtime.Generation = envelope.InstanceGeneration
		target.Status.DataPlane.RouteGeneration = envelope.RouteGeneration
	}
	return target, nil
}

func (r *SandboxReconciler) releaseExpirationAssignment(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox, target *apiv1alpha2.Sandbox, encoded string, stopped bool) error {
	durable := r.durableClient(orchestrator)
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != sandbox.UID || current.Annotations[lifecycle.AnnotationExpiration] != encoded {
			return nil
		}
		if active := current.Annotations[assignment.AnnotationAssignment]; active == "" || active != target.Annotations[assignment.AnnotationAssignment] {
			return nil
		}
		delete(current.Annotations, assignment.AnnotationAssignment)
		return durable.Update(ctx, &current)
	}); err != nil {
		return err
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != sandbox.UID || current.Annotations[lifecycle.AnnotationExpiration] != encoded || current.Annotations[assignment.AnnotationAssignment] != "" {
			return nil
		}
		projectExpirationRelease(&current, target, stopped)
		return durable.Status().Update(ctx, &current)
	})
}

func projectExpirationRelease(current, target *apiv1alpha2.Sandbox, stopped bool) {
	if target.Annotations[assignment.AnnotationAssignment] != "" || target.Status.Placement.FastletName != "" {
		current.Status.Runtime.Generation = max(current.Status.Runtime.Generation, apiv1alpha2.NextInstanceGeneration(target.Status.Runtime.Generation))
		current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: max(current.Status.Placement.Attempt, target.Status.Placement.Attempt)}
		current.Status.DataPlane.RouteGeneration = max(current.Status.DataPlane.RouteGeneration, target.Status.DataPlane.RouteGeneration+1)
	}
	current.Status.Runtime.Checkpoint = nil
	current.Status.Runtime.PausedExpireTime = nil
	current.Status.Runtime.PauseAttempt = 0
	if stopped {
		message := "Sandbox desired lifetime expired"
		if current.Spec.State == apiv1alpha2.SandboxStatePaused || current.Annotations[lifecycle.AnnotationPause] != "" {
			message = "Sandbox paused checkpoint retention expired"
		}
		setControllerStates(&current.Status, apiv1alpha2.RuntimeStopped, apiv1alpha2.DataPlaneUnavailable, message)
		setSandboxReadyCondition(&current.Status, current.Generation, orchestration.ReasonExpired, message)
		setSandboxSuspendedCondition(&current.Status, current.Generation, false, orchestration.ReasonExpired, message)
	} else {
		setControllerStates(&current.Status, apiv1alpha2.RuntimePending, apiv1alpha2.DataPlanePending, "Expired assignment cleanup continues while recovery starts")
		setSandboxReadyCondition(&current.Status, current.Generation, "ExpirationCleanupPending", "Expired assignment cleanup continues while recovery starts")
	}
	current.Status.ObservedGeneration = current.Generation
}

func (r *SandboxReconciler) completeExpiration(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, claim *expirationClaim, encoded string, podLost bool) error {
	target, err := expirationTarget(sandbox, claim)
	if err != nil {
		return err
	}
	if err := r.releaseExpirationAssignment(ctx, orchestrator, sandbox, target, encoded, true); err != nil {
		return err
	}
	if isPublishingCheckpoint(claim.Checkpoint) {
		cancelSupersededPublishingUpload(ctx, orchestrator, target, claim.Checkpoint)
	}
	durable := r.durableClient(orchestrator)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != sandbox.UID || current.Annotations[lifecycle.AnnotationExpiration] != encoded {
			return nil
		}
		delete(current.Annotations, lifecycle.AnnotationExpiration)
		if len(current.Spec.Volumes) > 0 && podLost {
			lifecycle.MarkVolumeReconcilePending(&current)
		}
		if current.Status.Runtime.State == apiv1alpha2.RuntimeStopped {
			lifecycle.ClearPause(&current)
			lifecycle.ClearPauseGrace(&current)
			if claim.PausedExpired {
				lifecycle.MarkPausedExpired(&current)
			}
		}
		return durable.Update(ctx, &current)
	})
}

func (r *SandboxReconciler) deferExpirationCleanup(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, claim *expirationClaim, encoded string) (bool, error) {
	durable := r.durableClient(orchestrator)
	var latest apiv1alpha2.Sandbox
	if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &latest); err != nil {
		return false, err
	}
	if latest.UID != sandbox.UID || latest.DeletionTimestamp != nil || (!resetPending(&latest) && lifecycle.Expired(&latest, r.now(), r.retentionConfig())) {
		return false, nil
	}
	target, err := expirationTarget(sandbox, claim)
	if err != nil {
		return false, err
	}
	if err := r.releaseExpirationAssignment(ctx, orchestrator, sandbox, target, encoded, false); err != nil {
		return false, err
	}
	detached := false
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return err
		}
		if current.UID != sandbox.UID || current.Annotations[lifecycle.AnnotationExpiration] != encoded {
			return nil
		}
		var pending []expirationClaim
		if value := current.Annotations[annotationExpirationCleanup]; value != "" {
			if err := json.Unmarshal([]byte(value), &pending); err != nil {
				return err
			}
		}
		pending = append(pending, *claim)
		value, err := json.Marshal(pending)
		if err != nil {
			return err
		}
		current.Annotations[annotationExpirationCleanup] = string(value)
		delete(current.Annotations, lifecycle.AnnotationExpiration)
		lifecycle.Clear(&current)
		if err := durable.Update(ctx, &current); err != nil {
			return err
		}
		detached = true
		return nil
	})
	return detached, err
}

func (r *SandboxReconciler) reconcileExpiredCleanup(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	value := sandbox.Annotations[annotationExpirationCleanup]
	if value == "" {
		return false, nil
	}
	var pending []expirationClaim
	if err := json.Unmarshal([]byte(value), &pending); err != nil {
		return true, err
	}
	if len(pending) == 0 {
		return false, nil
	}
	claim := &pending[0]
	target, err := expirationTarget(sandbox, claim)
	if err != nil {
		return true, err
	}
	podLost := false
	if claim.Assignment != "" {
		done, lost, err := r.ensureAssignedRuntimeDeletedWithLoss(ctx, orchestrator, target, false)
		if err != nil || !done {
			return true, err
		}
		podLost = lost
	}
	if isPublishingCheckpoint(claim.Checkpoint) {
		cancelSupersededPublishingUpload(ctx, orchestrator, target, claim.Checkpoint)
	}
	durable := r.durableClient(orchestrator)
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != sandbox.UID {
			return nil
		}
		if current.Annotations[annotationExpirationCleanup] != value {
			return errors.New("pending expiration cleanup changed")
		}
		if len(pending) == 1 {
			delete(current.Annotations, annotationExpirationCleanup)
		} else {
			remaining, err := json.Marshal(pending[1:])
			if err != nil {
				return err
			}
			current.Annotations[annotationExpirationCleanup] = string(remaining)
		}
		// Atomically record Pod-loss volume cleanup intent in the same metadata
		// Update that pops the deferred expiration claim so transient failures
		// during subsequent ClearAssignment or later non-deleting generations
		// never drop orphan lease reclamation.
		if len(current.Spec.Volumes) > 0 && podLost {
			lifecycle.MarkVolumeReconcilePending(&current)
		}
		if err := durable.Update(ctx, &current); err != nil {
			return err
		}
		*sandbox = current
		return nil
	})
	return len(pending) > 1 || err != nil, err
}

func (r *SandboxReconciler) reconcileDeletingExpirationClaim(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	encoded := sandbox.Annotations[lifecycle.AnnotationExpiration]
	if encoded == "" {
		return false, nil
	}
	var claim expirationClaim
	if err := json.Unmarshal([]byte(encoded), &claim); err != nil {
		return true, err
	}
	target, err := expirationTarget(sandbox, &claim)
	if err != nil {
		return true, err
	}
	podLost := false
	if claim.Assignment != "" {
		done, lost, err := r.ensureAssignedRuntimeDeletedWithLoss(ctx, orchestrator, target, false)
		if err != nil || !done {
			return true, err
		}
		podLost = lost
	}
	if isPublishingCheckpoint(claim.Checkpoint) {
		cancelSupersededPublishingUpload(ctx, orchestrator, target, claim.Checkpoint)
	}
	// Repair any partially released assignment/placement state from an
	// interrupted expiration before dropping the saved claim annotation.
	if err := r.releaseExpirationAssignment(ctx, orchestrator, sandbox, target, encoded, true); err != nil {
		return true, err
	}
	durable := r.durableClient(orchestrator)
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != sandbox.UID || current.Annotations[lifecycle.AnnotationExpiration] != encoded {
			return nil
		}
		delete(current.Annotations, lifecycle.AnnotationExpiration)
		if len(current.Spec.Volumes) > 0 && podLost {
			lifecycle.MarkVolumeReconcilePending(&current)
		}
		if err := durable.Update(ctx, &current); err != nil {
			return err
		}
		*sandbox = current
		return nil
	})
	return err != nil, err
}

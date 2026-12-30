package reconciler

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const reasonInvalidResumeDeadline = "InvalidResumeDeadline"

type invalidDeclarativeResumeError struct {
	err error
}

func (e *invalidDeclarativeResumeError) Error() string {
	return e.err.Error()
}

func (e *invalidDeclarativeResumeError) Unwrap() error {
	return e.err
}

func equalMetav1Time(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Time.Equal(b.Time)
}

func pauseLifecycleEligible(sandbox *apiv1alpha2.Sandbox) bool {
	switch sandbox.Status.Runtime.State {
	case apiv1alpha2.RuntimeReady, apiv1alpha2.RuntimePaused, apiv1alpha2.RuntimePublishing:
		return true
	case apiv1alpha2.RuntimePausing, apiv1alpha2.RuntimeResuming:
		return sandbox.Status.Runtime.Checkpoint != nil
	default:
		return false
	}
}

type pauseLifecycleAction uint8

const (
	pauseLifecycleNone pauseLifecycleAction = iota
	pauseLifecycleAccept
	pauseLifecycleResume
	pauseLifecycleSyncRetention
)

// reconcilePauseLifecycle materializes pause acceptance, declarative
// pausedRetention updates, and declarative resume transitions via durable CAS
// before expiration checks evaluate the Sandbox, refreshing sandbox in place so
// the current reconcile pass can proceed without an extra requeue round-trip.
func (r *SandboxReconciler) reconcilePauseLifecycle(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) error {
	cfg := r.retentionConfig()
	pause, err := lifecycle.ReadPause(sandbox)
	if err != nil {
		return err
	}
	action := pauseLifecycleNone
	switch {
	case sandbox.Spec.State == apiv1alpha2.SandboxStatePaused &&
		pause == nil &&
		pauseLifecycleEligible(sandbox) &&
		!lifecycle.Expired(sandbox, r.now(), cfg):
		action = pauseLifecycleAccept
	case sandbox.Spec.State == apiv1alpha2.SandboxStateRunning &&
		(pause != nil || lifecycle.LegacyPausedCheckpoint(sandbox)):
		action = pauseLifecycleResume
	case sandbox.Spec.State == apiv1alpha2.SandboxStatePaused &&
		pause != nil &&
		sandbox.Status.Runtime.Checkpoint != nil &&
		lifecycle.PausedRetentionNeedsSync(sandbox, r.now(), cfg):
		action = pauseLifecycleSyncRetention
	}
	if action == pauseLifecycleNone {
		return r.syncPausedExpireStatus(ctx, orchestrator, sandbox, pause)
	}
	expectedPauseID := ""
	if pause != nil {
		expectedPauseID = pause.ID
	}
	updated, err := r.commitPauseLifecycleUpdate(ctx, orchestrator, sandbox, action, expectedPauseID)
	if err != nil {
		var invalidErr *invalidDeclarativeResumeError
		if errors.As(err, &invalidErr) {
			if patchErr := r.surfaceInvalidDeclarativeResumeCondition(ctx, sandbox, invalidErr.Error()); patchErr != nil {
				return patchErr
			}
		}
		return err
	}
	if updated == nil {
		return nil
	}
	if !lifecycle.Expired(updated, r.now(), cfg) {
		wantPausedExp := lifecycle.PausedExpiration(updated, cfg)
		if err := r.patchStatus(ctx, updated, func(status *apiv1alpha2.SandboxStatus) {
			status.Runtime.PausedExpireTime = wantPausedExp.DeepCopy()
		}); err != nil {
			return err
		}
	}
	var refreshed apiv1alpha2.Sandbox
	if err := r.durableClient(orchestrator).Get(ctx, client.ObjectKeyFromObject(updated), &refreshed); err == nil {
		*sandbox = refreshed
	} else {
		*sandbox = *updated
	}
	return nil
}

func (r *SandboxReconciler) syncPausedExpireStatus(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, pause *lifecycle.PauseRecord) error {
	if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused && orchestrator.FastPathPauseActive(client.ObjectKeyFromObject(sandbox)) {
		return nil
	}
	if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused && pause != nil {
		wantPausedExp := lifecycle.PausedExpiration(sandbox, r.retentionConfig())
		if !equalMetav1Time(sandbox.Status.Runtime.PausedExpireTime, wantPausedExp) {
			if err := r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
				status.Runtime.PausedExpireTime = wantPausedExp.DeepCopy()
			}); err != nil {
				return err
			}
			sandbox.Status.Runtime.PausedExpireTime = wantPausedExp.DeepCopy()
			return nil
		}
	}
	if sandbox.Spec.State != apiv1alpha2.SandboxStatePaused && sandbox.Status.Runtime.PausedExpireTime != nil {
		if err := r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
			status.Runtime.PausedExpireTime = nil
		}); err != nil {
			return err
		}
		sandbox.Status.Runtime.PausedExpireTime = nil
	}
	return nil
}

func (r *SandboxReconciler) commitPauseLifecycleUpdate(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, action pauseLifecycleAction, expectedPauseID string) (*apiv1alpha2.Sandbox, error) {
	durable := r.durableClient(orchestrator)
	var updated *apiv1alpha2.Sandbox
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return err
		}
		if current.UID != sandbox.UID || current.DeletionTimestamp != nil {
			return nil
		}
		changed, prepErr := r.preparePauseLifecycle(&current, action, expectedPauseID)
		if prepErr != nil || !changed {
			return prepErr
		}
		if err := durable.Update(ctx, &current); err != nil {
			return err
		}
		updated = current.DeepCopy()
		return nil
	})
	return updated, err
}

func (r *SandboxReconciler) preparePauseLifecycle(current *apiv1alpha2.Sandbox, action pauseLifecycleAction, expectedPauseID string) (bool, error) {
	cfg := r.retentionConfig()
	pause, err := lifecycle.ReadPause(current)
	if err != nil {
		return false, err
	}
	if current.Annotations[lifecycle.AnnotationExpiration] != "" {
		return false, nil
	}
	switch action {
	case pauseLifecycleAccept:
		if current.Spec.State != apiv1alpha2.SandboxStatePaused || pause != nil || !pauseLifecycleEligible(current) {
			return false, nil
		}
		_, err := lifecycle.AcceptPause(current, "", r.now(), cfg)
		if errors.Is(err, lifecycle.ErrExpired) {
			return false, nil
		}
		return err == nil, err
	case pauseLifecycleSyncRetention:
		if current.Spec.State != apiv1alpha2.SandboxStatePaused ||
			pause == nil || pause.ID != expectedPauseID ||
			current.Status.Runtime.Checkpoint == nil {
			return false, nil
		}
		return lifecycle.SyncPausedRetentionDeadline(current, r.now(), cfg)
	case pauseLifecycleResume:
		if current.Spec.State != apiv1alpha2.SandboxStateRunning {
			return false, nil
		}
		if pause != nil {
			if pause.ID != expectedPauseID {
				return false, nil
			}
		} else if expectedPauseID != "" || !lifecycle.LegacyPausedCheckpoint(current) {
			return false, nil
		}
		// Do not revive a paused Sandbox whose retention deadline already elapsed.
		if pausedExp := lifecycle.EffectiveExpiration(current, cfg); pausedExp != nil && !r.now().Before(pausedExp.Time) {
			return false, nil
		}
		return true, r.prepareDeclarativeResume(current, pause)
	default:
		return false, nil
	}
}

func (r *SandboxReconciler) surfaceInvalidDeclarativeResumeCondition(ctx context.Context, sandbox *apiv1alpha2.Sandbox, message string) error {
	if sandbox.Status.ObservedGeneration == sandbox.Generation &&
		sandbox.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, reasonInvalidResumeDeadline) {
		for _, cond := range sandbox.Status.Conditions {
			if cond.Type == apiv1alpha2.SandboxConditionReady && cond.Message == message {
				return nil
			}
		}
	}
	return r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		setSandboxReadyCondition(status, sandbox.Generation, reasonInvalidResumeDeadline, message)
		status.ObservedGeneration = sandbox.Generation
	})
}

func (r *SandboxReconciler) prepareDeclarativeResume(current *apiv1alpha2.Sandbox, pause *lifecycle.PauseRecord) error {
	var explicit *int64
	if pause != nil && !equalMetav1Time(current.Spec.ExpireTime, pause.SpecExpireTime) {
		if current.Spec.ExpireTime == nil {
			return &invalidDeclarativeResumeError{err: errors.New("explicit resume deadline must be a future timestamp")}
		}
		value := current.Spec.ExpireTime.Unix()
		explicit = &value
	}
	if current.Status.Runtime.Checkpoint == nil {
		if explicit != nil {
			return &invalidDeclarativeResumeError{err: errors.New("explicit resume deadline requires a recorded checkpoint")}
		}
		lifecycle.CancelPreReleasePause(current)
		return nil
	}
	deadline, err := lifecycle.ResumeDeadline(current, pause, explicit, r.now(), r.retentionConfig())
	if err != nil {
		if errors.Is(err, lifecycle.ErrInvalidResumeDeadline) {
			return &invalidDeclarativeResumeError{err: err}
		}
		return err
	}
	return lifecycle.AcceptResume(current, pause, "", explicit, deadline)
}

// rollbackPausedSandboxToRunning unifies pre-release failure/timeout rollback
// with FastPath's rollbackPauseState: reverts spec.state to Running fenced by
// the timed-out pause ID and attempt, settles spec.expireTime with optional
// one-shot grace, advances pauseAttempt on the same generation, and best-effort
// cancels/thaws any active Fastlet checkpoint task.
func (r *SandboxReconciler) rollbackPausedSandboxToRunning(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
	expectedPauseID string,
	expectedPauseAttempt int64,
	checkpointID string,
	reason, message string,
	grantGrace bool,
) (ctrl.Result, bool, error) {
	cfg := r.retentionConfig()
	durable := r.durableClient(orchestrator)
	key := client.ObjectKeyFromObject(sandbox)
	rolledBack := false
	var committed *apiv1alpha2.Sandbox
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, key, &current); err != nil {
			if apierrors.IsNotFound(err) {
				rolledBack = false
				return nil
			}
			return err
		}
		curPause, pauseErr := lifecycle.ReadPause(&current)
		if pauseErr != nil {
			rolledBack = false
			return pauseErr
		}
		if curPause == nil || curPause.ID != expectedPauseID ||
			current.UID != sandbox.UID || current.DeletionTimestamp != nil ||
			current.Status.Runtime.Checkpoint != nil ||
			current.Status.Runtime.PauseAttempt != expectedPauseAttempt ||
			current.Spec.State != apiv1alpha2.SandboxStatePaused {
			rolledBack = false
			return nil
		}
		lifecycle.ApplyPauseRollback(&current, r.now(), cfg, grantGrace)
		if current.Annotations != nil {
			delete(current.Annotations, assignment.AnnotationTraceParent)
			delete(current.Annotations, assignment.AnnotationTraceState)
			delete(current.Annotations, assignment.AnnotationTraceTarget)
			delete(current.Annotations, assignment.AnnotationPauseFence)
		}
		if err := durable.Update(ctx, &current); err != nil {
			return err
		}
		committed = current.DeepCopy()
		rolledBack = true
		return nil
	})
	if err != nil {
		return ctrl.Result{}, false, err
	}
	if !rolledBack || committed == nil {
		return ctrl.Result{}, false, nil
	}
	fenced, statusErr := r.patchFencedPauseRollbackStatus(ctx, durable, committed, expectedPauseAttempt, reason, message)
	if statusErr != nil {
		return ctrl.Result{}, true, statusErr
	}
	// Only cancel/thaw the Fastlet task after confirming our status CAS advanced
	// pauseAttempt on committed.Generation; if a newer pause superseded this
	// rollback first, leave Fastlet untouched and let pauseID fencing protect it.
	if fenced && checkpointID != "" {
		if delErr := orchestrator.DeleteCheckpointWithCancel(ctx, sandbox, checkpointID, true); delErr != nil {
			var failure *fastletapi.FastletError
			if !errors.As(delErr, &failure) || failure.Code != fastletapi.ErrorNotFound {
				klog.FromContext(ctx).Error(delErr, "Rolled-back pause checkpoint task cleanup deferred", "sandbox", sandbox.Name, "checkpointID", checkpointID)
			}
		}
	}
	klog.FromContext(ctx).Info("pause rolled back to Running", "sandbox", sandbox.Name, "reason", reason, "expireTime", committed.Spec.ExpireTime, "fenced", fenced)
	return ctrl.Result{Requeue: true}, true, nil
}

func (r *SandboxReconciler) patchFencedPauseRollbackStatus(
	ctx context.Context,
	durable client.Client,
	committed *apiv1alpha2.Sandbox,
	expectedPauseAttempt int64,
	reason, message string,
) (bool, error) {
	key := client.ObjectKeyFromObject(committed)
	fenced := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, key, &current); err != nil {
			fenced = false
			return client.IgnoreNotFound(err)
		}
		if current.UID != committed.UID || current.DeletionTimestamp != nil ||
			current.Generation != committed.Generation ||
			current.Spec.State != apiv1alpha2.SandboxStateRunning ||
			current.Status.Runtime.Checkpoint != nil ||
			current.Status.Runtime.PauseAttempt != expectedPauseAttempt {
			fenced = false
			return nil
		}
		before := current.DeepCopy().Status
		bumpPauseAttempt(&current.Status.Runtime)
		current.Status.Runtime.PausedExpireTime = nil
		setControllerStates(&current.Status, apiv1alpha2.RuntimeReady, apiv1alpha2.DataPlaneReady, message)
		setSandboxReadyCondition(&current.Status, current.Generation, "PauseFailed", message)
		setSandboxSuspendedCondition(&current.Status, current.Generation, false, reason, message)
		current.Status.ObservedGeneration = current.Generation
		if reflect.DeepEqual(before, current.Status) {
			fenced = true
			return nil
		}
		if err := durable.Status().Update(ctx, &current); err != nil {
			fenced = false
			return err
		}
		fenced = true
		return nil
	})
	return fenced, err
}

func (r *SandboxReconciler) reconcilePauseTimeout(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, bool, error) {
	cfg := r.retentionConfig()
	if !lifecycle.PauseTimedOut(sandbox, r.now(), cfg) {
		return ctrl.Result{}, false, nil
	}
	pause, err := lifecycle.ReadPause(sandbox)
	if err != nil || pause == nil {
		return ctrl.Result{}, false, err
	}
	norm := cfg.Normalized()
	message := fmt.Sprintf("Pause timed out after %s; Sandbox rolled back to Running; inspect expireTime and renew or retry pause", norm.PauseTimeout)
	return r.rollbackPausedSandboxToRunning(ctx, orchestrator, sandbox, pause.ID, sandbox.Status.Runtime.PauseAttempt, pauseCheckpointID(sandbox), "PauseTimedOut", message, true)
}

func (r *SandboxReconciler) clearLifecycleRecords(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) error {
	if sandbox.Annotations[lifecycle.AnnotationPause] == "" &&
		sandbox.Annotations[lifecycle.AnnotationResume] == "" &&
		sandbox.Annotations[lifecycle.AnnotationPauseGraceApplied] == "" &&
		sandbox.Annotations[lifecycle.AnnotationPausedExpired] == "" {
		return nil
	}
	durable := r.durableClient(orchestrator)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return err
		}
		if current.UID != sandbox.UID {
			return nil
		}
		lifecycle.Clear(&current)
		if err := durable.Update(ctx, &current); err != nil {
			return err
		}
		*sandbox = current
		return nil
	})
}

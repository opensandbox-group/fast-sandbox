package reconciler

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const (
	FinalizerName           = assignment.CleanupFinalizer
	DefaultRequeueInterval  = 5 * time.Second
	ReadyRequeueInterval    = 30 * time.Second
	PausedRequeueInterval   = time.Hour
	DeletionPollInterval    = time.Second
	ObservationPollInterval = time.Second
	// SandboxPlacementAffinityManifestRefIndex indexes Sandboxes carrying a
	// bootstrap AnnotationPlacementAffinity by their source manifestRef so
	// SandboxSnapshot Succeeded events immediately enqueue them to release
	// hard affinity without waiting for ReadyRequeueInterval.
	SandboxPlacementAffinityManifestRefIndex = "metadata.annotations.placementAffinityManifestRef"
)

type SandboxReconciler struct {
	client.Client
	Scheme       *runtime.Scheme
	Orchestrator *orchestration.Orchestrator
	Now          func() time.Time
	// MaxConcurrentReconciles is the controller-runtime worker count for
	// Sandbox reconciles. Different Sandboxes are disjoint objects, and
	// the workqueue guarantees a single in-flight reconcile per key, so
	// raising it past 1 only parallelizes independent sandboxes (the
	// per-sandbox control-plane cycle dominates batch ready latency).
	// 0 keeps controller-runtime's default (1).
	MaxConcurrentReconciles int
	// ProbeRemoteCheckpoint overrides the remote OCI registry existence check
	// executed before declaring CheckpointPublishLost. Nil uses the Pool's
	// compiled registry Secret.
	ProbeRemoteCheckpoint func(ctx context.Context, sandbox *apiv1alpha2.Sandbox, checkpoint *apiv1alpha2.CheckpointStatus) (bool, error)

	// Retention configures paused checkpoint retention, resume defaults, and
	// pause capture timeout/rollback grace. Zero uses lifecycle.DefaultRetentionConfig().
	Retention lifecycle.RetentionConfig

	// OnSandboxFinalizerRemoved is invoked after CleanupFinalizer is removed on
	// deletion so an in-process VolumeClaimTracker releases claims immediately.
	OnSandboxFinalizerRemoved func(namespace, name string, uid types.UID)
}

func (r *SandboxReconciler) retentionConfig() lifecycle.RetentionConfig {
	return r.Retention.Normalized()
}

func (r *SandboxReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	ctx = observability.WithoutTracing(ctx)
	ctx = observability.WithIdentity(ctx, observability.Identity{Namespace: request.Namespace, SandboxName: request.Name})
	var sandbox apiv1alpha2.Sandbox
	if err := r.Get(ctx, request.NamespacedName, &sandbox); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ctx = observability.WithIdentity(ctx, sandboxObservabilityIdentity(&sandbox))
	if r.Orchestrator == nil {
		return ctrl.Result{}, errors.New("Sandbox orchestrator is not configured")
	}
	orchestrator := r.Orchestrator

	if sandbox.DeletionTimestamp != nil {
		return r.reconcileDeletion(ctx, orchestrator, &sandbox)
	}
	if !controllerutil.ContainsFinalizer(&sandbox, FinalizerName) {
		controllerutil.AddFinalizer(&sandbox, FinalizerName)
		if err := r.Update(ctx, &sandbox); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}
	if resetPending(&sandbox) {
		return r.reconcileReset(ctx, orchestrator, &sandbox)
	}
	// Deferred expired-assignment cleanup runs for already-superseded generations
	// whose assignment and route generations were already released; advance it
	// opportunistically without blocking recovery of the new generation.
	cleanupPending, cleanupErr := r.reconcileExpiredCleanup(ctx, orchestrator, &sandbox)
	if cleanupErr != nil {
		klog.FromContext(ctx).Error(cleanupErr, "Deferred expired-assignment cleanup will retry while Sandbox reconciles", "sandbox", sandbox.Name)
		cleanupPending = true
	}
	result, err := r.reconcileActive(ctx, orchestrator, request, &sandbox)
	if cleanupPending && err == nil && !result.Requeue && (result.RequeueAfter == 0 || result.RequeueAfter > DeletionPollInterval) {
		result.RequeueAfter = DeletionPollInterval
	}
	return result, err
}

func (r *SandboxReconciler) reconcileActive(ctx context.Context, orchestrator *orchestration.Orchestrator, request ctrl.Request, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	if sandbox.Annotations[lifecycle.AnnotationExpiration] != "" {
		return r.reconcileExpiration(ctx, orchestrator, sandbox)
	}
	if err := r.reconcilePauseLifecycle(ctx, orchestrator, sandbox); err != nil {
		var invalidResume *invalidDeclarativeResumeError
		if errors.As(err, &invalidResume) {
			if expirationPending(sandbox, r.now(), r.retentionConfig()) {
				return r.reconcileExpiration(ctx, orchestrator, sandbox)
			}
			deadline := lifecycle.EffectiveExpiration(sandbox, r.retentionConfig())
			return ctrl.Result{RequeueAfter: lifecycle.RequeueAfterForExpiration(deadline, r.now(), PausedRequeueInterval)}, nil
		}
		return ctrl.Result{}, err
	}
	if expirationPending(sandbox, r.now(), r.retentionConfig()) {
		return r.reconcileExpiration(ctx, orchestrator, sandbox)
	}
	if terminalRuntimeFailureRecorded(sandbox) {
		return r.reconcileTerminalRuntimeFailure(ctx, orchestrator, sandbox)
	}
	if terminalCheckpointPublishLost(sandbox) {
		return ctrl.Result{}, nil
	}
	if lifecycle.PausedExpired(sandbox) {
		return ctrl.Result{}, nil
	}
	if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused && orchestrator.FastPathPauseActive(request.NamespacedName) {
		return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
	}
	// A persisted checkpoint commits the release. A concurrent Resume must
	// not ensure the old identity while deletion/assignment cleanup is pending.
	if sandbox.Status.Runtime.State == apiv1alpha2.RuntimePausing && sandbox.Status.Runtime.Checkpoint != nil {
		return r.releasePausedRuntime(ctx, orchestrator, sandbox, sandbox.Status.Runtime.Checkpoint.CheckpointID)
	}
	if orchestrator.FastPathResumeActive(request.NamespacedName) {
		return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
	}
	if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused {
		if released, relErr := r.releaseSatisfiedPlacementAffinity(ctx, sandbox); relErr != nil {
			return ctrl.Result{}, relErr
		} else {
			sandbox = released
		}
		if sandbox.Spec.State != apiv1alpha2.SandboxStatePaused || sandbox.DeletionTimestamp != nil || resetPending(sandbox) {
			return ctrl.Result{Requeue: true}, nil
		}
		return r.reconcilePause(ctx, orchestrator, sandbox)
	}
	return r.reconcileEnsure(ctx, orchestrator, sandbox)
}

// reconcileTerminalRuntimeFailure acknowledges a Fastlet-retained terminal
// identity only after the same assignment is durably Failed in CR status. The
// status branch is terminal until an explicit reset, so a later NotFound can
// never send Ensure for the failed identity again.
func (r *SandboxReconciler) reconcileTerminalRuntimeFailure(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	// Keep the identity whose Failed decision was recorded. Projecting a newer
	// assignment here could acknowledge a replacement that has not failed.
	gone, err := r.ensureAssignedRuntimeDeleted(ctx, orchestrator, sandbox)
	if err != nil {
		if errors.Is(err, orchestration.ErrAssignedFastletUnavailable) {
			return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
		}
		return ctrl.Result{RequeueAfter: DeletionPollInterval}, err
	}
	if !gone {
		return ctrl.Result{RequeueAfter: DeletionPollInterval}, nil
	}
	return ctrl.Result{}, nil
}

// terminalRuntimeFailureRecorded identifies a durable stop decision for this
// exact assignment. It removes future demand, but does not prove that Fastlet
// has finished releasing the instance's physical resources.
func terminalRuntimeFailureRecorded(sandbox *apiv1alpha2.Sandbox) bool {
	if sandbox == nil || sandbox.Status.Runtime.State != apiv1alpha2.RuntimeFailed {
		return false
	}
	envelope, err := assignment.AssignmentFromAnnotation(sandbox)
	if err != nil || envelope == nil {
		return false
	}
	placement := sandbox.Status.Placement
	return sandbox.Status.Runtime.Generation == envelope.InstanceGeneration &&
		placement.FastletName == envelope.FastletName && string(placement.FastletPodUID) == envelope.FastletPodUID &&
		placement.Attempt == envelope.Attempt
}

func terminalCheckpointPublishLost(sandbox *apiv1alpha2.Sandbox) bool {
	return sandbox != nil &&
		sandbox.Status.Runtime.State == apiv1alpha2.RuntimeFailed &&
		sandbox.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost)
}

func sandboxObservabilityIdentity(sandbox *apiv1alpha2.Sandbox) observability.Identity {
	identity := observability.Identity{
		RequestID: sandbox.Annotations[assignment.AnnotationRequestID], Namespace: sandbox.Namespace, SandboxName: sandbox.Name,
		SandboxUID: string(sandbox.UID), InstanceGeneration: sandbox.Status.Runtime.Generation, RouteGeneration: sandbox.Status.DataPlane.RouteGeneration,
	}
	if sandbox.Status.Placement.FastletName != "" {
		identity.FastletPodUID = string(sandbox.Status.Placement.FastletPodUID)
		identity.AssignmentAttempt = sandbox.Status.Placement.Attempt
	}
	return identity
}

func resumePlacementAffinity(sandbox *apiv1alpha2.Sandbox) (placement.FastletAffinity, bool) {
	checkpoint := orchestration.ResumeCheckpoint(sandbox)
	if checkpoint == nil {
		return placement.FastletAffinity{}, false
	}
	if apiv1alpha2.NormalizeCheckpointPublishState(checkpoint.PublishState) == apiv1alpha2.CheckpointPublishStatePublishing {
		// Fail closed: a Publishing checkpoint only exists locally on its
		// producing Fastlet and must never degrade to unconstrained scheduling.
		return placement.FastletAffinity{
			Mode:        placement.AffinityRequired,
			FastletName: checkpoint.FastletName,
			PodUID:      string(checkpoint.FastletPodUID),
		}, true
	}
	if checkpoint.FastletName == "" {
		return placement.FastletAffinity{}, true
	}
	return placement.FastletAffinity{
		Mode:        placement.AffinityPreferred,
		FastletName: checkpoint.FastletName,
		PodUID:      string(checkpoint.FastletPodUID),
	}, true
}

func affinityConditionReason(reason placement.AffinityRejectionReason, publishingResume bool) string {
	if publishingResume && reason == placement.AffinityFastletNotReady {
		return ReasonAffinityFastletUnavailable
	}
	return string(reason)
}

// releaseSatisfiedPlacementAffinity clears the bootstrap hard-affinity
// annotation once its source SandboxSnapshot has reached Succeeded, so later
// AutoRecreate, resetRevision, or rescheduling is never pinned to a replaced Pod.
func (r *SandboxReconciler) releaseSatisfiedPlacementAffinity(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (*apiv1alpha2.Sandbox, error) {
	if sandbox == nil || sandbox.Annotations == nil || sandbox.Annotations[assignment.AnnotationPlacementAffinity] == "" {
		return sandbox, nil
	}
	pinned, err := assignment.PlacementAffinityFromAnnotation(sandbox)
	if err != nil {
		return sandbox, err
	}
	if pinned == nil || pinned.Mode != assignment.PlacementAffinityModeRequired {
		return sandbox, nil
	}
	manifestRef := pinned.SourceManifestRef
	if manifestRef == "" {
		manifestRef = sandbox.Spec.Image
	}
	succeeded, err := r.placementAffinitySnapshotSucceeded(ctx, sandbox.Namespace, manifestRef, pinned.SourceSnapshotName)
	if err != nil {
		return sandbox, err
	}
	if !succeeded {
		return sandbox, nil
	}
	updated, cleared, err := assignment.ClearPlacementAffinityAnnotation(ctx, r.Client, client.ObjectKeyFromObject(sandbox), sandbox.UID)
	if err != nil {
		return sandbox, err
	}
	if cleared {
		klog.FromContext(ctx).Info("released bootstrap placement affinity after source snapshot succeeded",
			"sandbox", sandbox.Name, "sourceSnapshot", pinned.SourceSnapshotName, "manifestRef", manifestRef)
	}
	return updated, nil
}

func (r *SandboxReconciler) placementAffinitySnapshotSucceeded(ctx context.Context, namespace, manifestRef, snapshotName string) (bool, error) {
	if snapshotName != "" {
		var snap apiv1alpha2.SandboxSnapshot
		err := r.Get(ctx, client.ObjectKey{Namespace: namespace, Name: snapshotName}, &snap)
		if err == nil {
			if snap.DeletionTimestamp.IsZero() && snap.Status.Phase == apiv1alpha2.SandboxSnapshotPhaseSucceeded {
				return true, nil
			}
		} else if !apierrors.IsNotFound(err) {
			return false, err
		}
	}
	if manifestRef == "" {
		return false, nil
	}
	var list apiv1alpha2.SandboxSnapshotList
	err := r.List(ctx, &list, client.InNamespace(namespace), client.MatchingFields{SnapshotManifestRefIndex: manifestRef})
	if err != nil {
		list = apiv1alpha2.SandboxSnapshotList{}
		if fallbackErr := r.List(ctx, &list, client.InNamespace(namespace)); fallbackErr != nil {
			return false, fallbackErr
		}
	}
	for index := range list.Items {
		item := &list.Items[index]
		if item.DeletionTimestamp.IsZero() && item.Status.ManifestRef == manifestRef && item.Status.Phase == apiv1alpha2.SandboxSnapshotPhaseSucceeded {
			return true, nil
		}
	}
	return false, nil
}

func (r *SandboxReconciler) handleAssignError(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, err error) (ctrl.Result, error) {
	var resolutionErr *orchestration.SandboxResourceResolutionError
	if errors.As(err, &resolutionErr) {
		if statusErr := r.markResourceUnresolved(ctx, sandbox, resolutionErr.Reason, resolutionErr.Error()); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
	}
	var affinityErr *placement.AffinityRejectionError
	if errors.As(err, &affinityErr) {
		if statusErr := r.markResourceResolved(ctx, sandbox); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		publishingResume := isPublishingCheckpoint(orchestration.ResumeCheckpoint(sandbox))
		if publishingResume && affinityErr.Reason == placement.AffinityFastletGone {
			lost, podErr := r.checkpointPodLost(ctx, sandbox)
			if podErr != nil {
				return ctrl.Result{}, podErr
			}
			if lost {
				return r.handlePublishingCheckpointLoss(ctx, orchestrator, sandbox, orchestration.ResumeCheckpoint(sandbox),
					fmt.Sprintf("Producing Fastlet Pod %s was deleted or replaced before checkpoint upload completed", affinityErr.FastletName), false)
			}
		}
		reason := affinityConditionReason(affinityErr.Reason, publishingResume)
		if statusErr := r.markPending(ctx, sandbox, reason, affinityErr.Error()); statusErr != nil {
			klog.FromContext(ctx).Error(statusErr, "Failed to mark Sandbox Pending after placement affinity rejection", "sandbox", sandbox.Name, "reason", reason)
		}
		if publishingResume {
			return ctrl.Result{RequeueAfter: PauseRetryInterval}, nil
		}
		return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
	}
	if errors.Is(err, orchestration.ErrNoCandidate) {
		if statusErr := r.markResourceResolved(ctx, sandbox); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		if statusErr := r.markPending(ctx, sandbox, "NoCandidate", "No Ready Fastlet currently accepts this Pool/profile"); statusErr != nil {
			klog.FromContext(ctx).Error(statusErr, "Failed to mark Sandbox Pending after NoCandidate", "sandbox", sandbox.Name)
		}
		return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
	}
	if reason, rejected := volumeRejectionReason(err); rejected {
		if statusErr := r.markVolumesRejected(ctx, sandbox, reason, err.Error()); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
	}
	if errors.Is(err, orchestration.ErrAssignedFastletUnavailable) {
		if statusErr := r.markAssignedFastletUnavailable(ctx, sandbox); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
	}
	return ctrl.Result{}, err
}

func (r *SandboxReconciler) checkPublishingAffinityPodLoss(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, affinityErr *placement.AffinityRejectionError) (ctrl.Result, bool, error) {
	if affinityErr.Reason != placement.AffinityFastletGone {
		return ctrl.Result{}, false, nil
	}
	lost, podErr := r.checkpointPodLost(ctx, sandbox)
	if podErr != nil {
		return ctrl.Result{}, true, podErr
	}
	if !lost {
		return ctrl.Result{}, false, nil
	}
	res, err := r.handlePublishingCheckpointLoss(ctx, orchestrator, sandbox, orchestration.ResumeCheckpoint(sandbox),
		fmt.Sprintf("Producing Fastlet Pod %s was deleted or replaced before checkpoint upload completed", affinityErr.FastletName), false)
	return res, true, err
}

func (r *SandboxReconciler) handleEnsureAffinityRejection(ctx context.Context, orchestrator *orchestration.Orchestrator, assigned *apiv1alpha2.Sandbox, affinityErr *placement.AffinityRejectionError) (ctrl.Result, error) {
	if released, relErr := r.releaseSatisfiedPlacementAffinity(ctx, assigned); relErr != nil {
		return ctrl.Result{}, relErr
	} else {
		assigned = released
	}
	publishingResume := isPublishingCheckpoint(orchestration.ResumeCheckpoint(assigned))
	if publishingResume {
		probed, outcome, lostMsg, probeErr := r.probePublishingCheckpoint(ctx, orchestrator, assigned)
		if probeErr != nil {
			return ctrl.Result{}, probeErr
		}
		switch outcome {
		case publishingProbeLost:
			return r.markCheckpointPublishLost(ctx, orchestrator, assigned, lostMsg)
		case publishingProbePromoted:
			assigned = probed
			publishingResume = false
		default:
			if res, handled, lossErr := r.checkPublishingAffinityPodLoss(ctx, orchestrator, assigned, affinityErr); handled {
				return res, lossErr
			}
		}
	}
	_, moved, reassignErr := orchestrator.ReassignDeclarativeAfterRejection(ctx, assigned, string(assigned.UID))
	if moved {
		return ctrl.Result{Requeue: true}, nil
	}
	if reassignErr != nil {
		var targetErr *placement.AffinityRejectionError
		if errors.As(reassignErr, &targetErr) {
			affinityErr = targetErr
		} else {
			return ctrl.Result{}, reassignErr
		}
	}
	if publishingResume {
		if res, handled, lossErr := r.checkPublishingAffinityPodLoss(ctx, orchestrator, assigned, affinityErr); handled {
			return res, lossErr
		}
	}
	reason := affinityConditionReason(affinityErr.Reason, publishingResume)
	if statusErr := r.markPending(ctx, assigned, reason, affinityErr.Error()); statusErr != nil {
		klog.FromContext(ctx).Error(statusErr, "Failed to mark Sandbox Pending after runtime affinity rejection", "sandbox", assigned.Name, "reason", reason)
	}
	if publishingResume {
		return ctrl.Result{RequeueAfter: PauseRetryInterval}, nil
	}
	return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
}

func (r *SandboxReconciler) handlePublishingLocalArtifactUnavailable(ctx context.Context, orchestrator *orchestration.Orchestrator, assigned *apiv1alpha2.Sandbox, message string) (ctrl.Result, error) {
	checkpoint := orchestration.ResumeCheckpoint(assigned)
	if !isPublishingCheckpoint(checkpoint) {
		return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
	}
	_, outcome, lostMsg, probeErr := r.probePublishingCheckpoint(ctx, orchestrator, assigned)
	if probeErr != nil {
		return ctrl.Result{}, probeErr
	}
	switch outcome {
	case publishingProbePromoted:
		return ctrl.Result{Requeue: true}, nil
	case publishingProbeLost:
		return r.markCheckpointPublishLost(ctx, orchestrator, assigned, lostMsg)
	}
	lost, podErr := r.checkpointPodLost(ctx, assigned)
	if podErr != nil {
		return ctrl.Result{}, podErr
	}
	if lost {
		return r.handlePublishingCheckpointLoss(ctx, orchestrator, assigned, checkpoint,
			fmt.Sprintf("Producing Fastlet Pod %s was deleted or replaced before checkpoint upload completed", checkpoint.FastletName), false)
	}
	if statusErr := r.markPending(ctx, assigned, string(fastletapi.ErrorLocalArtifactUnavailable), message); statusErr != nil {
		klog.FromContext(ctx).Error(statusErr, "Failed to mark Sandbox Resuming after local artifact miss", "sandbox", assigned.Name)
	}
	return ctrl.Result{RequeueAfter: PauseRetryInterval}, nil
}

func publishingExplicitRescheduleReason(err error) string {
	var failure *fastletapi.FastletError
	if errors.As(err, &failure) && failure.Code == fastletapi.ErrorCapacityRejected {
		return string(placement.AffinityFastletFull)
	}
	return ReasonAffinityFastletUnavailable
}

func (r *SandboxReconciler) handleEnsurePodLost(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	if released, relErr := r.releaseSatisfiedPlacementAffinity(ctx, sandbox); relErr != nil {
		return ctrl.Result{}, relErr
	} else {
		sandbox = released
	}
	if isPublishingCheckpoint(orchestration.ResumeCheckpoint(sandbox)) {
		probed, outcome, lostMsg, probeErr := r.probePublishingCheckpoint(ctx, orchestrator, sandbox)
		if probeErr != nil {
			return ctrl.Result{}, probeErr
		}
		switch outcome {
		case publishingProbeLost:
			return r.markCheckpointPublishLost(ctx, orchestrator, sandbox, lostMsg)
		case publishingProbePromoted:
			sandbox = probed
		default:
			if cpLost, cpErr := r.checkpointPodLost(ctx, sandbox); cpErr != nil {
				return ctrl.Result{}, cpErr
			} else if cpLost {
				return r.handlePublishingCheckpointLoss(ctx, orchestrator, sandbox, orchestration.ResumeCheckpoint(sandbox),
					fmt.Sprintf("Producing Fastlet Pod %s was deleted or replaced before checkpoint upload completed", sandbox.Status.Runtime.Checkpoint.FastletName), false)
			}
		}
	}
	return r.reconcilePodLost(ctx, orchestrator, sandbox)
}

func (r *SandboxReconciler) handleEnsureAssignedUnavailable(ctx context.Context, orchestrator *orchestration.Orchestrator, assigned *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	if isPublishingCheckpoint(orchestration.ResumeCheckpoint(assigned)) {
		_, outcome, lostMsg, probeErr := r.probePublishingCheckpoint(ctx, orchestrator, assigned)
		if probeErr != nil {
			return ctrl.Result{}, probeErr
		}
		switch outcome {
		case publishingProbeLost:
			return r.markCheckpointPublishLost(ctx, orchestrator, assigned, lostMsg)
		case publishingProbePromoted:
			return ctrl.Result{Requeue: true}, nil
		}
		lost, podErr := r.checkpointPodLost(ctx, assigned)
		if podErr != nil {
			return ctrl.Result{}, podErr
		}
		if lost {
			return r.handlePublishingCheckpointLoss(ctx, orchestrator, assigned, orchestration.ResumeCheckpoint(assigned),
				fmt.Sprintf("Producing Fastlet Pod %s was deleted or replaced before checkpoint upload completed", assigned.Status.Runtime.Checkpoint.FastletName), false)
		}
		if statusErr := r.markPending(ctx, assigned, ReasonAffinityFastletUnavailable, "Assigned producing Fastlet is temporarily unavailable; resume is retrying"); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{RequeueAfter: PauseRetryInterval}, nil
	}
	if statusErr := r.markAssignedFastletUnavailable(ctx, assigned); statusErr != nil {
		return ctrl.Result{}, statusErr
	}
	return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
}

func (r *SandboxReconciler) handleEnsureExplicitReschedule(ctx context.Context, orchestrator *orchestration.Orchestrator, assigned *apiv1alpha2.Sandbox, err error) (ctrl.Result, error) {
	if released, relErr := r.releaseSatisfiedPlacementAffinity(ctx, assigned); relErr != nil {
		return ctrl.Result{}, relErr
	} else {
		assigned = released
	}
	publishingResume := isPublishingCheckpoint(orchestration.ResumeCheckpoint(assigned))
	if publishingResume {
		probed, outcome, lostMsg, probeErr := r.probePublishingCheckpoint(ctx, orchestrator, assigned)
		if probeErr != nil {
			return ctrl.Result{}, probeErr
		}
		switch outcome {
		case publishingProbeLost:
			return r.markCheckpointPublishLost(ctx, orchestrator, assigned, lostMsg)
		case publishingProbePromoted:
			assigned = probed
			publishingResume = false
		}
	}
	// A CRD-first assignment is a durable creation fact. Move directly from
	// the rejected identity to another eligible candidate with one CAS; if
	// none exists, preserve the current identity until capacity or a new
	// Fastlet becomes visible.
	_, moved, reassignErr := orchestrator.ReassignDeclarativeAfterRejection(ctx, assigned, string(assigned.UID))
	if reassignErr != nil {
		return ctrl.Result{}, reassignErr
	}
	if moved {
		// Status still projects the previous annotation here. Requeue
		// immediately so the normal annotation-to-status projection runs
		// before the new identity is sent to Fastlet.
		return ctrl.Result{Requeue: true}, nil
	}
	reason := "FastletRejected"
	requeueAfter := DefaultRequeueInterval
	if publishingResume {
		reason = publishingExplicitRescheduleReason(err)
		requeueAfter = PauseRetryInterval
	}
	if statusErr := r.markPending(ctx, assigned, reason, err.Error()); statusErr != nil {
		klog.FromContext(ctx).Error(statusErr, "Failed to mark Sandbox Pending after Fastlet rejection", "sandbox", assigned.Name)
	}
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

func (r *SandboxReconciler) handleEnsureRuntimeError(ctx context.Context, orchestrator *orchestration.Orchestrator, assigned *apiv1alpha2.Sandbox, err error) (ctrl.Result, error) {
	if errors.Is(err, orchestration.ErrAssignedFastletUnavailable) {
		return r.handleEnsureAssignedUnavailable(ctx, orchestrator, assigned)
	}
	var affinityErr *placement.AffinityRejectionError
	if errors.As(err, &affinityErr) {
		return r.handleEnsureAffinityRejection(ctx, orchestrator, assigned, affinityErr)
	}
	var localMiss *fastletapi.FastletError
	if errors.As(err, &localMiss) && localMiss.Code == fastletapi.ErrorLocalArtifactUnavailable &&
		isPublishingCheckpoint(orchestration.ResumeCheckpoint(assigned)) {
		return r.handlePublishingLocalArtifactUnavailable(ctx, orchestrator, assigned, localMiss.Error())
	}
	if explicitReschedule(err) {
		return r.handleEnsureExplicitReschedule(ctx, orchestrator, assigned, err)
	}
	// If a FastPath resume tombstoned its rejected assignment on Fastlet and
	// exited before clearing AnnotationAssignment, ClearAssignment advances the
	// consumed fences so the next reconcile restores the checkpoint on a fresh
	// tuple instead of retrying the tombstoned identity forever.
	var fenced *fastletapi.FastletError
	if errors.As(err, &fenced) && fenced.Code == fastletapi.ErrorGenerationFenced &&
		assigned.Status.Runtime.State != apiv1alpha2.RuntimeReady &&
		orchestration.ResumeCheckpoint(assigned) != nil {
		if _, clearErr := orchestrator.ClearAssignment(ctx, assigned, false); clearErr != nil {
			return ctrl.Result{}, clearErr
		}
		return ctrl.Result{Requeue: true}, nil
	}
	var failure *fastletapi.FastletError
	if errors.As(err, &failure) && failure.Code == fastletapi.ErrorInProgress {
		if statusErr := r.markCreating(ctx, assigned, failure.Message); statusErr != nil {
			klog.FromContext(ctx).Error(statusErr, "Failed to mark Sandbox Creating after ErrorInProgress", "sandbox", assigned.Name)
		}
		return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
	}
	if errors.Is(err, orchestration.ErrUnknownFastletOutcome) {
		// The durable assignment is retained. A later local observation or
		// idempotent Ensure resolves whether the runtime was created.
		return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
	}
	return ctrl.Result{RequeueAfter: ObservationPollInterval}, err
}

func cancelSupersededPublishingUpload(ctx context.Context, orchestrator *orchestration.Orchestrator, assigned *apiv1alpha2.Sandbox, prevPublishingCheckpoint *apiv1alpha2.CheckpointStatus) {
	if prevPublishingCheckpoint == nil {
		return
	}
	// Checkpoints are one-shot and private to the Sandbox. Once the resumed VM
	// is Ready and status.runtime.checkpoint is cleared, cancel the superseded
	// background upload best-effort using the pinned pause-time fence.
	cancelTarget := assigned.DeepCopy()
	cancelTarget.Status.Runtime.Checkpoint = prevPublishingCheckpoint
	if cancelErr := orchestrator.DeleteCheckpointWithCancel(ctx, cancelTarget, prevPublishingCheckpoint.CheckpointID, true); cancelErr != nil {
		var failure *fastletapi.FastletError
		if !errors.As(cancelErr, &failure) || failure.Code != fastletapi.ErrorNotFound {
			klog.FromContext(ctx).Error(cancelErr, "Superseded publishing checkpoint upload cancellation deferred",
				"sandbox", assigned.Name, "checkpointID", prevPublishingCheckpoint.CheckpointID)
		}
	}
}

func (r *SandboxReconciler) reconcileEnsure(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) { //nolint:gocognit,gocyclo // pre-existing reconcile state machine; refactor tracked separately
	if released, relErr := r.releaseSatisfiedPlacementAffinity(ctx, sandbox); relErr != nil {
		return ctrl.Result{}, relErr
	} else {
		sandbox = released
	}
	// During an active create, status may still name a rejected candidate.
	// Project the durable assignment before interpreting that Pod's loss.
	if sandbox.Status.Placement.FastletName != "" && !orchestrator.FastPathCreateActive(client.ObjectKeyFromObject(sandbox)) {
		lost, err := r.assignedPodLost(ctx, sandbox)
		if err != nil {
			return ctrl.Result{}, err
		}
		if lost {
			return r.handleEnsurePodLost(ctx, orchestrator, sandbox)
		}
	}
	if sandbox.Status.Placement.FastletName == "" && isPublishingCheckpoint(orchestration.ResumeCheckpoint(sandbox)) {
		probed, outcome, lostMsg, probeErr := r.probePublishingCheckpoint(ctx, orchestrator, sandbox)
		if probeErr != nil {
			return ctrl.Result{}, probeErr
		}
		switch outcome {
		case publishingProbeLost:
			return r.markCheckpointPublishLost(ctx, orchestrator, sandbox, lostMsg)
		case publishingProbePromoted:
			sandbox = probed
		}
	}
	affinity, isResume := resumePlacementAffinity(sandbox)
	assigned, newlyAssigned, err := orchestrator.AssignDeclarativeWithAffinity(ctx, sandbox, string(sandbox.UID), affinity)
	if err != nil {
		return r.handleAssignError(ctx, orchestrator, sandbox, err)
	}
	if statusErr := r.markResourceResolved(ctx, assigned); statusErr != nil {
		return ctrl.Result{}, statusErr
	}

	// Keep the status projection above available to the active Fast-Path CAS,
	// but let that RPC own runtime calls and candidate switches until it exits.
	if orchestrator.FastPathCreateActive(client.ObjectKeyFromObject(assigned)) {
		return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
	}

	var observed *fastletapi.SandboxStatus
	ensureCtx := ctx
	if isResume {
		ensureCtx = continueStateTrace(ctx, assigned, apiv1alpha2.SandboxStateRunning)
	}
	if newlyAssigned {
		observed, err = orchestrator.EnsureRuntime(ensureCtx, assigned)
	} else {
		observed, err = orchestrator.ObserveRuntime(ctx, assigned)
		if orchestration.IsNotFound(err) {
			observed, err = orchestrator.EnsureRuntime(ensureCtx, assigned)
		}
	}
	if err != nil {
		return r.handleEnsureRuntimeError(ctx, orchestrator, assigned, err)
	}
	if observed == nil {
		return ctrl.Result{RequeueAfter: ObservationPollInterval}, orchestration.ErrUnknownFastletOutcome
	}

	// Initial Create already registers Bindings. Rehydrate desired state only
	// when Inspect proves that this Fastlet has not accepted the current Spec.
	if observed.Runtime.State == fastletapi.RuntimeStateReady && observed.AcceptedGeneration < assigned.Generation {
		observed, err = orchestrator.ReconcileBindings(ctx, assigned)
		if err != nil {
			if errors.Is(err, orchestration.ErrInvalidActionDesiredState) {
				if statusErr := r.markActionDesiredStateInvalid(ctx, assigned, err.Error()); statusErr != nil {
					return ctrl.Result{}, statusErr
				}
				return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
			}
			return ctrl.Result{RequeueAfter: ObservationPollInterval}, err
		}
	}
	if observed.Runtime.State == fastletapi.RuntimeStateFailed {
		if observed.Runtime.CheckpointPreserved && orchestration.ResumeCheckpoint(assigned) != nil {
			return r.rollbackPreLaunchColdResumeFailure(ctx, orchestrator, assigned, observed)
		}
		persisted, prevPublishing, err := r.persistTerminalRuntimeFailure(ctx, assigned, observed)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !persisted {
			return ctrl.Result{Requeue: true}, nil
		}
		cancelSupersededPublishingUpload(ctx, orchestrator, assigned, prevPublishing)
	} else {
		if orchestrator.FastPathPauseActive(client.ObjectKeyFromObject(assigned)) ||
			orchestrator.FastPathResumeActive(client.ObjectKeyFromObject(assigned)) {
			return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
		}
		if isSupersededDetachedCheckpoint(assigned, observed.ActiveCheckpointUID) {
			if handled, recErr := r.reconcileDetachedPauseCheckpoint(ctx, orchestrator, assigned, observed.ActiveCheckpointUID); recErr != nil {
				return ctrl.Result{}, recErr
			} else if handled {
				return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
			}
		}
		if orchestration.MatchesActivePauseAttempt(assigned, observed.ActiveCheckpointUID) {
			// A timed-out FastPath PauseSandbox (including one whose generation
			// advanced via a benign spec update such as extending expireTime) can
			// leave CR status Pending/Creating while the live source is paused
			// under the active pause attempt. Observe that task directly instead
			// of looping in reconcileEnsure or canceling it.
			return r.observePauseForCheckpoint(ctx, orchestrator, assigned, observed.ActiveCheckpointUID)
		}
		var prevPublishingCheckpoint *apiv1alpha2.CheckpointStatus
		if observed.Runtime.State == fastletapi.RuntimeStateReady {
			if checkpoint := orchestration.ResumeCheckpoint(assigned); isPublishingCheckpoint(checkpoint) {
				prevPublishingCheckpoint = checkpoint.DeepCopy()
			}
		}
		applied, err := r.patchEnsureObservedStatus(ctx, assigned, observed)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !applied {
			return ctrl.Result{Requeue: true}, nil
		}
		cancelSupersededPublishingUpload(ctx, orchestrator, assigned, prevPublishingCheckpoint)
	}
	if newlyAssigned {
		klog.FromContext(ctx).Info("sandbox assigned and runtime observed", "sandbox", sandbox.Name, "fastlet", assigned.Status.Placement.FastletName, "runtimeState", observed.Runtime.State)
	}
	if observationReady(assigned, observed) {
		requeueAfter := ReadyRequeueInterval
		if assigned.Spec.State != apiv1alpha2.SandboxStatePaused {
			if deadline := effectiveExpiration(assigned, r.retentionConfig()); deadline != nil {
				requeueAfter = lifecycle.RequeueAfterForExpiration(deadline, r.now(), ReadyRequeueInterval)
			}
		}
		return ctrl.Result{RequeueAfter: requeueAfter}, nil
	}
	return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
}

func (r *SandboxReconciler) durableClient(orchestrator *orchestration.Orchestrator) client.Client {
	if orchestrator != nil && orchestrator.Client != nil {
		return orchestrator.Client
	}
	return r.Client
}

// isSupersededDetachedCheckpoint reports whether checkpointUID on the live
// runtime belongs to a canceled or superseded pause attempt rather than the
// current durable pause intent.
func isSupersededDetachedCheckpoint(current *apiv1alpha2.Sandbox, checkpointUID string) bool {
	if current == nil || checkpointUID == "" || current.DeletionTimestamp != nil || current.Status.Runtime.Checkpoint != nil {
		return false
	}
	if current.Spec.State != apiv1alpha2.SandboxStatePaused {
		return true
	}
	return !orchestration.MatchesActivePauseAttempt(current, checkpointUID)
}

// reconcileDetachedPauseCheckpoint cancels and recovers a detached
// SnapshotKindCheckpoint task from a canceled or superseded pause epoch
// without touching the current pause's own checkpoint task. Before authorizing
// Fastlet to thaw the source VM, it ensures status.runtime.pauseAttempt has
// moved past checkpointUID via an uncached Status CAS so no concurrent or
// ABA-stalled FastPath PauseSandbox RPC can commit the canceled checkpoint
// after the source resumes.
func (r *SandboxReconciler) reconcileDetachedPauseCheckpoint(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	assigned *apiv1alpha2.Sandbox,
	checkpointUID string,
) (bool, error) {
	fenced, err := r.commitDetachedCheckpointAbandonment(ctx, orchestrator, assigned, checkpointUID)
	if err != nil {
		return false, err
	}
	if !fenced {
		return false, nil
	}
	if err := orchestrator.DeleteCheckpointWithCancel(ctx, assigned, checkpointUID, true); err != nil {
		var failure *fastletapi.FastletError
		if errors.As(err, &failure) && failure.Code == fastletapi.ErrorNotFound {
			return false, nil
		}
		klog.FromContext(ctx).V(2).Info("detached pause checkpoint cleanup pending; retrying",
			"sandbox", assigned.Name, "checkpointID", checkpointUID, "err", err.Error())
		return true, nil
	}
	klog.FromContext(ctx).Info("canceled or recovered detached pause checkpoint for running sandbox",
		"sandbox", assigned.Name, "checkpointID", checkpointUID)
	return true, nil
}

func (r *SandboxReconciler) commitDetachedCheckpointAbandonment(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	assigned *apiv1alpha2.Sandbox,
	checkpointUID string,
) (bool, error) {
	durable := r.durableClient(orchestrator)
	key := client.ObjectKeyFromObject(assigned)
	fenced := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, key, &current); err != nil {
			if apierrors.IsNotFound(err) {
				fenced = false
				return nil
			}
			return err
		}
		if current.UID != assigned.UID || !isSupersededDetachedCheckpoint(&current, checkpointUID) {
			fenced = false
			return nil
		}
		// Only advance PauseAttempt (and write status) if checkpointUID could
		// still match current's PauseAttempt epoch. Skipping redundant writes
		// once already fenced prevents Status().Update watch hot loops while a
		// detached checkpoint is still Creating.
		if current.Status.Runtime.PauseAttempt == 0 || orchestration.MatchesPauseAttemptEpoch(&current, checkpointUID) {
			bumpPauseAttempt(&current.Status.Runtime)
			if err := durable.Status().Update(ctx, &current); err != nil {
				return err
			}
		}
		fenced = true
		return nil
	})
	return fenced, err
}

// patchEnsureObservedStatus projects a live Fastlet observation only while the
// durable Sandbox still belongs to the same assignment and has not been taken
// over by a concurrent PauseSandbox / pause FSM transition. Without this fence,
// a reconcile pass that observed Ready before BeginFastPathPause could re-read
// the freshly persisted checkpoint inside RetryOnConflict and wipe it via
// projectResumeFromCheckpoint, or overwrite a finalized Publishing/Paused state
// after assignment release.
func (r *SandboxReconciler) patchEnsureObservedStatus(ctx context.Context, assigned *apiv1alpha2.Sandbox, observed *fastletapi.SandboxStatus) (bool, error) {
	key := client.ObjectKeyFromObject(assigned)
	applied := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := r.Get(ctx, key, &current); err != nil {
			return err
		}
		if ensureStatusSuperseded(assigned, &current) {
			applied = false
			return nil
		}
		before := current.DeepCopy().Status
		orchestration.ProjectObservedStatus(&current.Status, &current, observed)
		// A resume in flight is a pause-FSM state: while the restore has not
		// reached Ready the Sandbox reads Resuming, and a completed resume
		// clears the one-shot checkpoint.
		projectResumeFromCheckpoint(&current.Status, &current, observed)
		current.Status.ObservedGeneration = current.Generation
		for index := range current.Status.Conditions {
			if current.Status.Conditions[index].Type == orchestration.ConditionReady {
				current.Status.Conditions[index].ObservedGeneration = current.Generation
			}
		}
		if reflect.DeepEqual(before, current.Status) {
			applied = true
			return nil
		}
		if err := r.Status().Update(ctx, &current); err != nil {
			return err
		}
		applied = true
		return nil
	})
	return applied, err
}

func ensureStatusSuperseded(assigned, current *apiv1alpha2.Sandbox) bool {
	if current.UID != assigned.UID || current.DeletionTimestamp != nil {
		return true
	}
	// A concurrent pause took ownership after this ensure pass began.
	if current.Spec.State == apiv1alpha2.SandboxStatePaused && assigned.Spec.State != apiv1alpha2.SandboxStatePaused {
		return true
	}
	// Pause FSM persisted a checkpoint or transitioned into a pause state after
	// this ensure pass began without a checkpoint; never wipe or overwrite it.
	if assigned.Status.Runtime.Checkpoint == nil {
		if current.Status.Runtime.Checkpoint != nil {
			return true
		}
		switch current.Status.Runtime.State {
		case apiv1alpha2.RuntimePausing, apiv1alpha2.RuntimePublishing, apiv1alpha2.RuntimePaused:
			return true
		}
	}
	assignedEnvelope, assignErr := assignment.AssignmentFromAnnotation(assigned)
	currentEnvelope, curErr := assignment.AssignmentFromAnnotation(current)
	if assignErr != nil || curErr != nil || assignedEnvelope == nil || currentEnvelope == nil || *assignedEnvelope != *currentEnvelope {
		return true
	}
	return false
}

// persistTerminalRuntimeFailure revalidates the durable assignment on every
// status-update retry. A Failed observation from G7 must never be attached to
// a concurrently persisted G8 assignment. When clearing a Publishing checkpoint
// on terminal resume failure, it returns the prior checkpoint so the caller can
// cancel the detached upload after the CAS succeeds.
func (r *SandboxReconciler) persistTerminalRuntimeFailure(ctx context.Context, sandbox *apiv1alpha2.Sandbox, observed *fastletapi.SandboxStatus) (bool, *apiv1alpha2.CheckpointStatus, error) {
	persisted := false
	var prevPublishing *apiv1alpha2.CheckpointStatus
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		prevPublishing = nil
		var current apiv1alpha2.Sandbox
		if err := r.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return err
		}
		if current.UID != sandbox.UID {
			return assignment.ErrAssignmentAnnotationChanged
		}
		// Fence against a concurrent pause or checkpoint transition (e.g., a
		// FastPath pause capturing a Publishing checkpoint on the source
		// assignment before runtime release) so a stale Failed observation
		// never wipes or cancels an unconsumed checkpoint.
		if ensureStatusSuperseded(sandbox, &current) {
			return nil
		}
		if sandbox.Status.Runtime.Checkpoint != nil && current.Status.Runtime.Checkpoint != nil &&
			sandbox.Status.Runtime.Checkpoint.CheckpointID != current.Status.Runtime.Checkpoint.CheckpointID {
			return nil
		}
		envelope, err := assignment.AssignmentFromAnnotation(&current)
		if err != nil {
			return err
		}
		if !observedMatchesAssignment(&current, envelope, observed) {
			return nil
		}
		before := current.DeepCopy().Status
		if isPublishingCheckpoint(current.Status.Runtime.Checkpoint) {
			prevPublishing = current.Status.Runtime.Checkpoint.DeepCopy()
		}
		orchestration.ProjectObservedStatus(&current.Status, &current, observed)
		projectResumeFromCheckpoint(&current.Status, &current, observed)
		current.Status.ObservedGeneration = current.Generation
		if reflect.DeepEqual(before, current.Status) {
			persisted = true
			return nil
		}
		if err := r.Status().Update(ctx, &current); err != nil {
			return err
		}
		persisted = true
		return nil
	})
	if err != nil || !persisted {
		return persisted, nil, err
	}
	return true, prevPublishing, nil
}

func observedMatchesAssignment(sandbox *apiv1alpha2.Sandbox, envelope *assignment.AssignmentEnvelope, observed *fastletapi.SandboxStatus) bool {
	return sandbox != nil && envelope != nil && observed != nil &&
		observed.SandboxID == string(sandbox.UID) &&
		observed.InstanceGeneration == envelope.InstanceGeneration &&
		observed.RuntimeInstanceID == envelope.RuntimeInstanceID &&
		observed.AssignmentAttempt == envelope.Attempt &&
		observed.RouteGeneration == envelope.RouteGeneration
}

func (r *SandboxReconciler) assignedPodLost(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	if sandbox == nil || sandbox.Status.Placement.FastletName == "" {
		return false, nil
	}
	placement := sandbox.Status.Placement
	var pod corev1.Pod
	err := r.Get(ctx, types.NamespacedName{Namespace: sandbox.Namespace, Name: placement.FastletName}, &pod)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return pod.UID != placement.FastletPodUID || pod.DeletionTimestamp != nil, nil
}

func (r *SandboxReconciler) markAssignedFastletUnavailable(ctx context.Context, sandbox *apiv1alpha2.Sandbox) error {
	return r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		if status.Runtime.Checkpoint != nil {
			// A resume whose target Fastlet is temporarily unavailable stays
			// visibly a resume (the checkpoint lineage is preserved).
			setControllerStates(status, apiv1alpha2.RuntimeResuming, apiv1alpha2.DataPlanePending, "The assigned Fastlet Pod still exists, but its local registry endpoint is temporarily unavailable")
			setSandboxReadyCondition(status, sandbox.Generation, "FastletRegistryPending", "The assigned Fastlet Pod still exists, but its local registry endpoint is temporarily unavailable")
			setSandboxSuspendedCondition(status, sandbox.Generation, false, "Resuming", "Sandbox resume is waiting for the assigned Fastlet")
			return
		}
		setControllerStates(status, apiv1alpha2.RuntimeUnavailable, apiv1alpha2.DataPlaneUnavailable, "The assigned Fastlet Pod still exists, but its local registry endpoint is temporarily unavailable")
		setSandboxReadyCondition(status, sandbox.Generation, "FastletRegistryPending", "The assigned Fastlet Pod still exists, but its local registry endpoint is temporarily unavailable")
	})
}

func (r *SandboxReconciler) markPending(ctx context.Context, sandbox *apiv1alpha2.Sandbox, reason, message string) error {
	return r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		if status.Runtime.Checkpoint != nil {
			// A resume waiting for placement must not read as a fresh
			// create: keep the checkpoint lineage visible.
			setControllerStates(status, apiv1alpha2.RuntimeResuming, apiv1alpha2.DataPlanePending, message)
			setSandboxReadyCondition(status, sandbox.Generation, reason, message)
			setSandboxSuspendedCondition(status, sandbox.Generation, false, "Resuming", message)
			return
		}
		setControllerStates(status, apiv1alpha2.RuntimePending, apiv1alpha2.DataPlanePending, message)
		setSandboxReadyCondition(status, sandbox.Generation, reason, message)
	})
}

func (r *SandboxReconciler) markResourceUnresolved(ctx context.Context, sandbox *apiv1alpha2.Sandbox, reason, message string) error {
	return r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		setControllerStates(status, apiv1alpha2.RuntimePending, apiv1alpha2.DataPlanePending, message)
		setSandboxReadyCondition(status, sandbox.Generation, reason, message)
		apiMeta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: apiv1alpha2.SandboxConditionResourceResolved, Status: metav1.ConditionFalse,
			Reason: reason, Message: message, ObservedGeneration: sandbox.Generation, LastTransitionTime: metav1.Now(),
		})
	})
}

func (r *SandboxReconciler) markResourceResolved(ctx context.Context, sandbox *apiv1alpha2.Sandbox) error {
	return r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		apiMeta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: apiv1alpha2.SandboxConditionResourceResolved, Status: metav1.ConditionTrue,
			Reason: "Resolved", Message: "Sandbox resources are admissible under the Pool policy",
			ObservedGeneration: sandbox.Generation, LastTransitionTime: metav1.Now(),
		})
	})
}

func (r *SandboxReconciler) markCreating(ctx context.Context, sandbox *apiv1alpha2.Sandbox, message string) error {
	return r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		setControllerStates(status, apiv1alpha2.RuntimeCreating, apiv1alpha2.DataPlanePending, message)
		setSandboxReadyCondition(status, sandbox.Generation, "RuntimeCreating", message)
	})
}

func (r *SandboxReconciler) markActionDesiredStateInvalid(ctx context.Context, sandbox *apiv1alpha2.Sandbox, message string) error {
	return r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		now := metav1.Now()
		status.ActionBindings = make([]apiv1alpha2.ActionBindingStatus, 0, len(sandbox.Spec.ActionBindings))
		for _, binding := range sandbox.Spec.ActionBindings {
			transition := now
			status.ActionBindings = append(status.ActionBindings, apiv1alpha2.ActionBindingStatus{
				Handler: binding.Handler, State: apiv1alpha2.ActionFailed, LastTransitionTime: &transition, Message: message,
			})
		}
		setSandboxReadyCondition(status, sandbox.Generation, "ActionBindingInvalid", message)
	})
}

func volumeRejectionReason(err error) (string, bool) {
	switch {
	case errors.Is(err, apiv1alpha2.ErrVolumesInvalid):
		return "InvalidVolumes", true
	case errors.Is(err, orchestration.ErrVolumesUnsupported):
		return "VolumesUnsupported", true
	default:
		return "", false
	}
}

func (r *SandboxReconciler) markVolumesRejected(ctx context.Context, sandbox *apiv1alpha2.Sandbox, reason, message string) error {
	if sandbox.Status.Placement.FastletName == "" {
		return r.markPending(ctx, sandbox, reason, message)
	}
	return r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		setSandboxReadyCondition(status, sandbox.Generation, reason, message)
	})
}

func observationReady(sandbox *apiv1alpha2.Sandbox, observed *fastletapi.SandboxStatus) bool {
	if sandbox == nil || observed == nil || observed.Runtime.State != fastletapi.RuntimeStateReady ||
		observed.DataPlane.State != fastletapi.DataPlaneStateReady || observed.AppliedGeneration != sandbox.Generation ||
		len(observed.ActionBindings) != len(sandbox.Spec.ActionBindings) {
		return false
	}
	for _, component := range observed.InfraComponents {
		if component.State != string(apiv1alpha2.InfraComponentReady) {
			return false
		}
	}
	for index, binding := range sandbox.Spec.ActionBindings {
		if observed.ActionBindings[index].Handler != binding.Handler || observed.ActionBindings[index].State != string(apiv1alpha2.ActionReady) {
			return false
		}
	}
	return true
}

func (r *SandboxReconciler) reconcilePodLost(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	now := time.Now()
	if r.Now != nil {
		now = r.Now()
	}
	timeout := time.Duration(sandbox.Spec.RecoveryTimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 60 * time.Second
	}
	if sandbox.Status.Placement.Recovery == nil {
		deadline := now.Add(timeout)
		err := r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
			setControllerStates(status, apiv1alpha2.RuntimeUnavailable, apiv1alpha2.DataPlaneUnavailable, "The assigned Fastlet Pod is lost; recovery delay is active")
			status.Placement.Recovery = &apiv1alpha2.RecoveryStatus{
				DetectedAt: metav1.NewTime(now), Deadline: metav1.NewTime(deadline),
			}
			setSandboxReadyCondition(status, sandbox.Generation, orchestration.ReasonFastletPodLost, "The assigned Fastlet Pod is lost; recovery delay is active")
		})
		return ctrl.Result{RequeueAfter: timeout}, err
	}
	if now.Before(sandbox.Status.Placement.Recovery.Deadline.Time) {
		return ctrl.Result{RequeueAfter: sandbox.Status.Placement.Recovery.Deadline.Sub(now)}, nil
	}
	if sandbox.Spec.FailurePolicy == apiv1alpha2.FailurePolicyAutoRecreate {
		if released, relErr := r.releaseSatisfiedPlacementAffinity(ctx, sandbox); relErr != nil {
			return ctrl.Result{}, relErr
		} else {
			sandbox = released
		}
		if sandbox.Status.Placement.FastletName != "" {
			if err := r.ensureVolumeReconcilePendingMarked(ctx, orchestrator, sandbox); err != nil {
				return ctrl.Result{}, err
			}
			if _, err := orchestrator.ClearAssignment(ctx, sandbox, true); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{Requeue: true}, nil
	}
	err := r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		setControllerStates(status, apiv1alpha2.RuntimeUnavailable, apiv1alpha2.DataPlaneUnavailable, "The assigned Fastlet Pod is lost and Manual failure policy requires operator action")
		setSandboxReadyCondition(status, sandbox.Generation, orchestration.ReasonFastletPodLost, "The assigned Fastlet Pod is lost and Manual failure policy requires operator action")
	})
	return ctrl.Result{}, err
}

func (r *SandboxReconciler) reconcileDeletion(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(sandbox, FinalizerName) {
		if r.OnSandboxFinalizerRemoved != nil {
			r.OnSandboxFinalizerRemoved(sandbox.Namespace, sandbox.Name, sandbox.UID)
		}
		return ctrl.Result{}, nil
	}
	if isPublishingCheckpoint(sandbox.Status.Runtime.Checkpoint) {
		cancelSupersededPublishingUpload(ctx, orchestrator, sandbox, sandbox.Status.Runtime.Checkpoint.DeepCopy())
	}
	cleanupPending, cleanupErr := r.reconcileExpiredCleanup(ctx, orchestrator, sandbox)
	claimPending, claimErr := r.reconcileDeletingExpirationClaim(ctx, orchestrator, sandbox)
	currentDone := false
	currentPodLost := false
	var currentErr error
	// Always attempt deleting the current live assignment even if an older
	// deferred cleanup Fastlet is temporarily unreachable, while keeping the
	// finalizer until every cleanup finishes.
	if sandbox.Annotations[assignment.AnnotationAssignment] != "" || (!claimPending && claimErr == nil) {
		currentDone, currentPodLost, currentErr = r.ensureRuntimeDeletedWithLoss(ctx, orchestrator, sandbox, false)
	}
	// When any generation's runtime absence was confirmed via Fastlet Pod loss
	// rather than live Fastlet Release, clear the remaining assignment/placement
	// so needsUnassignedVolumeCleanup and NodeJanitor.isSandboxAlive agree that
	// the deleting Sandbox's volume leases must be reclaimed before finalizer removal.
	hasPlacement := sandbox.Annotations[assignment.AnnotationAssignment] != "" || sandbox.Status.Placement.FastletName != ""
	if currentDone && currentErr == nil && len(sandbox.Spec.Volumes) > 0 && hasPlacement && (currentPodLost || lifecycle.VolumeReconcilePending(sandbox)) {
		cleared, clearErr := orchestrator.ClearAssignment(ctx, sandbox, false)
		if clearErr != nil {
			currentErr = clearErr
		} else {
			sandbox = cleared
		}
	}
	var volumeErr error
	if currentDone && currentErr == nil && !cleanupPending && cleanupErr == nil && !claimPending && claimErr == nil && needsUnassignedVolumeCleanup(sandbox) {
		volumeErr = orchestrator.ReconcileDeletedSandboxVolumes(ctx, sandbox)
	}
	combinedErr := errors.Join(cleanupErr, claimErr, currentErr, volumeErr)
	if combinedErr != nil || cleanupPending || claimPending || !currentDone {
		r.projectDeletionInProgress(ctx, sandbox)
		return ctrl.Result{RequeueAfter: DeletionPollInterval}, combinedErr
	}
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var current apiv1alpha2.Sandbox
		if err := r.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != sandbox.UID ||
			current.Annotations[assignment.AnnotationAssignment] != sandbox.Annotations[assignment.AnnotationAssignment] ||
			current.Annotations[annotationExpirationCleanup] != "" ||
			current.Annotations[lifecycle.AnnotationExpiration] != "" {
			return assignment.ErrAssignmentAnnotationChanged
		}
		controllerutil.RemoveFinalizer(&current, FinalizerName)
		return r.Update(ctx, &current)
	})
	if err == nil && r.OnSandboxFinalizerRemoved != nil {
		r.OnSandboxFinalizerRemoved(sandbox.Namespace, sandbox.Name, sandbox.UID)
	}
	return ctrl.Result{}, err
}

func needsUnassignedVolumeCleanup(sandbox *apiv1alpha2.Sandbox) bool {
	if sandbox == nil || len(sandbox.Spec.Volumes) == 0 {
		return false
	}
	envelope, err := assignment.AssignmentFromAnnotation(sandbox)
	if err != nil || envelope != nil || sandbox.Status.Placement.FastletName != "" {
		return false
	}
	return sandboxHadVolumeAdmission(sandbox)
}

// sandboxHadVolumeAdmission distinguishes previously admitted Sandboxes
// (Paused, Resuming/Publishing/Failed-from-checkpoint, PausedExpired, or Reset)
// from declaratively created Sandboxes that were never admitted (such as
// VolumesUnsupported rejections) so deleting never-admitted Sandboxes never
// blocks on optional volumeReconcile Fastlets.
func sandboxHadVolumeAdmission(sandbox *apiv1alpha2.Sandbox) bool {
	return sandbox.Status.Runtime.Generation >= apiv1alpha2.InitialInstanceGeneration ||
		sandbox.Status.Runtime.Checkpoint != nil ||
		sandbox.Status.Runtime.State == apiv1alpha2.RuntimePaused ||
		lifecycle.PausedExpired(sandbox) ||
		lifecycle.VolumeReconcilePending(sandbox)
}

func (r *SandboxReconciler) ensureVolumeReconcilePendingMarked(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) error {
	if sandbox == nil || len(sandbox.Spec.Volumes) == 0 || lifecycle.VolumeReconcilePending(sandbox) {
		return nil
	}
	durable := r.durableClient(orchestrator)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != sandbox.UID || len(current.Spec.Volumes) == 0 || lifecycle.VolumeReconcilePending(&current) {
			return nil
		}
		lifecycle.MarkVolumeReconcilePending(&current)
		if err := durable.Update(ctx, &current); err != nil {
			return err
		}
		if sandbox.Annotations == nil {
			sandbox.Annotations = make(map[string]string)
		}
		sandbox.Annotations[lifecycle.AnnotationVolumeReconcilePending] = current.Annotations[lifecycle.AnnotationVolumeReconcilePending]
		sandbox.ResourceVersion = current.ResourceVersion
		return nil
	})
}

func (r *SandboxReconciler) projectDeletionInProgress(ctx context.Context, sandbox *apiv1alpha2.Sandbox) {
	if statusErr := r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		setControllerStates(status, apiv1alpha2.RuntimeStopping, apiv1alpha2.DataPlaneDraining, "Sandbox deletion is in progress")
		setSandboxReadyCondition(status, sandbox.Generation, "Deleting", "Sandbox deletion is in progress")
	}); statusErr != nil {
		klog.FromContext(ctx).Error(statusErr, "Failed to project deletion-in-progress status", "sandbox", sandbox.Name)
	}
}

func (r *SandboxReconciler) reconcileExpiration(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	claim, encoded, err := r.claimExpiration(ctx, orchestrator, sandbox)
	if err != nil {
		return ctrl.Result{}, err
	}
	if claim == nil {
		return ctrl.Result{}, nil
	}
	if detached, err := r.deferExpirationCleanup(ctx, orchestrator, sandbox, claim, encoded); err != nil {
		return ctrl.Result{}, err
	} else if detached {
		return ctrl.Result{Requeue: true}, nil
	}
	target, err := expirationTarget(sandbox, claim)
	if err != nil {
		return ctrl.Result{}, err
	}
	podLost := false
	if claim.Assignment != "" {
		done, lost, err := r.ensureAssignedRuntimeDeletedWithLoss(ctx, orchestrator, target, false)
		if err != nil || !done {
			return ctrl.Result{RequeueAfter: DeletionPollInterval}, err
		}
		podLost = lost
	}
	if err := r.completeExpiration(ctx, orchestrator, sandbox, claim, encoded, podLost); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *SandboxReconciler) reconcileReset(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	if released, relErr := r.releaseSatisfiedPlacementAffinity(ctx, sandbox); relErr != nil {
		return ctrl.Result{}, relErr
	} else {
		sandbox = released
	}
	// Read the durable object before deciding whether a runtime/assignment
	// exists: a concurrent FastPath Create or Resume may have written
	// AnnotationAssignment before status.placement was projected.
	durable := r.durableClient(orchestrator)
	key := client.ObjectKeyFromObject(sandbox)
	var fresh apiv1alpha2.Sandbox
	if err := durable.Get(ctx, key, &fresh); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if fresh.UID != sandbox.UID || fresh.DeletionTimestamp != nil {
		return ctrl.Result{Requeue: true}, nil
	}
	resetTarget := sandbox.Spec.ResetRevision.DeepCopy()
	if fresh.Spec.ResetRevision != nil {
		resetTarget = fresh.Spec.ResetRevision.DeepCopy()
	}
	sandbox = &fresh
	var prevPublishing *apiv1alpha2.CheckpointStatus
	if isPublishingCheckpoint(sandbox.Status.Runtime.Checkpoint) {
		prevPublishing = sandbox.Status.Runtime.Checkpoint.DeepCopy()
	}
	envelope, envErr := assignment.AssignmentFromAnnotation(sandbox)
	if envErr != nil {
		return ctrl.Result{}, envErr
	}
	if envelope != nil || sandbox.Status.Placement.FastletName != "" {
		done, podLost, err := r.ensureRuntimeDeletedWithLoss(ctx, orchestrator, sandbox, false)
		if err != nil || !done {
			return ctrl.Result{RequeueAfter: DeletionPollInterval}, err
		}
		if podLost {
			if err := r.ensureVolumeReconcilePendingMarked(ctx, orchestrator, sandbox); err != nil {
				return ctrl.Result{}, err
			}
		}
		cleared, err := orchestrator.ClearAssignment(ctx, sandbox, true)
		if err != nil {
			return ctrl.Result{}, err
		}
		sandbox = cleared
	}
	if err := r.clearLifecycleRecords(ctx, orchestrator, sandbox); err != nil {
		return ctrl.Result{}, err
	}
	committed, err := r.commitResetStatus(ctx, durable, sandbox, resetTarget)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !committed {
		return ctrl.Result{Requeue: true}, nil
	}
	if prevPublishing != nil {
		cancelSupersededPublishingUpload(ctx, orchestrator, sandbox, prevPublishing)
	}
	return ctrl.Result{Requeue: true}, nil
}

// commitResetStatus accepts spec.resetRevision only when no durable assignment
// exists on the live Sandbox. If a concurrent FastPath Create or Resume wrote a
// new assignment after cleanup, this returns committed=false so the next
// reconcile deletes and clears that assignment before accepting the reset.
func (r *SandboxReconciler) commitResetStatus(ctx context.Context, durable client.Client, sandbox *apiv1alpha2.Sandbox, resetRevision *metav1.Time) (bool, error) {
	key := client.ObjectKeyFromObject(sandbox)
	committed := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, key, &current); err != nil {
			if apierrors.IsNotFound(err) {
				committed = false
				return nil
			}
			return err
		}
		if current.UID != sandbox.UID || current.DeletionTimestamp != nil {
			committed = false
			return nil
		}
		effectiveReset := resetRevision
		if current.Spec.ResetRevision != nil {
			if !resetPending(&current) {
				committed = false
				return nil
			}
			effectiveReset = current.Spec.ResetRevision
		}
		if effectiveReset == nil {
			committed = false
			return nil
		}
		envelope, envErr := assignment.AssignmentFromAnnotation(&current)
		if envErr != nil {
			return envErr
		}
		if envelope != nil || current.Status.Placement.FastletName != "" {
			committed = false
			return nil
		}
		if current.Status.Runtime.Generation < apiv1alpha2.InitialInstanceGeneration {
			current.Status.Runtime.Generation = apiv1alpha2.InitialInstanceGeneration
		}
		// Reset starts a fresh instance: the previous pause lineage and its
		// checkpoint are dropped.
		current.Status.Runtime.Checkpoint = nil
		current.Status.Runtime.PausedExpireTime = nil
		current.Status.Runtime.PauseAttempt = 0
		current.Status.Runtime.AcceptedResetRevision = effectiveReset.DeepCopy()
		setControllerStates(&current.Status, apiv1alpha2.RuntimePending, apiv1alpha2.DataPlanePending, "Sandbox reset is pending")
		setSandboxReadyCondition(&current.Status, current.Generation, "ResetRequested", "Sandbox reset is pending")
		setSandboxSuspendedCondition(&current.Status, current.Generation, false, "ResetRequested", "Sandbox reset is pending")
		current.Status.ObservedGeneration = current.Generation
		if err := durable.Status().Update(ctx, &current); err != nil {
			return err
		}
		committed = true
		return nil
	})
	return committed, err
}

func (r *SandboxReconciler) ensureRuntimeDeleted(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	return r.ensureRuntimeDeletedWithMode(ctx, orchestrator, sandbox, false)
}

func (r *SandboxReconciler) ensurePausedRuntimeDeleted(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	return r.ensureRuntimeDeletedWithMode(ctx, orchestrator, sandbox, true)
}

func (r *SandboxReconciler) ensureRuntimeDeletedWithMode(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, releasePaused bool) (bool, error) {
	done, _, err := r.ensureRuntimeDeletedWithLoss(ctx, orchestrator, sandbox, releasePaused)
	return done, err
}

func (r *SandboxReconciler) ensureRuntimeDeletedWithLoss(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, releasePaused bool) (bool, bool, error) {
	envelope, err := assignment.AssignmentFromAnnotation(sandbox)
	if err != nil {
		return false, false, err
	}
	if envelope == nil {
		if sandbox != nil && sandbox.Status.Placement.FastletName != "" {
			if len(sandbox.Spec.Volumes) > 0 && lifecycle.VolumeReconcilePending(sandbox) {
				return true, true, nil
			}
			lost, podErr := r.assignedPodLost(ctx, sandbox)
			if podErr != nil {
				return false, false, podErr
			}
			if lost {
				return true, true, nil
			}
		}
		// Status-only placement is not sufficient proof of an absent runtime.
		_, err := assignment.EffectiveAssignment(sandbox)
		return err == nil, false, err
	}
	// Deletion must also work before status is populated or when its projection
	// lags a candidate switch. Repair only the projection, never adopt a newer
	// assignment that replaced the one being deleted. When normal deletion
	// already sees a matching projection in the informer cache, skip the
	// uncached API-server GET on every poll; finalizer removal remains fenced
	// by ResourceVersion and AnnotationAssignment equality.
	if releasePaused || !assignment.StatusMatchesEnvelope(sandbox, *envelope) {
		projected, err := assignment.ProjectAssignmentToStatus(ctx, r.durableClient(orchestrator), client.ObjectKeyFromObject(sandbox))
		if err != nil {
			return false, false, err
		}
		if projected.UID != sandbox.UID {
			return false, false, assignment.ErrAssignmentAnnotationChanged
		}
		projectedEnv, err := assignment.AssignmentFromAnnotation(projected)
		if err != nil {
			return false, false, err
		}
		if projectedEnv == nil || *projectedEnv != *envelope {
			return false, false, assignment.ErrAssignmentAnnotationChanged
		}
		if releasePaused && projected.Status.Runtime.State != apiv1alpha2.RuntimePausing {
			return false, false, assignment.ErrAssignmentAnnotationChanged
		}
		*sandbox = *projected
	}
	return r.ensureAssignedRuntimeDeletedWithLoss(ctx, orchestrator, sandbox, releasePaused)
}

// ensureAssignedRuntimeDeleted cleans up one already-resolved assignment. A
// missing or replaced owning Pod completes acknowledgement without changing
// the durable Sandbox decision; temporary registry loss does not.
func (r *SandboxReconciler) ensureAssignedRuntimeDeleted(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	return r.ensureAssignedRuntimeDeletedWithMode(ctx, orchestrator, sandbox, false)
}

func (r *SandboxReconciler) ensureAssignedRuntimeDeletedWithMode(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, releasePaused bool) (bool, error) {
	done, _, err := r.ensureAssignedRuntimeDeletedWithLoss(ctx, orchestrator, sandbox, releasePaused)
	return done, err
}

func sandboxNeedsSyncDeleteWait(sandbox *apiv1alpha2.Sandbox) bool {
	return sandbox != nil && len(sandbox.Spec.Volumes) > 0
}

func (r *SandboxReconciler) ensureAssignedRuntimeDeletedWithLoss(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, releasePaused bool) (bool, bool, error) {
	// Always send Delete before Inspect, even if a Create has not arrived yet.
	// Fastlet records a tombstone that fences a delayed Create for this identity.
	var (
		released bool
		err      error
	)
	if releasePaused {
		released, err = orchestrator.DeletePausedRuntime(ctx, sandbox)
	} else if sandboxNeedsSyncDeleteWait(sandbox) {
		// Wait synchronously only when CleanupFinalizer removal gates volume
		// claim release or unassigned volume cleanup; non-volume Sandboxes use
		// non-blocking DeleteRuntime so reconciler workers fan out bulk drains.
		released, err = orchestrator.DeleteRuntimeAndWait(ctx, sandbox)
	} else {
		err = orchestrator.DeleteRuntime(ctx, sandbox)
	}
	if err != nil {
		if errors.Is(err, orchestration.ErrAssignedFastletUnavailable) {
			lost, podErr := r.assignedPodLost(ctx, sandbox)
			return lost, lost, podErr
		}
		return false, false, err
	}
	if released {
		return true, false, nil
	}
	gone, inspectErr := orchestrator.RuntimeGone(ctx, sandbox)
	if gone {
		return true, false, nil
	}
	if inspectErr != nil {
		if errors.Is(inspectErr, orchestration.ErrAssignedFastletUnavailable) {
			lost, podErr := r.assignedPodLost(ctx, sandbox)
			if podErr != nil {
				return false, false, podErr
			}
			if lost {
				return true, true, nil
			}
			return false, false, inspectErr
		}
		return false, false, inspectErr
	}
	return false, false, nil
}

func resetPending(sandbox *apiv1alpha2.Sandbox) bool {
	if sandbox.Spec.ResetRevision == nil {
		return false
	}
	return sandbox.Status.Runtime.AcceptedResetRevision == nil || sandbox.Spec.ResetRevision.After(sandbox.Status.Runtime.AcceptedResetRevision.Time)
}

func expirationPending(sandbox *apiv1alpha2.Sandbox, now time.Time, cfg lifecycle.RetentionConfig) bool {
	return lifecycle.Expired(sandbox, now, cfg)
}

func effectiveExpiration(sandbox *apiv1alpha2.Sandbox, cfg lifecycle.RetentionConfig) *metav1.Time {
	return lifecycle.EffectiveExpiration(sandbox, cfg)
}

func explicitReschedule(err error) bool {
	var failure *fastletapi.FastletError
	if !errors.As(err, &failure) || fastletapi.CreateDispositionFromError(err) != fastletapi.CreateDispositionRejectedBeforeSideEffects {
		return false
	}
	switch failure.Code {
	case fastletapi.ErrorCapacityRejected, fastletapi.ErrorDraining, fastletapi.ErrorRuntimeUnavailable, fastletapi.ErrorNetworkUnavailable, fastletapi.ErrorInfraUnavailable:
		return true
	default:
		return false
	}
}

func (r *SandboxReconciler) patchStatus(ctx context.Context, sandbox *apiv1alpha2.Sandbox, mutate func(*apiv1alpha2.SandboxStatus)) error {
	key := client.ObjectKeyFromObject(sandbox)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := r.Get(ctx, key, &current); err != nil {
			return err
		}
		before := current.DeepCopy().Status
		mutate(&current.Status)
		current.Status.ObservedGeneration = current.Generation
		for index := range current.Status.Conditions {
			if current.Status.Conditions[index].Type == orchestration.ConditionReady {
				current.Status.Conditions[index].ObservedGeneration = current.Generation
			}
		}
		if reflect.DeepEqual(before, current.Status) {
			return nil
		}
		return r.Status().Update(ctx, &current)
	})
}

func setSandboxReadyCondition(status *apiv1alpha2.SandboxStatus, generation int64, reason, message string) {
	apiMeta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type: orchestration.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: message,
		ObservedGeneration: generation, LastTransitionTime: metav1.Now(),
	})
}

func setControllerStates(status *apiv1alpha2.SandboxStatus, runtimeState apiv1alpha2.RuntimeState, dataPlaneState apiv1alpha2.DataPlaneState, message string) {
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

// SandboxPlacementAffinityManifestRefIndexValues extracts the source
// manifestRef for Sandboxes carrying AnnotationPlacementAffinity. Sandboxes
// without the bootstrap annotation emit no index keys.
func SandboxPlacementAffinityManifestRefIndexValues(object client.Object) []string {
	sandbox, ok := object.(*apiv1alpha2.Sandbox)
	if !ok || sandbox.Annotations == nil || sandbox.Annotations[assignment.AnnotationPlacementAffinity] == "" {
		return nil
	}
	pinned, err := assignment.PlacementAffinityFromAnnotation(sandbox)
	if err != nil || pinned == nil || pinned.Mode != assignment.PlacementAffinityModeRequired {
		return nil
	}
	manifestRef := pinned.SourceManifestRef
	if manifestRef == "" {
		manifestRef = sandbox.Spec.Image
	}
	if manifestRef == "" {
		return nil
	}
	return []string{manifestRef}
}

func (r *SandboxReconciler) SetupWithManager(manager ctrl.Manager) error {
	if err := manager.GetFieldIndexer().IndexField(context.Background(), &apiv1alpha2.Sandbox{}, "status.placement.fastletName", func(object client.Object) []string {
		sandbox := object.(*apiv1alpha2.Sandbox)
		if sandbox.Status.Placement.FastletName == "" {
			return nil
		}
		return []string{sandbox.Status.Placement.FastletName}
	}); err != nil {
		return fmt.Errorf("index Sandbox assignment: %w", err)
	}
	if err := manager.GetFieldIndexer().IndexField(context.Background(), &apiv1alpha2.Sandbox{}, SandboxPlacementAffinityManifestRefIndex, SandboxPlacementAffinityManifestRefIndexValues); err != nil {
		return fmt.Errorf("index Sandbox placement affinity manifestRef: %w", err)
	}
	return ctrl.NewControllerManagedBy(manager).
		For(&apiv1alpha2.Sandbox{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToSandboxes)).
		Watches(&apiv1alpha2.SandboxSnapshot{}, handler.EnqueueRequestsFromMapFunc(r.mapSnapshotToSandboxes)).
		WithOptions(controller.Options{MaxConcurrentReconciles: r.MaxConcurrentReconciles}).
		Complete(r)
}

func (r *SandboxReconciler) mapSnapshotToSandboxes(ctx context.Context, object client.Object) []ctrl.Request {
	snapshot, ok := object.(*apiv1alpha2.SandboxSnapshot)
	if !ok || !snapshot.DeletionTimestamp.IsZero() || snapshot.Status.Phase != apiv1alpha2.SandboxSnapshotPhaseSucceeded || snapshot.Status.ManifestRef == "" {
		return nil
	}
	var list apiv1alpha2.SandboxList
	if err := r.List(ctx, &list, client.InNamespace(snapshot.Namespace), client.MatchingFields{SandboxPlacementAffinityManifestRefIndex: snapshot.Status.ManifestRef}); err != nil {
		klog.FromContext(ctx).Error(err, "Failed to list Sandboxes for Succeeded SandboxSnapshot event",
			"snapshot", snapshot.Name, "namespace", snapshot.Namespace)
		return nil
	}
	result := make([]ctrl.Request, 0, len(list.Items))
	for index := range list.Items {
		result = append(result, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: list.Items[index].Namespace, Name: list.Items[index].Name}})
	}
	return result
}

func (r *SandboxReconciler) mapPodToSandboxes(ctx context.Context, object client.Object) []ctrl.Request {
	if object.GetLabels()["app"] != "sandbox-fastlet" {
		return nil
	}
	var list apiv1alpha2.SandboxList
	if err := r.List(ctx, &list, client.InNamespace(object.GetNamespace()), client.MatchingFields{"status.placement.fastletName": object.GetName()}); err != nil {
		// A failed lookup silently stops every Sandbox on a lost Fastlet Pod
		// from being enqueued — the pod-loss recovery would stall invisibly.
		klog.FromContext(ctx).Error(err, "Failed to list Sandboxes for Fastlet Pod event", "fastletPod", object.GetName(), "namespace", object.GetNamespace())
		return nil
	}
	result := make([]ctrl.Request, 0, len(list.Items))
	for index := range list.Items {
		result = append(result, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: list.Items[index].Namespace, Name: list.Items[index].Name}})
	}
	return result
}

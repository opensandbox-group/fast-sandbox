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
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const (
	FinalizerName           = assignment.CleanupFinalizer
	DefaultRequeueInterval  = 5 * time.Second
	ReadyRequeueInterval    = 30 * time.Second
	DeletionPollInterval    = time.Second
	ObservationPollInterval = time.Second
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
}

func (r *SandboxReconciler) Reconcile(ctx context.Context, request ctrl.Request) (_ ctrl.Result, resultErr error) {
	ctx = observability.WithIdentity(ctx, observability.Identity{Namespace: request.Namespace, SandboxName: request.Name})
	var sandbox apiv1alpha2.Sandbox
	if err := r.Get(ctx, request.NamespacedName, &sandbox); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		_, span := observability.Start(ctx, "controller.reconcile Sandbox")
		observability.End(span, err)
		return ctrl.Result{}, err
	}
	ctx = observability.WithIdentity(ctx, sandboxObservabilityIdentity(&sandbox))
	now := time.Now()
	if r.Now != nil {
		now = r.Now()
	}
	if steadyStateNoopReconcile(&sandbox, now, r.Orchestrator) {
		ctx = observability.WithoutTracing(ctx)
	} else {
		var endReconcile func()
		ctx, endReconcile = startLinkedReconcileSpan(ctx, "controller.reconcile Sandbox", sandbox.Annotations[assignment.AnnotationTraceparent], &resultErr)
		defer endReconcile()
	}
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
	if expirationPending(&sandbox, now) {
		return r.reconcileExpiration(ctx, orchestrator, &sandbox)
	}
	if terminalRuntimeFailureRecorded(&sandbox) {
		return r.reconcileTerminalRuntimeFailure(ctx, orchestrator, &sandbox)
	}
	// A persisted checkpoint commits the release. A concurrent Resume must
	// not ensure the old identity while deletion/assignment cleanup is pending.
	if sandbox.Status.Runtime.State == apiv1alpha2.RuntimePausing && sandbox.Status.Runtime.Checkpoint != nil {
		return r.releasePausedRuntime(ctx, orchestrator, &sandbox, sandbox.Status.Runtime.Checkpoint.CheckpointID)
	}
	if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused {
		return r.reconcilePause(ctx, orchestrator, &sandbox)
	}
	return r.reconcileEnsure(ctx, orchestrator, &sandbox)
}

func startLinkedReconcileSpan(ctx context.Context, name, traceparent string, resultErr *error) (context.Context, func()) {
	ctx, span := observability.StartLinked(ctx, name, traceparent)
	return ctx, func() { observability.End(span, *resultErr) }
}

// steadyStateNoopReconcile identifies periodic resyncs and status-echo
// reconciles on already-converged Sandboxes so routine observation polls do
// not flood tracing backends while every lifecycle transition stays traced.
func steadyStateNoopReconcile(sandbox *apiv1alpha2.Sandbox, now time.Time, orchestrator *orchestration.Orchestrator) bool {
	if sandbox == nil || sandbox.DeletionTimestamp != nil || !controllerutil.ContainsFinalizer(sandbox, FinalizerName) {
		return false
	}
	if resetPending(sandbox) || expirationPending(sandbox, now) || terminalRuntimeFailureRecorded(sandbox) {
		return false
	}
	if sandbox.Status.Runtime.State == apiv1alpha2.RuntimePausing && sandbox.Status.Runtime.Checkpoint != nil {
		return false
	}
	if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused {
		return sandbox.Status.Runtime.State == apiv1alpha2.RuntimePaused && sandbox.Status.Placement.FastletName == ""
	}
	if orchestrator != nil && orchestrator.FastPathCreateActive(client.ObjectKeyFromObject(sandbox)) && sandbox.Status.Placement.FastletName != "" {
		return true
	}
	return sandbox.Status.Runtime.State == apiv1alpha2.RuntimeReady &&
		sandbox.Status.DataPlane.State == apiv1alpha2.DataPlaneReady &&
		sandbox.Status.ObservedGeneration == sandbox.Generation &&
		sandbox.Status.Runtime.Checkpoint == nil &&
		sandbox.Status.Placement.FastletName != "" &&
		sandbox.Status.Placement.Recovery == nil &&
		sandboxActionBindingsReady(sandbox)
}

func sandboxActionBindingsReady(sandbox *apiv1alpha2.Sandbox) bool {
	if len(sandbox.Status.ActionBindings) != len(sandbox.Spec.ActionBindings) {
		return false
	}
	for index, desired := range sandbox.Spec.ActionBindings {
		observed := sandbox.Status.ActionBindings[index]
		if observed.Handler != desired.Handler || observed.State != apiv1alpha2.ActionReady {
			return false
		}
	}
	return true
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

func (r *SandboxReconciler) reconcileEnsure(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) { //nolint:gocognit,gocyclo // pre-existing reconcile state machine; refactor tracked separately
	// During an active create, status may still name a rejected candidate.
	// Project the durable assignment before interpreting that Pod's loss.
	if sandbox.Status.Placement.FastletName != "" && !orchestrator.FastPathCreateActive(client.ObjectKeyFromObject(sandbox)) {
		lost, err := r.assignedPodLost(ctx, sandbox)
		if err != nil {
			return ctrl.Result{}, err
		}
		if lost {
			return r.reconcilePodLost(ctx, orchestrator, sandbox)
		}
	}
	// A resume prefers the Fastlet that captured the checkpoint: its
	// node-local cache turns the restore into a local load instead of a
	// store pull. Best-effort — a missing/replaced Fastlet or a cache miss
	// falls back to the normal Top-K / pull path.
	preferredFastlet, preferredPodUID := "", ""
	if checkpoint := orchestration.ResumeCheckpoint(sandbox); checkpoint != nil {
		preferredFastlet, preferredPodUID = checkpoint.FastletName, string(checkpoint.FastletPodUID)
	}
	assigned, newlyAssigned, err := orchestrator.AssignDeclarativePreferring(ctx, sandbox, string(sandbox.UID), preferredFastlet, preferredPodUID)
	if err != nil {
		var resolutionErr *orchestration.SandboxResourceResolutionError
		if errors.As(err, &resolutionErr) {
			if statusErr := r.markResourceUnresolved(ctx, sandbox, resolutionErr.Reason, resolutionErr.Error()); statusErr != nil {
				return ctrl.Result{}, statusErr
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
		if errors.Is(err, orchestration.ErrAssignedFastletUnavailable) {
			if statusErr := r.markAssignedFastletUnavailable(ctx, sandbox); statusErr != nil {
				return ctrl.Result{}, statusErr
			}
			return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
		}
		return ctrl.Result{}, err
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
	if newlyAssigned {
		observed, err = orchestrator.EnsureRuntime(ctx, assigned)
	} else {
		observed, err = orchestrator.ObserveRuntime(ctx, assigned)
		if orchestration.IsNotFound(err) {
			observed, err = orchestrator.EnsureRuntime(ctx, assigned)
		}
	}
	if err != nil {
		if errors.Is(err, orchestration.ErrAssignedFastletUnavailable) {
			if statusErr := r.markAssignedFastletUnavailable(ctx, assigned); statusErr != nil {
				return ctrl.Result{}, statusErr
			}
			return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
		}
		if explicitReschedule(err) {
			// A CRD-first assignment is a durable creation fact. Move directly
			// from the rejected identity to another eligible candidate with one
			// CAS; if none exists, preserve the current identity until capacity
			// or a new Fastlet becomes visible.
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
			statusErr := r.markPending(ctx, assigned, "FastletRejected", err.Error())
			if statusErr != nil {
				klog.FromContext(ctx).Error(statusErr, "Failed to mark Sandbox Pending after Fastlet rejection", "sandbox", assigned.Name)
			}
			return ctrl.Result{RequeueAfter: DefaultRequeueInterval}, nil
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
		persisted, err := r.persistTerminalRuntimeFailure(ctx, assigned, observed)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !persisted {
			return ctrl.Result{Requeue: true}, nil
		}
	} else {
		if err := r.patchStatus(ctx, assigned, func(status *apiv1alpha2.SandboxStatus) {
			orchestration.ProjectObservedStatus(status, assigned, observed)
			// A resume in flight is a pause-FSM state: while the restore has not
			// reached Ready the Sandbox reads Resuming, and a completed resume
			// clears the one-shot checkpoint.
			projectResumeFromCheckpoint(status, assigned, observed)
		}); err != nil {
			return ctrl.Result{}, err
		}
	}
	if newlyAssigned {
		klog.FromContext(ctx).Info("sandbox assigned and runtime observed", "sandbox", sandbox.Name, "fastlet", assigned.Status.Placement.FastletName, "runtimeState", observed.Runtime.State)
	}
	if observationReady(assigned, observed) {
		return ctrl.Result{RequeueAfter: ReadyRequeueInterval}, nil
	}
	return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
}

// persistTerminalRuntimeFailure revalidates the durable assignment on every
// status-update retry. A Failed observation from G7 must never be attached to
// a concurrently persisted G8 assignment.
func (r *SandboxReconciler) persistTerminalRuntimeFailure(ctx context.Context, sandbox *apiv1alpha2.Sandbox, observed *fastletapi.SandboxStatus) (bool, error) {
	persisted := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := r.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return err
		}
		if current.UID != sandbox.UID {
			return assignment.ErrAssignmentAnnotationChanged
		}
		envelope, err := assignment.AssignmentFromAnnotation(&current)
		if err != nil {
			return err
		}
		if !observedMatchesAssignment(&current, envelope, observed) {
			return nil
		}
		before := current.DeepCopy().Status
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
	return persisted, err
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
		if sandbox.Status.Placement.FastletName != "" {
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

func (r *SandboxReconciler) reconcileDeletion(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (_ ctrl.Result, resultErr error) {
	if !controllerutil.ContainsFinalizer(sandbox, FinalizerName) {
		return ctrl.Result{}, nil
	}
	ctx, span := observability.Start(ctx, "controller.delete.sandbox")
	defer func() { observability.End(span, resultErr) }()
	done, err := r.ensureRuntimeDeleted(ctx, orchestrator, sandbox)
	if err != nil {
		return ctrl.Result{RequeueAfter: DeletionPollInterval}, err
	}
	if !done {
		if statusErr := r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
			setControllerStates(status, apiv1alpha2.RuntimeStopping, apiv1alpha2.DataPlaneDraining, "Sandbox deletion is in progress")
			setSandboxReadyCondition(status, sandbox.Generation, "Deleting", "Sandbox deletion is in progress")
		}); statusErr != nil {
			klog.FromContext(ctx).Error(statusErr, "Failed to project deletion-in-progress status", "sandbox", sandbox.Name)
		}
		return ctrl.Result{RequeueAfter: DeletionPollInterval}, nil
	}
	finCtx, finSpan := observability.Start(ctx, "controller.delete.finalizer_remove")
	finErr := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var current apiv1alpha2.Sandbox
		if err := r.Get(finCtx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != sandbox.UID || current.Annotations[assignment.AnnotationAssignment] != sandbox.Annotations[assignment.AnnotationAssignment] {
			return assignment.ErrAssignmentAnnotationChanged
		}
		controllerutil.RemoveFinalizer(&current, FinalizerName)
		return r.Update(finCtx, &current)
	})
	observability.End(finSpan, finErr)
	return ctrl.Result{}, finErr
}

func (r *SandboxReconciler) reconcileExpiration(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	done, err := r.ensureRuntimeDeleted(ctx, orchestrator, sandbox)
	if err != nil || !done {
		return ctrl.Result{RequeueAfter: DeletionPollInterval}, err
	}
	if sandbox.Status.Placement.FastletName != "" {
		cleared, err := orchestrator.ClearAssignment(ctx, sandbox, true)
		if err != nil {
			return ctrl.Result{}, err
		}
		sandbox = cleared
	}
	err = r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		// An expired Sandbox is terminal: a recorded checkpoint cannot be
		// resumed any more. Store objects stay for store-lifecycle GC.
		status.Runtime.Checkpoint = nil
		status.Runtime.PauseAttempt = 0
		setControllerStates(status, apiv1alpha2.RuntimeStopped, apiv1alpha2.DataPlaneUnavailable, "Sandbox desired lifetime expired")
		setSandboxReadyCondition(status, sandbox.Generation, orchestration.ReasonExpired, "Sandbox desired lifetime expired")
		setSandboxSuspendedCondition(status, sandbox.Generation, false, orchestration.ReasonExpired, "Sandbox desired lifetime expired")
	})
	return ctrl.Result{}, err
}

func (r *SandboxReconciler) reconcileReset(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	if sandbox.Status.Placement.FastletName != "" {
		done, err := r.ensureRuntimeDeleted(ctx, orchestrator, sandbox)
		if err != nil || !done {
			return ctrl.Result{RequeueAfter: DeletionPollInterval}, err
		}
		cleared, err := orchestrator.ClearAssignment(ctx, sandbox, true)
		if err != nil {
			return ctrl.Result{}, err
		}
		sandbox = cleared
	}
	if err := r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		if status.Runtime.Generation < apiv1alpha2.InitialInstanceGeneration {
			status.Runtime.Generation = apiv1alpha2.InitialInstanceGeneration
		}
		// Reset starts a fresh instance: the previous pause lineage and its
		// checkpoint are dropped.
		status.Runtime.Checkpoint = nil
		status.Runtime.PauseAttempt = 0
		status.Runtime.AcceptedResetRevision = sandbox.Spec.ResetRevision.DeepCopy()
		setControllerStates(status, apiv1alpha2.RuntimePending, apiv1alpha2.DataPlanePending, "Sandbox reset is pending")
		setSandboxReadyCondition(status, sandbox.Generation, "ResetRequested", "Sandbox reset is pending")
		setSandboxSuspendedCondition(status, sandbox.Generation, false, "ResetRequested", "Sandbox reset is pending")
	}); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{Requeue: true}, nil
}

func (r *SandboxReconciler) ensureRuntimeDeleted(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	envelope, err := assignment.AssignmentFromAnnotation(sandbox)
	if err != nil {
		return false, err
	}
	if envelope == nil {
		// Status-only placement is not sufficient proof of an absent runtime.
		_, err := assignment.EffectiveAssignment(sandbox)
		return err == nil, err
	}
	// Deletion must also work before status is populated or when its projection
	// lags a candidate switch. Repair only the projection, not the assignment.
	projected, err := assignment.ProjectAssignmentToStatus(ctx, r.Client, client.ObjectKeyFromObject(sandbox))
	if err != nil {
		return false, err
	}
	if projected.UID != sandbox.UID {
		return false, assignment.ErrAssignmentAnnotationChanged
	}
	*sandbox = *projected
	return r.ensureAssignedRuntimeDeleted(ctx, orchestrator, sandbox)
}

// ensureAssignedRuntimeDeleted cleans up one already-resolved assignment. A
// missing or replaced owning Pod completes acknowledgement without changing
// the durable Sandbox decision; temporary registry loss does not.
func (r *SandboxReconciler) ensureAssignedRuntimeDeleted(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (_ bool, resultErr error) {
	ctx, span := observability.Start(ctx, "controller.delete.ensure_runtime")
	defer func() { observability.End(span, resultErr) }()
	// Always send Delete before Inspect, even if a Create has not arrived yet.
	// Fastlet records a tombstone that fences a delayed Create for this identity.
	if err := orchestrator.DeleteRuntime(ctx, sandbox); err != nil {
		if errors.Is(err, orchestration.ErrAssignedFastletUnavailable) {
			return r.assignedPodLost(ctx, sandbox)
		}
		return false, err
	}
	gone, inspectErr := orchestrator.RuntimeGone(ctx, sandbox)
	if gone {
		return true, nil
	}
	if inspectErr != nil {
		if errors.Is(inspectErr, orchestration.ErrAssignedFastletUnavailable) {
			lost, podErr := r.assignedPodLost(ctx, sandbox)
			if podErr != nil {
				return false, podErr
			}
			if lost {
				return true, nil
			}
			return false, inspectErr
		}
		return false, inspectErr
	}
	return false, nil
}

func resetPending(sandbox *apiv1alpha2.Sandbox) bool {
	if sandbox.Spec.ResetRevision == nil {
		return false
	}
	return sandbox.Status.Runtime.AcceptedResetRevision == nil || sandbox.Spec.ResetRevision.After(sandbox.Status.Runtime.AcceptedResetRevision.Time)
}

// expirationPending treats a reset revision newer than the absolute expiry as
// an explicit recovery override. A later ExpireTime still takes effect because
// it is newer than the accepted reset revision.
func expirationPending(sandbox *apiv1alpha2.Sandbox, now time.Time) bool {
	if sandbox == nil || sandbox.Spec.ExpireTime == nil || now.Before(sandbox.Spec.ExpireTime.Time) {
		return false
	}
	acceptedReset := sandbox.Status.Runtime.AcceptedResetRevision
	return acceptedReset == nil || !acceptedReset.After(sandbox.Spec.ExpireTime.Time)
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
	return ctrl.NewControllerManagedBy(manager).
		For(&apiv1alpha2.Sandbox{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToSandboxes)).
		WithOptions(controller.Options{MaxConcurrentReconciles: r.MaxConcurrentReconciles}).
		Complete(r)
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

package reconciler

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"oras.land/oras-go/v2/registry/remote/auth"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
)

const (
	// SnapshotManifestRefIndex indexes SandboxSnapshot objects by
	// status.manifestRef on the informer cache for O(1) affinity lookups of
	// oci:// digest references.
	SnapshotManifestRefIndex = "status.manifestRef"
	// SnapshotTemplateNameIndex indexes SandboxSnapshot objects by
	// spec.templateName so CreateSandbox affinity lookups for native
	// template-name references (image=TemplateName) resolve in O(1).
	SnapshotTemplateNameIndex = "spec.templateName"
	// SandboxSnapshotFinalizerName gates object deletion on published OCI
	// artifact deletion and best-effort node-local cleanup.
	SandboxSnapshotFinalizerName = assignment.SnapshotCleanupFinalizer
	// SnapshotObservationPollInterval drives the observe loop of a running
	// snapshot task.
	SnapshotObservationPollInterval = time.Second
	// SnapshotRetryInterval backs off placement problems (unavailable
	// Fastlet, not-Ready target Sandbox).
	SnapshotRetryInterval = 5 * time.Second
	// SnapshotPendingDeadline bounds how long a never-admitted intent may
	// hold its reentrancy fence (same Sandbox, same template name) while
	// the target Sandbox or the assigned Fastlet stays unavailable. Past
	// the deadline the object terminates Failed and the fence is released;
	// clients retry with a new request_id.
	SnapshotPendingDeadline = 10 * time.Minute
	// SnapshotActiveDeadline bounds an admitted snapshot the Controller can
	// no longer observe (Fastlet lost with its in-memory task). It safely
	// exceeds the Fastlet worker's own dump/publish timeout, so a live task
	// always terminates itself before the Controller gives up on it.
	SnapshotActiveDeadline = 45 * time.Minute
	// maxTerminalAckRetries caps controller-side retries of terminal
	// DeleteSnapshot cleanup acknowledgments before falling back to Fastlet's
	// post-publish safety TTL.
	maxTerminalAckRetries = 5
)

// SandboxSnapshotReconciler converges one SandboxSnapshot: it resolves the
// target Sandbox's durable assignment, triggers the snapshot on the single
// assigned Fastlet, observes the task until a terminal phase, and gates
// deletion on artifact cleanup. Snapshots are one-shot and non-reentrant;
// terminal objects stop reconciling.
type SandboxSnapshotReconciler struct {
	client.Client
	Scheme       *runtime.Scheme
	Orchestrator *orchestration.Orchestrator
	Now          func() time.Time
	// MaxConcurrentReconciles parallelizes independent snapshots; the
	// workqueue still guarantees a single in-flight reconcile per key.
	MaxConcurrentReconciles int

	pendingAckMu sync.Mutex
	pendingAck   map[types.NamespacedName]int
}

func (r *SandboxSnapshotReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	// The reconciled object is the SandboxSnapshot, not a Sandbox: key the
	// logs by the snapshot name and refine with the target Sandbox identity
	// once resolveTarget succeeds (see enrichSnapshotIdentity).
	ctx = observability.WithoutTracing(ctx)
	ctx = observability.WithIdentity(ctx, observability.Identity{Namespace: request.Namespace})
	ctx = klog.NewContext(ctx, klog.FromContext(ctx).WithValues("snapshot", request.Name))
	var snapshot apiv1alpha2.SandboxSnapshot
	if err := r.Get(ctx, request.NamespacedName, &snapshot); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if r.Orchestrator == nil {
		return ctrl.Result{}, errors.New("Sandbox orchestrator is not configured")
	}
	if snapshot.DeletionTimestamp != nil {
		r.clearPendingAck(request.NamespacedName)
		return r.reconcileDeletion(ctx, &snapshot)
	}
	if !controllerutil.ContainsFinalizer(&snapshot, SandboxSnapshotFinalizerName) {
		controllerutil.AddFinalizer(&snapshot, SandboxSnapshotFinalizerName)
		if err := r.Update(ctx, &snapshot); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}
	if snapshot.Status.Phase.Terminal() {
		if r.hasPendingAck(request.NamespacedName) {
			ctx = enrichDetachedSnapshotIdentity(ctx, &snapshot)
			return r.ackTerminalSnapshot(ctx, &snapshot, nil), nil
		}
		return ctrl.Result{}, nil
	}
	now := time.Now()
	if r.Now != nil {
		now = r.Now()
	}
	if exceeded, elapsed := snapshotDeadlineExceeded(&snapshot, now); exceeded {
		if err := r.markSnapshotFailed(ctx, &snapshot, "SnapshotDeadlineExceeded",
			fmt.Sprintf("snapshot did not reach a terminal phase within %s; reentrancy fence released, retry with a new request", elapsed.Round(time.Second))); err != nil {
			return ctrl.Result{}, err
		}
		if snapshot.Status.Triggered != nil && snapshot.Status.Triggered.FastletName != "" {
			ctx = enrichDetachedSnapshotIdentity(ctx, &snapshot)
			return r.ackTerminalSnapshot(ctx, &snapshot, nil), nil
		}
		return ctrl.Result{}, nil
	}
	// Once capture finishes and the task is Publishing on a pinned producing
	// Fastlet, the background upload is detached from the source VM. Keep
	// observing via status.triggered even if the source Sandbox later becomes
	// Failed (e.g. same-Pod Fastlet crash recovery) or is deleted.
	if isDetachedPublishingSnapshot(&snapshot) {
		ctx = enrichDetachedSnapshotIdentity(ctx, &snapshot)
		return r.reconcileObserve(ctx, &snapshot, nil)
	}

	sandbox, result, err := r.resolveTarget(ctx, &snapshot)
	if err != nil {
		return ctrl.Result{}, err
	}
	if result != nil {
		return *result, nil
	}
	ctx = enrichSnapshotIdentity(ctx, sandbox)
	// Pin the credential scope before any publication can start. The source
	// Sandbox may be deleted before the snapshot itself is deleted.
	if snapshot.Annotations[assignment.AnnotationSnapshotPoolRef] == "" {
		if snapshot.Annotations == nil {
			snapshot.Annotations = map[string]string{}
		}
		snapshot.Annotations[assignment.AnnotationSnapshotPoolRef] = sandbox.Spec.PoolRef
		if err := r.Update(ctx, &snapshot); err != nil {
			return ctrl.Result{}, err
		}
	}
	if snapshot.Status.SnapshotID == "" {
		return r.reconcileTrigger(ctx, &snapshot, sandbox)
	}
	return r.reconcileObserve(ctx, &snapshot, sandbox)
}

func isDetachedPublishingSnapshot(snapshot *apiv1alpha2.SandboxSnapshot) bool {
	return snapshot != nil &&
		snapshot.Status.Phase == apiv1alpha2.SandboxSnapshotPhasePublishing &&
		snapshot.Status.SnapshotID != "" &&
		snapshot.Status.Triggered != nil &&
		snapshot.Status.Triggered.FastletName != "" &&
		snapshot.Status.Triggered.FastletPodUID != ""
}

func enrichDetachedSnapshotIdentity(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot) context.Context {
	if snapshot == nil {
		return ctx
	}
	ns := snapshot.Spec.SandboxRef.Namespace
	if ns == "" {
		ns = snapshot.Namespace
	}
	uid := string(snapshot.Status.SandboxUID)
	if uid == "" {
		uid = string(snapshot.Spec.SandboxRef.UID)
	}
	return observability.WithIdentity(ctx, observability.Identity{
		Namespace:   ns,
		SandboxName: snapshot.Spec.SandboxRef.Name,
		SandboxUID:  uid,
	})
}

// enrichSnapshotIdentity re-keys the logger to the snapshot's target Sandbox
// once it is resolved, so observe/trigger/deletion logs correlate with the
// Sandbox lifecycle they affect.
func enrichSnapshotIdentity(ctx context.Context, sandbox *apiv1alpha2.Sandbox) context.Context {
	if sandbox == nil {
		return ctx
	}
	identity := observability.Identity{Namespace: sandbox.Namespace, SandboxName: sandbox.Name, SandboxUID: string(sandbox.UID)}
	return observability.WithIdentity(ctx, identity)
}

// snapshotDeadlineExceeded reports whether a non-terminal snapshot has held
// its fence past the pending (never admitted) or active (admitted but no
// longer observable) deadline. The remaining time is returned for callers
// that want to schedule a wakeup.
func snapshotDeadlineExceeded(snapshot *apiv1alpha2.SandboxSnapshot, now time.Time) (bool, time.Duration) {
	if snapshot.Status.Phase.Terminal() || snapshot.CreationTimestamp.IsZero() {
		return false, 0
	}
	deadline := SnapshotActiveDeadline
	if snapshot.Status.SnapshotID == "" {
		deadline = SnapshotPendingDeadline
	}
	elapsed := now.Sub(snapshot.CreationTimestamp.Time)
	if elapsed > deadline {
		return true, elapsed
	}
	return false, deadline - elapsed
}

// resolveTarget loads and validates the target Sandbox. A nil result means
// the caller may continue with the returned sandbox.
func (r *SandboxSnapshotReconciler) resolveTarget(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot) (*apiv1alpha2.Sandbox, *ctrl.Result, error) {
	var sandbox apiv1alpha2.Sandbox
	key := types.NamespacedName{Namespace: snapshot.Spec.SandboxRef.Namespace, Name: snapshot.Spec.SandboxRef.Name}
	if err := r.Get(ctx, key, &sandbox); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, &ctrl.Result{}, r.markSnapshotFailed(ctx, snapshot, "SandboxNotFound", "target Sandbox does not exist")
		}
		return nil, nil, err
	}
	if snapshot.Spec.SandboxRef.UID != "" && string(sandbox.UID) != string(snapshot.Spec.SandboxRef.UID) {
		return nil, &ctrl.Result{}, r.markSnapshotFailed(ctx, snapshot, "SandboxUIDMismatch", "target Sandbox was recreated under the same name")
	}
	if sandbox.DeletionTimestamp != nil {
		return nil, &ctrl.Result{}, r.markSnapshotFailed(ctx, snapshot, "SandboxDeleting", "target Sandbox is being deleted")
	}
	if sandbox.Status.Runtime.State != apiv1alpha2.RuntimeReady {
		if err := r.markSnapshotPending(ctx, snapshot, "SandboxRuntimeNotReady", "target Sandbox runtime is "+string(sandbox.Status.Runtime.State)); err != nil {
			return nil, nil, err
		}
		return nil, &ctrl.Result{RequeueAfter: SnapshotRetryInterval}, nil
	}
	return &sandbox, nil, nil
}

func (r *SandboxSnapshotReconciler) reconcileTrigger(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	// This reconcile races the Fast-Path trigger for the same intent, and the
	// Fastlet spawns the snapshot worker for whoever arrives first. Without
	// the persisted request trace the whole worker subtree would run under
	// the reconciler's unsampled context and never be exported. Only the
	// Fastlet call continues that trace: status writes and error handling
	// below stay on the suppressed reconcile context.
	triggerCtx := observability.ContinueTrace(ctx, observability.TraceContext{
		Parent: snapshot.Annotations[assignment.AnnotationTraceParent],
		State:  snapshot.Annotations[assignment.AnnotationTraceState],
	})
	observed, err := r.Orchestrator.CreateSnapshot(triggerCtx, snapshot, sandbox)
	if err != nil {
		return r.handleSnapshotCallError(ctx, snapshot, sandbox, err)
	}
	if observed == nil {
		return ctrl.Result{RequeueAfter: SnapshotObservationPollInterval}, orchestration.ErrUnknownFastletOutcome
	}
	if err := r.projectObservation(ctx, snapshot, sandbox, observed); err != nil {
		return ctrl.Result{}, err
	}
	if fastletapi.SnapshotPhaseTerminal(observed.Phase) {
		return r.ackTerminalSnapshot(ctx, snapshot, sandbox), nil
	}
	return ctrl.Result{RequeueAfter: SnapshotObservationPollInterval}, nil
}

func (r *SandboxSnapshotReconciler) reconcileObserve(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	observed, err := r.Orchestrator.ObserveSnapshot(ctx, snapshot, sandbox)
	if err != nil {
		var failure *fastletapi.FastletError
		if errors.As(err, &failure) && failure.Code == fastletapi.ErrorNotFound {
			// The Fastlet no longer knows the task: it restarted (in-memory
			// tasks are lost) or was replaced. Either way the attempt is
			// gone and must terminate.
			return ctrl.Result{}, r.markSnapshotFailed(ctx, snapshot, "SnapshotLost", "Fastlet no longer reports the snapshot task")
		}
		return r.handleSnapshotCallError(ctx, snapshot, sandbox, err)
	}
	if observed == nil {
		return ctrl.Result{RequeueAfter: SnapshotObservationPollInterval}, orchestration.ErrUnknownFastletOutcome
	}
	if err := r.projectObservation(ctx, snapshot, sandbox, observed); err != nil {
		return ctrl.Result{}, err
	}
	if fastletapi.SnapshotPhaseTerminal(observed.Phase) {
		return r.ackTerminalSnapshot(ctx, snapshot, sandbox), nil
	}
	return ctrl.Result{RequeueAfter: SnapshotObservationPollInterval}, nil
}

func (r *SandboxSnapshotReconciler) hasPendingAck(key types.NamespacedName) bool {
	r.pendingAckMu.Lock()
	defer r.pendingAckMu.Unlock()
	return r.pendingAck[key] > 0
}

func (r *SandboxSnapshotReconciler) clearPendingAck(key types.NamespacedName) {
	r.pendingAckMu.Lock()
	delete(r.pendingAck, key)
	r.pendingAckMu.Unlock()
}

// ackTerminalSnapshot notifies Fastlet to release pre-publish local cache pins
// and staging directories after a snapshot reaches a terminal phase, retrying
// transient failures with bounded backoff before deferring to Fastlet's TTL.
func (r *SandboxSnapshotReconciler) ackTerminalSnapshot(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot, sandbox *apiv1alpha2.Sandbox) ctrl.Result {
	key := client.ObjectKeyFromObject(snapshot)
	delErr := r.Orchestrator.DeleteSnapshot(ctx, snapshot, sandbox)
	if delErr == nil || orchestration.IsNotFound(delErr) {
		r.clearPendingAck(key)
		return ctrl.Result{}
	}
	if isRetryableTerminalAckError(delErr) {
		r.pendingAckMu.Lock()
		if r.pendingAck == nil {
			r.pendingAck = make(map[types.NamespacedName]int)
		}
		r.pendingAck[key]++
		attempts := r.pendingAck[key]
		if attempts > maxTerminalAckRetries {
			delete(r.pendingAck, key)
		}
		r.pendingAckMu.Unlock()
		if attempts <= maxTerminalAckRetries {
			klog.FromContext(ctx).Info("Terminal snapshot acknowledgment failed transiently; requeuing",
				"snapshot", snapshot.Name, "attempt", attempts, "err", delErr.Error())
			return ctrl.Result{RequeueAfter: SnapshotRetryInterval}
		}
	} else {
		r.clearPendingAck(key)
	}
	klog.FromContext(ctx).Error(delErr, "Terminal snapshot task cleanup deferred", "snapshot", snapshot.Name)
	return ctrl.Result{}
}

func isRetryableTerminalAckError(err error) bool {
	if errors.Is(err, orchestration.ErrAssignedFastletUnavailable) {
		return true
	}
	var failure *fastletapi.FastletError
	if errors.As(err, &failure) {
		switch failure.Code {
		case fastletapi.ErrorRuntimeUnavailable, fastletapi.ErrorUnknownOutcome, fastletapi.ErrorInProgress:
			return true
		}
	}
	return false
}

// handleSnapshotCallError maps trigger/observe failures onto the one-shot
// snapshot semantics: deterministic rejections terminate the object, ambient
// unavailability keeps it Pending for a later retry.
func (r *SandboxSnapshotReconciler) handleSnapshotCallError(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot, sandbox *apiv1alpha2.Sandbox, err error) (ctrl.Result, error) {
	if errors.Is(err, orchestration.ErrAssignedFastletUnavailable) {
		if statusErr := r.markSnapshotPending(ctx, snapshot, "FastletUnavailable", "assigned Fastlet is unavailable; retrying"); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{RequeueAfter: SnapshotRetryInterval}, nil
	}
	var failure *fastletapi.FastletError
	if errors.As(err, &failure) {
		switch failure.Code {
		case fastletapi.ErrorSnapshotInProgress, fastletapi.ErrorSnapshotUnsupported, fastletapi.ErrorNotFound,
			fastletapi.ErrorConflict, fastletapi.ErrorStaleAssignment, fastletapi.ErrorStaleGeneration, fastletapi.ErrorGenerationFenced:
			return ctrl.Result{}, r.markSnapshotFailed(ctx, snapshot, string(failure.Code), failure.Message)
		case fastletapi.ErrorDraining, fastletapi.ErrorInProgress, fastletapi.ErrorRuntimeUnavailable:
			// Draining, in-progress, and startup-recovery states are transient
			// (rollout, same-Pod restart): keep the intent non-terminal instead
			// of terminating a one-shot snapshot over an ambient condition.
			if statusErr := r.markSnapshotPending(ctx, snapshot, string(failure.Code), failure.Message); statusErr != nil {
				return ctrl.Result{}, statusErr
			}
			return ctrl.Result{RequeueAfter: SnapshotRetryInterval}, nil
		}
	}
	return ctrl.Result{RequeueAfter: SnapshotObservationPollInterval}, err
}

func (r *SandboxSnapshotReconciler) projectObservation(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot, sandbox *apiv1alpha2.Sandbox, observed *fastletapi.SnapshotStatus) error {
	var envelope *assignment.AssignmentEnvelope
	if sandbox != nil {
		var err error
		envelope, err = assignment.EffectiveAssignment(sandbox)
		if err != nil {
			return err
		}
	}
	return r.patchStatus(ctx, snapshot, func(status *apiv1alpha2.SandboxSnapshotStatus) {
		if envelope != nil {
			status.FastletName = envelope.FastletName
			status.FastletPodUID = types.UID(envelope.FastletPodUID)
			// Pin the trigger placement once: later observations resolve
			// against it even if the Sandbox is reassigned mid-flight.
			if status.Triggered == nil {
				status.Triggered = &apiv1alpha2.SnapshotTrigger{
					FastletName: envelope.FastletName, FastletPodUID: envelope.FastletPodUID,
					RuntimeInstanceID:  envelope.RuntimeInstanceID,
					InstanceGeneration: envelope.InstanceGeneration, AssignmentAttempt: envelope.Attempt,
				}
			}
		}
		if sandbox != nil && sandbox.UID != "" {
			status.SandboxUID = sandbox.UID
		}
		orchestration.ProjectSnapshotStatus(status, snapshot.Spec.Mode, observed)
	})
}

func (r *SandboxSnapshotReconciler) reconcileDeletion(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(snapshot, SandboxSnapshotFinalizerName) {
		return ctrl.Result{}, nil
	}
	if !snapshot.Status.Phase.Terminal() {
		done, err := r.waitSnapshotTerminal(ctx, snapshot)
		if err != nil || !done {
			return ctrl.Result{RequeueAfter: SnapshotObservationPollInterval}, err
		}
	}
	// projectObservation updates this copy from the successful status write;
	// a cached re-read here could still omit the just-published reference.
	if err := r.deletePublishedOCISnapshot(ctx, snapshot); err != nil {
		return ctrl.Result{RequeueAfter: SnapshotRetryInterval}, err
	}
	// Node-local leftovers remain best-effort; remote artifact deletion above
	// is mandatory even when the source Sandbox or Fastlet no longer exists.
	hasPinnedTrigger := snapshot.Status.Triggered != nil && snapshot.Status.Triggered.FastletName != ""
	var sandbox *apiv1alpha2.Sandbox
	var result *ctrl.Result
	var resolveErr error
	if !hasPinnedTrigger {
		sandbox, result, resolveErr = r.resolveTarget(ctx, snapshot)
	}
	if hasPinnedTrigger || (resolveErr == nil && result == nil && sandbox != nil) {
		if sandbox != nil {
			ctx = enrichSnapshotIdentity(ctx, sandbox)
		} else {
			ctx = enrichDetachedSnapshotIdentity(ctx, snapshot)
		}
		deleteErr := r.Orchestrator.DeleteSnapshot(ctx, snapshot, sandbox)
		if deleteErr != nil && !orchestration.IsNotFound(deleteErr) {
			var failure *fastletapi.FastletError
			if errors.As(deleteErr, &failure) && failure.Code == fastletapi.ErrorRuntimeUnavailable {
				// The artifacts may still exist but the runtime is down;
				// proceed so object deletion is not wedged on cleanup.
				klog.FromContext(ctx).Info("skipping node-side snapshot cleanup: runtime unavailable", "snapshot", snapshot.Name)
			} else if errors.Is(deleteErr, orchestration.ErrAssignedFastletUnavailable) {
				klog.FromContext(ctx).Info("skipping node-side snapshot cleanup: assigned Fastlet unavailable", "snapshot", snapshot.Name)
			} else {
				return ctrl.Result{RequeueAfter: SnapshotRetryInterval}, deleteErr
			}
		}
	} else if resolveErr != nil || result != nil {
		klog.FromContext(ctx).Info("skipping node-side snapshot cleanup: target Sandbox no longer resolvable", "snapshot", snapshot.Name)
	}
	return ctrl.Result{}, retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var current apiv1alpha2.SandboxSnapshot
		if err := r.Get(ctx, client.ObjectKeyFromObject(snapshot), &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		controllerutil.RemoveFinalizer(&current, SandboxSnapshotFinalizerName)
		return r.Update(ctx, &current)
	})
}

// Remote cleanup belongs to the controller, not to the source VM's Fastlet:
// the source and its node may already be gone when the snapshot is deleted.
func (r *SandboxSnapshotReconciler) deletePublishedOCISnapshot(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot) error {
	if !strings.HasPrefix(snapshot.Status.ManifestRef, ocitemplate.Prefix) {
		return nil
	}
	if err := ocitemplate.ValidateDigestReference(snapshot.Status.ManifestRef, snapshot.Status.ArtifactDigest); err != nil {
		return err
	}
	pool := snapshot.Annotations[assignment.AnnotationSnapshotPoolRef]
	if pool == "" {
		return fmt.Errorf("snapshot credential Pool reference is missing")
	}
	var secret corev1.Secret
	if err := r.Get(ctx, client.ObjectKey{Namespace: snapshot.Namespace, Name: registrySecretName(pool)}, &secret); err != nil {
		return err
	}
	compiled, err := registryconfig.ParseCompiled(secret.Data[registryconfig.SecretKey])
	if err != nil {
		return err
	}
	credentials := func(_ context.Context, reference string) (auth.Credential, error) {
		value, _ := compiled.Match(reference)
		if value.WriteUsername != "" {
			value.Username, value.Password, value.IdentityToken = value.WriteUsername, value.WritePassword, ""
		}
		return ocitemplate.BasicCredential(value.Username, value.Password, value.IdentityToken)
	}
	var deleteOptions []ocitemplate.RepositoryOption
	if matched, ok := compiled.Match(strings.TrimPrefix(snapshot.Status.ManifestRef, ocitemplate.Prefix)); ok && matched.PlainHTTP {
		deleteOptions = append(deleteOptions, ocitemplate.WithPlainHTTP(true))
	}
	return ocitemplate.DeletePair(ctx, snapshot.Status.ManifestRef, snapshot.Status.SnapshotID, credentials, deleteOptions...)
}

// waitSnapshotTerminal reports whether the in-flight task reached a terminal
// phase on the Fastlet. The Fastlet never aborts a running dump, so deletion
// deliberately waits instead of cancelling — but a fence that outlived its
// deadline (Fastlet lost with the task) is treated as done so object deletion
// and the fence itself are never wedged.
func (r *SandboxSnapshotReconciler) waitSnapshotTerminal(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot) (bool, error) {
	if snapshot.Status.Phase.Terminal() {
		return true, nil
	}
	now := time.Now()
	if r.Now != nil {
		now = r.Now()
	}
	if exceeded, _ := snapshotDeadlineExceeded(snapshot, now); exceeded {
		return true, nil
	}
	var sandbox *apiv1alpha2.Sandbox
	if !isDetachedPublishingSnapshot(snapshot) {
		var result *ctrl.Result
		var err error
		sandbox, result, err = r.resolveTarget(ctx, snapshot)
		if err != nil || result != nil {
			// The target (or its placement) is gone; the node task cannot be
			// observed or cleaned up any further.
			return true, err
		}
	}
	observed, observeErr := r.Orchestrator.ObserveSnapshot(ctx, snapshot, sandbox)
	if observeErr != nil {
		var failure *fastletapi.FastletError
		if errors.As(observeErr, &failure) && failure.Code == fastletapi.ErrorNotFound {
			return true, nil
		}
		if errors.Is(observeErr, orchestration.ErrAssignedFastletUnavailable) {
			return true, nil
		}
		return false, observeErr
	}
	if observed == nil {
		return false, nil
	}
	if err := r.projectObservation(ctx, snapshot, sandbox, observed); err != nil {
		return false, err
	}
	return fastletapi.SnapshotPhaseTerminal(observed.Phase), nil
}

func (r *SandboxSnapshotReconciler) markSnapshotFailed(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot, reason, message string) error {
	return r.patchStatus(ctx, snapshot, func(status *apiv1alpha2.SandboxSnapshotStatus) {
		now := metav1.Now()
		status.Phase = apiv1alpha2.SandboxSnapshotPhaseFailed
		status.Message = message
		if status.CompletedAt == nil {
			status.CompletedAt = &now
		}
		apiMeta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: apiv1alpha2.SandboxSnapshotConditionCompleted, Status: metav1.ConditionFalse,
			Reason: reason, Message: message, LastTransitionTime: now,
		})
	})
}

func (r *SandboxSnapshotReconciler) markSnapshotPending(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot, reason, message string) error {
	return r.patchStatus(ctx, snapshot, func(status *apiv1alpha2.SandboxSnapshotStatus) {
		if status.Phase != apiv1alpha2.SandboxSnapshotPhaseCreating && status.Phase != apiv1alpha2.SandboxSnapshotPhasePublishing {
			status.Phase = apiv1alpha2.SandboxSnapshotPhasePending
			status.Message = message
		}
	})
}

func (r *SandboxSnapshotReconciler) patchStatus(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot, mutate func(*apiv1alpha2.SandboxSnapshotStatus)) error {
	key := client.ObjectKeyFromObject(snapshot)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.SandboxSnapshot
		if err := r.Get(ctx, key, &current); err != nil {
			return err
		}
		before := current.DeepCopy().Status
		// Terminal phases are monotonic: once Succeeded/Failed is visible,
		// neither this controller nor a racing FastPath patch may rewrite
		// the object (a deletion-time target recheck or a stale observation
		// would otherwise roll a terminal object backwards).
		if before.Phase.Terminal() {
			*snapshot = current
			return nil
		}
		mutate(&current.Status)
		current.Status.ObservedGeneration = current.Generation
		if reflect.DeepEqual(before, current.Status) {
			*snapshot = current
			return nil
		}
		if err := r.Status().Update(ctx, &current); err != nil {
			return err
		}
		*snapshot = current
		return nil
	})
}

// SnapshotManifestRefIndexValues extracts the index key for
// SnapshotManifestRefIndex. Empty manifest references are omitted.
func SnapshotManifestRefIndexValues(object client.Object) []string {
	snapshot, ok := object.(*apiv1alpha2.SandboxSnapshot)
	if !ok || snapshot.Status.ManifestRef == "" {
		return nil
	}
	return []string{snapshot.Status.ManifestRef}
}

// IndexSnapshotManifestRef registers SnapshotManifestRefIndex on indexer so
// cached SandboxSnapshot lookups by status.manifestRef execute in O(1).
func IndexSnapshotManifestRef(ctx context.Context, indexer client.FieldIndexer) error {
	return indexer.IndexField(ctx, &apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues)
}

// SnapshotTemplateNameIndexValues extracts the index key for
// SnapshotTemplateNameIndex. Empty template names are omitted.
func SnapshotTemplateNameIndexValues(object client.Object) []string {
	snapshot, ok := object.(*apiv1alpha2.SandboxSnapshot)
	if !ok || snapshot.Spec.TemplateName == "" {
		return nil
	}
	return []string{snapshot.Spec.TemplateName}
}

// IndexSnapshotTemplateName registers SnapshotTemplateNameIndex on indexer so
// cached SandboxSnapshot lookups by spec.templateName execute in O(1).
func IndexSnapshotTemplateName(ctx context.Context, indexer client.FieldIndexer) error {
	return indexer.IndexField(ctx, &apiv1alpha2.SandboxSnapshot{}, SnapshotTemplateNameIndex, SnapshotTemplateNameIndexValues)
}

func (r *SandboxSnapshotReconciler) SetupWithManager(manager ctrl.Manager) error {
	if err := IndexSnapshotManifestRef(context.Background(), manager.GetFieldIndexer()); err != nil {
		return fmt.Errorf("index SandboxSnapshot manifestRef: %w", err)
	}
	if err := IndexSnapshotTemplateName(context.Background(), manager.GetFieldIndexer()); err != nil {
		return fmt.Errorf("index SandboxSnapshot templateName: %w", err)
	}
	return ctrl.NewControllerManagedBy(manager).
		For(&apiv1alpha2.SandboxSnapshot{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: r.MaxConcurrentReconciles}).
		Complete(r)
}

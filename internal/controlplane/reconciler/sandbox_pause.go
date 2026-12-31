package reconciler

// sandbox_pause.go drives the pause FSM of a Sandbox whose spec.state is
// Paused: trigger a checkpoint-kind snapshot task on the assigned Fastlet,
// persist the durable artifact address in status.runtime.checkpoint, then
// release the runtime and the assignment. The release is resumable from CRD
// state alone: the checkpoint facts are persisted before the runtime is
// touched, so a Controller crash mid-release re-enters the same step instead
// of losing the address. Resume reads that persisted checkpoint (see
// Orchestrator.ResumeCheckpoint) on the ordinary ensure path.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/errcode"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
)

// PauseRetryInterval back off a pause attempt that failed transiently
// (Fastlet unavailable or draining, dump interrupted): the runtime keeps
// running and the Controller retries with a new checkpoint attempt epoch.
const (
	PauseRetryInterval       = 5 * time.Second
	PausePollInitialInterval = 100 * time.Millisecond
	remoteCheckpointProbeTTL = 10 * time.Second

	ReasonCheckpointPublishLost      = "CheckpointPublishLost"
	ReasonAffinityFastletUnavailable = "AffinityFastletUnavailable"

	pausedResumeMessage = "Sandbox is paused; set spec.state=Running to resume from the checkpoint"
)

func (r *SandboxReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// pausePollInterval ramps poll cadence from PausePollInitialInterval up to
// maxInterval as a pause or runtime-release phase ages. Fast incremental Diff
// checkpoints (~0.5–1s) and runtime deletes (~0.4s) finish without waiting for
// full 1s ticks, while slow Full snapshots still settle back to maxInterval.
func pausePollInterval(since *metav1.Time, now time.Time, maxInterval time.Duration) time.Duration {
	if maxInterval <= 0 {
		maxInterval = ObservationPollInterval
	}
	if since == nil || since.IsZero() {
		return min(PausePollInitialInterval, maxInterval)
	}
	elapsed := now.Sub(since.Time)
	switch {
	case elapsed < time.Second:
		return min(PausePollInitialInterval, maxInterval)
	case elapsed < 3*time.Second:
		return min(250*time.Millisecond, maxInterval)
	case elapsed < 6*time.Second:
		return min(500*time.Millisecond, maxInterval)
	default:
		return maxInterval
	}
}

// publishingPollInterval mirrors pausePollInterval for the first 10s so fast
// uploads still promote promptly, then backs off modestly while waiting through
// a longer delayed upload grace window.
func publishingPollInterval(since *metav1.Time, now time.Time, maxInterval time.Duration) time.Duration {
	if maxInterval <= 0 {
		maxInterval = ObservationPollInterval
	}
	if since != nil && !since.IsZero() && now.Sub(since.Time) >= 10*time.Second && maxInterval >= time.Second {
		return min(max(maxInterval*3, 3*time.Second), 5*time.Second)
	}
	return pausePollInterval(since, now, maxInterval)
}

func pauseCheckpointID(sandbox *apiv1alpha2.Sandbox) string {
	return orchestration.PauseCheckpointID(sandbox)
}

func isPublishingCheckpoint(checkpoint *apiv1alpha2.CheckpointStatus) bool {
	return checkpoint != nil &&
		apiv1alpha2.NormalizeCheckpointPublishState(checkpoint.PublishState) == apiv1alpha2.CheckpointPublishStatePublishing
}

func (r *SandboxReconciler) checkpointPodLost(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	if sandbox == nil || sandbox.Status.Runtime.Checkpoint == nil {
		return false, nil
	}
	checkpoint := sandbox.Status.Runtime.Checkpoint
	if checkpoint.FastletName == "" || checkpoint.FastletPodUID == "" {
		return true, nil
	}
	var pod corev1.Pod
	err := r.Get(ctx, types.NamespacedName{Namespace: sandbox.Namespace, Name: checkpoint.FastletName}, &pod)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return pod.UID != checkpoint.FastletPodUID || pod.DeletionTimestamp != nil, nil
}

func checkpointPublishLossSuperseded(sandbox, current *apiv1alpha2.Sandbox) bool {
	if current.UID != sandbox.UID || current.DeletionTimestamp != nil || current.Status.Runtime.State == apiv1alpha2.RuntimeReady {
		return true
	}
	// A Publishing pause reconcile pass that started under spec.state=Paused
	// must not fail or clear a concurrent ResumeSandbox that already flipped
	// spec.state=Running.
	if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused && current.Spec.State != apiv1alpha2.SandboxStatePaused {
		return true
	}
	if sandbox.Status.Runtime.Checkpoint == nil {
		return current.Status.Runtime.State != apiv1alpha2.RuntimePublishing || current.Status.Runtime.Checkpoint != nil
	}
	return !isPublishingCheckpoint(current.Status.Runtime.Checkpoint) ||
		current.Status.Runtime.Checkpoint.CheckpointID != sandbox.Status.Runtime.Checkpoint.CheckpointID
}

// resolveAssignmentBeforePublishLoss ensures an active FastPath resume that
// already consumed the local checkpoint is not torn down as publish-lost, and
// otherwise tombstones/deletes any remaining assignment before clearing it.
func (r *SandboxReconciler) resolveAssignmentBeforePublishLoss(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	fresh *apiv1alpha2.Sandbox,
) (bool, ctrl.Result, error) {
	envelope, envErr := assignment.AssignmentFromAnnotation(fresh)
	if envErr != nil {
		return true, ctrl.Result{}, envErr
	}
	if envelope != nil {
		if fresh.Spec.State == apiv1alpha2.SandboxStateRunning {
			observed, obsErr := orchestrator.ObserveRuntime(ctx, fresh)
			if obsErr == nil && observed != nil {
				return true, ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
			}
			if obsErr != nil && !orchestration.IsNotFound(obsErr) && !errors.Is(obsErr, orchestration.ErrAssignedFastletUnavailable) {
				return true, ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
			}
		}
		done, delErr := r.ensureRuntimeDeleted(ctx, orchestrator, fresh)
		if errors.Is(delErr, assignment.ErrAssignmentAnnotationChanged) {
			return true, ctrl.Result{Requeue: true}, nil
		}
		if delErr != nil || !done {
			return true, ctrl.Result{RequeueAfter: DeletionPollInterval}, delErr
		}
	} else if fresh.Status.Placement.FastletName == "" {
		return false, ctrl.Result{}, nil
	}
	if _, clearErr := orchestrator.ClearAssignment(ctx, fresh, false); clearErr != nil {
		return true, ctrl.Result{}, clearErr
	}
	return false, ctrl.Result{}, nil
}

func (r *SandboxReconciler) markCheckpointPublishLost(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, message string) (ctrl.Result, error) {
	if message == "" {
		message = "Producing Fastlet lost the publishing checkpoint before upload completed"
	}
	key := client.ObjectKeyFromObject(sandbox)
	if orchestrator != nil && orchestrator.FastPathResumeActive(key) {
		return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
	}
	durable := r.durableClient(orchestrator)
	var fresh apiv1alpha2.Sandbox
	if err := durable.Get(ctx, key, &fresh); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if checkpointPublishLossSuperseded(sandbox, &fresh) {
		return ctrl.Result{}, nil
	}
	if stop, res, err := r.resolveAssignmentBeforePublishLoss(ctx, orchestrator, &fresh); stop {
		return res, err
	}
	return ctrl.Result{}, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, key, &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if checkpointPublishLossSuperseded(sandbox, &current) {
			return nil
		}
		curEnv, curEnvErr := assignment.AssignmentFromAnnotation(&current)
		if curEnvErr != nil {
			return curEnvErr
		}
		if curEnv != nil {
			return nil
		}
		current.Status.Runtime.PausedExpireTime = nil
		setControllerStates(&current.Status, apiv1alpha2.RuntimeFailed, apiv1alpha2.DataPlaneUnavailable, message)
		setSandboxReadyCondition(&current.Status, current.Generation, ReasonCheckpointPublishLost, message)
		setSandboxSuspendedCondition(&current.Status, current.Generation, false, ReasonCheckpointPublishLost, message)
		current.Status.ObservedGeneration = current.Generation
		return durable.Status().Update(ctx, &current)
	})
}

func (r *SandboxReconciler) promoteCheckpointToPublished(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpoint *apiv1alpha2.CheckpointStatus, observed *fastletapi.SnapshotStatus) (*apiv1alpha2.Sandbox, error) {
	if err := r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		if status.Runtime.Checkpoint == nil || status.Runtime.Checkpoint.CheckpointID != checkpoint.CheckpointID {
			return
		}
		status.Runtime.Checkpoint.PublishState = apiv1alpha2.CheckpointPublishStatePublished
		if observed != nil {
			if observed.ManifestRef != "" {
				status.Runtime.Checkpoint.ManifestRef = observed.ManifestRef
			}
			if observed.ArtifactDigest != "" {
				status.Runtime.Checkpoint.ArtifactDigest = observed.ArtifactDigest
			}
			if observed.SizeBytes > 0 {
				status.Runtime.Checkpoint.SizeBytes = observed.SizeBytes
			}
		}
	}); err != nil {
		return nil, err
	}
	if err := orchestrator.DeleteCheckpoint(ctx, sandbox, checkpoint.CheckpointID); err != nil {
		var failure *fastletapi.FastletError
		if !errors.As(err, &failure) || failure.Code != fastletapi.ErrorNotFound {
			klog.FromContext(ctx).Error(err, "Published checkpoint task cleanup deferred", "sandbox", sandbox.Name, "checkpointID", checkpoint.CheckpointID)
		}
	}
	var updated apiv1alpha2.Sandbox
	if err := r.Get(ctx, client.ObjectKeyFromObject(sandbox), &updated); err != nil {
		return nil, err
	}
	return &updated, nil
}

type publishingCheckpointProbe int

const (
	publishingProbeInProgress publishingCheckpointProbe = iota
	publishingProbePromoted
	publishingProbeLost
)

func (r *SandboxReconciler) loadRemoteProbeRegistryConfig(
	ctx context.Context,
	sandbox *apiv1alpha2.Sandbox,
	reference string,
) (ocitemplate.CredentialFunc, []ocitemplate.RepositoryOption, error) {
	var secret corev1.Secret
	if err := r.Get(ctx, client.ObjectKey{Namespace: sandbox.Namespace, Name: registrySecretName(sandbox.Spec.PoolRef)}, &secret); err != nil {
		return nil, nil, err
	}
	compiled, err := registryconfig.ParseCompiled(secret.Data[registryconfig.SecretKey])
	if err != nil {
		return nil, nil, err
	}
	credentials := func(_ context.Context, target string) (auth.Credential, error) {
		value, _ := compiled.Match(target)
		return ocitemplate.BasicCredential(value.Username, value.Password, value.IdentityToken)
	}
	var options []ocitemplate.RepositoryOption
	if matched, ok := compiled.Match(reference); ok && matched.PlainHTTP {
		options = append(options, ocitemplate.WithPlainHTTP(true))
	}
	return credentials, options, nil
}

func (r *SandboxReconciler) probeRemoteOCICheckpointResolved(
	ctx context.Context,
	sandbox *apiv1alpha2.Sandbox,
	checkpoint *apiv1alpha2.CheckpointStatus,
) (bool, *fastletapi.SnapshotStatus, error) {
	if r.ProbeRemoteCheckpoint != nil {
		published, err := r.ProbeRemoteCheckpoint(ctx, sandbox, checkpoint)
		return published, nil, err
	}
	if sandbox == nil || checkpoint == nil {
		return false, nil, nil
	}
	if ocitemplate.IsProvisionalCheckpointRef(checkpoint.ManifestRef) {
		_, destination, snapshotID, ok := ocitemplate.ParseProvisionalCheckpointRef(checkpoint.ManifestRef)
		if !ok {
			return false, nil, nil
		}
		credentials, options, err := r.loadRemoteProbeRegistryConfig(ctx, sandbox, destination)
		if err != nil {
			return false, nil, err
		}
		probeCtx, cancel := context.WithTimeout(ctx, remoteCheckpointProbeTTL)
		defer cancel()
		// checkpoint.CheckpointID is the control-plane PauseCheckpointID (SHA-256
		// of sandboxUID:gen:attempt), while the OCI tag and manifest checkpoint
		// annotation use Fastlet's generated artifact.SnapshotID (UUIDv4) embedded
		// in checkpoint.ManifestRef.
		immutableRef, artifactDigest, found, err := ocitemplate.ProbeProvisionalCheckpoint(
			probeCtx,
			destination,
			string(sandbox.UID),
			sandbox.Namespace,
			snapshotID,
			credentials,
			options...,
		)
		if err != nil || !found {
			return false, nil, err
		}
		return true, &fastletapi.SnapshotStatus{
			ManifestRef:    immutableRef,
			ArtifactDigest: artifactDigest,
		}, nil
	}
	if !strings.HasPrefix(checkpoint.ManifestRef, ocitemplate.Prefix) {
		return false, nil, nil
	}
	if err := ocitemplate.ValidateDigestReference(checkpoint.ManifestRef, checkpoint.ArtifactDigest); err != nil {
		return false, nil, nil
	}
	credentials, options, err := r.loadRemoteProbeRegistryConfig(ctx, sandbox, strings.TrimPrefix(checkpoint.ManifestRef, ocitemplate.Prefix))
	if err != nil {
		return false, nil, err
	}
	probeCtx, cancel := context.WithTimeout(ctx, remoteCheckpointProbeTTL)
	defer cancel()
	repo, ref, err := ocitemplate.Repository(checkpoint.ManifestRef, credentials, options...)
	if err != nil {
		return false, nil, err
	}
	if _, err := ocitemplate.ResolveFrom(probeCtx, ref, repo); err != nil {
		if errors.Is(err, errdef.ErrNotFound) {
			return false, nil, nil
		}
		return false, nil, err
	}
	return true, nil, nil
}

func mergeRemoteProbeObservation(observed, remoteObserved *fastletapi.SnapshotStatus) *fastletapi.SnapshotStatus {
	if remoteObserved == nil {
		return observed
	}
	if observed == nil {
		return remoteObserved
	}
	merged := *observed
	if remoteObserved.ManifestRef != "" {
		merged.ManifestRef = remoteObserved.ManifestRef
	}
	if remoteObserved.ArtifactDigest != "" {
		merged.ArtifactDigest = remoteObserved.ArtifactDigest
	}
	return &merged
}

// handlePublishingCheckpointLoss probes the remote OCI registry before
// declaring permanent CheckpointPublishLost. If PushPrepared already committed
// the immutable manifest before the Fastlet Pod restarted or died, promote the
// checkpoint to Published instead of stranding the Sandbox.
func (r *SandboxReconciler) handlePublishingCheckpointLoss(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
	checkpoint *apiv1alpha2.CheckpointStatus,
	lostMessage string,
	forPause bool,
) (ctrl.Result, error) {
	if checkpoint != nil {
		published, remoteObserved, probeErr := r.probeRemoteOCICheckpointResolved(ctx, sandbox, checkpoint)
		if probeErr != nil {
			klog.FromContext(ctx).V(1).Info("remote OCI checkpoint probe failed transiently; deferring CheckpointPublishLost",
				"sandbox", sandbox.Name, "checkpointID", checkpoint.CheckpointID, "reason", redactRemoteProbeError(probeErr))
			return ctrl.Result{RequeueAfter: PauseRetryInterval}, nil
		}
		if published {
			klog.FromContext(ctx).Info("remote OCI probe confirmed publishing checkpoint is durable; promoting to Published",
				"sandbox", sandbox.Name, "checkpointID", checkpoint.CheckpointID)
			if forPause {
				return r.finalizePublishedPause(ctx, orchestrator, sandbox, checkpoint, remoteObserved)
			}
			if _, err := r.promoteCheckpointToPublished(ctx, orchestrator, sandbox, checkpoint, remoteObserved); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{Requeue: true}, nil
		}
	}
	if forPause {
		return r.markPauseCheckpointPublishLost(ctx, orchestrator, sandbox, checkpoint, lostMessage)
	}
	return r.markCheckpointPublishLost(ctx, orchestrator, sandbox, lostMessage)
}

func (r *SandboxReconciler) markPauseCheckpointPublishLost(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
	checkpoint *apiv1alpha2.CheckpointStatus,
	lostMessage string,
) (ctrl.Result, error) {
	traceCtx := continueStateTrace(ctx, sandbox, apiv1alpha2.SandboxStatePaused)
	attrs := []attribute.KeyValue{
		attribute.String("fast_sandbox.reason", ReasonCheckpointPublishLost),
	}
	if checkpoint != nil && checkpoint.CheckpointID != "" {
		attrs = append(attrs, attribute.String("fast_sandbox.checkpoint_id", checkpoint.CheckpointID))
	}
	traceCtx, span := observability.Start(traceCtx, "reconciler.pause.publish_lost", attrs...)
	res, err := r.markCheckpointPublishLost(traceCtx, orchestrator, sandbox, lostMessage)
	observability.End(span, err)
	return res, err
}

func redactRemoteProbeError(err error) string {
	var response *errcode.ErrorResponse
	switch {
	case err == nil:
		return ""
	case apierrors.IsNotFound(err):
		return "registry secret not found"
	case apierrors.IsForbidden(err):
		return "registry secret access forbidden"
	case errors.Is(err, context.DeadlineExceeded):
		return "probe timed out"
	case errors.Is(err, context.Canceled):
		return "probe canceled"
	case errors.As(err, &response):
		return fmt.Sprintf("registry HTTP %d", response.StatusCode)
	default:
		return fmt.Sprintf("probe error (%T)", err)
	}
}

// probePublishingCheckpoint inspects a Publishing checkpoint on its producing
// Fastlet during resume. Succeeded promotes the checkpoint to Published so
// placement relaxes to Preferred; terminal Failed or NotFound probes the remote
// OCI registry first and only reports permanent loss when remote verification
// confirms the artifact was not published.
func (r *SandboxReconciler) probePublishingCheckpoint(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
) (*apiv1alpha2.Sandbox, publishingCheckpointProbe, string, error) {
	checkpoint := orchestration.ResumeCheckpoint(sandbox)
	if !isPublishingCheckpoint(checkpoint) {
		return sandbox, publishingProbeInProgress, "", nil
	}
	observed, err := orchestrator.ObserveCheckpoint(ctx, sandbox, checkpoint.CheckpointID)
	if err != nil {
		if orchestration.IsNotFound(err) {
			published, remoteObserved, remoteErr := r.probeRemoteOCICheckpointResolved(ctx, sandbox, checkpoint)
			if remoteErr != nil {
				klog.FromContext(ctx).V(1).Info("remote OCI checkpoint probe failed transiently after Fastlet NotFound",
					"sandbox", sandbox.Name, "checkpointID", checkpoint.CheckpointID, "err", remoteErr.Error())
				return sandbox, publishingProbeInProgress, "", nil
			}
			if published {
				updated, promoteErr := r.promoteCheckpointToPublished(ctx, orchestrator, sandbox, checkpoint, remoteObserved)
				if promoteErr != nil {
					return nil, publishingProbeInProgress, "", promoteErr
				}
				return updated, publishingProbePromoted, "", nil
			}
			return sandbox, publishingProbeLost, "Producing Fastlet no longer reports the publishing checkpoint task", nil
		}
		return sandbox, publishingProbeInProgress, "", nil //nolint:nilerr // transient/unavailable probe leaves normal affinity and pod-loss classification in charge
	}
	if observed == nil {
		return sandbox, publishingProbeInProgress, "", nil
	}
	switch observed.Phase {
	case fastletapi.SnapshotPhaseSucceeded:
		updated, promoteErr := r.promoteCheckpointToPublished(ctx, orchestrator, sandbox, checkpoint, observed)
		if promoteErr != nil {
			return nil, publishingProbeInProgress, "", promoteErr
		}
		klog.FromContext(ctx).Info("publishing checkpoint upload completed during resume; promoted to Published",
			"sandbox", sandbox.Name, "checkpointID", checkpoint.CheckpointID)
		return updated, publishingProbePromoted, "", nil
	case fastletapi.SnapshotPhaseFailed:
		published, remoteObserved, remoteErr := r.probeRemoteOCICheckpointResolved(ctx, sandbox, checkpoint)
		if remoteErr != nil {
			klog.FromContext(ctx).V(1).Info("remote OCI checkpoint probe failed transiently after Fastlet Failed",
				"sandbox", sandbox.Name, "checkpointID", checkpoint.CheckpointID, "err", remoteErr.Error())
			return sandbox, publishingProbeInProgress, "", nil
		}
		if published {
			updated, promoteErr := r.promoteCheckpointToPublished(ctx, orchestrator, sandbox, checkpoint, mergeRemoteProbeObservation(observed, remoteObserved))
			if promoteErr != nil {
				return nil, publishingProbeInProgress, "", promoteErr
			}
			return updated, publishingProbePromoted, "", nil
		}
		cleanupCheckpointTaskBestEffort(ctx, orchestrator, sandbox, checkpoint.CheckpointID, "Failed publishing checkpoint task cleanup deferred")
		message := observed.Message
		if message == "" {
			message = "Checkpoint background upload failed after runtime release"
		}
		return sandbox, publishingProbeLost, message, nil
	default:
		return sandbox, publishingProbeInProgress, "", nil
	}
}

// bumpPauseAttempt advances the durable retry epoch; the next checkpoint id
// is derived from it.
func bumpPauseAttempt(status *apiv1alpha2.RuntimeStatus) {
	if status.PauseAttempt < 1 {
		status.PauseAttempt = 1
	}
	status.PauseAttempt++
}

func validAssignmentEnvelope(sandbox *apiv1alpha2.Sandbox) bool {
	envelope, err := assignment.AssignmentFromAnnotation(sandbox)
	return err == nil && envelope != nil
}

// cleanupSupersededResumeAssignment tears down a newly restored runtime and
// clears its durable assignment when a concurrent spec.state=Paused superseded
// a FastPath ResumeSandbox before status left RuntimePaused/RuntimePublishing.
// Keeping the original checkpoint intact leaves the Sandbox cleanly paused and
// resumable without leaking the superseded VM.
func (r *SandboxReconciler) cleanupSupersededResumeAssignment(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
) (bool, ctrl.Result, error) {
	if sandbox == nil || sandbox.Spec.State != apiv1alpha2.SandboxStatePaused || !validAssignmentEnvelope(sandbox) {
		return false, ctrl.Result{}, nil
	}
	durable := r.durableClient(orchestrator)
	var live apiv1alpha2.Sandbox
	if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &live); err != nil {
		if apierrors.IsNotFound(err) {
			return true, ctrl.Result{}, nil
		}
		return true, ctrl.Result{}, err
	}
	if live.UID != sandbox.UID || live.DeletionTimestamp != nil ||
		live.Spec.State != apiv1alpha2.SandboxStatePaused || resetPending(&live) ||
		(live.Status.Runtime.State != apiv1alpha2.RuntimePaused && live.Status.Runtime.State != apiv1alpha2.RuntimePublishing) ||
		!validAssignmentEnvelope(&live) {
		return true, ctrl.Result{Requeue: true}, nil
	}
	done, delErr := r.ensureRuntimeDeleted(ctx, orchestrator, &live)
	if delErr != nil || !done {
		return true, ctrl.Result{RequeueAfter: DeletionPollInterval}, delErr
	}
	if _, clearErr := orchestrator.ClearAssignment(ctx, &live, false); clearErr != nil {
		return true, ctrl.Result{}, clearErr
	}
	return true, ctrl.Result{Requeue: true}, nil
}

// reconcilePause converges a Sandbox whose desired state is Paused.
func (r *SandboxReconciler) reconcilePause(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	if res, timedOut, err := r.reconcilePauseTimeout(ctx, orchestrator, sandbox); timedOut || err != nil {
		return res, err
	}
	switch sandbox.Status.Runtime.State {
	case apiv1alpha2.RuntimePaused:
		if handled, res, err := r.cleanupSupersededResumeAssignment(ctx, orchestrator, sandbox); handled {
			return res, err
		}
		placement := sandbox.Status.Placement
		// Repair the release projection if a crash landed between the status write
		// and annotation cleanup.
		if placement.FastletName != "" {
			if _, err := orchestrator.ClearAssignment(ctx, sandbox, false); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: ReadyRequeueInterval}, nil
		}
		checkpoint := sandbox.Status.Runtime.Checkpoint
		_, hasAssignment := sandbox.Annotations[assignment.AnnotationAssignment]
		_, hasAffinity := sandbox.Annotations[assignment.AnnotationPlacementAffinity]
		if sandbox.Spec.State != apiv1alpha2.SandboxStatePaused ||
			checkpoint == nil || apiv1alpha2.NormalizeCheckpointPublishState(checkpoint.PublishState) != apiv1alpha2.CheckpointPublishStatePublished ||
			placement.FastletPodUID != "" || placement.Recovery != nil || hasAssignment || hasAffinity {
			return ctrl.Result{RequeueAfter: ReadyRequeueInterval}, nil
		}
		// Recheck paused retention expiry against the wall clock, waking right
		// on time for short retention windows.
		if deadline := effectiveExpiration(sandbox, r.retentionConfig()); deadline != nil {
			return ctrl.Result{RequeueAfter: lifecycle.RequeueAfterForExpiration(deadline, r.now(), PausedRequeueInterval)}, nil
		}
		return ctrl.Result{}, nil
	case apiv1alpha2.RuntimePublishing:
		return r.reconcilePublishingPause(ctx, orchestrator, sandbox)
	case apiv1alpha2.RuntimePausing:
		if sandbox.Status.Runtime.Checkpoint != nil {
			// The checkpoint is durable and persisted; only the runtime
			// release remains (resumable from CRD state alone).
			return r.releasePausedRuntime(ctx, orchestrator, sandbox, sandbox.Status.Runtime.Checkpoint.CheckpointID)
		}
		return r.observePause(ctx, orchestrator, sandbox)
	case apiv1alpha2.RuntimeReady:
		return r.triggerPause(ctx, orchestrator, sandbox)
	case "", apiv1alpha2.RuntimePending, apiv1alpha2.RuntimeCreating, apiv1alpha2.RuntimeUnavailable, apiv1alpha2.RuntimeResuming:
		// Fast-Path can return Ready before the Controller projects it. Merely
		// waiting here would starve the ensure/observation that advances status.
		result, err := r.reconcileEnsure(ctx, orchestrator, sandbox)
		if err == nil && result.RequeueAfter == ReadyRequeueInterval {
			return ctrl.Result{Requeue: true}, nil
		}
		return result, err
	case apiv1alpha2.RuntimeStopped:
		// A Sandbox that already expired while Paused retains its terminal
		// Stopped/Expired conditions across subsequent reconciles.
		if sandbox.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, orchestration.ReasonExpired) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{RequeueAfter: DefaultRequeueInterval},
			r.markPauseRejected(ctx, sandbox, "PauseUnsupported", "Sandbox runtime is "+string(sandbox.Status.Runtime.State)+"; only a Ready runtime can be paused")
	default:
		// Failed/Stopping: there is no live runtime to checkpoint.
		return ctrl.Result{RequeueAfter: DefaultRequeueInterval},
			r.markPauseRejected(ctx, sandbox, "PauseUnsupported", "Sandbox runtime is "+string(sandbox.Status.Runtime.State)+"; only a Ready runtime can be paused")
	}
}

// continueStateTrace resumes the persisted W3C trace context on a Sandbox CR
// when it was recorded for the matching spec.state transition (Paused or
// Running). Unmatched, missing, or unsampled annotations keep ctx suppressed.
func continueStateTrace(ctx context.Context, sandbox *apiv1alpha2.Sandbox, target apiv1alpha2.SandboxState) context.Context {
	if sandbox == nil || sandbox.Annotations[assignment.AnnotationTraceTarget] != string(target) {
		return ctx
	}
	return observability.ContinueTrace(ctx, observability.TraceContext{
		Parent: sandbox.Annotations[assignment.AnnotationTraceParent],
		State:  sandbox.Annotations[assignment.AnnotationTraceState],
	})
}

// triggerPause registers the checkpoint task. Admission is idempotent per
// derived checkpoint id, so an unknown outcome replays the same task.
func (r *SandboxReconciler) triggerPause(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	checkpointID := pauseCheckpointID(sandbox)
	triggerCtx := continueStateTrace(ctx, sandbox, apiv1alpha2.SandboxStatePaused)
	observed, err := orchestrator.CreateCheckpoint(triggerCtx, sandbox, checkpointID)
	if err != nil {
		if activeCheckpoint, handled, recErr := r.recoverSupersededCheckpointForPause(ctx, orchestrator, sandbox, checkpointID, err); recErr != nil {
			return ctrl.Result{}, recErr
		} else if activeCheckpoint != "" {
			return r.observePauseForCheckpoint(ctx, orchestrator, sandbox, activeCheckpoint)
		} else if handled {
			return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
		}
		return r.handlePauseCallError(ctx, sandbox, checkpointID, err)
	}
	if observed == nil {
		klog.FromContext(ctx).V(2).Info("sandbox pause trigger returned no observation; retrying",
			"sandbox", sandbox.Name, "checkpointID", checkpointID)
		return ctrl.Result{RequeueAfter: pausePollInterval(sandbox.Status.Runtime.LastTransitionTime, r.now(), ObservationPollInterval)}, nil
	}
	return r.projectPauseObservation(ctx, orchestrator, sandbox, checkpointID, observed)
}

func (r *SandboxReconciler) recoverSupersededCheckpointForPause(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
	currentCheckpointID string,
	createErr error,
) (string, bool, error) {
	var failure *fastletapi.FastletError
	if !errors.As(createErr, &failure) ||
		(failure.Code != fastletapi.ErrorRuntimeUnavailable && failure.Code != fastletapi.ErrorSnapshotInProgress) {
		return "", false, nil
	}
	runtimeObs, obsErr := orchestrator.ObserveRuntime(ctx, sandbox)
	if obsErr != nil {
		return "", false, nil //nolint:nilerr // fall back to handling the original CreateCheckpoint error
	}
	if runtimeObs == nil || runtimeObs.ActiveCheckpointUID == "" || runtimeObs.ActiveCheckpointUID == currentCheckpointID {
		return "", false, nil
	}
	if orchestration.MatchesActivePauseAttempt(sandbox, runtimeObs.ActiveCheckpointUID) {
		return runtimeObs.ActiveCheckpointUID, false, nil
	}
	handled, err := r.reconcileDetachedPauseCheckpoint(ctx, orchestrator, sandbox, runtimeObs.ActiveCheckpointUID)
	return "", handled, err
}

// observePause polls the admitted checkpoint task.
func (r *SandboxReconciler) observePause(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	return r.observePauseForCheckpoint(ctx, orchestrator, sandbox, pauseCheckpointID(sandbox))
}

func (r *SandboxReconciler) observePauseForCheckpoint(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
	checkpointID string,
) (ctrl.Result, error) {
	observed, err := orchestrator.ObserveCheckpoint(ctx, sandbox, checkpointID)
	if err != nil {
		var failure *fastletapi.FastletError
		if errors.As(err, &failure) && failure.Code == fastletapi.ErrorNotFound {
			if checkpointID == pauseCheckpointID(sandbox) {
				if runtimeObs, obsErr := orchestrator.ObserveRuntime(ctx, sandbox); obsErr == nil &&
					runtimeObs != nil &&
					runtimeObs.ActiveCheckpointUID != "" &&
					runtimeObs.ActiveCheckpointUID != checkpointID &&
					orchestration.MatchesActivePauseAttempt(sandbox, runtimeObs.ActiveCheckpointUID) {
					return r.observePauseForCheckpoint(ctx, orchestrator, sandbox, runtimeObs.ActiveCheckpointUID)
				}
			}
			// The Fastlet restarted and lost its in-memory task; the dump
			// resumes the VM on every failure path, so the Sandbox is still
			// running and the pause is retried as a new attempt.
			return r.retryPause(ctx, orchestrator, sandbox, checkpointID, "PauseLost",
				"Fastlet no longer reports the pause task; retrying with a new attempt")
		}
		return r.handlePauseCallError(ctx, sandbox, checkpointID, err)
	}
	if observed == nil {
		klog.FromContext(ctx).V(2).Info("sandbox pause observation returned no status; retrying",
			"sandbox", sandbox.Name, "checkpointID", checkpointID)
		return ctrl.Result{RequeueAfter: pausePollInterval(sandbox.Status.Runtime.LastTransitionTime, r.now(), ObservationPollInterval)}, nil
	}
	return r.projectPauseObservation(ctx, orchestrator, sandbox, checkpointID, observed)
}

func cleanupCheckpointTaskBestEffort(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpointID, logMessage string) {
	if err := orchestrator.DeleteCheckpoint(ctx, sandbox, checkpointID); err != nil {
		var failure *fastletapi.FastletError
		if !errors.As(err, &failure) || failure.Code != fastletapi.ErrorNotFound {
			klog.FromContext(ctx).Error(err, logMessage, "sandbox", sandbox.Name, "checkpointID", checkpointID)
		}
	}
}

func canFinalizePublishedPause(sandbox, current *apiv1alpha2.Sandbox, checkpoint *apiv1alpha2.CheckpointStatus) bool {
	envelope, err := assignment.AssignmentFromAnnotation(current)
	if err != nil || envelope != nil {
		return false
	}
	return current.UID == sandbox.UID && current.DeletionTimestamp == nil &&
		current.Spec.State == apiv1alpha2.SandboxStatePaused &&
		current.Status.Runtime.Checkpoint != nil &&
		current.Status.Runtime.Checkpoint.CheckpointID == checkpoint.CheckpointID &&
		(current.Status.Runtime.State == apiv1alpha2.RuntimePublishing || current.Status.Runtime.State == apiv1alpha2.RuntimePaused)
}

func (r *SandboxReconciler) finalizePublishedPause(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpoint *apiv1alpha2.CheckpointStatus, observed *fastletapi.SnapshotStatus) (ctrl.Result, error) {
	traceCtx := continueStateTrace(ctx, sandbox, apiv1alpha2.SandboxStatePaused)
	traceCtx, span := observability.Start(traceCtx, "reconciler.pause.finalize",
		attribute.String("fast_sandbox.checkpoint_id", checkpoint.CheckpointID),
	)
	var finalizeErr error
	defer func() { observability.End(span, finalizeErr) }()

	durable := r.durableClient(orchestrator)
	key := client.ObjectKeyFromObject(sandbox)
	committed := false
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(traceCtx, key, &current); err != nil {
			if apierrors.IsNotFound(err) {
				committed = false
				return nil
			}
			return err
		}
		// Never overwrite a concurrent ResumeSandbox (or reset) that already
		// flipped spec.state=Running, assigned a Fastlet, or cleared the checkpoint.
		if !canFinalizePublishedPause(sandbox, &current, checkpoint) {
			committed = false
			return nil
		}
		current.Status.Runtime.Checkpoint.PublishState = apiv1alpha2.CheckpointPublishStatePublished
		if observed != nil {
			if observed.ManifestRef != "" {
				current.Status.Runtime.Checkpoint.ManifestRef = observed.ManifestRef
			}
			if observed.ArtifactDigest != "" {
				current.Status.Runtime.Checkpoint.ArtifactDigest = observed.ArtifactDigest
			}
			if observed.SizeBytes > 0 {
				current.Status.Runtime.Checkpoint.SizeBytes = observed.SizeBytes
			}
		}
		setControllerStates(&current.Status, apiv1alpha2.RuntimePaused, apiv1alpha2.DataPlaneUnavailable, pausedResumeMessage)
		setSandboxReadyCondition(&current.Status, current.Generation, "Suspended", pausedResumeMessage)
		setSandboxSuspendedCondition(&current.Status, current.Generation, true, "CheckpointPublished", pausedResumeMessage)
		current.Status.ObservedGeneration = current.Generation
		if err := durable.Status().Update(traceCtx, &current); err != nil {
			return err
		}
		committed = true
		return nil
	}); err != nil {
		finalizeErr = err
		return ctrl.Result{}, err
	}
	if !committed {
		return ctrl.Result{Requeue: true}, nil
	}
	cleanupCheckpointTaskBestEffort(traceCtx, orchestrator, sandbox, checkpoint.CheckpointID, "Checkpoint task cleanup deferred")
	klog.FromContext(traceCtx).Info("publishing checkpoint upload succeeded; sandbox paused",
		"sandbox", sandbox.Name, "checkpointID", checkpoint.CheckpointID)
	return ctrl.Result{RequeueAfter: ReadyRequeueInterval}, nil
}

func (r *SandboxReconciler) handlePublishingObserveError(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpoint *apiv1alpha2.CheckpointStatus, err error) (ctrl.Result, error) {
	if orchestration.IsNotFound(err) {
		return r.handlePublishingCheckpointLoss(ctx, orchestrator, sandbox, checkpoint,
			"Producing Fastlet no longer reports the publishing checkpoint task", true)
	}
	lost, podErr := r.checkpointPodLost(ctx, sandbox)
	if podErr != nil {
		return ctrl.Result{}, podErr
	}
	if lost {
		return r.handlePublishingCheckpointLoss(ctx, orchestrator, sandbox, checkpoint,
			fmt.Sprintf("Producing Fastlet Pod %s was deleted or replaced before checkpoint upload completed", checkpoint.FastletName), true)
	}
	klog.FromContext(ctx).V(2).Info("publishing checkpoint observation failed transiently; retrying",
		"sandbox", sandbox.Name, "checkpointID", checkpoint.CheckpointID, "err", err.Error())
	return ctrl.Result{RequeueAfter: publishingPollInterval(checkpoint.PausedAt, r.now(), ObservationPollInterval)}, nil
}

// reconcilePublishingPause tracks the background checkpoint upload after the
// source runtime and assignment have been released on entering RuntimePublishing.
func (r *SandboxReconciler) reconcilePublishingPause(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox) (ctrl.Result, error) {
	if handled, res, err := r.cleanupSupersededResumeAssignment(ctx, orchestrator, sandbox); handled {
		return res, err
	}
	if sandbox.Status.Placement.FastletName != "" {
		cleared, err := orchestrator.ClearAssignment(ctx, sandbox, false)
		if err != nil {
			return ctrl.Result{}, err
		}
		sandbox = cleared
	}
	checkpoint := sandbox.Status.Runtime.Checkpoint
	if checkpoint == nil {
		return r.markPauseCheckpointPublishLost(ctx, orchestrator, sandbox, nil, "Sandbox is in Publishing without a recorded checkpoint")
	}
	if !isPublishingCheckpoint(checkpoint) {
		return r.finalizePublishedPause(ctx, orchestrator, sandbox, checkpoint, nil)
	}
	observed, err := orchestrator.ObserveCheckpoint(ctx, sandbox, checkpoint.CheckpointID)
	if err != nil {
		return r.handlePublishingObserveError(ctx, orchestrator, sandbox, checkpoint, err)
	}
	if observed == nil {
		return ctrl.Result{RequeueAfter: publishingPollInterval(checkpoint.PausedAt, r.now(), ObservationPollInterval)}, nil
	}
	switch observed.Phase {
	case fastletapi.SnapshotPhaseSucceeded:
		return r.finalizePublishedPause(ctx, orchestrator, sandbox, checkpoint, observed)
	case fastletapi.SnapshotPhaseFailed:
		cleanupCtx := continueStateTrace(ctx, sandbox, apiv1alpha2.SandboxStatePaused)
		cleanupCheckpointTaskBestEffort(cleanupCtx, orchestrator, sandbox, checkpoint.CheckpointID, "Failed publishing checkpoint task cleanup deferred")
		message := observed.Message
		if message == "" {
			message = "Checkpoint background upload failed after runtime release"
		}
		return r.handlePublishingCheckpointLoss(ctx, orchestrator, sandbox, checkpoint, message, true)
	default:
		return ctrl.Result{RequeueAfter: publishingPollInterval(checkpoint.PausedAt, r.now(), ObservationPollInterval)}, nil
	}
}

// projectPauseObservation maps the checkpoint task phase onto the pause FSM.
func (r *SandboxReconciler) projectPauseObservation(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpointID string, observed *fastletapi.SnapshotStatus) (ctrl.Result, error) {
	switch observed.Phase {
	case fastletapi.SnapshotPhaseSucceeded:
		return r.persistPauseCheckpoint(ctx, orchestrator, sandbox, checkpointID, observed, apiv1alpha2.CheckpointPublishStatePublished)
	case fastletapi.SnapshotPhasePublishing:
		if observed.LocalConsumable {
			return r.persistPauseCheckpoint(ctx, orchestrator, sandbox, checkpointID, observed, apiv1alpha2.CheckpointPublishStatePublishing)
		}
	case fastletapi.SnapshotPhaseFailed:
		reason := observed.Reason
		if reason == "" {
			reason = "PauseFailed"
		}
		return r.retryPause(ctx, orchestrator, sandbox, checkpointID, reason, observed.Message)
	}
	message := observed.Message
	if message == "" {
		message = "Sandbox checkpoint is " + string(observed.Phase)
	}
	if err := r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		setControllerStates(status, apiv1alpha2.RuntimePausing, apiv1alpha2.DataPlaneUnavailable, message)
		setSandboxReadyCondition(status, sandbox.Generation, "Pausing", message)
		setSandboxSuspendedCondition(status, sandbox.Generation, false, string(observed.Phase), message)
	}); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: pausePollInterval(sandbox.Status.Runtime.LastTransitionTime, r.now(), ObservationPollInterval)}, nil
}

// persistPauseCheckpoint records the checkpoint address and pinned producing
// Fastlet identity fence BEFORE the runtime is touched. The state stays Pausing
// until the runtime and assignment are released.
func sandboxResetRevisionAdvanced(before, current *apiv1alpha2.Sandbox) bool {
	if current.Spec.ResetRevision == nil {
		return false
	}
	return before.Spec.ResetRevision == nil || current.Spec.ResetRevision.After(before.Spec.ResetRevision.Time)
}

func (r *SandboxReconciler) persistPauseCheckpoint(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpointID string, observed *fastletapi.SnapshotStatus, publishState apiv1alpha2.CheckpointPublishState) (ctrl.Result, error) {
	envelope, err := assignment.EffectiveAssignment(sandbox)
	if err != nil {
		return ctrl.Result{}, err
	}
	if envelope == nil {
		return ctrl.Result{RequeueAfter: PauseRetryInterval}, orchestration.ErrAssignedFastletUnavailable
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
	var (
		supersededPublishing *apiv1alpha2.CheckpointStatus
		updated              *apiv1alpha2.Sandbox
		committed            bool
	)
	expectedPauseID := lifecycle.PauseID(sandbox)
	durable := r.durableClient(orchestrator)
	key := client.ObjectKeyFromObject(sandbox)
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, key, &current); err != nil {
			if apierrors.IsNotFound(err) {
				committed = false
				return nil
			}
			return err
		}
		// Mirror FastPath's persistFastPathPauseCheckpoint CAS fence so the
		// controller never commits a checkpoint after a concurrent rollback,
		// cancellation, or replacement pause changed the pause identity or
		// advanced status.runtime.pauseAttempt.
		if current.UID != sandbox.UID || current.DeletionTimestamp != nil ||
			current.Spec.State != apiv1alpha2.SandboxStatePaused ||
			sandboxResetRevisionAdvanced(sandbox, &current) ||
			current.Status.Runtime.PauseAttempt != sandbox.Status.Runtime.PauseAttempt ||
			lifecycle.PauseID(&current) != expectedPauseID {
			committed = false
			return nil
		}
		supersededPublishing = nil
		if isPublishingCheckpoint(current.Status.Runtime.Checkpoint) && current.Status.Runtime.Checkpoint.CheckpointID != checkpointID {
			supersededPublishing = current.Status.Runtime.Checkpoint.DeepCopy()
		}
		current.Status.Runtime.Checkpoint = checkpoint.DeepCopy()
		if pause, err := lifecycle.ReadPause(&current); err == nil && pause != nil {
			current.Status.Runtime.PausedExpireTime = pause.PausedExpireTime.DeepCopy()
		}
		message := "Checkpoint is durable in the artifact store; releasing the runtime"
		suspendedReason := "CheckpointPublished"
		if publishState == apiv1alpha2.CheckpointPublishStatePublishing {
			message = "Checkpoint is locally consumable on the producing Fastlet; releasing the runtime"
			suspendedReason = "CheckpointLocalPublishing"
		}
		setControllerStates(&current.Status, apiv1alpha2.RuntimePausing, apiv1alpha2.DataPlaneUnavailable, message)
		setSandboxReadyCondition(&current.Status, current.Generation, "Pausing", message)
		setSandboxSuspendedCondition(&current.Status, current.Generation, false, suspendedReason, message)
		if err := durable.Status().Update(ctx, &current); err != nil {
			return err
		}
		updated = current.DeepCopy()
		committed = true
		return nil
	}); err != nil {
		return ctrl.Result{}, err
	}
	if !committed {
		return ctrl.Result{Requeue: true}, nil
	}
	if supersededPublishing != nil {
		cancelSupersededPublishingUpload(ctx, orchestrator, updated, supersededPublishing)
	}
	// The most safety-critical write of the FSM: the checkpoint is persisted
	// before the runtime is touched, so this transition must be visible.
	klog.FromContext(ctx).Info("pause checkpoint persisted; releasing runtime",
		"sandbox", sandbox.Name, "checkpointID", checkpointID, "publishState", publishState, "manifestRef", observed.ManifestRef)
	return r.releasePausedRuntime(ctx, orchestrator, updated, checkpointID)
}

func canReleasePausedRuntime(before, current *apiv1alpha2.Sandbox, checkpointID string) bool {
	if before == nil || current == nil || current.UID != before.UID || current.DeletionTimestamp != nil {
		return false
	}
	return current.Status.Runtime.State == apiv1alpha2.RuntimePausing &&
		current.Status.Runtime.Checkpoint != nil &&
		current.Status.Runtime.Checkpoint.CheckpointID == checkpointID
}

func assignmentMatchesCheckpoint(envelope *assignment.AssignmentEnvelope, checkpoint *apiv1alpha2.CheckpointStatus) bool {
	if envelope == nil || checkpoint == nil {
		return true
	}
	if checkpoint.FastletName != "" && envelope.FastletName != checkpoint.FastletName {
		return false
	}
	if checkpoint.FastletPodUID != "" && envelope.FastletPodUID != string(checkpoint.FastletPodUID) {
		return false
	}
	if checkpoint.RuntimeInstanceID != "" && envelope.RuntimeInstanceID != checkpoint.RuntimeInstanceID {
		return false
	}
	if checkpoint.InstanceGeneration > 0 && envelope.InstanceGeneration != checkpoint.InstanceGeneration {
		return false
	}
	if checkpoint.AssignmentAttempt > 0 && envelope.Attempt != checkpoint.AssignmentAttempt {
		return false
	}
	return true
}

func (r *SandboxReconciler) commitPausedReleaseStatus(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	cleared *apiv1alpha2.Sandbox,
	checkpointID string,
	mutate func(*apiv1alpha2.SandboxStatus, int64),
) (*apiv1alpha2.Sandbox, bool, error) {
	durable := r.durableClient(orchestrator)
	key := client.ObjectKeyFromObject(cleared)
	var updated *apiv1alpha2.Sandbox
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
		if !canReleasePausedRuntime(cleared, &current, checkpointID) || current.Status.Placement.FastletName != "" {
			committed = false
			return nil
		}
		env, envErr := assignment.AssignmentFromAnnotation(&current)
		if envErr != nil {
			return envErr
		}
		if env != nil {
			committed = false
			return nil
		}
		mutate(&current.Status, current.Generation)
		current.Status.ObservedGeneration = current.Generation
		if err := durable.Status().Update(ctx, &current); err != nil {
			return err
		}
		updated = current.DeepCopy()
		committed = true
		return nil
	})
	return updated, committed, err
}

// releasePausedRuntime deletes the runtime and releases the durable
// assignment, then marks the Sandbox Publishing (if upload is still in flight)
// or Paused (if Published).
func (r *SandboxReconciler) releasePausedRuntime(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpointID string) (ctrl.Result, error) {
	durable := r.durableClient(orchestrator)
	var live apiv1alpha2.Sandbox
	if err := durable.Get(ctx, client.ObjectKeyFromObject(sandbox), &live); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !canReleasePausedRuntime(sandbox, &live, checkpointID) {
		return ctrl.Result{Requeue: true}, nil
	}
	envelope, err := assignment.AssignmentFromAnnotation(&live)
	if err != nil {
		return ctrl.Result{}, err
	}
	if envelope != nil {
		if !assignmentMatchesCheckpoint(envelope, live.Status.Runtime.Checkpoint) {
			return ctrl.Result{Requeue: true}, nil
		}
		releaseCtx := continueStateTrace(ctx, &live, apiv1alpha2.SandboxStatePaused)
		done, err := r.ensurePausedRuntimeDeleted(releaseCtx, orchestrator, &live)
		if errors.Is(err, assignment.ErrAssignmentAnnotationChanged) {
			return ctrl.Result{Requeue: true}, nil
		}
		if err != nil || !done {
			var since *metav1.Time
			if live.Status.Runtime.Checkpoint != nil {
				since = live.Status.Runtime.Checkpoint.PausedAt
			}
			return ctrl.Result{RequeueAfter: pausePollInterval(since, r.now(), DeletionPollInterval)}, err
		}
		if !isPublishingCheckpoint(live.Status.Runtime.Checkpoint) {
			// The checkpoint address is remote-durable: node-local task records
			// are best-effort cleanup while the assignment still resolves the
			// Fastlet. Publishing tasks keep running in the background.
			cleanupCheckpointTaskBestEffort(releaseCtx, orchestrator, &live, checkpointID, "Checkpoint task cleanup deferred")
		}
	}
	// A missing annotation means deletion already completed. ClearAssignment
	// can still need to repair a stale placement after a failed status write.
	cleared, err := orchestrator.ClearAssignment(ctx, &live, false)
	if errors.Is(err, assignment.ErrAssignmentAnnotationChanged) {
		return ctrl.Result{Requeue: true}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if isPublishingCheckpoint(cleared.Status.Runtime.Checkpoint) {
		updated, committed, err := r.commitPausedReleaseStatus(ctx, orchestrator, cleared, checkpointID, func(status *apiv1alpha2.SandboxStatus, generation int64) {
			message := "Checkpoint is locally consumable while uploading to the artifact store; runtime released"
			setControllerStates(status, apiv1alpha2.RuntimePublishing, apiv1alpha2.DataPlaneUnavailable, message)
			setSandboxReadyCondition(status, generation, "Publishing", message)
			setSandboxSuspendedCondition(status, generation, false, "CheckpointLocalPublishing", message)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		if !committed {
			return ctrl.Result{Requeue: true}, nil
		}
		klog.FromContext(ctx).Info("sandbox runtime released into Publishing; tracking background checkpoint upload",
			"sandbox", sandbox.Name, "checkpointID", checkpointID)
		if updated.Spec.State != apiv1alpha2.SandboxStatePaused {
			return ctrl.Result{Requeue: true}, nil
		}
		var since *metav1.Time
		if updated.Status.Runtime.Checkpoint != nil {
			since = updated.Status.Runtime.Checkpoint.PausedAt
		}
		return ctrl.Result{RequeueAfter: pausePollInterval(since, r.now(), ObservationPollInterval)}, nil
	}
	// PAUSED is the externally observable release barrier. Never expose it
	// while resume could still select the deleted runtime's assignment.
	_, committed, err := r.commitPausedReleaseStatus(ctx, orchestrator, cleared, checkpointID, func(status *apiv1alpha2.SandboxStatus, generation int64) {
		setControllerStates(status, apiv1alpha2.RuntimePaused, apiv1alpha2.DataPlaneUnavailable, pausedResumeMessage)
		setSandboxReadyCondition(status, generation, "Suspended", pausedResumeMessage)
		setSandboxSuspendedCondition(status, generation, true, "CheckpointPublished", pausedResumeMessage)
	})
	if err != nil {
		return ctrl.Result{}, err
	}
	if !committed {
		return ctrl.Result{Requeue: true}, nil
	}
	klog.FromContext(ctx).Info("sandbox paused; runtime released and assignment cleared", "sandbox", sandbox.Name, "checkpointID", checkpointID)
	return ctrl.Result{RequeueAfter: ReadyRequeueInterval}, nil
}

// retryPause abandons a transiently failed attempt and schedules a new one:
// the epoch advances, the old task record is dropped best-effort, and the
// runtime stays Ready.
func (r *SandboxReconciler) retryPause(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, checkpointID, reason, message string) (ctrl.Result, error) {
	klog.FromContext(ctx).Info("sandbox pause attempt failed; retrying with a new attempt epoch",
		"sandbox", sandbox.Name, "checkpointID", checkpointID, "reason", reason, "message", message)
	if message == "" {
		message = "Sandbox pause attempt failed; retrying"
	}
	// Commit failed-pause abandonment via a generation- and attempt-fenced
	// Status CAS BEFORE authorizing Fastlet to thaw the source VM so no
	// concurrent FastPath waiter can commit Status.Runtime.Checkpoint behind
	// the resumed source.
	abandoned, err := r.commitPauseAbandonment(ctx, orchestrator, sandbox, reason, message)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !abandoned {
		return ctrl.Result{Requeue: true}, nil
	}
	if delErr := orchestrator.DeleteCheckpointWithCancel(ctx, sandbox, checkpointID, true); delErr != nil {
		var failure *fastletapi.FastletError
		if !errors.As(delErr, &failure) || failure.Code != fastletapi.ErrorNotFound {
			klog.FromContext(ctx).Error(delErr, "Failed checkpoint task cleanup deferred; next pause attempt will recover superseded task", "sandbox", sandbox.Name)
		}
	}
	return ctrl.Result{RequeueAfter: PauseRetryInterval}, nil
}

func (r *SandboxReconciler) commitPauseAbandonment(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	sandbox *apiv1alpha2.Sandbox,
	reason, message string,
) (bool, error) {
	durable := r.durableClient(orchestrator)
	key := client.ObjectKeyFromObject(sandbox)
	abandoned := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := durable.Get(ctx, key, &current); err != nil {
			if apierrors.IsNotFound(err) {
				abandoned = false
				return nil
			}
			return err
		}
		if current.UID != sandbox.UID || current.DeletionTimestamp != nil ||
			current.Status.Runtime.Checkpoint != nil ||
			current.Spec.State != apiv1alpha2.SandboxStatePaused ||
			current.Generation != sandbox.Generation ||
			current.Status.Runtime.PauseAttempt != sandbox.Status.Runtime.PauseAttempt {
			abandoned = false
			return nil
		}
		bumpPauseAttempt(&current.Status.Runtime)
		setControllerStates(&current.Status, apiv1alpha2.RuntimeReady, apiv1alpha2.DataPlaneReady, message)
		setSandboxReadyCondition(&current.Status, current.Generation, "PauseFailed", message)
		setSandboxSuspendedCondition(&current.Status, current.Generation, false, reason, message)
		if err := durable.Status().Update(ctx, &current); err != nil {
			return err
		}
		abandoned = true
		return nil
	})
	return abandoned, err
}

// handlePauseCallError classifies trigger/observe transport and Fastlet
// errors: deterministic rejections surface a condition and back off, ambient
// conditions retry on the short interval.
func (r *SandboxReconciler) handlePauseCallError(ctx context.Context, sandbox *apiv1alpha2.Sandbox, checkpointID string, err error) (ctrl.Result, error) {
	if errors.Is(err, orchestration.ErrAssignedFastletUnavailable) {
		return ctrl.Result{RequeueAfter: PauseRetryInterval},
			r.markPauseWaiting(ctx, sandbox, "FastletUnavailable", "assigned Fastlet is unavailable; pause is retrying")
	}
	var failure *fastletapi.FastletError
	if errors.As(err, &failure) {
		switch failure.Code {
		case fastletapi.ErrorSnapshotUnsupported, fastletapi.ErrorNotFound, fastletapi.ErrorConflict,
			fastletapi.ErrorStaleAssignment, fastletapi.ErrorStaleGeneration, fastletapi.ErrorGenerationFenced:
			return ctrl.Result{RequeueAfter: DefaultRequeueInterval},
				r.markPauseRejected(ctx, sandbox, string(failure.Code), failure.Message)
		case fastletapi.ErrorDraining, fastletapi.ErrorRuntimeUnavailable, fastletapi.ErrorInProgress, fastletapi.ErrorSnapshotInProgress:
			return ctrl.Result{RequeueAfter: PauseRetryInterval},
				r.markPauseWaiting(ctx, sandbox, string(failure.Code), failure.Message)
		}
	}
	// A polling loop must keep a steady cadence: returning the error here
	// would make controller-runtime back off exponentially and mask the
	// checkpoint's progress.
	klog.FromContext(ctx).V(2).Info("sandbox pause call failed transiently; retrying",
		"sandbox", sandbox.Name, "checkpointID", checkpointID, "err", err.Error())
	return ctrl.Result{RequeueAfter: ObservationPollInterval}, nil
}

// markPauseWaiting records a retryable pause obstruction without touching the
// runtime state (the Sandbox keeps running).
func (r *SandboxReconciler) markPauseWaiting(ctx context.Context, sandbox *apiv1alpha2.Sandbox, reason, message string) error {
	return r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		setSandboxReadyCondition(status, sandbox.Generation, reason, message)
		setSandboxSuspendedCondition(status, sandbox.Generation, false, reason, message)
	})
}

// markPauseRejected records a deterministic pause rejection. The runtime
// state is left untouched: a Ready Sandbox stays Ready and keeps serving.
func (r *SandboxReconciler) markPauseRejected(ctx context.Context, sandbox *apiv1alpha2.Sandbox, reason, message string) error {
	return r.patchStatus(ctx, sandbox, func(status *apiv1alpha2.SandboxStatus) {
		setSandboxReadyCondition(status, sandbox.Generation, reason, message)
		setSandboxSuspendedCondition(status, sandbox.Generation, false, reason, message)
	})
}

// projectResumeFromCheckpoint projects a resume in flight: while the restore
// ensure has not reached Ready the Sandbox reads Resuming; once it is Ready
// the one-shot checkpoint is cleared (its artifacts become unreferenced store
// objects, managed by store lifecycle).
func projectResumeFromCheckpoint(status *apiv1alpha2.SandboxStatus, sandbox *apiv1alpha2.Sandbox, observed *fastletapi.SandboxStatus) {
	if status == nil || observed == nil || status.Runtime.Checkpoint == nil {
		return
	}
	if observed.Runtime.State == fastletapi.RuntimeStateReady {
		status.Runtime.Checkpoint = nil
		status.Runtime.PausedExpireTime = nil
		status.Runtime.PauseAttempt = 0
		setSandboxSuspendedCondition(status, sandbox.Generation, false, "Resumed", "Sandbox resumed from its checkpoint")
		return
	}
	if observed.Runtime.State == fastletapi.RuntimeStateFailed {
		// Preserve RuntimeFailed projected by ProjectObservedStatus and clear
		// status.Runtime.Checkpoint so CheckpointActive() stays consistent
		// (pre-launch EnsureSandbox failures return an RPC error and leave
		// Checkpoint intact in RuntimePaused/RuntimeResuming for retry).
		status.Runtime.Checkpoint = nil
		status.Runtime.PausedExpireTime = nil
		status.Runtime.PauseAttempt = 0
		msg := strings.TrimSpace(observed.Runtime.Message)
		if msg == "" {
			msg = "Sandbox resume from checkpoint failed"
		}
		setSandboxSuspendedCondition(status, sandbox.Generation, false, "ResumeFailed", msg)
		return
	}
	status.Runtime.PausedExpireTime = nil
	setControllerStates(status, apiv1alpha2.RuntimeResuming, apiv1alpha2.DataPlanePending, "Sandbox is resuming from its checkpoint")
	setSandboxSuspendedCondition(status, sandbox.Generation, false, "Resuming", "Sandbox is resuming from its checkpoint")
}

// rollbackPreLaunchColdResumeFailure recovers from a cold-resume background
// boot failure that aborted strictly before VMM launch/thaw (e.g., pre-launch
// VAULT_IMPORT failure inside runImageBootWorker). It durably persists the
// Paused/Publishing status and spec.state=Paused rollback decision BEFORE
// dispatching asynchronous Fastlet deletion (keeping AnnotationAssignment until
// deletion finishes), so any subsequent reconcile or controller restart after a
// Stopping/RuntimeGone=false poll finishes cleanup via
// cleanupSupersededResumeAssignment without losing the preserved checkpoint.
// Both CAS writes are fenced against concurrent spec.resetRevision advances.
func (r *SandboxReconciler) rollbackPreLaunchColdResumeFailure(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	assigned *apiv1alpha2.Sandbox,
	observed *fastletapi.SandboxStatus,
) (ctrl.Result, error) {
	if resetPending(assigned) {
		return ctrl.Result{Requeue: true}, nil
	}
	msg := strings.TrimSpace(observed.Runtime.Message)
	if msg == "" {
		msg = "Sandbox resume aborted before runtime launch; remaining paused"
	}
	rolledBack, err := r.rollbackPreLaunchColdResumeStatus(ctx, assigned, observed, msg)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !rolledBack {
		return ctrl.Result{Requeue: true}, nil
	}
	paused, err := r.rollbackPreLaunchColdResumeSpec(ctx, assigned, observed)
	if err != nil {
		return ctrl.Result{}, err
	}
	if paused == nil {
		return ctrl.Result{Requeue: true}, nil
	}
	if handled, res, cleanupErr := r.cleanupSupersededResumeAssignment(ctx, orchestrator, paused); handled {
		return res, cleanupErr
	}
	return ctrl.Result{}, nil
}

func (r *SandboxReconciler) rollbackPreLaunchColdResumeStatus(
	ctx context.Context,
	assigned *apiv1alpha2.Sandbox,
	observed *fastletapi.SandboxStatus,
	msg string,
) (bool, error) {
	key := client.ObjectKeyFromObject(assigned)
	rolledBack := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := r.Get(ctx, key, &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != assigned.UID || current.DeletionTimestamp != nil ||
			current.Spec.State == apiv1alpha2.SandboxStatePaused ||
			resetPending(&current) || sandboxResetRevisionAdvanced(assigned, &current) {
			return nil
		}
		envelope, envErr := assignment.AssignmentFromAnnotation(&current)
		if envErr != nil {
			return envErr
		}
		if !observedMatchesAssignment(&current, envelope, observed) {
			return nil
		}
		if current.Status.Runtime.Checkpoint == nil {
			return nil
		}
		if assigned.Status.Runtime.Checkpoint != nil &&
			current.Status.Runtime.Checkpoint.CheckpointID != assigned.Status.Runtime.Checkpoint.CheckpointID {
			return nil
		}
		targetState := apiv1alpha2.RuntimePaused
		if isPublishingCheckpoint(current.Status.Runtime.Checkpoint) {
			targetState = apiv1alpha2.RuntimePublishing
		}
		// Keep status.Placement pointing at the consumed assignment until
		// cleanupSupersededResumeAssignment confirms RuntimeGone and clears it.
		if current.Status.Placement.FastletName == "" {
			current.Status.Placement = envelope.StatusPlacement()
		}
		setControllerStates(&current.Status, targetState, apiv1alpha2.DataPlaneUnavailable, msg)
		apiMeta.SetStatusCondition(&current.Status.Conditions, metav1.Condition{
			Type: apiv1alpha2.SandboxConditionReady, Status: metav1.ConditionFalse,
			Reason: "ResumeFailed", Message: msg,
			ObservedGeneration: current.Generation, LastTransitionTime: metav1.Now(),
		})
		setSandboxSuspendedCondition(&current.Status, current.Generation, true, "ResumeFailed", msg)
		if current.Status.Runtime.PausedExpireTime == nil {
			current.Status.Runtime.PausedExpireTime = lifecycle.PausedExpiration(&current, r.retentionConfig())
		}
		current.Status.ObservedGeneration = current.Generation
		if err := r.Status().Update(ctx, &current); err != nil {
			return err
		}
		rolledBack = true
		return nil
	})
	return rolledBack, err
}

func (r *SandboxReconciler) rollbackPreLaunchColdResumeSpec(
	ctx context.Context,
	assigned *apiv1alpha2.Sandbox,
	observed *fastletapi.SandboxStatus,
) (*apiv1alpha2.Sandbox, error) {
	key := client.ObjectKeyFromObject(assigned)
	var updated *apiv1alpha2.Sandbox
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := r.Get(ctx, key, &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != assigned.UID || current.DeletionTimestamp != nil ||
			current.Spec.State == apiv1alpha2.SandboxStatePaused ||
			resetPending(&current) || sandboxResetRevisionAdvanced(assigned, &current) {
			return nil
		}
		envelope, envErr := assignment.AssignmentFromAnnotation(&current)
		if envErr != nil {
			return envErr
		}
		if !observedMatchesAssignment(&current, envelope, observed) {
			return nil
		}
		current.Spec.State = apiv1alpha2.SandboxStatePaused
		// Keep AnnotationAssignment intact until Fastlet confirms deletion so
		// reconcilePause -> cleanupSupersededResumeAssignment can resume
		// cleanup across async Stopping polls or controller restarts.
		if current.Annotations != nil {
			delete(current.Annotations, assignment.AnnotationTraceParent)
			delete(current.Annotations, assignment.AnnotationTraceState)
			delete(current.Annotations, assignment.AnnotationTraceTarget)
			delete(current.Annotations, lifecycle.AnnotationResume)
		}
		if err := r.Update(ctx, &current); err != nil {
			return err
		}
		updated = current.DeepCopy()
		return nil
	})
	return updated, err
}

// setSandboxSuspendedCondition maintains the pause lifecycle condition.
func setSandboxSuspendedCondition(status *apiv1alpha2.SandboxStatus, generation int64, suspended bool, reason, message string) {
	conditionStatus := metav1.ConditionFalse
	if suspended {
		conditionStatus = metav1.ConditionTrue
	}
	apiMeta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type: apiv1alpha2.SandboxConditionSuspended, Status: conditionStatus, Reason: reason, Message: message,
		ObservedGeneration: generation, LastTransitionTime: metav1.Now(),
	})
}

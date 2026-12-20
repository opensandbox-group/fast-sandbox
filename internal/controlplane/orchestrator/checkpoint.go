package orchestrator

// checkpoint.go wires the pause checkpoint task (SnapshotKindCheckpoint) of a
// Sandbox into the Fastlet snapshot protocol and reuses the snapshot
// transport end to end: trigger is a checkpoint-kind CreateSnapshot on the
// assigned Fastlet, observation is InspectSnapshot, cleanup is DeleteSnapshot.
// Unlike a SandboxSnapshot there is no owning CR: the checkpoint id is
// derived by the Controller from the Sandbox identity and pause attempt, and
// the published artifact address is persisted in the Sandbox status.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/lifecycle"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// PauseCheckpointIDForGeneration derives the deterministic Fastlet task id for
// a specific spec generation under sandbox's current pause attempt epoch.
func PauseCheckpointIDForGeneration(sandbox *apiv1alpha2.Sandbox, generation int64) string {
	if sandbox == nil {
		return ""
	}
	attempt := sandbox.Status.Runtime.PauseAttempt
	if attempt < 1 {
		attempt = 1
	}
	digest := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%d", sandbox.UID, generation, attempt)))
	return hex.EncodeToString(digest[:])
}

// PauseCheckpointID derives the deterministic Fastlet task id of one pause
// attempt: (Sandbox UID, spec generation, pause attempt epoch). The epoch is
// persisted in status.runtime.pauseAttempt, so an unknown-outcome retry
// replays the same task while a new attempt after a terminal failure never
// reuses a retired id.
func PauseCheckpointID(sandbox *apiv1alpha2.Sandbox) string {
	if sandbox == nil {
		return ""
	}
	return PauseCheckpointIDForGeneration(sandbox, sandbox.Generation)
}

// MatchesPauseAttemptEpoch reports whether checkpointUID was derived under
// sandbox's current status.runtime.pauseAttempt epoch at sandbox.Generation or
// a recent earlier generation (e.g. before a benign spec update such as
// extending expireTime incremented metadata.generation).
func MatchesPauseAttemptEpoch(sandbox *apiv1alpha2.Sandbox, checkpointUID string) bool {
	if sandbox == nil || checkpointUID == "" {
		return false
	}
	if checkpointUID == PauseCheckpointID(sandbox) {
		return true
	}
	minGen := int64(0)
	if sandbox.Generation > 256 {
		minGen = sandbox.Generation - 256
	}
	for gen := sandbox.Generation - 1; gen >= minGen; gen-- {
		if checkpointUID == PauseCheckpointIDForGeneration(sandbox, gen) {
			return true
		}
	}
	return false
}

// MatchesActivePauseAttempt reports whether checkpointUID belongs to sandbox's
// current active pause intent (Spec.State == Paused, not deleting, no committed
// Checkpoint yet, and matching the current PauseAttempt epoch).
func MatchesActivePauseAttempt(sandbox *apiv1alpha2.Sandbox, checkpointUID string) bool {
	if sandbox == nil || checkpointUID == "" || sandbox.DeletionTimestamp != nil ||
		sandbox.Status.Runtime.Checkpoint != nil || sandbox.Spec.State != apiv1alpha2.SandboxStatePaused {
		return false
	}
	return MatchesPauseAttemptEpoch(sandbox, checkpointUID)
}

// CreateCheckpoint registers (or replays) the checkpoint task of a pause on
// the Sandbox's assigned Fastlet. The Sandbox runtime must be running there;
// the task returns as soon as it is admitted and is observed via
// ObserveCheckpoint.
func (o *Orchestrator) CreateCheckpoint(ctx context.Context, sandbox *apiv1alpha2.Sandbox, checkpointID string) (*fastletapi.SnapshotStatus, error) {
	if checkpointID == "" {
		return nil, errors.New("checkpoint id is required")
	}
	identity, fastlet, err := o.snapshotIdentityOnAssigned(sandbox, checkpointID, sandbox.Namespace, sandbox.Name)
	if err != nil {
		return nil, err
	}
	pauseRecord, _ := lifecycle.ReadPause(sandbox)
	request := &fastletapi.CreateSnapshotRequest{
		RequestID: checkpointID, Identity: identity,
		Snapshot: fastletapi.SnapshotSpec{
			Kind:     fastletapi.SnapshotKindCheckpoint,
			Optimize: pauseRecord != nil && pauseRecord.Optimize,
		},
	}
	response, callErr := o.FastletClient.CreateSnapshot(ctx, fastlet.PodIP, request)
	if callErr == nil && response != nil &&
		(response.Disposition == fastletapi.CreateDispositionCreated || response.Disposition == fastletapi.CreateDispositionExisting) &&
		response.Snapshot != nil {
		return response.Snapshot, nil
	}
	if callErr == nil {
		callErr = ErrUnknownFastletOutcome
	} else {
		var failure *fastletapi.FastletError
		if !errors.As(callErr, &failure) {
			callErr = fmt.Errorf("%w: %w", ErrUnknownFastletOutcome, callErr)
		}
	}
	if response != nil {
		return response.Snapshot, callErr
	}
	return nil, callErr
}

// checkpointTarget resolves the Fastlet that owns a pause checkpoint task.
// Once CheckpointStatus pins the source Fastlet and Sandbox identity fence
// (for RuntimePublishing after assignment release, or post-resume cleanup),
// observations and cleanup target that pinned fence directly; otherwise they
// fall back to the live assignment during Pausing.
func (o *Orchestrator) checkpointTarget(sandbox *apiv1alpha2.Sandbox, checkpointID string) (fastletapi.SnapshotIdentity, placement.FastletInfo, error) {
	if sandbox == nil || sandbox.UID == "" {
		return fastletapi.SnapshotIdentity{}, placement.FastletInfo{}, errors.New("target Sandbox is required")
	}
	if checkpoint := sandbox.Status.Runtime.Checkpoint; checkpoint != nil &&
		(checkpoint.CheckpointID == "" || checkpoint.CheckpointID == checkpointID) &&
		checkpoint.FastletName != "" && checkpoint.FastletPodUID != "" &&
		checkpoint.RuntimeInstanceID != "" && checkpoint.InstanceGeneration > 0 && checkpoint.AssignmentAttempt > 0 {
		fastlet, ok := o.Registry.GetFastletByID(placement.NewFastletID(sandbox.Namespace, checkpoint.FastletName))
		if !ok || fastlet.PodUID != string(checkpoint.FastletPodUID) || fastlet.PodIP == "" {
			return fastletapi.SnapshotIdentity{}, placement.FastletInfo{},
				fmt.Errorf("%w: pinned checkpoint fastlet %s is unavailable", ErrAssignedFastletUnavailable, checkpoint.FastletName)
		}
		identity := fastletapi.SnapshotIdentity{
			SnapshotUID: checkpointID, Namespace: sandbox.Namespace, Name: sandbox.Name,
			Sandbox: fastletapi.SandboxIdentity{
				SandboxUID: string(sandbox.UID), Namespace: sandbox.Namespace, Name: sandbox.Name,
				InstanceGeneration: checkpoint.InstanceGeneration, RuntimeInstanceID: checkpoint.RuntimeInstanceID,
				AssignmentAttempt: checkpoint.AssignmentAttempt, FastletPodUID: string(checkpoint.FastletPodUID),
			},
		}
		return identity, fastlet, nil
	}
	return o.snapshotIdentityOnAssigned(sandbox, checkpointID, sandbox.Namespace, sandbox.Name)
}

// ObserveCheckpoint reports the checkpoint task state on the producing Fastlet.
// It uses the pinned CheckpointStatus identity fence when recorded and falls
// back to the live assignment while Pausing.
func (o *Orchestrator) ObserveCheckpoint(ctx context.Context, sandbox *apiv1alpha2.Sandbox, checkpointID string) (*fastletapi.SnapshotStatus, error) {
	identity, fastlet, err := o.checkpointTarget(sandbox, checkpointID)
	if err != nil {
		return nil, err
	}
	response, inspectErr := o.FastletClient.InspectSnapshot(ctx, fastlet.PodIP, &fastletapi.InspectSnapshotRequest{Identity: identity})
	if inspectErr != nil {
		return nil, inspectErr
	}
	if response == nil || response.Snapshot == nil {
		return nil, ErrUnknownFastletOutcome
	}
	return response.Snapshot, nil
}

// DeleteCheckpoint discards the node-local checkpoint task record. Published
// store objects are never deleted by it. Callers invoke it once the
// checkpoint address is persisted in the Sandbox status (or the intent is
// abandoned) and treat the outcome as best-effort.
func (o *Orchestrator) DeleteCheckpoint(ctx context.Context, sandbox *apiv1alpha2.Sandbox, checkpointID string) error {
	return o.DeleteCheckpointWithCancel(ctx, sandbox, checkpointID, false)
}

// DeleteCheckpointWithCancel discards the node-local checkpoint task record on
// the producing Fastlet and optionally cancels an in-flight Publishing upload.
func (o *Orchestrator) DeleteCheckpointWithCancel(ctx context.Context, sandbox *apiv1alpha2.Sandbox, checkpointID string, cancelPublishing bool) error {
	identity, fastlet, err := o.checkpointTarget(sandbox, checkpointID)
	if err != nil {
		return err
	}
	_, err = o.FastletClient.DeleteSnapshot(ctx, fastlet.PodIP, &fastletapi.DeleteSnapshotRequest{
		Identity:         identity,
		CancelPublishing: cancelPublishing,
	})
	return err
}

// ResumeCheckpoint returns the checkpoint a Sandbox resuming from pause must
// restore from. While the desired state is Running, any recorded checkpoint
// keeps the restore lineage — including transient projections (Pending,
// Unavailable, Failed) and the window between a completed restore and its
// status projection, so a resume can never silently degrade into a fresh
// boot. A pause requested during a pending restore must finish that restore
// before taking a new checkpoint; the pause FSM owns it in other states.
func ResumeCheckpoint(sandbox *apiv1alpha2.Sandbox) *apiv1alpha2.CheckpointStatus {
	if sandbox == nil || sandbox.Status.Runtime.Checkpoint == nil {
		return nil
	}
	if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused {
		switch sandbox.Status.Runtime.State {
		case "", apiv1alpha2.RuntimePending, apiv1alpha2.RuntimeCreating, apiv1alpha2.RuntimeUnavailable, apiv1alpha2.RuntimeResuming:
			// Re-pausing cannot turn an unfinished restore into a fresh boot.
		default:
			return nil
		}
	}
	return sandbox.Status.Runtime.Checkpoint
}

// CheckResumeAffinity validates that a Publishing checkpoint's producing
// Fastlet can satisfy hard-affinity placement before ResumeSandbox commits
// spec.state=Running. It performs no assignment write and leaves no side
// effects. Published checkpoints (and Sandboxes without a checkpoint) are not
// hard-pinned and pass immediately.
func (o *Orchestrator) CheckResumeAffinity(ctx context.Context, sandbox *apiv1alpha2.Sandbox) error {
	if sandbox == nil {
		return nil
	}
	// Evaluate against the prospective Running intent so ResumeCheckpoint and
	// requiredCreateCapability match post-patch scheduling semantics even while
	// spec.state is still Paused.
	resuming := sandbox.DeepCopy()
	resuming.Spec.State = apiv1alpha2.SandboxStateRunning
	checkpoint := ResumeCheckpoint(resuming)
	if checkpoint == nil || apiv1alpha2.NormalizeCheckpointPublishState(checkpoint.PublishState) != apiv1alpha2.CheckpointPublishStatePublishing {
		return nil
	}
	_, _, err := o.CandidatesWithAffinity(ctx, resuming, string(resuming.UID), placement.FastletAffinity{
		Mode:        placement.AffinityRequired,
		FastletName: checkpoint.FastletName,
		PodUID:      string(checkpoint.FastletPodUID),
	})
	return err
}

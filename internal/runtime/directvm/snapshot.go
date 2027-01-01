package directvm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.opentelemetry.io/otel/attribute"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	volumecontract "fast-sandbox/internal/volume/contract"
)

func normalizeSnapshotKind(kind fastletapi.SnapshotKind) fastletapi.SnapshotKind {
	if kind == "" {
		return fastletapi.SnapshotKindTemplate
	}
	return kind
}

func validateSnapshotInput(input *runtimecontract.SnapshotInput, requireSnapshotID bool) (fastletapi.SnapshotMode, fastletapi.SnapshotKind, string, error) {
	if input == nil {
		return "", "", "", fmt.Errorf("%w: snapshot input is required", runtimecontract.ErrInvalidConfig)
	}
	sandboxUID := input.SandboxID
	if sandboxUID == "" && input.Identity != nil {
		sandboxUID = input.Identity.SandboxUID
	}
	if sandboxUID == "" {
		return "", "", "", fmt.Errorf("%w: sandbox ID is required for snapshot", runtimecontract.ErrInvalidConfig)
	}
	if input.Identity != nil && input.Identity.SandboxUID != "" && input.SandboxID != "" && input.Identity.SandboxUID != input.SandboxID {
		return "", "", "", fmt.Errorf("%w: snapshot sandbox ID %q does not match identity UID %q",
			runtimecontract.ErrInvalidConfig, input.SandboxID, input.Identity.SandboxUID)
	}
	if requireSnapshotID && !validSnapshotID(input.SnapshotID) {
		return "", "", "", fmt.Errorf("%w: invalid snapshot ID %q", runtimecontract.ErrInvalidConfig, input.SnapshotID)
	}

	mode := fastletapi.NormalizeSnapshotMode(input.Mode)
	switch mode {
	case fastletapi.SnapshotModeFull, fastletapi.SnapshotModeRootfsOnly:
	default:
		return "", "", "", fmt.Errorf("%w: unsupported snapshot mode %q", runtimecontract.ErrInvalidConfig, input.Mode)
	}

	kind := normalizeSnapshotKind(input.Kind)
	switch kind {
	case fastletapi.SnapshotKindTemplate:
	case fastletapi.SnapshotKindCheckpoint:
		if input.TemplateName != "" {
			return "", "", "", fmt.Errorf("%w: checkpoint snapshot must not specify templateName", runtimecontract.ErrInvalidConfig)
		}
	default:
		return "", "", "", fmt.Errorf("%w: unsupported snapshot kind %q", runtimecontract.ErrInvalidConfig, input.Kind)
	}
	if input.KeepPaused && mode == fastletapi.SnapshotModeRootfsOnly {
		return "", "", "", fmt.Errorf("%w: keepPaused is only supported for full snapshots", runtimecontract.ErrInvalidConfig)
	}

	return mode, kind, sandboxUID, nil
}

func validSnapshotID(id string) bool {
	if id == "" || id == "." || id == ".." {
		return false
	}
	return !strings.ContainsAny(id, `/\`)
}

// CheckSnapshot validates a snapshot request against the actual instance,
// artifact backing, RootfsCutter ownership, and node eligibility without
// pausing the VM or mutating any runtime state.
func (c *Coordinator) CheckSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) error {
	mode, _, sandboxUID, err := validateSnapshotInput(input, false)
	if err != nil {
		return err
	}
	if input.Identity != nil {
		if err := c.validatePodScope(*input.Identity); err != nil {
			return err
		}
	}
	_, _, err = c.checkSnapshotEligibility(ctx, input, mode, sandboxUID)
	return err
}

func (c *Coordinator) checkSnapshotEligibility(
	ctx context.Context,
	input *runtimecontract.SnapshotInput,
	mode fastletapi.SnapshotMode,
	sandboxUID string,
) (InstanceRecord, RootfsCutter, error) {
	if c.vmmState == nil {
		return InstanceRecord{}, nil, runtimecontract.ErrSnapshotUnsupported
	}
	if mode == fastletapi.SnapshotModeRootfsOnly && !c.nodeCaps.RootfsOnlySnapshots {
		return InstanceRecord{}, nil, fmt.Errorf("%w: rootfsOnly snapshots are not enabled on this node",
			runtimecontract.ErrSnapshotUnsupported)
	}

	record, found, err := c.lookupCurrent(ctx, sandboxUID)
	if err != nil {
		return InstanceRecord{}, nil, err
	}
	if !found {
		return InstanceRecord{}, nil, runtimecontract.ErrSandboxNotFound
	}
	if input.Identity != nil && !runtimecontract.SameRuntimeIdentity(record.Config.Identity, *input.Identity) {
		return InstanceRecord{}, nil, fmt.Errorf("%w: %w", runtimecontract.ErrInvalidConfig, ErrIdentityMismatch)
	}
	if record.CaptureFenced || record.PendingCheckpointExport != nil {
		return InstanceRecord{}, nil, ErrCaptureFenced
	}
	if record.BootRecoveryPending {
		return InstanceRecord{}, nil, ErrBootRecoveryPending
	}
	if record.RecoveryRequired {
		return InstanceRecord{}, nil, ErrRecoveryRequired
	}
	if record.Phase != InstancePhaseRunning {
		return InstanceRecord{}, nil, fmt.Errorf("sandbox %s runtime is %q, not running", sandboxUID, record.Phase)
	}
	kind := normalizeSnapshotKind(input.Kind)
	if err := c.checkVolumeSnapshotEligibility(record, mode, kind, input.KeepPaused, sandboxUID); err != nil {
		return InstanceRecord{}, nil, err
	}

	obs, inspectErr := c.vmm.Inspect(ctx, record.Attempt, bootParamsForRecord(record))
	rtObs := runtimeObservationFromVM(record, obs, inspectErr)
	if !rtObs.VerifiedRunning() {
		return InstanceRecord{}, nil, fmt.Errorf("sandbox %s is not verified running (state=%s): %s",
			sandboxUID, rtObs.State, rtObs.Message)
	}

	var cutter RootfsCutter
	if mode == fastletapi.SnapshotModeRootfsOnly {
		resolved, cutErr := c.resolveRootfsCutter(ctx, record)
		if cutErr != nil {
			return InstanceRecord{}, nil, cutErr
		}
		cutter = resolved
	}

	if err := c.runEligibilityHooks(ctx, record, input); err != nil {
		return InstanceRecord{}, nil, err
	}
	return record, cutter, nil
}

func (c *Coordinator) checkVolumeSnapshotEligibility(
	record InstanceRecord,
	mode fastletapi.SnapshotMode,
	kind fastletapi.SnapshotKind,
	keepPaused bool,
	sandboxUID string,
) error {
	if !hasVolumes(record) {
		return nil
	}
	if mode == fastletapi.SnapshotModeFull && kind != fastletapi.SnapshotKindCheckpoint {
		return fmt.Errorf("%w: Full snapshots are not supported for volume-attached sandboxes",
			runtimecontract.ErrSnapshotUnsupported)
	}
	if kind != fastletapi.SnapshotKindCheckpoint {
		return nil
	}
	if !keepPaused {
		return fmt.Errorf("%w: checkpoint snapshot of volume-attached sandbox requires KeepPaused=true",
			runtimecontract.ErrSnapshotUnsupported)
	}
	if c.volumeDriver == nil {
		return fmt.Errorf("%w: checkpoint pause of volume-attached sandbox requires a configured VolumeDriver",
			runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	if len(record.Volumes) == 0 {
		return fmt.Errorf("%w: sandbox %s has desired volumes without active volume attachments",
			runtimecontract.ErrInvalidConfig, sandboxUID)
	}
	return nil
}

// resolveRootfsCutter binds the RootfsCutter strictly from the owner of the
// instance's writable disk: a jointly attached disk (e.g. OverlayBD) uses its
// PreparedBoot/DiskAttachment cutter or rebinds through ArtifactStore's
// JointRootfsCutterResolver (needed after JSON deserialization/restart) and
// never falls back to InstanceStorage; a separately managed disk uses its
// DiskAttachment cutter, InstanceStorage if it implements RootfsCutter, or the
// configured fallback RootfsCutter.
func (c *Coordinator) resolveRootfsCutter(ctx context.Context, record InstanceRecord) (RootfsCutter, error) {
	if record.Prepared != nil && record.Prepared.AttachedRootDisk != nil {
		if record.Prepared.RootfsCutter != nil {
			return record.Prepared.RootfsCutter, nil
		}
		if record.Prepared.AttachedRootDisk.Cutter != nil {
			return record.Prepared.AttachedRootDisk.Cutter, nil
		}
		if resolver, ok := c.artifacts.(JointRootfsCutterResolver); ok {
			cutter, err := resolver.RootfsCutterForBoot(ctx, record.Attempt, record.Source, *record.Prepared.AttachedRootDisk)
			if err != nil {
				return nil, err
			}
			if cutter != nil {
				return cutter, nil
			}
		}
		return nil, fmt.Errorf("%w: jointly attached root disk has no RootfsCutter", runtimecontract.ErrSnapshotUnsupported)
	}
	if record.SeparateDisk != nil {
		if record.SeparateDisk.Cutter != nil {
			return record.SeparateDisk.Cutter, nil
		}
		if storageCutter, ok := c.storage.(RootfsCutter); ok {
			return storageCutter, nil
		}
		if c.rootfsCutter != nil {
			return c.rootfsCutter, nil
		}
		return nil, fmt.Errorf("%w: separate writable disk has no RootfsCutter", runtimecontract.ErrSnapshotUnsupported)
	}
	return nil, fmt.Errorf("%w: sandbox has no writable root disk", runtimecontract.ErrSnapshotUnsupported)
}

func (c *Coordinator) runEligibilityHooks(ctx context.Context, record InstanceRecord, input *runtimecontract.SnapshotInput) error {
	if c.snapshotChecker != nil {
		if err := c.snapshotChecker.CheckSnapshot(ctx, record, input); err != nil {
			return err
		}
	}
	if checker, ok := c.artifacts.(SnapshotEligibilityChecker); ok && checker != c.snapshotChecker {
		if err := checker.CheckSnapshot(ctx, record, input); err != nil {
			return err
		}
	}
	if checker, ok := c.vmmState.(SnapshotEligibilityChecker); ok && checker != c.snapshotChecker {
		if err := checker.CheckSnapshot(ctx, record, input); err != nil {
			return err
		}
	}
	return nil
}

// CreateSnapshot captures a running Sandbox via VMMState.Capture, exports
// carried platform state for Checkpoints via StateMover, releases the capture
// fence before invoking OnPublishing, and publishes the resulting artifact
// through ArtifactStore.
func (c *Coordinator) CreateSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
	mode, kind, sandboxUID, err := validateSnapshotInput(input, true)
	if err != nil {
		return nil, err
	}
	if input.Identity != nil {
		if err := c.validatePodScope(*input.Identity); err != nil {
			return nil, err
		}
	}

	record, artifact, err := c.captureAndStage(ctx, input, mode, kind, sandboxUID)
	if err != nil {
		return nil, err
	}

	// Durably record full SnapshotIdentity and local-pin metadata before
	// signaling OnPublishing so same-Pod restart recovery can resume Publishing.
	// captureAndStage already persisted PausedForCheckpoint (when KeepPaused)
	// strictly before this point so a crash right after RecordPublishing can
	// never thaw the source while leaving a recoverable publishing task behind.
	checkpointMarker := snapshotCheckpointMarker(input)
	if recorder := c.resolvePublishingRecorder(); recorder != nil {
		recorded, recErr := recorder.RecordPublishing(ctx, artifact)
		if recErr != nil {
			if input.KeepPaused {
				return nil, c.rollbackPausedCapture(ctx, record.Config.Identity, checkpointMarker, recErr)
			}
			return nil, recErr
		}
		artifact = recorded
	}

	producedMode := artifact.Mode
	if producedMode == "" {
		producedMode = mode
	}

	// Signal OnPublishing strictly after the source fence is cleared and
	// publishing metadata is durable, before remote upload begins.
	if input.OnPublishing != nil {
		input.OnPublishing(runtimecontract.SnapshotPublishingInfo{
			ManifestRef:     artifact.ManifestRef,
			ArtifactDigest:  artifact.ArtifactDigest,
			SizeBytes:       artifact.SizeBytes,
			Mode:            producedMode,
			ResourceLimits:  artifact.ResourceLimits,
			LocalConsumable: artifact.LocalConsumable,
		})
	}

	published, err := c.publishStagedArtifact(ctx, input, kind, record, artifact)
	if err != nil {
		return nil, err
	}

	finalMode := published.Mode
	if finalMode == "" {
		finalMode = producedMode
	}
	finalSize := published.SizeBytes
	if finalSize == 0 {
		finalSize = artifact.SizeBytes
	}
	finalLimits := published.ResourceLimits
	if finalLimits == nil {
		finalLimits = artifact.ResourceLimits
	}

	return &runtimecontract.SnapshotResult{
		SnapshotID:     input.SnapshotID,
		ManifestRef:    published.Ref,
		ArtifactDigest: published.Digest,
		SizeBytes:      finalSize,
		Mode:           finalMode,
		ResourceLimits: finalLimits,
	}, nil
}

// captureAndStage holds the per-UID lifecycle lock only for the quiesce,
// capture, and platform-state export window, clearing the capture fence before
// releasing the lock so upload runs concurrently with normal traffic.
func (c *Coordinator) captureAndStage(
	ctx context.Context,
	input *runtimecontract.SnapshotInput,
	mode fastletapi.SnapshotMode,
	kind fastletapi.SnapshotKind,
	sandboxUID string,
) (InstanceRecord, BootArtifact, error) {
	unlock, err := c.lockSandbox(ctx, sandboxUID)
	if err != nil {
		return InstanceRecord{}, BootArtifact{}, err
	}
	defer unlock()

	record, cutter, err := c.checkSnapshotEligibility(ctx, input, mode, sandboxUID)
	if err != nil {
		return InstanceRecord{}, BootArtifact{}, err
	}

	disk, ok := activeDiskForRecord(record)
	if !ok {
		return InstanceRecord{}, BootArtifact{}, fmt.Errorf("%w: sandbox %s has no active root disk",
			runtimecontract.ErrSnapshotUnsupported, sandboxUID)
	}

	stagingDir := c.snapshotStagingDir(input.SnapshotID)
	spec := CaptureSpec{
		VM:               record.Attempt,
		SnapshotID:       input.SnapshotID,
		SnapshotIdentity: cloneSnapshotIdentity(input.SnapshotIdentity),
		Mode:             mode,
		Kind:             kind,
		TemplateName:     input.TemplateName,
		Disk:             disk,
		StagingDir:       stagingDir,
		Volumes:          clonePersistedVolumes(record.Volumes),
		KeepPaused:       input.KeepPaused,
		Optimize:         input.Optimize,
	}
	if mode == fastletapi.SnapshotModeRootfsOnly {
		diskRef := disk.Ref
		spec.CutRootFS = func(cutCtx context.Context, dir string) (ArtifactRef, error) {
			return cutter.CutRootFS(cutCtx, diskRef, dir)
		}
	}

	record.CaptureFenced = true
	if err := c.store.Commit(ctx, record); err != nil {
		return InstanceRecord{}, BootArtifact{}, err
	}

	artifact, captureErr := c.vmmState.Capture(ctx, spec)
	if captureErr != nil {
		return InstanceRecord{}, BootArtifact{}, c.handleCaptureFailureLocked(ctx, record, captureErr)
	}
	enrichBootArtifact(&artifact, record, input, mode, kind, stagingDir)

	exportCtx := ctx
	if kind == fastletapi.SnapshotKindCheckpoint && input.KeepPaused {
		var err error
		exportCtx, err = c.prepareCheckpointExport(ctx, &record, snapshotCheckpointMarker(input))
		if err != nil {
			return InstanceRecord{}, BootArtifact{}, c.handleCaptureFailureLocked(ctx, record, err)
		}
	}
	if err := c.exportSnapshotPlatformState(exportCtx, sandboxUID, kind, &artifact); err != nil {
		if input.KeepPaused {
			return InstanceRecord{}, BootArtifact{}, c.handleCaptureFailureLocked(ctx, record, err)
		}
		cleanupCtx, cancel := detachCleanupContext(ctx)
		defer cancel()
		record.CaptureFenced = false
		_ = c.store.Commit(cleanupCtx, record)
		return InstanceRecord{}, BootArtifact{}, err
	}

	if kind == fastletapi.SnapshotKindCheckpoint && input.KeepPaused && len(record.Volumes) > 0 {
		pausedHandles, syncErr := c.syncPauseVolumes(ctx, record)
		if syncErr != nil {
			record.PausedVolumes = clonePausedVolumeHandles(pausedHandles)
			return InstanceRecord{}, BootArtifact{}, c.handleCaptureFailureLocked(ctx, record, syncErr)
		}
		artifact.PausedVolumes = pausedHandles
		record.PausedVolumes = clonePausedVolumeHandles(pausedHandles)
	}

	cleanupCtx, cancel := detachCleanupContext(ctx)
	defer cancel()
	record.CaptureFenced = false
	if input.KeepPaused {
		record.PausedForCheckpoint = snapshotCheckpointMarker(input)
	}
	if err := c.store.Commit(cleanupCtx, record); err != nil {
		if input.KeepPaused {
			return InstanceRecord{}, BootArtifact{}, c.handleCaptureFailureLocked(ctx, record, err)
		}
		return InstanceRecord{}, BootArtifact{}, err
	}
	return record, artifact, nil
}

func cloneSnapshotIdentity(id *fastletapi.SnapshotIdentity) *fastletapi.SnapshotIdentity {
	if id == nil {
		return nil
	}
	copied := *id
	return &copied
}

func enrichBootArtifact(
	artifact *BootArtifact,
	record InstanceRecord,
	input *runtimecontract.SnapshotInput,
	mode fastletapi.SnapshotMode,
	kind fastletapi.SnapshotKind,
	stagingDir string,
) {
	if artifact.SnapshotID == "" {
		artifact.SnapshotID = input.SnapshotID
	}
	if artifact.SnapshotIdentity == nil && input.SnapshotIdentity != nil {
		artifact.SnapshotIdentity = cloneSnapshotIdentity(input.SnapshotIdentity)
	}
	if artifact.Kind == "" {
		artifact.Kind = kind
	}
	if artifact.TemplateName == "" {
		artifact.TemplateName = input.TemplateName
	}
	if artifact.StagingDir == "" {
		artifact.StagingDir = stagingDir
	}
	if artifact.Mode == "" {
		artifact.Mode = mode
	}
	artifact.Optimize = artifact.Optimize || input.Optimize
	if artifact.ResourceLimits == nil && record.Prepared != nil && record.Prepared.Boot.ResourceLimits != nil {
		copied := *record.Prepared.Boot.ResourceLimits
		artifact.ResourceLimits = &copied
	}
}

func (c *Coordinator) resolvePublishingRecorder() PublishingMetadataRecorder {
	if c.publishingRecorder != nil {
		return c.publishingRecorder
	}
	if recorder, ok := c.artifacts.(PublishingMetadataRecorder); ok {
		return recorder
	}
	return nil
}

// Persist the rollback identity before either export can take a seal.
// An empty bundle says nothing about whether the source was sealed.
func (c *Coordinator) prepareCheckpointExport(ctx context.Context, record *InstanceRecord, uid string) (context.Context, error) {
	mover, ok := c.stateMover.(runtimecontract.CheckpointStateMover)
	if !ok {
		return ctx, nil
	}
	plan, err := mover.PlanCheckpointExport(ctx, record.Config.Identity)
	if err != nil {
		return ctx, err
	}
	if plan.Vault || plan.Policy {
		plan.UID = uid
		record.PendingCheckpointExport = &plan
		if err := c.store.Commit(ctx, *record); err != nil {
			record.PendingCheckpointExport = nil // No export has been sent.
			return ctx, err
		}
	}
	return runtimecontract.WithStateTransferIdentity(ctx, runtimecontract.StateTransferIdentity{
		Identity: record.Config.Identity, Network: record.Allocation.Network, Checkpoint: &plan,
	}), nil
}

// exportSnapshotPlatformState exports carried egress state for both Checkpoints
// (sealed ExportState) and Templates when the wired StateMover supports
// seal-free TemplateStateMover (ExportTemplateState).
func (c *Coordinator) exportSnapshotPlatformState(
	ctx context.Context,
	sandboxUID string,
	kind fastletapi.SnapshotKind,
	artifact *BootArtifact,
) error {
	if c.stateMover == nil {
		return nil
	}
	var exportFn func(context.Context, string, runtimecontract.StateKind, string) error
	if kind == fastletapi.SnapshotKindCheckpoint {
		exportFn = c.stateMover.ExportState
	} else if carrier, ok := c.stateMover.(TemplateStateMover); ok {
		exportFn = carrier.ExportTemplateState
	} else {
		return nil
	}

	exported, err := exportStateFiles(ctx, sandboxUID, artifact.StagingDir, exportFn)
	if err != nil {
		return err
	}
	if len(exported) == 0 {
		return nil
	}
	if artifact.PlatformState == nil {
		artifact.PlatformState = make(map[runtimecontract.StateKind]string, len(exported))
	}
	for stateKind, bundlePath := range exported {
		artifact.PlatformState[stateKind] = bundlePath
	}
	return nil
}

func snapshotCheckpointMarker(input *runtimecontract.SnapshotInput) string {
	if input.SnapshotIdentity != nil && input.SnapshotIdentity.SnapshotUID != "" {
		return input.SnapshotIdentity.SnapshotUID
	}
	return input.SnapshotID
}

func (c *Coordinator) publishStagedArtifact(
	ctx context.Context,
	input *runtimecontract.SnapshotInput,
	kind fastletapi.SnapshotKind,
	record InstanceRecord,
	artifact BootArtifact,
) (ArtifactRef, error) {
	var (
		published ArtifactRef
		err       error
	)
	if kind == fastletapi.SnapshotKindCheckpoint {
		owner := artifacts.CheckpointOwner{
			SandboxUID: record.Config.Identity.SandboxUID,
			Namespace:  record.Config.Identity.Namespace,
		}
		published, err = c.artifacts.PublishCheckpoint(ctx, owner, artifact)
	} else {
		published, err = c.artifacts.PublishTemplate(ctx, input.TemplateName, artifact)
	}
	if err != nil {
		// Resume a paused source VM if the checkpoint never became locally
		// consumable (sync publish rollback) or if the control plane canceled
		// an unused publishing checkpoint before releasing the live attempt.
		if input.KeepPaused && (!artifact.LocalConsumable || errors.Is(context.Cause(ctx), runtimecontract.ErrPublishingCanceled)) {
			return ArtifactRef{}, c.rollbackPausedCapture(ctx, record.Config.Identity, snapshotCheckpointMarker(input), err)
		}
		return ArtifactRef{}, err
	}
	if input.KeepPaused && errors.Is(context.Cause(ctx), runtimecontract.ErrPublishingCanceled) {
		return ArtifactRef{}, c.rollbackPausedCapture(ctx, record.Config.Identity, snapshotCheckpointMarker(input), context.Cause(ctx))
	}
	return published, nil
}

func (c *Coordinator) rollbackPausedCapture(ctx context.Context, identity fastletapi.SandboxIdentity, checkpointID string, causeErr error) error {
	cleanupCtx, cancel := detachCleanupContext(ctx)
	defer cancel()

	unlock, lockErr := c.lockSandbox(cleanupCtx, identity.SandboxUID)
	if lockErr != nil {
		return errors.Join(causeErr, fmt.Errorf("lock sandbox for paused capture rollback: %w", lockErr))
	}
	defer unlock()

	record, found, err := c.lookupCurrent(cleanupCtx, identity.SandboxUID)
	if err != nil {
		return errors.Join(causeErr, err)
	}
	if !found || !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) || record.Phase == InstancePhaseTerminalFailed {
		return causeErr
	}
	if checkpointID != "" && record.PausedForCheckpoint != checkpointID {
		return causeErr
	}
	return c.handleCaptureFailureLocked(cleanupCtx, record, causeErr)
}

func (c *Coordinator) handleCaptureFailureLocked(ctx context.Context, record InstanceRecord, captureErr error) error {
	// Detach recovery and durable fence updates from the caller's potentially
	// canceled/expired context so a timed-out Capture never strands a paused VM
	// with stale pre-capture fence state.
	cleanupCtx, cancel := detachCleanupContext(ctx)
	defer cancel()

	// Persist the rollback fence BEFORE reattaching any Paused volume lease or
	// calling RecoverCapture so a crash mid-rollback cannot adopt this attempt
	// as an intentional checkpoint pause after a lease was rewritten to Running.
	if !record.CaptureFenced || record.PausedForCheckpoint != "" {
		record.CaptureFenced = true
		record.PausedForCheckpoint = ""
		if commitErr := c.store.Commit(cleanupCtx, record); commitErr != nil {
			return errors.Join(captureErr, commitErr)
		}
	}

	// Re-acquire and verify every volume lock BEFORE resuming/thawing the
	// source VM. Using ensureVolumeLocksBeforeRecoverCapture covers both
	// persisted PausedVolumes (via PrepareResume) and any remaining Volumes
	// (via Recover), including a claim whose SyncPause durably wrote a Paused
	// lease and dropped its lock handle before returning an unlock/close error.
	if len(record.PausedVolumes) > 0 || len(record.Volumes) > 0 {
		if reattachErr := c.ensureVolumeLocksBeforeRecoverCapture(cleanupCtx, &record); reattachErr != nil {
			record.RecoveryRequired = true
			record.CaptureFenced = true
			record.PausedForCheckpoint = ""
			_ = c.store.Commit(cleanupCtx, record)
			return errors.Join(captureErr, reattachErr)
		}
	}

	recErr := c.recoverSourceCapture(cleanupCtx, &record)
	if recErr != nil {
		record.RecoveryRequired = true
		record.CaptureFenced = true
		record.PausedForCheckpoint = ""
		_ = c.store.Commit(cleanupCtx, record)
		return errors.Join(captureErr, recErr)
	}
	obs, inspectErr := c.vmm.Inspect(cleanupCtx, record.Attempt, bootParamsForRecord(record))
	if inspectErr == nil && obs.State == VMProcessRunning && obs.BootVerified && !obs.CaptureInFlight {
		record.CaptureFenced = false
		record.PausedForCheckpoint = ""
		record.PausedVolumes = nil
		_ = c.store.Commit(cleanupCtx, record)
		return captureErr
	}
	record.RecoveryRequired = true
	record.CaptureFenced = false
	record.PausedForCheckpoint = ""
	record.PausedVolumes = nil
	_ = c.store.Commit(cleanupCtx, record)
	return captureErr
}

func (c *Coordinator) syncPauseVolumes(ctx context.Context, record InstanceRecord) (handles []volumecontract.PausedVolumeHandle, retErr error) {
	if len(record.Volumes) == 0 {
		return nil, nil
	}
	ctx, span := observability.Start(
		ctx,
		"fastlet.volume.sync_pause",
		attribute.Int("fast_sandbox.volume_count", len(record.Volumes)),
	)
	defer func() { observability.End(span, retErr) }()
	if c.volumeDriver == nil {
		return nil, fmt.Errorf("%w: checkpoint pause of volume-attached sandbox requires a configured VolumeDriver",
			runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	handles = make([]volumecontract.PausedVolumeHandle, 0, len(record.Volumes))
	for _, att := range record.Volumes {
		handle, err := c.volumeDriver.SyncPause(ctx, record.Config.Identity, att.ClaimName)
		if err != nil {
			return handles, fmt.Errorf("sync-pause volume %q for sandbox %s: %w",
				att.ClaimName, record.Config.Identity.SandboxUID, err)
		}
		handles = append(handles, handle)
	}
	return handles, nil
}

func (c *Coordinator) reattachPausedVolumes(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	handles []volumecontract.PausedVolumeHandle,
) ([]volumecontract.PausedVolumeHandle, error) {
	if len(handles) == 0 {
		return nil, nil
	}
	if c.volumeDriver == nil {
		return clonePausedVolumeHandles(handles), fmt.Errorf("%w: reattaching paused volumes requires a configured VolumeDriver",
			runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	var (
		remaining []volumecontract.PausedVolumeHandle
		errs      []error
	)
	for _, handle := range handles {
		if _, err := c.volumeDriver.PrepareResume(ctx, identity, handle); err != nil {
			remaining = append(remaining, handle)
			errs = append(errs, fmt.Errorf("reattach paused volume %q for sandbox %s: %w",
				handle.ClaimName, identity.SandboxUID, err))
		}
	}
	return remaining, errors.Join(errs...)
}

func clonePersistedVolumes(src []volumecontract.PersistedVolumeAttachment) []volumecontract.PersistedVolumeAttachment {
	if len(src) == 0 {
		return nil
	}
	out := make([]volumecontract.PersistedVolumeAttachment, len(src))
	copy(out, src)
	return out
}

func clonePausedVolumeHandles(src []volumecontract.PausedVolumeHandle) []volumecontract.PausedVolumeHandle {
	if len(src) == 0 {
		return nil
	}
	out := make([]volumecontract.PausedVolumeHandle, len(src))
	copy(out, src)
	return out
}

func exportStateFiles(
	ctx context.Context,
	sandboxUID, stagingDir string,
	exportFn func(context.Context, string, runtimecontract.StateKind, string) error,
) (map[runtimecontract.StateKind]string, error) {
	exported := make(map[runtimecontract.StateKind]string, 2)
	kinds := []struct {
		kind     runtimecontract.StateKind
		filename string
	}{
		{kind: runtimecontract.StateKindVault, filename: "vault.json"},
		{kind: runtimecontract.StateKindPolicy, filename: "policy.json"},
	}
	for _, entry := range kinds {
		bundlePath := filepath.Join(stagingDir, entry.filename)
		if err := exportFn(ctx, sandboxUID, entry.kind, bundlePath); err != nil {
			return nil, fmt.Errorf("export %s state for sandbox %s: %w", entry.kind, sandboxUID, err)
		}
		// Per runtimecontract.StateMover, absence of the file after a successful
		// export signals "no state of this kind" rather than an error.
		if _, statErr := os.Stat(bundlePath); statErr == nil {
			exported[entry.kind] = bundlePath
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return nil, fmt.Errorf("stat exported %s state %q: %w", entry.kind, bundlePath, statErr)
		}
	}
	return exported, nil
}

func (c *Coordinator) snapshotStagingDir(snapshotID string) string {
	if c.stagingRoot == "" {
		return snapshotID
	}
	return filepath.Join(c.stagingRoot, snapshotID)
}

// DeleteSnapshot discards node-local snapshot staging artifacts without
// unpublishing stored objects in ArtifactStore.
func (c *Coordinator) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	if !validSnapshotID(snapshotID) {
		return fmt.Errorf("%w: invalid snapshot ID %q", runtimecontract.ErrInvalidConfig, snapshotID)
	}
	if c.snapshotCleaner != nil {
		return c.snapshotCleaner.DeleteSnapshotStaging(ctx, snapshotID)
	}
	if c.stagingRoot == "" {
		return nil
	}
	return os.RemoveAll(filepath.Join(c.stagingRoot, snapshotID))
}

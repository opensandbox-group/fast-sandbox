package directvm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	volumecontract "fast-sandbox/internal/volume/contract"
)

// EnsureSandbox idempotently creates or adopts one Sandbox attempt.
//
// Ordering invariants:
//  1. ResolveBoot runs without side effects before anything is persisted.
//  2. InstanceStore.Commit persists Preparing with exact attempt ownership
//     and resolved source before PrepareBoot or any shared resource allocation.
//  3. Starting is persisted before VMM.Start or VMMState.Restore runs.
//  4. Running is persisted only after VMM.Inspect verifies boot.
//  5. Failed rollbacks keep the durable record when any resource release fails
//     or VMM exit cannot be confirmed.
type preparedResources struct {
	disk                   DiskAttachment
	slot                   fastletnetwork.Slot
	slotAcquired           bool
	networkNotified        bool
	cgroupCreated          bool
	infraPrepared          bool
	preparedInfra          *fastletinfra.PreparedInstance
	volumes                []VolumeAttachment
	attemptedVolumes       []fastletapi.SandboxVolumeSpec
	attemptedPausedVolumes []volumecontract.PausedVolumeHandle
	checkpointResume       bool
}

func (c *Coordinator) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	if input == nil {
		return nil, fmt.Errorf("%w: ensure sandbox input is required", runtimecontract.ErrInvalidConfig)
	}
	cfg := input.Sandbox
	id := cfg.Identity
	if id.SandboxUID == "" || id.InstanceGeneration <= 0 || id.AssignmentAttempt <= 0 {
		return nil, fmt.Errorf("%w: sandbox UID, instance generation, and assignment attempt are required",
			runtimecontract.ErrInvalidConfig)
	}
	if err := c.validatePodScope(id); err != nil {
		return nil, err
	}

	unlock, err := c.lockSandbox(ctx, id.SandboxUID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	existing, found, err := c.lookupCurrent(ctx, id.SandboxUID)
	if err != nil {
		return nil, err
	}
	if found {
		if existing.Phase == InstancePhaseReaping {
			if runtimecontract.SameRuntimeIdentity(existing.Config.Identity, cfg.Identity) {
				return nil, fmt.Errorf("%w: sandbox attempt %s is already reaping", ErrIdentityMismatch, id.SandboxUID)
			}
			if err := c.teardownRecordWithOptions(ctx, &existing, teardownOptions{
				alreadyExited:     true,
				skipVolumeRelease: len(existing.PausedVolumes) > 0,
			}); err != nil {
				return nil, err
			}
			return c.createFreshLocked(ctx, cfg, input.ExpectEntrypointRestart)
		}
		return c.ensureExistingLocked(ctx, existing, cfg)
	}

	return c.createFreshLocked(ctx, cfg, input.ExpectEntrypointRestart)
}

func (c *Coordinator) createFreshLocked(ctx context.Context, cfg fastletapi.RuntimeSandboxConfig, expectEntrypointRestart bool) (*runtimecontract.Sandbox, error) {
	id := cfg.Identity

	// Step 1: Side-effect-free source resolution.
	source, err := c.artifacts.ResolveBoot(ctx, cfg)
	if err != nil {
		return nil, wrapPreLaunchCheckpointErr(cfg, err)
	}

	// Step 2: Persist durable Preparing ownership before any side effects.
	vmRef := c.newVMRef(id)
	record := InstanceRecord{
		Attempt:   vmRef,
		Config:    cfg,
		Phase:     InstancePhasePreparing,
		Source:    source,
		CreatedAt: c.now().Unix(),
	}
	if err := c.store.Commit(ctx, record); err != nil {
		return nil, wrapPreLaunchCheckpointErr(cfg, err)
	}

	// Step 3: Prepare verified local boot inputs (and any joint root disk).
	prepared, err := c.artifacts.PrepareBoot(ctx, vmRef, source, cfg)
	if err != nil {
		c.rollbackPreLaunch(ctx, record, preparedResources{})
		return nil, wrapPreLaunchCheckpointErr(cfg, err)
	}
	record.Prepared = &prepared

	if err := c.validatePreparedBoot(prepared, cfg); err != nil {
		c.rollbackPreLaunch(ctx, record, preparedResources{})
		return nil, wrapPreLaunchCheckpointErr(cfg, err)
	}

	// Step 4: Prepare shared resources (disk, network slot, cgroup, Infra).
	res, err := c.prepareResourcesLocked(ctx, &record, prepared)
	if err != nil {
		c.rollbackPreLaunch(ctx, record, res)
		return nil, wrapPreLaunchCheckpointErr(cfg, err)
	}

	// Step 4.5: Import carried platform state (vault / policy) while Phase on
	// disk is still InstancePhasePreparing—before committing Starting or
	// launching/thawing the VMM. prepareNetworkLocked already skips early
	// SET_BINDING whenever carried state is present (land-for-next-registration),
	// so VAULT_IMPORT does not require a running VMM. Running it before Starting
	// ensures both direct failures (rollbackPreLaunch) and a Fastlet crash
	// mid-RPC (recoverPreparingLocked) cleanly re-pause checkpoint volume
	// handles (including RWO volumes) without ever thawing guest vCPUs or
	// triggering NeedsRecovery (OSEP-0040).
	if len(carriedPlatformState(&prepared)) > 0 {
		record.PendingPlatformStateImport = true
		if err := c.completePendingPlatformStateImport(ctx, &record); err != nil {
			c.rollbackPreLaunch(ctx, record, res)
			return nil, wrapPreLaunchCheckpointErr(cfg, err)
		}
	}

	// Step 5: Persist Starting before offline guest Infra delivery and VMM launch.
	record.Phase = InstancePhaseStarting
	if err := c.store.Commit(ctx, record); err != nil {
		c.rollbackPreLaunch(ctx, record, res)
		return nil, wrapPreLaunchCheckpointErr(cfg, err)
	}

	// Step 6 & 7: Deliver offline guest Infra (when applicable), start/restore VMM, and verify boot.
	obs, err := c.launchAndVerifyLocked(ctx, record, prepared, res, expectEntrypointRestart)
	if err != nil {
		if cfg.Desired.Restore != nil && errors.Is(err, ErrRestoreBeforeVMResume) {
			return nil, fmt.Errorf("%w: %w", runtimecontract.ErrCheckpointPreserved, err)
		}
		return nil, err
	}

	// Step 8: Commit Running after verification and platform-state import.
	record.Phase = InstancePhaseRunning
	record.PID = obs.PID
	record.UserProcessStartedAt = c.now()
	record.UserProcessStartSource = fastletapi.UserProcessStartRuntimeDirect
	if err := c.store.Commit(ctx, record); err != nil {
		return nil, err
	}

	return projectSandbox(record, runtimeObservationFromVM(record, obs, nil), false), nil
}

func wrapPreLaunchCheckpointErr(cfg fastletapi.RuntimeSandboxConfig, err error) error {
	if err == nil || cfg.Desired.Restore == nil || errors.Is(err, runtimecontract.ErrCheckpointPreserved) {
		return err
	}
	return fmt.Errorf("%w: %w", runtimecontract.ErrCheckpointPreserved, err)
}

func (c *Coordinator) prepareResourcesLocked(
	ctx context.Context,
	record *InstanceRecord,
	prepared PreparedBoot,
) (preparedResources, error) {
	var res preparedResources
	id := record.Config.Identity

	if prepared.AttachedRootDisk != nil {
		res.disk = *prepared.AttachedRootDisk
	} else {
		rootfsSrc := prepared.RootfsSource
		if rootfsSrc.Ref == "" && rootfsSrc.Digest == "" {
			rootfsSrc = prepared.Source
		}
		diskRef := c.newDiskRef(id, rootfsSrc.Provider)
		// Persist separate-disk ownership before calling Prepare so a crash
		// or lost Prepare response still recovers and releases the disk by owner.
		record.SeparateDisk = &DiskAttachment{Ref: diskRef}
		if err := c.store.Commit(ctx, *record); err != nil {
			record.SeparateDisk = nil
			return res, err
		}
		attached, err := c.storage.Prepare(ctx, diskRef, rootfsSrc)
		if err != nil {
			return res, err
		}
		res.disk = attached
		record.SeparateDisk = &attached
	}

	if err := c.prepareNetworkLocked(ctx, record, prepared, &res); err != nil {
		return res, err
	}

	if c.cgroups != nil {
		limits, err := sandboxLimitsFromConfig(record.Config)
		if err != nil {
			return res, err
		}
		cgroupPath, err := c.cgroups.EnsureSandbox(id.SandboxUID, limits)
		if err != nil {
			return res, err
		}
		record.CgroupPath = cgroupPath
		res.cgroupCreated = true
	}

	if c.infra != nil {
		pi, err := c.infra.PrepareInstance(ctx, &record.Config)
		if err != nil {
			return res, err
		}
		res.preparedInfra = &pi
		res.infraPrepared = true
		record.InfraServices = pi.Services
		record.InfraDiagnostics = pi.Diagnostics
	}

	// Full and Checkpoint restore require a qualified strategy before mutating
	// the restored disk or starting the VMM.
	if prepared.Boot.Kind.IsRestore() && res.preparedInfra != nil && len(res.preparedInfra.Mounts) > 0 {
		if c.restoreInfra == nil {
			return res, fmt.Errorf("%w: no restore infra qualifier configured", ErrRestoreInfraUnqualified)
		}
		if err := c.restoreInfra.QualifyRestore(ctx, record.Attempt, prepared.Boot, res.disk, *res.preparedInfra); err != nil {
			return res, err
		}
	}

	if err := c.prepareVolumesLocked(ctx, record, prepared, &res); err != nil {
		return res, err
	}

	return res, nil
}

func (c *Coordinator) prepareVolumesLocked(
	ctx context.Context,
	record *InstanceRecord,
	prepared PreparedBoot,
	res *preparedResources,
) (retErr error) {
	if prepared.Boot.Kind == BootKindCheckpoint {
		if len(prepared.PausedVolumes) == 0 {
			return nil
		}
		ctx, span := observability.Start(
			ctx,
			"fastlet.volume.prepare",
			attribute.Int("fast_sandbox.volume_count", len(prepared.PausedVolumes)),
			attribute.Bool("fast_sandbox.checkpoint_resume", true),
		)
		defer func() { observability.End(span, retErr) }()
		if c.volumeDriver == nil {
			return fmt.Errorf("%w: checkpoint resume with volumes requires a configured VolumeDriver", runtimecontract.ErrRuntimeCapabilityUnavailable)
		}
		// Persist Prepared (including PausedVolumes) strictly before invoking
		// PrepareResume so a Fastlet crash while still in InstancePhasePreparing
		// can recover and SyncPause any acquired claims instead of calling Release.
		if err := c.store.Commit(ctx, *record); err != nil {
			return err
		}
		res.checkpointResume = true
		res.volumes = make([]VolumeAttachment, 0, len(prepared.PausedVolumes))
		res.attemptedPausedVolumes = make([]volumecontract.PausedVolumeHandle, 0, len(prepared.PausedVolumes))
		record.Volumes = make([]volumecontract.PersistedVolumeAttachment, 0, len(prepared.PausedVolumes))
		for i, handle := range prepared.PausedVolumes {
			// Record every attempted handle before PrepareResume so pre-launch
			// rollback also reconciles a claim whose lease advanced to Running
			// before failing on a trailing syncDir.
			res.attemptedPausedVolumes = append(res.attemptedPausedVolumes, handle)
			preparedVol, err := c.volumeDriver.PrepareResume(ctx, record.Config.Identity, handle)
			if err != nil {
				return err
			}
			var mounts []fastletapi.SandboxVolumeMountSpec
			if i < len(record.Config.Desired.Volumes) {
				mounts = append([]fastletapi.SandboxVolumeMountSpec(nil), record.Config.Desired.Volumes[i].Mounts...)
			}
			res.volumes = append(res.volumes, VolumeAttachment{
				Prepared: preparedVol,
				Mounts:   mounts,
			})
			record.Volumes = append(record.Volumes, persistedVolumeFromPrepared(preparedVol))
		}
		return nil
	}

	if len(record.Config.Desired.Volumes) == 0 {
		return nil
	}
	ctx, span := observability.Start(
		ctx,
		"fastlet.volume.prepare",
		attribute.Int("fast_sandbox.volume_count", len(record.Config.Desired.Volumes)),
		attribute.Bool("fast_sandbox.checkpoint_resume", false),
	)
	defer func() { observability.End(span, retErr) }()
	if c.volumeDriver == nil {
		return fmt.Errorf("%w: sandbox requests volumes without a configured VolumeDriver", runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	res.volumes = make([]VolumeAttachment, 0, len(record.Config.Desired.Volumes))
	res.attemptedVolumes = make([]fastletapi.SandboxVolumeSpec, 0, len(record.Config.Desired.Volumes))
	record.Volumes = make([]volumecontract.PersistedVolumeAttachment, 0, len(record.Config.Desired.Volumes))
	for _, spec := range record.Config.Desired.Volumes {
		// Record every attempted claim before Prepare so pre-launch rollback
		// still releases a lease left behind by a partially failed Prepare.
		res.attemptedVolumes = append(res.attemptedVolumes, spec)
		cacheType := string(apiv1alpha2.NormalizeVolumeCacheMode(apiv1alpha2.VolumeCacheMode(spec.CacheMode)))
		preparedVol, err := c.volumeDriver.Prepare(ctx, record.Config.Identity, volumecontract.VolumeRequest{
			ClaimName:           spec.ClaimName,
			DefaultFSUUID:       spec.FSUUID,
			SizeBytes:           spec.SizeBytes,
			ReadOnly:            spec.ReadOnly,
			CreateIfNotExists:   spec.CreateIfNotExists,
			DeleteOnTermination: spec.DeleteOnTermination,
			CacheType:           cacheType,
		})
		if err != nil {
			return err
		}
		res.volumes = append(res.volumes, VolumeAttachment{
			Prepared: preparedVol,
			Mounts:   append([]fastletapi.SandboxVolumeMountSpec(nil), spec.Mounts...),
		})
		record.Volumes = append(record.Volumes, persistedVolumeFromPrepared(preparedVol))
	}
	return nil
}

func persistedVolumeFromPrepared(prepared volumecontract.PreparedVolume) volumecontract.PersistedVolumeAttachment {
	return volumecontract.PersistedVolumeAttachment{
		ClaimName:   prepared.ClaimName,
		HostSource:  prepared.HostSource,
		Kind:        prepared.Kind,
		FSUUID:      prepared.FSUUID,
		ReadOnly:    prepared.ReadOnly,
		CacheType:   prepared.CacheType,
		VolumeEpoch: prepared.VolumeEpoch,
	}
}

func (c *Coordinator) prepareNetworkLocked(
	ctx context.Context,
	record *InstanceRecord,
	prepared PreparedBoot,
	res *preparedResources,
) error {
	if c.network == nil {
		return nil
	}
	owner := c.networkOwner(record.Config.Identity)
	acquiredSlot, err := c.network.Acquire(ctx, owner)
	if err != nil {
		return err
	}
	res.slot = *acquiredSlot
	res.slotAcquired = true
	record.Allocation.Network = networkAllocationFromSlot(acquiredSlot)
	if prepared.Boot.GuestNetwork != nil && prepared.Boot.GuestNetwork.IP != "" {
		if err := c.network.ApplyGuest(ctx, owner, prepared.Boot.GuestNetwork.IP); err != nil {
			return err
		}
	}
	// Skip early SET_BINDING when the boot artifact carries platform state
	// (template/checkpoint vault or policy): Step 8 imports carried state
	// before the first registration so TemplateStateExport's
	// land-for-next-registration contract and policy-before-vault validation
	// stay intact.
	if len(carriedPlatformState(&prepared)) == 0 {
		if hooks := runtimecontract.CreateHooksFromContext(ctx); hooks.OnNetworkAllocated != nil {
			res.networkNotified = true
			hooks.OnNetworkAllocated(record.Allocation.Network)
		}
	}
	return nil
}

func (c *Coordinator) launchAndVerifyLocked(
	ctx context.Context,
	record InstanceRecord,
	prepared PreparedBoot,
	res preparedResources,
	expectEntrypointRestart bool,
) (VMObservation, error) {
	if !prepared.Boot.Kind.IsRestore() && c.guestInfra != nil && res.preparedInfra != nil && len(res.preparedInfra.Mounts) > 0 {
		if err := c.guestInfra.DeliverOffline(ctx, record.Attempt, res.disk, *res.preparedInfra); err != nil {
			c.rollbackPreLaunch(ctx, record, res)
			return VMObservation{}, err
		}
	}

	startSpec := VMStartSpec{
		VM:                      record.Attempt,
		Boot:                    prepared.Boot,
		Disk:                    res.disk,
		Slot:                    res.slot,
		CgroupPath:              record.CgroupPath,
		PreparedInfra:           res.preparedInfra,
		Volumes:                 res.volumes,
		ExpectEntrypointRestart: expectEntrypointRestart,
	}
	isCheckpointResume := prepared.Boot.Kind == BootKindCheckpoint && len(res.volumes) > 0
	hasRWO := hasRWOVolume(record.Volumes)
	var launchErr error
	if prepared.Boot.Kind.IsRestore() {
		launchErr = c.vmmState.Restore(ctx, startSpec, *prepared.StateFiles)
	} else {
		launchErr = c.vmm.Start(ctx, startSpec)
	}
	if launchErr != nil {
		// Only roll back a checkpoint resume to Paused at the same volumeEpoch
		// when no RWO disk could have been mutated (ROX-only restore or failure
		// proven strictly before the VMM resumed guest vCPUs). Once RWO vCPUs
		// may have resumed/thawed, release with NeedsRecovery=true so stale RAM
		// from T0 can never be replayed onto a mutated T1 ext4 image.
		preservePaused := isCheckpointResume && (!hasRWO || errors.Is(launchErr, ErrRestoreBeforeVMResume))
		c.rollbackPostLaunch(ctx, record, res.networkNotified, false, !preservePaused, preservePaused)
		return VMObservation{}, launchErr
	}

	// After Restore returns nil, RWO volumes have already thawed and may be
	// written by guest processes; only ROX-only restores may roll back to Paused.
	preservePausedAfterLaunch := isCheckpointResume && !hasRWO
	obs, inspectErr := c.vmm.Inspect(ctx, record.Attempt, prepared.Boot)
	if inspectErr != nil || obs.State != VMProcessRunning || !obs.BootVerified {
		c.rollbackPostLaunch(ctx, record, res.networkNotified, true, false, preservePausedAfterLaunch)
		if inspectErr != nil {
			return VMObservation{}, fmt.Errorf("verify sandbox %s boot: %w", record.Config.Identity.SandboxUID, inspectErr)
		}
		return VMObservation{}, fmt.Errorf("sandbox %s boot not verified (state=%s, verified=%t): %s",
			record.Config.Identity.SandboxUID, obs.State, obs.BootVerified, obs.Message)
	}
	if c.volumeDriver != nil && len(res.volumes) > 0 {
		anyNeedsRecovery := false
		for _, vol := range res.volumes {
			if vol.Prepared.NeedsRecovery {
				anyNeedsRecovery = true
				break
			}
		}
		markCtx, markSpan := observability.Start(
			ctx,
			"fastlet.volume.mark_mounted",
			attribute.Int("fast_sandbox.volume_count", len(res.volumes)),
			attribute.Bool("fast_sandbox.needs_recovery", anyNeedsRecovery),
		)
		var markErr error
		for _, vol := range res.volumes {
			if err := c.volumeDriver.MarkMounted(markCtx, record.Config.Identity, vol.Prepared.ClaimName); err != nil {
				markErr = fmt.Errorf("mark volume %q mounted for sandbox %s: %w",
					vol.Prepared.ClaimName, record.Config.Identity.SandboxUID, err)
				break
			}
		}
		observability.End(markSpan, markErr)
		if markErr != nil {
			c.rollbackPostLaunch(ctx, record, res.networkNotified, true, false, preservePausedAfterLaunch)
			return VMObservation{}, markErr
		}
	}
	return obs, nil
}

func (c *Coordinator) ensureExistingLocked(ctx context.Context, existing InstanceRecord, requested fastletapi.RuntimeSandboxConfig) (*runtimecontract.Sandbox, error) {
	if !runtimecontract.SameRuntimeIdentity(existing.Config.Identity, requested.Identity) {
		return nil, fmt.Errorf("%w: sandbox %s is already bound to a different runtime identity",
			runtimecontract.ErrSandboxAlreadyExists, requested.Identity.SandboxUID)
	}
	projected := &runtimecontract.Sandbox{Config: existing.Config}
	if err := runtimecontract.ValidateSandboxProfile(projected, &requested); err != nil {
		return nil, err
	}
	if existing.Phase == InstancePhaseTerminalFailed {
		return projectSandbox(existing, runtimeObservationFromVM(existing, VMObservation{}, nil), false), nil
	}
	if existing.Phase == InstancePhasePreparing {
		return nil, fmt.Errorf("%w: sandbox %s is in incomplete preparing state",
			ErrRecoveryRequired, requested.Identity.SandboxUID)
	}
	if existing.Phase == InstancePhaseStarting && hasVolumes(existing) {
		return nil, fmt.Errorf("%w: sandbox %s is in incomplete volume starting state",
			ErrRecoveryRequired, requested.Identity.SandboxUID)
	}

	obs, inspectErr := c.vmm.Inspect(ctx, existing.Attempt, bootParamsForRecord(existing))
	if existing.Phase == InstancePhaseStarting && inspectErr == nil && obs.State == VMProcessRunning && obs.BootVerified && !existing.RecoveryRequired && !existing.BootRecoveryPending && !existing.CaptureFenced {
		if err := c.completePendingPlatformStateImport(ctx, &existing); err != nil {
			preservePausedAfterLaunch := existing.Prepared != nil && existing.Prepared.Boot.Kind == BootKindCheckpoint && len(existing.Volumes) > 0 && !hasRWOVolume(existing.Volumes)
			c.rollbackPostLaunch(ctx, existing, false, true, false, preservePausedAfterLaunch)
			return nil, err
		}
		existing.Phase = InstancePhaseRunning
		existing.PID = obs.PID
		if existing.UserProcessStartedAt.IsZero() {
			existing.UserProcessStartedAt = c.now()
			existing.UserProcessStartSource = fastletapi.UserProcessStartRuntimeDirect
		}
		if err := c.store.Commit(ctx, existing); err != nil {
			return nil, err
		}
	}
	if obs.PID > 0 && existing.PID == 0 {
		existing.PID = obs.PID
	}
	return projectSandbox(existing, runtimeObservationFromVM(existing, obs, inspectErr), false), nil
}

func (c *Coordinator) validatePreparedBoot(prepared PreparedBoot, cfg fastletapi.RuntimeSandboxConfig) error {
	if prepared.Boot.Kind.IsRestore() {
		if c.vmmState == nil {
			return fmt.Errorf("%w: VMM engine does not support restore", runtimecontract.ErrRuntimeCapabilityUnavailable)
		}
		if prepared.StateFiles == nil {
			return fmt.Errorf("%w: restore boot requires state files", runtimecontract.ErrInvalidConfig)
		}
	}
	if prepared.AttachedRootDisk == nil && c.storage == nil {
		return fmt.Errorf("%w: separate writable disk requires InstanceStorage", runtimecontract.ErrInvalidConfig)
	}
	if len(cfg.Desired.Volumes) > 0 || len(prepared.PausedVolumes) > 0 {
		if c.volumeDriver == nil {
			return fmt.Errorf("%w: sandbox requests volumes without a configured VolumeDriver", runtimecontract.ErrRuntimeCapabilityUnavailable)
		}
		if prepared.Boot.Kind == BootKindCheckpoint {
			if len(prepared.PausedVolumes) != len(cfg.Desired.Volumes) {
				return fmt.Errorf("%w: checkpoint pausedVolumes count (%d) does not match desired volumes (%d)",
					runtimecontract.ErrIncompatibleArtifact, len(prepared.PausedVolumes), len(cfg.Desired.Volumes))
			}
			for i, handle := range prepared.PausedVolumes {
				want := cfg.Desired.Volumes[i]
				if handle.ClaimName != want.ClaimName || handle.ReadOnly != want.ReadOnly {
					return fmt.Errorf("%w: checkpoint pausedVolume[%d] (%s, readOnly=%t) does not match desired volume (%s, readOnly=%t)",
						runtimecontract.ErrIncompatibleArtifact, i, handle.ClaimName, handle.ReadOnly, want.ClaimName, want.ReadOnly)
				}
			}
		}
		if validator, ok := c.vmm.(VMMVolumeValidator); ok {
			if err := validator.ValidateVolumeBoot(prepared.Boot, cfg.Desired.Volumes); err != nil {
				return err
			}
		}
	}
	return nil
}

// rollbackPreLaunch releases resources created before VMM launch. If any
// release fails, the durable record is preserved in InstanceStore for retry.
func (c *Coordinator) rollbackPreLaunch(ctx context.Context, record InstanceRecord, res preparedResources) {
	cleanupCtx, cancel := detachCleanupContext(ctx)
	defer cancel()

	var releaseErrs []error
	if res.checkpointResume {
		if err := c.rePauseCheckpointVolumeHandles(cleanupCtx, record.Config.Identity, res.attemptedPausedVolumes); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	} else if err := c.releaseVolumes(cleanupCtx, record, rwoRecoveryDisposition{}, res.attemptedVolumes); err != nil {
		releaseErrs = append(releaseErrs, err)
	}
	if res.infraPrepared && c.infra != nil {
		if err := c.infra.RemoveInstance(&record.Config); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	if res.cgroupCreated && c.cgroups != nil {
		if err := c.cgroups.RemoveSandbox(record.Config.Identity.SandboxUID); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	var actionCleanupErr error
	if res.networkNotified {
		if hooks := runtimecontract.CreateHooksFromContext(ctx); hooks.BeforeNetworkRelease != nil {
			actionCleanupErr = hooks.BeforeNetworkRelease(cleanupCtx)
		}
	}
	if actionCleanupErr != nil {
		releaseErrs = append(releaseErrs, actionCleanupErr)
	} else if res.slotAcquired && c.network != nil {
		if err := c.network.Release(cleanupCtx, c.networkOwner(record.Config.Identity)); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	if record.SeparateDisk != nil && c.storage != nil {
		if err := c.storage.Release(cleanupCtx, record.SeparateDisk.Ref); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	if err := c.artifacts.ReleaseBoot(cleanupCtx, record.Attempt); err != nil {
		releaseErrs = append(releaseErrs, err)
	}
	if len(releaseErrs) == 0 {
		_ = c.store.Forget(cleanupCtx, record.Config.Identity)
	}
}

// rollbackPostLaunch stops and cleans up a failed or unverified launch. If
// exit cannot be confirmed, it fences the record instead of releasing resources.
func (c *Coordinator) rollbackPostLaunch(ctx context.Context, record InstanceRecord, networkNotified, vmmLaunched, forceRWONeedsRecovery, pauseVolumesOnTeardown bool) {
	cleanupCtx, cancel := detachCleanupContext(ctx)
	defer cancel()

	// Durably persist the safe-to-repause rollback disposition before teardown
	// so any subsequent cleanup retry (DeleteSandbox or startup recovery) after
	// a transient VMM.Cleanup/release error still re-pauses instead of releasing.
	if pauseVolumesOnTeardown && !record.RollbackCheckpointVolumes {
		record.RollbackCheckpointVolumes = true
		_ = c.store.Commit(cleanupCtx, record)
	}

	var beforeCleanup func(context.Context) error
	if networkNotified {
		if hooks := runtimecontract.CreateHooksFromContext(ctx); hooks.BeforeNetworkRelease != nil {
			beforeCleanup = hooks.BeforeNetworkRelease
		}
	}
	err := c.teardownRecordWithOptions(cleanupCtx, &record, teardownOptions{
		alreadyExited:           false,
		quiesceVolumes:          vmmLaunched,
		forceRWONeedsRecovery:   forceRWONeedsRecovery,
		pauseVolumesOnTeardown:  pauseVolumesOnTeardown,
		bestEffortPreStopCommit: true,
		beforeCleanup:           beforeCleanup,
	})
	if err != nil && errors.Is(err, ErrExitUnconfirmed) {
		record.RecoveryRequired = true
		record.BootRecoveryPending = true
		_ = c.store.Commit(cleanupCtx, record)
	}
}

// InspectSandbox observes one exact Sandbox attempt without side effects.
func (c *Coordinator) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	if identity.SandboxUID == "" {
		return nil, fmt.Errorf("%w: sandbox UID is required", runtimecontract.ErrInvalidConfig)
	}
	if err := c.validatePodScope(identity); err != nil {
		return nil, err
	}
	record, found, err := c.lookupExact(ctx, identity)
	if err != nil {
		return nil, err
	}
	if !found || record.Phase == InstancePhaseReaping || !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return nil, runtimecontract.ErrSandboxNotFound
	}
	return c.observeRecord(ctx, record, false), nil
}

// ListSandboxes returns the complete, scoped read-only inventory of managed
// Sandbox attempts. Any unreadable InstanceStore entry fails the entire call
// so callers never mistake a missing entry for an orphan.
func (c *Coordinator) ListSandboxes(ctx context.Context) ([]*runtimecontract.Sandbox, error) {
	records, err := c.store.List(ctx)
	if err != nil {
		return nil, err
	}
	sort.Slice(records, func(i, j int) bool {
		return records[i].Config.Identity.SandboxUID < records[j].Config.Identity.SandboxUID
	})
	sandboxes := make([]*runtimecontract.Sandbox, 0, len(records))
	for _, record := range records {
		if record.Phase == InstancePhaseReaping {
			continue
		}
		sandboxes = append(sandboxes, c.observeRecord(ctx, record, false))
	}
	return sandboxes, nil
}

func (c *Coordinator) observeRecord(ctx context.Context, record InstanceRecord, recovered bool) *runtimecontract.Sandbox {
	if record.Phase == InstancePhaseTerminalFailed {
		return projectSandbox(record, runtimeObservationFromVM(record, VMObservation{}, nil), recovered)
	}
	obs, inspectErr := c.vmm.Inspect(ctx, record.Attempt, bootParamsForRecord(record))
	if inspectErr == nil && obs.PID > 0 {
		record.PID = obs.PID
	}
	return projectSandbox(record, runtimeObservationFromVM(record, obs, inspectErr), recovered)
}

// DeleteSandbox verifies the exact SandboxIdentity inside the deletion
// boundary before any side effect, stops and cleans up the owned VM, releases
// every owned resource through its manager, and forgets the record only after
// all releases succeed. For an already-released TerminalFailed record,
// DeleteSandbox acts as the Controller's acknowledgement and forgets it.
func (c *Coordinator) DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	if identity.SandboxUID == "" {
		return fmt.Errorf("%w: sandbox UID is required", runtimecontract.ErrInvalidConfig)
	}
	if err := c.validatePodScope(identity); err != nil {
		return err
	}
	unlock, err := c.lockSandbox(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	defer unlock()

	record, found, err := c.lookupCurrent(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	if !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return fmt.Errorf("%w: delete target %s does not match durable attempt",
			ErrIdentityMismatch, identity.SandboxUID)
	}
	if record.Phase == InstancePhaseTerminalFailed && record.ResourcesReleased {
		return c.store.Forget(ctx, identity)
	}
	// If a paused checkpoint rollback failed while reacquiring SyncPause'd
	// volume locks, never resume/thaw the guest or block deletion waiting for
	// leases that the orphan reconciler may already have reclaimed: kill the
	// paused VMM directly and release volumes with NeedsRecovery=true.
	if record.CaptureFenced && (len(record.PausedVolumes) > 0 || record.PendingCheckpointExport != nil) {
		return c.teardownRecordWithOptions(ctx, &record, teardownOptions{
			alreadyExited:         false,
			quiesceVolumes:        false,
			forceRWONeedsRecovery: true,
		})
	}
	// Reconcile an active capture fence before stopping the VMM or releasing
	// resources so a quarantined capture is either cleanly recovered/aborted
	// (including re-acquiring any volume locks before resuming) or blocks
	// destructive teardown.
	if err := c.clearCaptureFenceForTeardownLocked(ctx, &record); err != nil {
		return err
	}
	if record.Phase == InstancePhasePreparing && isCheckpointResumePreparing(record) {
		if err := c.rePausePreparingCheckpointVolumes(ctx, record); err != nil {
			return err
		}
		return c.teardownRecordWithOptions(ctx, &record, teardownOptions{
			alreadyExited:     false,
			skipVolumeRelease: true,
		})
	}
	if record.RollbackCheckpointVolumes {
		return c.teardownRecordWithOptions(ctx, &record, teardownOptions{
			alreadyExited:          false,
			quiesceVolumes:         false,
			pauseVolumesOnTeardown: true,
		})
	}
	if record.Phase == InstancePhaseReaping {
		return c.teardownRecordWithOptions(ctx, &record, teardownOptions{
			alreadyExited:     true,
			skipVolumeRelease: len(record.PausedVolumes) > 0,
		})
	}
	return c.teardownRecord(ctx, &record, false, nil, false, "")
}

// StopAndMarkReaping executes the fast synchronous barrier of paused runtime
// release: it verifies the exact attempt identity, reconciles any capture
// fence, proves the VMM process has exited (immediately releasing guest RSS),
// and durably commits InstancePhaseReaping so a Fastlet restart reaps leftover
// resources without re-admitting the attempt as live.
func (c *Coordinator) StopAndMarkReaping(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	if identity.SandboxUID == "" {
		return fmt.Errorf("%w: sandbox UID is required", runtimecontract.ErrInvalidConfig)
	}
	if err := c.validatePodScope(identity); err != nil {
		return err
	}
	unlock, err := c.lockSandbox(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	defer unlock()

	record, found, err := c.lookupCurrent(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	if !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return fmt.Errorf("%w: reaping target %s does not match durable attempt",
			ErrIdentityMismatch, identity.SandboxUID)
	}
	if record.Phase == InstancePhaseTerminalFailed && record.ResourcesReleased {
		return c.store.Forget(ctx, identity)
	}
	if record.Phase == InstancePhaseReaping {
		return nil
	}
	// If CaptureFenced with PausedVolumes (aborted pause rollback), kill the
	// paused VMM directly without resuming/thawing and clear PausedVolumes so
	// ReapSandbox releases any remaining leases rather than preserving them.
	abortedPausedVolumes := record.CaptureFenced && len(record.PausedVolumes) > 0
	if !abortedPausedVolumes && record.PendingCheckpointExport == nil {
		if err := c.clearCaptureFenceForTeardownLocked(ctx, &record); err != nil {
			return err
		}
	}
	if err := c.vmm.Stop(ctx, record.Attempt); err != nil {
		return fmt.Errorf("%w: %w", ErrExitUnconfirmed, err)
	}
	record.Phase = InstancePhaseReaping
	record.PendingCheckpointExport = nil
	record.PID = 0
	record.CaptureFenced = false
	record.PausedForCheckpoint = ""
	if abortedPausedVolumes {
		record.PausedVolumes = nil
	}
	record.RecoveryRequired = false
	record.BootRecoveryPending = false
	return c.store.Commit(ctx, record)
}

// ReapSandbox executes the asynchronous resource reclamation half of paused
// runtime release (VMM.Cleanup, infra/cgroup/network/disk/OCI release, and
// InstanceStore.Forget) for an attempt previously marked InstancePhaseReaping.
func (c *Coordinator) ReapSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	if identity.SandboxUID == "" {
		return fmt.Errorf("%w: sandbox UID is required", runtimecontract.ErrInvalidConfig)
	}
	if err := c.validatePodScope(identity); err != nil {
		return err
	}
	unlock, err := c.lockSandbox(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	defer unlock()

	record, found, err := c.lookupCurrent(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	if !found || !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return nil
	}
	return c.teardownRecordWithOptions(ctx, &record, teardownOptions{
		alreadyExited:     record.Phase == InstancePhaseReaping,
		skipVolumeRelease: len(record.PausedVolumes) > 0,
	})
}

// teardownRecord executes the shared FSEP-0006 cleanup pipeline:
//
//	Stop (unless exit already confirmed) -> [Commit TerminalFailed] ->
//	[beforeCleanup] -> VMM.Cleanup -> Release(infra, cgroup, slot, disk, boot) ->
//	[Commit ResourcesReleased | Forget]
type teardownOptions struct {
	alreadyExited           bool
	quiesceVolumes          bool
	forceRWONeedsRecovery   bool
	skipVolumeRelease       bool
	pauseVolumesOnTeardown  bool
	bestEffortPreStopCommit bool
	beforeCleanup           func(context.Context) error
	retainTerminal          bool
	terminalMessage         string
}

func (c *Coordinator) teardownRecord(
	ctx context.Context,
	record *InstanceRecord,
	alreadyExited bool,
	beforeCleanup func(context.Context) error,
	retainTerminal bool,
	terminalMessage string,
) error {
	return c.teardownRecordWithOptions(ctx, record, teardownOptions{
		alreadyExited:   alreadyExited,
		quiesceVolumes:  !alreadyExited && len(record.PausedVolumes) == 0 && (record.Phase == InstancePhaseRunning || record.Phase == InstancePhaseStarting || record.Phase == InstancePhaseTerminalFailed),
		beforeCleanup:   beforeCleanup,
		retainTerminal:  retainTerminal,
		terminalMessage: terminalMessage,
	})
}

type rwoRecoveryDisposition struct {
	all    bool
	claims map[string]struct{}
}

func (d rwoRecoveryDisposition) needsRecovery(claimName string, readOnly bool) bool {
	if readOnly {
		return false
	}
	if d.all {
		return true
	}
	_, ok := d.claims[claimName]
	return ok
}

func persistedRWORecovery(record InstanceRecord) rwoRecoveryDisposition {
	if record.RWORecoveryAll {
		return rwoRecoveryDisposition{all: true}
	}
	if len(record.RWORecoveryClaims) == 0 {
		return rwoRecoveryDisposition{}
	}
	claims := make(map[string]struct{}, len(record.RWORecoveryClaims))
	for _, claim := range record.RWORecoveryClaims {
		if claim != "" {
			claims[claim] = struct{}{}
		}
	}
	return rwoRecoveryDisposition{claims: claims}
}

func mergeRWORecovery(a, b rwoRecoveryDisposition) rwoRecoveryDisposition {
	if a.all || b.all {
		return rwoRecoveryDisposition{all: true}
	}
	if len(a.claims) == 0 && len(b.claims) == 0 {
		return rwoRecoveryDisposition{}
	}
	merged := make(map[string]struct{}, len(a.claims)+len(b.claims))
	for claim := range a.claims {
		merged[claim] = struct{}{}
	}
	for claim := range b.claims {
		merged[claim] = struct{}{}
	}
	return rwoRecoveryDisposition{claims: merged}
}

func applyRWORecoveryToRecord(record *InstanceRecord, d rwoRecoveryDisposition) bool {
	if d.all {
		changed := !record.RWORecoveryAll || len(record.RWORecoveryClaims) != 0
		record.RWORecoveryAll = true
		record.RWORecoveryClaims = nil
		return changed
	}
	if len(d.claims) == 0 {
		return false
	}
	sorted := make([]string, 0, len(d.claims))
	for claim := range d.claims {
		sorted = append(sorted, claim)
	}
	sort.Strings(sorted)
	if slices.Equal(record.RWORecoveryClaims, sorted) {
		return false
	}
	record.RWORecoveryClaims = sorted
	return true
}

func (c *Coordinator) teardownRecordWithOptions(
	ctx context.Context,
	record *InstanceRecord,
	opts teardownOptions,
) error {
	rwoRecovery := mergeRWORecovery(
		persistedRWORecovery(*record),
		c.quiesceVolumesBeforeTeardown(ctx, *record, opts),
	)
	if !opts.skipVolumeRelease && !opts.pauseVolumesOnTeardown {
		// Persist any newly discovered RWO recovery fence before VMM.Stop so a
		// failed stop or crashed teardown retry can never erase recovery state
		// after guest mounts have already been lazy-detached.
		if applyRWORecoveryToRecord(record, rwoRecovery) && !opts.alreadyExited {
			if err := c.store.Commit(ctx, *record); err != nil && !opts.bestEffortPreStopCommit {
				return err
			}
		}
	}

	if !opts.alreadyExited {
		if err := c.vmm.Stop(ctx, record.Attempt); err != nil {
			return fmt.Errorf("%w: %w", ErrExitUnconfirmed, err)
		}
	}

	if opts.retainTerminal && (record.Phase != InstancePhaseTerminalFailed || record.RecoveryRequired || record.BootRecoveryPending || record.CaptureFenced) {
		record.Phase = InstancePhaseTerminalFailed
		if opts.terminalMessage != "" {
			record.FailureMessage = opts.terminalMessage
		}
		record.RecoveryRequired = false
		record.BootRecoveryPending = false
		record.CaptureFenced = false
		record.PausedForCheckpoint = ""
		if !opts.skipVolumeRelease {
			record.PausedVolumes = nil
		}
		if err := c.store.Commit(ctx, *record); err != nil {
			return err
		}
	}

	if opts.beforeCleanup != nil {
		if err := opts.beforeCleanup(ctx); err != nil {
			return err
		}
	}

	if err := c.vmm.Cleanup(ctx, record.Attempt); err != nil {
		return err
	}
	if err := c.releaseOwnedResources(ctx, *record, rwoRecovery, opts); err != nil {
		return err
	}

	if opts.retainTerminal {
		record.ResourcesReleased = true
		record.PID = 0
		record.Allocation = fastletapi.RuntimeAllocation{}
		return c.store.Commit(ctx, *record)
	}
	return c.store.Forget(ctx, record.Config.Identity)
}

func (c *Coordinator) releaseOwnedResources(ctx context.Context, record InstanceRecord, rwoRecovery rwoRecoveryDisposition, opts teardownOptions) error {
	var releaseErrs []error
	switch {
	case opts.skipVolumeRelease:
		// Checkpoint pause already transitioned volume leases to Paused via
		// SyncPause; keep leases/*.json intact while reaping local VMM state.
	case opts.pauseVolumesOnTeardown:
		if err := c.syncPauseRollbackVolumes(ctx, record); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	default:
		if err := c.releaseVolumes(ctx, record, rwoRecovery, record.Config.Desired.Volumes); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	if c.infra != nil {
		if err := c.infra.RemoveInstance(&record.Config); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	if c.cgroups != nil {
		if err := c.cgroups.RemoveSandbox(record.Config.Identity.SandboxUID); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	if c.network != nil {
		if err := c.network.Release(ctx, c.networkOwner(record.Config.Identity)); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	if record.SeparateDisk != nil && c.storage != nil {
		if err := c.storage.Release(ctx, record.SeparateDisk.Ref); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	if err := c.artifacts.ReleaseBoot(ctx, record.Attempt); err != nil {
		releaseErrs = append(releaseErrs, err)
	}
	return errors.Join(releaseErrs...)
}

func (c *Coordinator) releaseVolumes(
	ctx context.Context,
	record InstanceRecord,
	rwoRecovery rwoRecoveryDisposition,
	extraSpecs []fastletapi.SandboxVolumeSpec,
) (retErr error) {
	deleteOnTerm := make(map[string]bool, len(record.Config.Desired.Volumes))
	desiredReadOnly := make(map[string]bool, len(record.Config.Desired.Volumes))
	for _, spec := range record.Config.Desired.Volumes {
		deleteOnTerm[spec.ClaimName] = spec.DeleteOnTermination
		desiredReadOnly[spec.ClaimName] = spec.ReadOnly
	}

	type releaseTarget struct {
		claimName string
		readOnly  bool
	}
	seen := make(map[string]struct{}, len(record.Volumes)+len(extraSpecs))
	targets := make([]releaseTarget, 0, len(record.Volumes)+len(extraSpecs))
	for i := len(record.Volumes) - 1; i >= 0; i-- {
		att := record.Volumes[i]
		if att.ClaimName == "" {
			continue
		}
		if _, dup := seen[att.ClaimName]; dup {
			continue
		}
		seen[att.ClaimName] = struct{}{}
		targets = append(targets, releaseTarget{claimName: att.ClaimName, readOnly: att.ReadOnly})
	}
	for i := len(extraSpecs) - 1; i >= 0; i-- {
		spec := extraSpecs[i]
		if spec.ClaimName == "" {
			continue
		}
		if _, dup := seen[spec.ClaimName]; dup {
			continue
		}
		seen[spec.ClaimName] = struct{}{}
		targets = append(targets, releaseTarget{claimName: spec.ClaimName, readOnly: desiredReadOnly[spec.ClaimName]})
	}
	if len(targets) == 0 {
		return nil
	}
	ctx, span := observability.Start(
		ctx,
		"fastlet.volume.release",
		attribute.Int("fast_sandbox.volume_count", len(targets)),
	)
	defer func() { observability.End(span, retErr) }()
	if c.volumeDriver == nil {
		return fmt.Errorf("%w: sandbox %s has %d owned volume claim(s) but no VolumeDriver is configured",
			runtimecontract.ErrRuntimeCapabilityUnavailable, record.Config.Identity.SandboxUID, len(targets))
	}

	var releaseErrs []error
	for _, target := range targets {
		opts := volumecontract.ReleaseOptions{
			DeleteOnTermination: deleteOnTerm[target.claimName],
			NeedsRecovery:       rwoRecovery.needsRecovery(target.claimName, target.readOnly),
		}
		if err := c.volumeDriver.Release(ctx, record.Config.Identity, target.claimName, opts); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	return errors.Join(releaseErrs...)
}

func (c *Coordinator) quiesceVolumesBeforeTeardown(
	ctx context.Context,
	record InstanceRecord,
	opts teardownOptions,
) rwoRecoveryDisposition {
	if len(record.Volumes) == 0 || !hasRWOVolume(record.Volumes) {
		return rwoRecoveryDisposition{}
	}
	if opts.forceRWONeedsRecovery {
		return rwoRecoveryDisposition{all: true}
	}
	if opts.alreadyExited {
		// An unexpected exit skipped guest unmount; mark RWO volumes for recovery.
		return rwoRecoveryDisposition{all: record.Phase == InstancePhaseRunning || record.Phase == InstancePhaseTerminalFailed}
	}
	if !opts.quiesceVolumes {
		return rwoRecoveryDisposition{}
	}
	quiescer, ok := c.vmm.(VMMVolumeQuiescer)
	if !ok {
		return rwoRecoveryDisposition{all: record.Phase == InstancePhaseTerminalFailed}
	}
	res, err := quiescer.QuiesceVolumesForStop(ctx, record.Attempt, bootParamsForRecord(record), record.Volumes)
	if err != nil {
		klog.FromContext(ctx).Info("pre-stop guest volume quiesce failed; flagging RWO volumes for recovery",
			"sandboxUID", record.Config.Identity.SandboxUID, "err", err)
		return rwoRecoveryDisposition{all: true}
	}
	return resolveQuiesceRecoveryDisposition(ctx, record.Config.Identity.SandboxUID, record.Volumes, res)
}

func resolveQuiesceRecoveryDisposition(
	ctx context.Context,
	sandboxUID string,
	volumes []volumecontract.PersistedVolumeAttachment,
	res VolumeQuiesceResult,
) rwoRecoveryDisposition {
	if res.AllRWONeedRecovery {
		klog.FromContext(ctx).Info("pre-stop guest volume quiesce reported unattributed busy RWO mount; flagging all RWO volumes for recovery",
			"sandboxUID", sandboxUID, "busyMounts", res.BusyMountDiagnostics)
		return rwoRecoveryDisposition{all: true}
	}
	if len(res.NeedsRecoveryFSUUIDs) == 0 {
		return rwoRecoveryDisposition{}
	}
	rwoClaimsByUUID := make(map[string][]string, len(volumes))
	for _, att := range volumes {
		if att.ReadOnly || att.ClaimName == "" {
			continue
		}
		if uuid := strings.ToLower(strings.TrimSpace(att.FSUUID)); uuid != "" {
			rwoClaimsByUUID[uuid] = append(rwoClaimsByUUID[uuid], att.ClaimName)
		}
	}
	dirtyClaims := make(map[string]struct{}, len(res.NeedsRecoveryFSUUIDs))
	for _, rawUUID := range res.NeedsRecoveryFSUUIDs {
		uuid := strings.ToLower(strings.TrimSpace(rawUUID))
		claims := rwoClaimsByUUID[uuid]
		if uuid == "" || len(claims) == 0 {
			klog.FromContext(ctx).Info("pre-stop guest volume quiesce reported unmatched busy RWO fsUuid; flagging all RWO volumes for recovery",
				"sandboxUID", sandboxUID, "fsUuid", rawUUID, "busyMounts", res.BusyMountDiagnostics)
			return rwoRecoveryDisposition{all: true}
		}
		for _, claim := range claims {
			dirtyClaims[claim] = struct{}{}
		}
	}
	claimList := make([]string, 0, len(dirtyClaims))
	for claim := range dirtyClaims {
		claimList = append(claimList, claim)
	}
	sort.Strings(claimList)
	klog.FromContext(ctx).Info("pre-stop guest volume quiesce lazy-detached busy RWO volume(s); flagging for recovery",
		"sandboxUID", sandboxUID, "claims", claimList, "busyMounts", res.BusyMountDiagnostics)
	return rwoRecoveryDisposition{claims: dirtyClaims}
}

func (c *Coordinator) clearCaptureFenceForTeardownLocked(ctx context.Context, record *InstanceRecord) error {
	if !record.CaptureFenced {
		return nil
	}
	if c.vmmState == nil {
		return ErrCaptureFenced
	}
	if err := c.ensureVolumeLocksBeforeRecoverCapture(ctx, record); err != nil {
		_ = c.store.Commit(ctx, *record)
		return fmt.Errorf("%w: %w", ErrCaptureFenced, err)
	}
	if recErr := c.vmmState.RecoverCapture(ctx, record.Attempt); recErr != nil {
		return fmt.Errorf("%w: %w", ErrCaptureFenced, recErr)
	}
	record.CaptureFenced = false
	record.PausedForCheckpoint = ""
	record.PausedVolumes = nil
	return c.store.Commit(ctx, *record)
}

func (c *Coordinator) syncPauseRollbackVolumes(ctx context.Context, record InstanceRecord) error {
	if len(record.Volumes) == 0 {
		return nil
	}
	handles := make([]volumecontract.PausedVolumeHandle, 0, len(record.Volumes))
	for _, att := range record.Volumes {
		if att.ClaimName == "" {
			continue
		}
		handles = append(handles, volumecontract.PausedVolumeHandle{
			ClaimName:   att.ClaimName,
			FSUUID:      att.FSUUID,
			ReadOnly:    att.ReadOnly,
			CacheType:   att.CacheType,
			VolumeEpoch: att.VolumeEpoch,
		})
	}
	return c.rePauseCheckpointVolumeHandles(ctx, record.Config.Identity, handles)
}

func (c *Coordinator) rePauseCheckpointVolumeHandles(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	handles []volumecontract.PausedVolumeHandle,
) error {
	if len(handles) == 0 {
		return nil
	}
	if c.volumeDriver == nil {
		return fmt.Errorf("%w: sandbox %s has %d checkpoint volume claim(s) but no VolumeDriver is configured",
			runtimecontract.ErrRuntimeCapabilityUnavailable, identity.SandboxUID, len(handles))
	}
	var errs []error
	for i := len(handles) - 1; i >= 0; i-- {
		handle := handles[i]
		if handle.ClaimName == "" {
			continue
		}
		persisted := volumecontract.PersistedVolumeAttachment{
			ClaimName:   handle.ClaimName,
			FSUUID:      handle.FSUUID,
			ReadOnly:    handle.ReadOnly,
			CacheType:   handle.CacheType,
			VolumeEpoch: handle.VolumeEpoch,
		}
		// Recover before SyncPause so restart recovery (Starting/Preparing
		// crashes with no in-memory lock handle) and uncertain PrepareResume
		// failures (lease written Running before trailing error) reacquire the
		// lock handle before transitioning the lease back to Paused.
		if _, err := c.volumeDriver.Recover(ctx, identity, persisted); err != nil {
			// Skip definitive pre-acquisition rejections: PrepareResume never
			// installed a handle or mutated the lease on these errors, so
			// rollback, DeleteSandbox, and startup recovery must still clean up
			// the failed attempt while continuing to re-pause earlier claims.
			if errors.Is(err, volumecontract.ErrVolumeIdentityFenced) ||
				errors.Is(err, volumecontract.ErrVolumeNotPrepared) ||
				errors.Is(err, volumecontract.ErrVolumeNotFound) ||
				errors.Is(err, volumecontract.ErrVolumeInUse) ||
				errors.Is(err, volumecontract.ErrVolumeEpochMismatch) ||
				errors.Is(err, volumecontract.ErrVolumeFSUUIDMismatch) ||
				errors.Is(err, volumecontract.ErrVolumeRecoveryRequired) {
				continue
			}
			errs = append(errs, fmt.Errorf("recover checkpoint volume %q for re-pause: %w", handle.ClaimName, err))
			continue
		}
		if _, err := c.volumeDriver.SyncPause(ctx, identity, handle.ClaimName); err != nil {
			errs = append(errs, fmt.Errorf("re-pause checkpoint volume %q: %w", handle.ClaimName, err))
		}
	}
	return errors.Join(errs...)
}

func hasVolumes(record InstanceRecord) bool {
	return len(record.Volumes) > 0 || len(record.Config.Desired.Volumes) > 0
}

func hasRWOVolume(volumes []volumecontract.PersistedVolumeAttachment) bool {
	for _, vol := range volumes {
		if !vol.ReadOnly {
			return true
		}
	}
	return false
}

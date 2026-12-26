package directvm

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"syscall"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type recoveredEntry struct {
	sandbox   *runtimecontract.Sandbox
	slotOwner fastletnetwork.Owner
	hasSlot   bool
}

// Recover reconciles the Pod-scoped inventory after a Fastlet restart:
//   - Any unreadable InstanceStore inventory aborts before destructive network
//     slot reconciliation runs.
//   - Verified, unfenced attempts restore artifact protection and are adopted.
//   - Known-owner fenced or uncertain attempts restore artifact protection,
//     retain any separate disk and verified bound slot owner, and are returned
//     with RecoveryRequired=true so Fastlet preserves capacity and cache pins.
//   - Confirmed exits run VMM.Cleanup and resource release; required terminal
//     records survive resource release until Controller acknowledgement via
//     DeleteSandbox.
func (c *Coordinator) Recover(ctx context.Context) ([]*runtimecontract.Sandbox, error) {
	records, err := c.store.List(ctx)
	if err != nil {
		return nil, err
	}
	sort.Slice(records, func(i, j int) bool {
		return records[i].Config.Identity.SandboxUID < records[j].Config.Identity.SandboxUID
	})

	recovered := make([]*runtimecontract.Sandbox, 0, len(records))
	activeSlotOwners := make([]fastletnetwork.Owner, 0, len(records))

	for _, rec := range records {
		entry, err := c.recoverRecord(ctx, rec)
		if err != nil {
			return nil, err
		}
		if entry.sandbox != nil {
			recovered = append(recovered, entry.sandbox)
		}
		if entry.hasSlot {
			activeSlotOwners = append(activeSlotOwners, entry.slotOwner)
		}
	}

	if c.network != nil {
		if err := c.network.Reconcile(ctx, activeSlotOwners); err != nil {
			return nil, err
		}
	}
	return recovered, nil
}

func (c *Coordinator) recoverRecord(
	ctx context.Context,
	record InstanceRecord,
) (recoveredEntry, error) {
	uid := record.Config.Identity.SandboxUID
	unlock, err := c.lockSandbox(ctx, uid)
	if err != nil {
		return recoveredEntry{}, err
	}
	defer unlock()

	// Re-read inside the per-UID lock so we act on the latest committed state.
	latest, found, err := c.lookupCurrent(ctx, uid)
	if err != nil {
		return recoveredEntry{}, err
	}
	if !found {
		return recoveredEntry{}, nil
	}
	record = latest

	switch record.Phase {
	case InstancePhaseTerminalFailed:
		return c.recoverTerminalFailedLocked(ctx, record)
	case InstancePhasePreparing:
		return c.recoverPreparingLocked(ctx, record)
	case InstancePhaseReaping:
		return c.recoverReapingLocked(ctx, record)
	default:
		return c.recoverActiveLocked(ctx, record)
	}
}

func (c *Coordinator) recoverTerminalFailedLocked(
	ctx context.Context,
	record InstanceRecord,
) (recoveredEntry, error) {
	if record.ResourcesReleased {
		return recoveredEntry{
			sandbox: projectSandbox(record, runtimeObservationFromVM(record, VMObservation{}, nil), true),
		}, nil
	}

	obs, inspectErr := c.vmm.Inspect(ctx, record.Attempt, bootParamsForRecord(record))
	alreadyExited := inspectErr == nil && obs.State == VMProcessExited
	if err := c.teardownRecordWithOptions(ctx, &record, terminalTeardownOptions(record, alreadyExited)); err != nil {
		return recoveredEntry{}, err
	}
	return recoveredEntry{
		sandbox: projectSandbox(record, runtimeObservationFromVM(record, VMObservation{}, nil), true),
	}, nil
}

// terminalTeardownOptions reclaims a TerminalFailed attempt while keeping the
// volume leases its checkpoint still needs: leases already Paused are left
// alone, and those of a rolled-back checkpoint restore are paused again.
func terminalTeardownOptions(record InstanceRecord, alreadyExited bool) teardownOptions {
	preservePaused := !record.CaptureFenced && len(record.PausedVolumes) > 0
	return teardownOptions{
		alreadyExited:          alreadyExited,
		quiesceVolumes:         !alreadyExited && !preservePaused && !record.RollbackCheckpointVolumes,
		skipVolumeRelease:      preservePaused,
		pauseVolumesOnTeardown: record.RollbackCheckpointVolumes,
		retainTerminal:         true,
		terminalMessage:        record.FailureMessage,
	}
}

// recoverPreparingLocked reconciles an attempt that crashed before Starting
// was persisted (including a lost PrepareBoot result where record.Prepared is
// nil, or a crash after SeparateDisk ownership was persisted). RecoverBoot and
// InstanceStorage.Recover rediscover any attached/prepared disks before
// teardownRecord releases them by owner.
func (c *Coordinator) recoverPreparingLocked(
	ctx context.Context,
	record InstanceRecord,
) (recoveredEntry, error) {
	if err := c.artifacts.RecoverBoot(ctx, record.Attempt, record.Source, record.Prepared); err != nil {
		return recoveredEntry{}, err
	}
	if record.SeparateDisk != nil && c.storage != nil {
		recoveredDisk, err := c.storage.Recover(ctx, record.SeparateDisk.Ref)
		switch {
		case err == nil:
			record.SeparateDisk = &recoveredDisk
		case errors.Is(err, os.ErrNotExist):
			// The disk was never created or a failed rollback already deleted
			// it. Teardown releases by the persisted ref, which tolerates a
			// missing file, so the remaining resources can still be released.
		default:
			return recoveredEntry{}, err
		}
	}
	// A Preparing checkpoint resume never launched the guest. Never call
	// VolumeDriver.Release (which would destroy Paused leases or DeleteOnTermination
	// claims): instead, re-pause any claims already acquired by this attempt
	// and skip volume release during teardown.
	if isCheckpointResumePreparing(record) {
		if err := c.rePausePreparingCheckpointVolumes(ctx, record); err != nil {
			return recoveredEntry{}, err
		}
		if err := c.teardownRecordWithOptions(ctx, &record, teardownOptions{
			alreadyExited:     false,
			skipVolumeRelease: true,
		}); err != nil {
			return recoveredEntry{}, err
		}
		return recoveredEntry{}, nil
	}
	if err := c.teardownRecord(ctx, &record, false, nil, false, ""); err != nil {
		return recoveredEntry{}, err
	}
	return recoveredEntry{}, nil
}

func isCheckpointResumePreparing(record InstanceRecord) bool {
	if record.Prepared != nil && record.Prepared.Boot.Kind == BootKindCheckpoint {
		return true
	}
	return record.Config.Desired.Restore != nil
}

func (c *Coordinator) rePausePreparingCheckpointVolumes(ctx context.Context, record InstanceRecord) error {
	if record.Prepared == nil || len(record.Prepared.PausedVolumes) == 0 {
		return nil
	}
	return c.rePauseCheckpointVolumeHandles(ctx, record.Config.Identity, record.Prepared.PausedVolumes)
}

// recoverReapingLocked finishes tearing down an attempt that was detached for
// background reaping before a Fastlet restart. Teardown runs directly without
// RecoverBoot/InstanceStorage.Recover so already-deleted writable disks or OCI
// homes remain idempotent across partial-reap crashes, while still confirming
// VMM exit defensively and never re-admitting the attempt as a live Sandbox.
func (c *Coordinator) recoverReapingLocked(
	ctx context.Context,
	record InstanceRecord,
) (recoveredEntry, error) {
	if err := c.teardownRecordWithOptions(ctx, &record, teardownOptions{
		alreadyExited:     false,
		skipVolumeRelease: len(record.PausedVolumes) > 0,
	}); err != nil {
		return recoveredEntry{}, err
	}
	return recoveredEntry{}, nil
}

func (c *Coordinator) recoverActiveLocked(
	ctx context.Context,
	record InstanceRecord,
) (recoveredEntry, error) {
	obs, inspectErr := c.vmm.Inspect(ctx, record.Attempt, bootParamsForRecord(record))

	// A Starting record with attached volumes crashed before drive attachment,
	// MountVolumes, and MarkMounted were confirmed. Never promote it to Running
	// on VMM liveness alone (which could adopt a Golden restore without volumes
	// or strand a RootfsOnly guest at the fsb.vol_init=1 barrier): tear it down
	// conservatively with NeedsRecovery=true for RWO volumes so the Controller
	// can recreate cleanly.
	if isInterruptedVolumeStart(record) {
		return c.recoverInterruptedVolumeStartLocked(ctx, record, obs, inspectErr)
	}

	// Preserve an intentional checkpoint pause across same-Pod Fastlet
	// restarts only when a durable, generation-fenced recovery handle exists
	// for that checkpoint. Fail closed on handle lookup errors; if the crash
	// occurred before any handle was persisted, fall through to RecoverCapture
	// so the source VM resumes instead of stranding paused without a task.
	if unexpectedCheckpointObservation(record, obs, inspectErr) {
		return c.holdFencedAttemptLocked(ctx, record, obs, ErrCaptureFenced)
	}
	if isIntentionalCheckpointPause(record, obs, inspectErr) {
		hasHandle, handleErr := c.hasCheckpointRecoveryHandle(ctx, record.Config.Identity, record.PausedForCheckpoint)
		if handleErr != nil {
			return c.holdFencedAttemptLocked(ctx, record, obs, handleErr)
		}
		if hasHandle {
			return c.adoptIntentionalCheckpointPauseLocked(ctx, record, obs)
		}
	}

	// Resolve interrupted capture fences before classifying the attempt.
	if c.hasCaptureEvidence(record, obs, inspectErr) {
		resolvedObs, resolvedErr, hold, err := c.recoverInterruptedCaptureLocked(ctx, &record, obs, inspectErr)
		if err != nil {
			return recoveredEntry{}, err
		}
		if hold {
			return c.holdFencedAttemptLocked(ctx, record, resolvedObs, resolvedErr)
		}
		obs, inspectErr = resolvedObs, resolvedErr
	}

	if inspectErr == nil && obs.State == VMProcessExited {
		return c.recoverConfirmedExitLocked(ctx, record, obs)
	}
	if isAdoptableRunning(record, obs, inspectErr) {
		return c.adoptVerifiedRunningLocked(ctx, record, obs)
	}
	return c.holdFencedAttemptLocked(ctx, record, obs, inspectErr)
}

func (c *Coordinator) hasCaptureEvidence(record InstanceRecord, obs VMObservation, inspectErr error) bool {
	return record.CaptureFenced || (inspectErr == nil && (obs.CaptureInFlight || obs.State == VMProcessPaused))
}

// recoverSourceCapture is only for an abandoned capture on the original
// VM. The caller holds the lifecycle lock and has reacquired volume leases.
// Never thaw on a partial/unknown abort. A crash before the next Commit
// simply repeats the same idempotent abort.
func (c *Coordinator) recoverSourceCapture(ctx context.Context, record *InstanceRecord) error {
	if pending := record.PendingCheckpointExport; pending != nil {
		mover, ok := c.stateMover.(runtimecontract.CheckpointStateMover)
		if !ok {
			return fmt.Errorf("abort checkpoint export: %w", runtimecontract.ErrRuntimeCapabilityUnavailable)
		}
		source := runtimecontract.StateTransferIdentity{Identity: record.Config.Identity, Network: record.Allocation.Network}
		if err := mover.AbortCheckpointExport(ctx, source, *pending); err != nil {
			return fmt.Errorf("abort checkpoint export %s: %w", pending.UID, err)
		}
	}
	if err := c.vmmState.RecoverCapture(ctx, record.Attempt); err != nil {
		return err
	}
	record.PendingCheckpointExport = nil
	return nil
}

func (c *Coordinator) recoverInterruptedCaptureLocked(
	ctx context.Context,
	record *InstanceRecord,
	obs VMObservation,
	inspectErr error,
) (VMObservation, error, bool, error) {
	if c.vmmState == nil {
		if inspectErr == nil && obs.State == VMProcessExited {
			return obs, inspectErr, false, nil
		}
		return obs, inspectErr, true, nil
	}
	if err := c.ensureVolumeLocksBeforeRecoverCapture(ctx, record); err != nil {
		record.CaptureFenced = true
		return obs, err, true, nil
	}
	if recErr := c.recoverSourceCapture(ctx, record); recErr != nil {
		record.CaptureFenced = true
		return obs, recErr, true, nil
	}
	if record.CaptureFenced || record.PausedForCheckpoint != "" || len(record.PausedVolumes) > 0 {
		record.CaptureFenced = false
		record.PausedForCheckpoint = ""
		record.PausedVolumes = nil
		if err := c.store.Commit(ctx, *record); err != nil {
			return VMObservation{}, nil, false, err
		}
	}
	nextObs, nextErr := c.vmm.Inspect(ctx, record.Attempt, bootParamsForRecord(*record))
	return nextObs, nextErr, false, nil
}

func (c *Coordinator) recoverConfirmedExitLocked(
	ctx context.Context,
	record InstanceRecord,
	obs VMObservation,
) (recoveredEntry, error) {
	retainTerminal := record.Phase == InstancePhaseRunning || record.PID > 0
	msg := obs.Message
	if msg == "" {
		msg = "sandbox VMM exited before recovery"
	}
	// If the VMM exited after an accepted checkpoint pause already persisted
	// PausedForCheckpoint and PausedVolumes (for example, a Fastlet crash right
	// after StopAndMarkReaping killed the VMM before committing Reaping), keep
	// the checkpoint's Paused volume leases intact instead of releasing them.
	preservePausedCheckpointVolumes := record.PausedForCheckpoint != "" && !record.CaptureFenced && len(record.PausedVolumes) > 0
	if err := c.teardownRecordWithOptions(ctx, &record, teardownOptions{
		alreadyExited:     true,
		skipVolumeRelease: preservePausedCheckpointVolumes,
		retainTerminal:    retainTerminal,
		terminalMessage:   msg,
	}); err != nil {
		return recoveredEntry{}, err
	}
	if !retainTerminal {
		return recoveredEntry{}, nil
	}
	return recoveredEntry{
		sandbox: projectSandbox(record, runtimeObservationFromVM(record, VMObservation{}, nil), true),
	}, nil
}

func (c *Coordinator) hasCheckpointRecoveryHandle(
	ctx context.Context,
	identity fastletapi.SandboxIdentity,
	checkpointID string,
) (bool, error) {
	checker, ok := c.artifacts.(CheckpointRecoveryHandleChecker)
	if !ok {
		return true, nil
	}
	return checker.HasCheckpointRecoveryHandle(ctx, identity, checkpointID)
}

// A process observation cannot authorize aborting an accepted checkpoint.
// Leave unexpected states to explicit, checkpoint-scoped reconciliation.
func unexpectedCheckpointObservation(record InstanceRecord, obs VMObservation, inspectErr error) bool {
	return record.PendingCheckpointExport != nil && record.PausedForCheckpoint != "" && !record.CaptureFenced &&
		(inspectErr != nil || (obs.State != VMProcessExited && !isIntentionalCheckpointPause(record, obs, inspectErr)))
}

func isIntentionalCheckpointPause(record InstanceRecord, obs VMObservation, inspectErr error) bool {
	// Do not require !record.RecoveryRequired: a prior startup attempt may have
	// set RecoveryRequired=true on a transient Inspect/handle error while
	// retaining PausedForCheckpoint, and repeated startup recovery must still
	// revalidate the handle instead of falling through to RecoverCapture.
	return !record.BootRecoveryPending && observedCheckpointPause(record, obs, inspectErr)
}

func observedCheckpointPause(record InstanceRecord, obs VMObservation, inspectErr error) bool {
	return record.PausedForCheckpoint != "" && !record.CaptureFenced &&
		inspectErr == nil &&
		obs.State == VMProcessPaused &&
		!obs.CaptureInFlight
}

func (c *Coordinator) adoptIntentionalCheckpointPauseLocked(
	ctx context.Context,
	record InstanceRecord,
	obs VMObservation,
) (recoveredEntry, error) {
	volumesChanged, err := c.restoreProtectionLocked(ctx, &record, len(record.PausedVolumes) > 0)
	if err != nil {
		return recoveredEntry{}, err
	}
	slotOwner, hasSlot, err := c.verifiedSlotOwner(record)
	if err != nil {
		return recoveredEntry{}, err
	}
	if volumesChanged || record.RecoveryRequired || (obs.PID > 0 && record.PID != obs.PID) {
		record.RecoveryRequired = false
		if obs.PID > 0 {
			record.PID = obs.PID
		}
		if err := c.store.Commit(ctx, record); err != nil {
			return recoveredEntry{}, err
		}
	}
	return recoveredEntry{
		sandbox:   projectSandbox(record, runtimeObservationFromVM(record, obs, nil), true),
		slotOwner: slotOwner,
		hasSlot:   hasSlot,
	}, nil
}

func (c *Coordinator) recoverInterruptedVolumeStartLocked(
	ctx context.Context,
	record InstanceRecord,
	obs VMObservation,
	inspectErr error,
) (recoveredEntry, error) {
	alreadyExited := inspectErr == nil && obs.State == VMProcessExited
	preservePaused := canRePauseInterruptedStart(record)
	err := c.teardownRecordWithOptions(ctx, &record, teardownOptions{
		alreadyExited:          alreadyExited,
		quiesceVolumes:         false,
		forceRWONeedsRecovery:  !preservePaused,
		pauseVolumesOnTeardown: preservePaused,
	})
	if err != nil {
		if errors.Is(err, ErrExitUnconfirmed) {
			return c.holdFencedAttemptLocked(ctx, record, obs, err)
		}
		return recoveredEntry{}, err
	}
	return recoveredEntry{}, nil
}

// isInterruptedVolumeStart reports whether a volume attempt never reached
// Running. A start in progress holds the per-UID lock throughout, so a Starting
// record read under that lock was left behind.
func isInterruptedVolumeStart(record InstanceRecord) bool {
	return record.Phase == InstancePhaseStarting && hasVolumes(record)
}

// canRePauseInterruptedStart reports whether the volume leases of an interrupted
// start can go back to Paused. A Fastlet crash during Starting on an RWO
// checkpoint resume may have left the guest running and writing to disk.ext4;
// only re-pause when RollbackCheckpointVolumes was durably recorded before vCPUs
// resumed or for ROX-only checkpoint restores.
func canRePauseInterruptedStart(record InstanceRecord) bool {
	return record.RollbackCheckpointVolumes ||
		(record.Prepared != nil && record.Prepared.Boot.Kind == BootKindCheckpoint && !hasRWOVolume(record.Volumes))
}

// reconcileInterruptedVolumeStartLocked retries the Stop that startup recovery
// could not confirm, then records the attempt as failed so terminal cleanup
// reclaims its resources.
func (c *Coordinator) reconcileInterruptedVolumeStartLocked(ctx context.Context, record InstanceRecord) error {
	if err := c.vmm.Stop(ctx, record.Attempt); err != nil {
		return fmt.Errorf("%w: %w", ErrExitUnconfirmed, err)
	}
	record.RollbackCheckpointVolumes = canRePauseInterruptedStart(record)
	return c.commitExitedTerminalFailureLocked(ctx, record, "sandbox volume start was interrupted before it completed")
}

func isAdoptableRunning(record InstanceRecord, obs VMObservation, inspectErr error) bool {
	if isInterruptedVolumeStart(record) {
		return false
	}
	return inspectErr == nil && obs.State == VMProcessRunning && obs.BootVerified &&
		!obs.CaptureInFlight && !record.RecoveryRequired && !record.BootRecoveryPending && !record.CaptureFenced && record.PendingCheckpointExport == nil
}

func (c *Coordinator) adoptVerifiedRunningLocked(
	ctx context.Context,
	record InstanceRecord,
	obs VMObservation,
) (recoveredEntry, error) {
	// A live Running guest must always reacquire volume locks via Recover,
	// even if stale PausedVolumes survived a crash during pause rollback.
	volumesChanged, err := c.restoreProtectionLocked(ctx, &record, false)
	if err != nil {
		return recoveredEntry{}, err
	}
	slotOwner, hasSlot, err := c.verifiedSlotOwner(record)
	if err != nil {
		return recoveredEntry{}, err
	}
	if volumesChanged || record.Phase != InstancePhaseRunning || record.PendingPlatformStateImport || record.PausedForCheckpoint != "" || len(record.PausedVolumes) > 0 || (obs.PID > 0 && record.PID != obs.PID) {
		if err := c.completePendingPlatformStateImport(ctx, &record); err != nil {
			if isTransientPlatformStateImportError(err) {
				// Egress may still be starting during a concurrent Fastlet +
				// Egress Pod restart; keep the healthy VM fenced so
				// ReconcileSandbox retries rather than tearing it down.
				return c.holdFencedAttemptLocked(ctx, record, obs, err)
			}
			return c.failRecoveringPendingImportLocked(ctx, record, obs, slotOwner, hasSlot, err)
		}
		record.Phase = InstancePhaseRunning
		record.PausedForCheckpoint = ""
		record.PausedVolumes = nil
		if obs.PID > 0 {
			record.PID = obs.PID
		}
		if record.UserProcessStartedAt.IsZero() {
			record.UserProcessStartedAt = c.now()
			record.UserProcessStartSource = fastletapi.UserProcessStartExistingRuntime
		}
		if err := c.store.Commit(ctx, record); err != nil {
			return recoveredEntry{}, err
		}
	}
	return recoveredEntry{
		sandbox:   projectSandbox(record, runtimeObservationFromVM(record, obs, nil), true),
		slotOwner: slotOwner,
		hasSlot:   hasSlot,
	}, nil
}

// isTransientPlatformStateImportError reports whether a StateKindVault import
// failure is caused by a transient transport or handler-readiness error (such
// as Egress still binding its loopback port during a concurrent Fastlet +
// Egress Pod restart) rather than a deterministic cryptographic, integrity, or
// capability failure.
func isTransientPlatformStateImportError(err error) bool {
	if err == nil {
		return false
	}
	var transient interface{ IsTransient() bool }
	if errors.As(err, &transient) {
		return transient.IsTransient()
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	return false
}

// failRecoveringPendingImportLocked isolates a per-sandbox StateKindVault
// import failure during Fastlet startup Recover() so sibling sandboxes on the
// Pod still recover cleanly. The individual VM is torn down and committed as
// InstancePhaseTerminalFailed (or fenced RecoveryRequired if exit is unconfirmed).
func (c *Coordinator) failRecoveringPendingImportLocked(
	ctx context.Context,
	record InstanceRecord,
	obs VMObservation,
	slotOwner fastletnetwork.Owner,
	hasSlot bool,
	importErr error,
) (recoveredEntry, error) {
	teardownErr := c.teardownRecord(ctx, &record, false, nil, true, importErr.Error())
	if teardownErr == nil {
		return recoveredEntry{
			sandbox: projectSandbox(record, runtimeObservationFromVM(record, VMObservation{}, nil), true),
		}, nil
	}
	if errors.Is(teardownErr, ErrExitUnconfirmed) {
		record.RecoveryRequired = true
		record.FailureMessage = importErr.Error()
		_ = c.store.Commit(ctx, record)
		return recoveredEntry{
			sandbox:   projectSandbox(record, runtimeObservationFromVM(record, obs, teardownErr), true),
			slotOwner: slotOwner,
			hasSlot:   hasSlot,
		}, nil
	}
	stillOwner, stillHasSlot, slotErr := c.verifiedSlotOwner(record)
	if slotErr != nil {
		stillOwner, stillHasSlot = slotOwner, hasSlot
	}
	return recoveredEntry{
		sandbox:   projectSandbox(record, runtimeObservationFromVM(record, VMObservation{}, teardownErr), true),
		slotOwner: stillOwner,
		hasSlot:   stillHasSlot,
	}, nil
}

func (c *Coordinator) holdFencedAttemptLocked(
	ctx context.Context,
	record InstanceRecord,
	obs VMObservation,
	inspectErr error,
) (recoveredEntry, error) {
	if _, err := c.restoreProtectionLocked(ctx, &record, len(record.PausedVolumes) > 0); err != nil {
		return recoveredEntry{}, err
	}
	slotOwner, hasSlot, err := c.verifiedSlotOwner(record)
	if err != nil {
		return recoveredEntry{}, err
	}

	record.RecoveryRequired = true
	if record.Phase == InstancePhaseStarting && (inspectErr != nil || !obs.BootVerified) {
		record.BootRecoveryPending = true
	}
	if err := c.store.Commit(ctx, record); err != nil {
		return recoveredEntry{}, err
	}
	return recoveredEntry{
		sandbox:   projectSandbox(record, runtimeObservationFromVM(record, obs, inspectErr), true),
		slotOwner: slotOwner,
		hasSlot:   hasSlot,
	}, nil
}

func (c *Coordinator) restoreProtectionLocked(ctx context.Context, record *InstanceRecord, preservePausedVolumes bool) (bool, error) {
	if err := c.artifacts.RecoverBoot(ctx, record.Attempt, record.Source, record.Prepared); err != nil {
		return false, err
	}
	if record.SeparateDisk != nil && c.storage != nil {
		recoveredDisk, err := c.storage.Recover(ctx, record.SeparateDisk.Ref)
		if err != nil {
			return false, err
		}
		record.SeparateDisk = &recoveredDisk
	}
	if c.infra != nil {
		if preparedInfra, err := c.infra.RecoverInstance(ctx, &record.Config); err == nil {
			record.InfraServices = preparedInfra.Services
			record.InfraDiagnostics = preparedInfra.Diagnostics
		}
	}
	volumesChanged := false
	// Skip VolumeDriver.Recover only when the caller explicitly verified an
	// intentional checkpoint pause (or holds it fenced); a Running guest must
	// always re-acquire volume locks and restore Running leases.
	if len(record.Volumes) > 0 && !preservePausedVolumes {
		if c.volumeDriver == nil {
			return false, fmt.Errorf("%w: sandbox %s has persisted volumes but no VolumeDriver is configured",
				runtimecontract.ErrRuntimeCapabilityUnavailable, record.Config.Identity.SandboxUID)
		}
		for i, att := range record.Volumes {
			recovered, err := c.volumeDriver.Recover(ctx, record.Config.Identity, att)
			if err != nil {
				return false, fmt.Errorf("recover volume %q for sandbox %s: %w",
					att.ClaimName, record.Config.Identity.SandboxUID, err)
			}
			refreshed := persistedVolumeFromPrepared(recovered)
			if refreshed != att {
				volumesChanged = true
			}
			record.Volumes[i] = refreshed
		}
	}
	return volumesChanged, nil
}

func (c *Coordinator) verifiedSlotOwner(record InstanceRecord) (fastletnetwork.Owner, bool, error) {
	if c.network == nil {
		return fastletnetwork.Owner{}, false, nil
	}
	slot, exists := c.network.Lookup(record.Config.Identity.SandboxUID)
	if !exists {
		return fastletnetwork.Owner{}, false, nil
	}
	expected := c.networkOwner(record.Config.Identity)
	if !slot.Owner.Equal(expected) {
		return fastletnetwork.Owner{}, false, fmt.Errorf("%w: bound slot %s does not belong to sandbox %s attempt",
			ErrIdentityMismatch, slot.ID, record.Config.Identity.SandboxUID)
	}
	return expected, true, nil
}

// ReconcileSandbox retries live recovery for a fenced attempt addressed by its
// complete SandboxIdentity, clearing RecoveryRequired/CaptureFenced/BootRecoveryPending
// once ownership and boot are verified, or committing TerminalFailed if the
// attempt exited.
func (c *Coordinator) ReconcileSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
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
		return runtimecontract.ErrSandboxNotFound
	}
	if !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return fmt.Errorf("%w: reconcile target %s does not match durable attempt",
			ErrIdentityMismatch, identity.SandboxUID)
	}
	switch {
	case record.Phase == InstancePhaseTerminalFailed:
		return nil
	case isInterruptedVolumeStart(record):
		// As in startup recovery, never promote it to Running or thaw it,
		// whatever the VMM reports.
		return c.reconcileInterruptedVolumeStartLocked(ctx, record)
	}

	obs, inspectErr := c.vmm.Inspect(ctx, record.Attempt, bootParamsForRecord(record))
	// Automatic heartbeat recovery must not blindly thaw a VM paused for an
	// accepted checkpoint after a transient Inspect or handle-read failure:
	// re-verify handle ownership first and only fall through to RecoverCapture
	// when no durable recovery handle exists on disk.
	if unexpectedCheckpointObservation(record, obs, inspectErr) {
		return ErrCaptureFenced
	}
	if observedCheckpointPause(record, obs, inspectErr) {
		hasHandle, handleErr := c.hasCheckpointRecoveryHandle(ctx, record.Config.Identity, record.PausedForCheckpoint)
		if handleErr != nil {
			return handleErr
		}
		if hasHandle {
			volumesChanged, recErr := c.restoreProtectionLocked(ctx, &record, len(record.PausedVolumes) > 0)
			if recErr != nil {
				return recErr
			}
			if volumesChanged || record.RecoveryRequired || record.BootRecoveryPending || (obs.PID > 0 && record.PID != obs.PID) {
				record.RecoveryRequired = false
				record.BootRecoveryPending = false
				if obs.PID > 0 {
					record.PID = obs.PID
				}
				return c.store.Commit(ctx, record)
			}
			return nil
		}
	}
	if c.hasCaptureEvidence(record, obs, inspectErr) {
		var exitedWithoutState bool
		obs, inspectErr, exitedWithoutState, err = c.reconcileCaptureFenceLocked(ctx, &record, obs, inspectErr)
		if err != nil {
			return err
		}
		if exitedWithoutState {
			return c.commitExitedTerminalFailureLocked(ctx, record, obs.Message)
		}
	}
	return c.finalizeReconciledSandboxLocked(ctx, record, identity, obs, inspectErr)
}

// ReconcileCheckpointPause explicitly resumes a paused source VM only if its
// durable PausedForCheckpoint owner still matches checkpointID. Mismatched or
// already-cleared markers are safe no-ops so delayed cleanup for an older
// checkpoint can never thaw a VM paused for a newer checkpoint attempt.
func (c *Coordinator) ReconcileCheckpointPause(ctx context.Context, identity fastletapi.SandboxIdentity, checkpointID string) error {
	if err := c.validatePodScope(identity); err != nil {
		return err
	}
	if checkpointID == "" {
		return nil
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
		return runtimecontract.ErrSandboxNotFound
	}
	if !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return fmt.Errorf("%w: reconcile target %s does not match durable attempt",
			ErrIdentityMismatch, identity.SandboxUID)
	}
	// Rollback clears the intentional-pause marker before recovering
	// volumes. A failed abort still belongs to the same checkpoint.
	retrying := record.CaptureFenced && record.PendingCheckpointExport != nil && record.PendingCheckpointExport.UID == checkpointID
	if record.Phase == InstancePhaseTerminalFailed || (record.PausedForCheckpoint != checkpointID && !retrying) {
		return nil
	}

	obs, inspectErr := c.vmm.Inspect(ctx, record.Attempt, bootParamsForRecord(record))
	if c.hasCaptureEvidence(record, obs, inspectErr) || (record.PendingCheckpointExport != nil && inspectErr == nil && obs.State == VMProcessRunning) {
		var exitedWithoutState bool
		obs, inspectErr, exitedWithoutState, err = c.reconcileCaptureFenceLocked(ctx, &record, obs, inspectErr)
		if err != nil {
			return err
		}
		if exitedWithoutState {
			return c.commitExitedTerminalFailureLocked(ctx, record, obs.Message)
		}
	}
	return c.finalizeReconciledSandboxLocked(ctx, record, identity, obs, inspectErr)
}

func (c *Coordinator) finalizeReconciledSandboxLocked(
	ctx context.Context,
	record InstanceRecord,
	identity fastletapi.SandboxIdentity,
	obs VMObservation,
	inspectErr error,
) error {
	if inspectErr != nil {
		return inspectErr
	}
	switch obs.State {
	case VMProcessExited:
		return c.commitExitedTerminalFailureLocked(ctx, record, obs.Message)
	case VMProcessRunning:
		if !obs.BootVerified || obs.CaptureInFlight || record.PendingCheckpointExport != nil {
			return fmt.Errorf("%w: sandbox %s boot not yet verified", ErrRecoveryRequired, identity.SandboxUID)
		}
		if _, err := c.restoreProtectionLocked(ctx, &record, false); err != nil {
			return err
		}
		if err := c.completePendingPlatformStateImport(ctx, &record); err != nil {
			if isTransientPlatformStateImportError(err) {
				return err
			}
			teardownErr := c.teardownRecord(ctx, &record, false, nil, true, err.Error())
			if teardownErr == nil {
				return nil
			}
			if errors.Is(teardownErr, ErrExitUnconfirmed) {
				record.RecoveryRequired = true
				record.FailureMessage = err.Error()
				_ = c.store.Commit(ctx, record)
			}
			return teardownErr
		}
		record.Phase = InstancePhaseRunning
		if obs.PID > 0 {
			record.PID = obs.PID
		}
		record.RecoveryRequired = false
		record.BootRecoveryPending = false
		record.CaptureFenced = false
		record.PausedForCheckpoint = ""
		record.PausedVolumes = nil
		return c.store.Commit(ctx, record)
	default:
		return fmt.Errorf("%w: sandbox %s observation is %s", ErrRecoveryRequired, identity.SandboxUID, obs.State)
	}
}

func (c *Coordinator) reconcileCaptureFenceLocked(
	ctx context.Context,
	record *InstanceRecord,
	obs VMObservation,
	inspectErr error,
) (VMObservation, error, bool, error) {
	if c.vmmState == nil {
		if inspectErr == nil && obs.State == VMProcessExited {
			return obs, inspectErr, true, nil
		}
		return obs, inspectErr, false, ErrCaptureFenced
	}
	if !record.CaptureFenced || record.PausedForCheckpoint != "" {
		// Persist the rollback fence before reattaching any Paused volume lease
		// or calling RecoverCapture so a crash mid-reconciliation cannot adopt
		// this attempt as an intentional checkpoint pause with mutated leases.
		record.CaptureFenced = true
		record.PausedForCheckpoint = ""
		if err := c.store.Commit(ctx, *record); err != nil {
			return obs, inspectErr, false, err
		}
	}
	if err := c.ensureVolumeLocksBeforeRecoverCapture(ctx, record); err != nil {
		record.RecoveryRequired = true
		_ = c.store.Commit(ctx, *record)
		return obs, inspectErr, false, err
	}
	if recErr := c.recoverSourceCapture(ctx, record); recErr != nil {
		record.RecoveryRequired = true
		_ = c.store.Commit(ctx, *record)
		return obs, inspectErr, false, recErr
	}
	if record.CaptureFenced || record.PausedForCheckpoint != "" || len(record.PausedVolumes) > 0 {
		record.CaptureFenced = false
		record.PausedForCheckpoint = ""
		record.PausedVolumes = nil
		if err := c.store.Commit(ctx, *record); err != nil {
			return obs, inspectErr, false, err
		}
	}
	nextObs, nextErr := c.vmm.Inspect(ctx, record.Attempt, bootParamsForRecord(*record))
	return nextObs, nextErr, false, nil
}

// ensureVolumeLocksBeforeRecoverCapture re-acquires data-plane volume locks
// strictly before RecoverCapture can resume/thaw a paused VM. It persists the
// rollback fence before mutating any Paused lease, reattaches persisted
// PausedVolumes via PrepareResume, recovers any remaining Volumes via
// VolumeDriver.Recover (covering a crash between SyncPause and committing
// PausedVolumes as well as in-memory flock loss across Fastlet restarts), and
// clears persisted PausedVolumes before returning to RecoverCapture.
func (c *Coordinator) ensureVolumeLocksBeforeRecoverCapture(ctx context.Context, record *InstanceRecord) error {
	hadPausedVolumes := len(record.PausedVolumes) > 0
	if (hadPausedVolumes || record.PendingCheckpointExport != nil) && (!record.CaptureFenced || record.PausedForCheckpoint != "") {
		record.CaptureFenced = true
		record.PausedForCheckpoint = ""
		if err := c.store.Commit(ctx, *record); err != nil {
			return err
		}
	}
	reattached := make(map[string]struct{}, len(record.PausedVolumes))
	if hadPausedVolumes {
		remaining, reattachErr := c.reattachPausedVolumes(ctx, record.Config.Identity, record.PausedVolumes)
		for _, h := range record.PausedVolumes {
			reattached[h.ClaimName] = struct{}{}
		}
		for _, h := range remaining {
			delete(reattached, h.ClaimName)
		}
		record.PausedVolumes = remaining
		if reattachErr != nil {
			return reattachErr
		}
	}
	if len(record.Volumes) > 0 {
		if c.volumeDriver == nil {
			return fmt.Errorf("%w: sandbox %s has persisted volumes but no VolumeDriver is configured",
				runtimecontract.ErrRuntimeCapabilityUnavailable, record.Config.Identity.SandboxUID)
		}
		for i, att := range record.Volumes {
			if _, ok := reattached[att.ClaimName]; ok {
				continue
			}
			recovered, err := c.volumeDriver.Recover(ctx, record.Config.Identity, att)
			if err != nil {
				return fmt.Errorf("recover volume %q before capture recovery for sandbox %s: %w",
					att.ClaimName, record.Config.Identity.SandboxUID, err)
			}
			record.Volumes[i] = persistedVolumeFromPrepared(recovered)
		}
	}
	if hadPausedVolumes {
		record.CaptureFenced = true
		record.PausedForCheckpoint = ""
		record.PausedVolumes = nil
		if err := c.store.Commit(ctx, *record); err != nil {
			return err
		}
	}
	return nil
}

func (c *Coordinator) commitExitedTerminalFailureLocked(ctx context.Context, record InstanceRecord, message string) error {
	if message == "" {
		message = "sandbox VMM exited during recovery"
	}
	if record.Phase != InstancePhaseTerminalFailed && (record.CaptureFenced || record.PausedForCheckpoint == "") {
		record.PausedVolumes = nil
	}
	record.Phase = InstancePhaseTerminalFailed
	record.FailureMessage = message
	record.PID = 0
	record.RecoveryRequired = false
	record.BootRecoveryPending = false
	record.CaptureFenced = false
	record.PausedForCheckpoint = ""
	return c.store.Commit(ctx, record)
}

// RecordTerminalFailure durably fences an unexpectedly exited or Action-failed
// attempt before any physical resource is released.
func (c *Coordinator) RecordTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity, message string) error {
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
		return runtimecontract.ErrSandboxNotFound
	}
	if !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return fmt.Errorf("%w: terminal failure target %s does not match durable attempt",
			ErrIdentityMismatch, identity.SandboxUID)
	}
	if record.Phase != InstancePhaseTerminalFailed && (record.CaptureFenced || record.PausedForCheckpoint == "") {
		record.PausedVolumes = nil
	}
	record.Phase = InstancePhaseTerminalFailed
	record.FailureMessage = message
	record.RecoveryRequired = false
	record.BootRecoveryPending = false
	record.CaptureFenced = false
	record.PausedForCheckpoint = ""
	return c.store.Commit(ctx, record)
}

// CleanupTerminalFailure idempotently reclaims physical resources of a
// durably failed attempt while preserving its TerminalFailed record until
// DeleteSandbox acknowledges the Controller's decision.
func (c *Coordinator) CleanupTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity) error {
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
		return runtimecontract.ErrSandboxNotFound
	}
	if !runtimecontract.SameRuntimeIdentity(record.Config.Identity, identity) {
		return fmt.Errorf("%w: terminal cleanup target %s does not match durable attempt",
			ErrIdentityMismatch, identity.SandboxUID)
	}
	if record.Phase != InstancePhaseTerminalFailed {
		return fmt.Errorf("cannot clean terminal failure for sandbox %s in phase %s",
			identity.SandboxUID, record.Phase)
	}
	if record.ResourcesReleased {
		return nil
	}
	return c.teardownRecordWithOptions(ctx, &record, terminalTeardownOptions(record, false))
}

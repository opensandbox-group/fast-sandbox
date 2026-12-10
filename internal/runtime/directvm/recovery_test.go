package directvm_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func TestRecoverAbortsBeforeSlotReconcileOnUnreadableInventory(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-corrupt", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	// Corrupt/unreadable inventory entry must abort Recover before Reconcile.
	h.store.listErr = errors.New("corrupt instance record JSON")
	h.events.reset()

	_, err = h.coord.Recover(ctx, nil)
	require.Error(t, err)
	require.Equal(t, 0, h.network.reconcileCalls, "unreadable inventory must never reach destructive slot reconciliation")
	_, hasSlot := h.network.Lookup(id.SandboxUID)
	require.True(t, hasSlot, "bound slot must remain intact when inventory is incomplete")
}

func TestRecoverAdoptsVerifiedRunningAndRestoresProtection(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-adopt", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	// Simulate Fastlet restart clearing in-memory artifact protection.
	h.artifacts.mu.Lock()
	delete(h.artifacts.protectedAttempts, attemptKey(id))
	h.artifacts.mu.Unlock()
	h.events.reset()

	recovered, err := h.coord.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.True(t, recovered[0].Recovered)
	require.False(t, recovered[0].RecoveryRequired)
	require.Equal(t, runtimecontract.ObservationRunningVerified, recovered[0].Observation.State)
	require.Equal(t, 1, h.network.reconcileCalls)
	require.Len(t, h.network.reconcileOwners, 1)
	require.Equal(t, id.SandboxUID, h.network.reconcileOwners[0].SandboxUID)

	h.artifacts.mu.Lock()
	protected := h.artifacts.protectedAttempts[attemptKey(id)]
	h.artifacts.mu.Unlock()
	require.True(t, protected, "Recover must restore artifact protection for adopted attempt")
	require.Contains(t, h.storage.recovered, attemptKey(id))
}

func TestRecoverFencedVMPreservesSlotDiskArtifactProtectionAndLiveReconciles(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-fenced", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	// Simulate restart with an unreadable/ambiguous control endpoint.
	h.artifacts.mu.Lock()
	delete(h.artifacts.protectedAttempts, attemptKey(id))
	h.artifacts.mu.Unlock()
	h.vmm.inspectErr = errors.New("ambiguous control socket after restart")

	recovered, err := h.coord.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.True(t, recovered[0].Recovered)
	require.True(t, recovered[0].RecoveryRequired, "known owner with uncertain inspect must stay fenced")
	require.Equal(t, runtimecontract.ObservationUnknown, recovered[0].Observation.State)
	require.False(t, recovered[0].Observation.VerifiedRunning())

	// Slot, separate disk, and artifact protection must all survive recovery.
	require.Equal(t, 1, h.network.reconcileCalls)
	require.Len(t, h.network.reconcileOwners, 1)
	require.Equal(t, id.SandboxUID, h.network.reconcileOwners[0].SandboxUID)
	_, hasSlot := h.network.Lookup(id.SandboxUID)
	require.True(t, hasSlot)
	require.Empty(t, h.network.destroyedOrphans)
	require.Contains(t, h.storage.recovered, attemptKey(id))
	require.Empty(t, h.storage.released)

	h.artifacts.mu.Lock()
	protected := h.artifacts.protectedAttempts[attemptKey(id)]
	h.artifacts.mu.Unlock()
	require.True(t, protected)

	// Traffic access must remain blocked while fenced.
	_, err = h.coord.GetAccessDescriptor(ctx, id)
	require.ErrorIs(t, err, directvm.ErrRecoveryRequired)

	// Wrong identity cannot reconcile the fenced attempt.
	err = h.coord.ReconcileSandbox(ctx, makeIdentity("sb-fenced", 2, 1))
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)

	// Once VMM becomes observable again, LiveRecovery clears the fence and restores access.
	h.vmm.inspectErr = nil
	require.NoError(t, h.coord.ReconcileSandbox(ctx, id))

	inspected, err := h.coord.InspectSandbox(ctx, id)
	require.NoError(t, err)
	require.False(t, inspected.RecoveryRequired)
	require.True(t, inspected.Observation.VerifiedRunning())

	desc, err := h.coord.GetAccessDescriptor(ctx, id)
	require.NoError(t, err)
	require.NoError(t, desc.Validate())
}

func TestRecoverConfirmedExitRetiresOwnerBeforeCleanupAndGatesOnFailure(t *testing.T) {
	t.Parallel()

	t.Run("RetireOwner runs after confirmed exit and strictly before Cleanup and releases", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		ctx := context.Background()
		id := makeIdentity("sb-exited", 1, 1)
		_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
		require.NoError(t, err)

		h.vmm.setVM(id, fakeVMRuntime{state: directvm.VMProcessExited, message: "guest shutdown"})
		h.events.reset()

		recovered, err := h.coord.Recover(ctx, func(_ context.Context, sb *runtimecontract.Sandbox) error {
			h.events.add("retireOwner:" + sb.Config.Identity.SandboxUID)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, recovered, 1)
		require.Equal(t, runtimecontract.ObservationTerminalFailed, recovered[0].Observation.State)

		events := h.events.snapshot()
		retireIdx := indexOf(events, "retireOwner:sb-exited")
		cleanupIdx := indexOf(events, "vmm.Cleanup")
		releaseSlotIdx := indexOf(events, "network.Release")
		releaseBootIdx := indexOf(events, "artifacts.ReleaseBoot")
		require.Positive(t, retireIdx)
		require.Less(t, retireIdx, cleanupIdx, "RetireOwner must run before VMM.Cleanup")
		require.Less(t, cleanupIdx, releaseSlotIdx, "VMM.Cleanup must run before resource release")
		require.Less(t, cleanupIdx, releaseBootIdx)
	})

	t.Run("RetireOwner failure leaves resources intact for retry", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		ctx := context.Background()
		id := makeIdentity("sb-retire-fail", 1, 1)
		_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
		require.NoError(t, err)

		h.vmm.setVM(id, fakeVMRuntime{state: directvm.VMProcessExited, message: "oom"})
		h.events.reset()

		_, err = h.coord.Recover(ctx, func(_ context.Context, _ *runtimecontract.Sandbox) error {
			h.events.add("retireOwner:fail")
			return errors.New("action retirement unavailable")
		})
		require.Error(t, err)

		events := h.events.snapshot()
		require.NotContains(t, events, "vmm.Cleanup")
		require.NotContains(t, events, "network.Release")
		require.NotContains(t, events, "artifacts.ReleaseBoot")
		require.Equal(t, 0, h.network.reconcileCalls)
		_, hasSlot := h.network.Lookup(id.SandboxUID)
		require.True(t, hasSlot)
	})
}

func TestTerminalFailureRecordSurvivesReleaseUntilDeleteAck(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-term", 1, 1)
	staleID := makeIdentity("sb-term", 1, 2)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	// Wrong identity cannot record or clean terminal failure.
	require.ErrorIs(t, h.coord.RecordTerminalFailure(ctx, staleID, "boom"), directvm.ErrIdentityMismatch)

	// RecordTerminalFailure commits TerminalFailed without releasing physical resources yet.
	require.NoError(t, h.coord.RecordTerminalFailure(ctx, id, "action failed"))
	_, hasSlot := h.network.Lookup(id.SandboxUID)
	require.True(t, hasSlot, "RecordTerminalFailure must not release resources before CleanupTerminalFailure")

	require.ErrorIs(t, h.coord.CleanupTerminalFailure(ctx, staleID), directvm.ErrIdentityMismatch)

	// CleanupTerminalFailure releases physical resources while keeping the durable terminal record.
	require.NoError(t, h.coord.CleanupTerminalFailure(ctx, id))
	_, hasSlot = h.network.Lookup(id.SandboxUID)
	require.False(t, hasSlot)
	require.Contains(t, h.storage.released, attemptKey(id))
	require.Contains(t, h.artifacts.releasedAttempts, attemptKey(id))

	rec, exists := h.store.get(id.SandboxUID)
	require.True(t, exists, "terminal record must survive resource release")
	require.Equal(t, directvm.InstancePhaseTerminalFailed, rec.Phase)
	require.True(t, rec.ResourcesReleased)

	// CleanupTerminalFailure is idempotent.
	require.NoError(t, h.coord.CleanupTerminalFailure(ctx, id))

	// Recover preserves the unacknowledged terminal record without releasing or dropping it.
	recovered, err := h.coord.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.Equal(t, runtimecontract.ObservationTerminalFailed, recovered[0].Observation.State)
	require.Equal(t, "action failed", recovered[0].Observation.Message)

	// A new attempt cannot overwrite the unacknowledged terminal record, and a stale delete cannot drop it.
	_, err = h.coord.EnsureSandbox(ctx, makeEnsureInput(makeIdentity("sb-term", 2, 1), "ubuntu:22.04"))
	require.ErrorIs(t, err, runtimecontract.ErrSandboxAlreadyExists)
	require.ErrorIs(t, h.coord.DeleteSandbox(ctx, staleID), directvm.ErrIdentityMismatch)

	// Exact DeleteSandbox acknowledges the terminal record and unblocks replacement.
	require.NoError(t, h.coord.DeleteSandbox(ctx, id))
	_, exists = h.store.get(id.SandboxUID)
	require.False(t, exists)

	replacement, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(makeIdentity("sb-term", 2, 1), "ubuntu:22.04"))
	require.NoError(t, err)
	require.True(t, replacement.Observation.VerifiedRunning())
}

func TestRecoverJointAttachmentWithLostPrepareBootResult(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	h.artifacts.jointAttachment = true
	ctx := context.Background()
	id := makeIdentity("sb-lost-prep", 1, 1)
	cfg := makeEnsureInput(id, "oci://full-template:v1").Sandbox

	// Simulate a crash right after ArtifactStore attached joint OverlayBD
	// devices, before PrepareBoot's result was persisted in InstanceRecord.
	vmRef := directvm.VMRef{Identity: id, ContainerID: id.RuntimeInstanceID}
	source := directvm.ArtifactRef{Ref: cfg.Desired.Image, Digest: "sha256:joint-1", Provider: "overlaybd-joint"}
	h.store.seed(directvm.InstanceRecord{
		Attempt:   vmRef,
		Config:    cfg,
		Phase:     directvm.InstancePhasePreparing,
		Source:    source,
		Prepared:  nil, // Lost before persistence!
		CreatedAt: h.now.Unix(),
	})
	h.artifacts.mu.Lock()
	h.artifacts.jointDevices[attemptKey(id)] = "/dev/overlaybd/sb-lost-prep"
	h.artifacts.mu.Unlock()

	recovered, err := h.coord.Recover(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, recovered)

	// Verify RecoverBoot was called with prepared == nil and found & released the original devices.
	h.artifacts.mu.Lock()
	recoveredNil := append([]string(nil), h.artifacts.recoveredNilPrep...)
	_, stillAttached := h.artifacts.jointDevices[attemptKey(id)]
	released := append([]string(nil), h.artifacts.releasedAttempts...)
	h.artifacts.mu.Unlock()

	require.Contains(t, recoveredNil, attemptKey(id))
	require.False(t, stillAttached, "original joint attachment must be released by recovery")
	require.Contains(t, released, attemptKey(id))
	_, exists := h.store.get(id.SandboxUID)
	require.False(t, exists)
}

func TestRecoverInterruptedCaptureResumesAndAdopts(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-paused-cap", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	// Simulate Fastlet crash mid-capture: record is CaptureFenced and VM is paused.
	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)
	rec.CaptureFenced = true
	h.store.seed(rec)
	h.vmm.setVM(id, fakeVMRuntime{
		state:           directvm.VMProcessPaused,
		bootVerified:    true,
		captureInFlight: true,
		pid:             rec.PID,
	})
	h.events.reset()

	recovered, err := h.coord.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.False(t, recovered[0].RecoveryRequired)
	require.True(t, recovered[0].Observation.VerifiedRunning())
	require.Contains(t, h.events.snapshot(), "vmm.RecoverCapture")

	desc, err := h.coord.GetAccessDescriptor(ctx, id)
	require.NoError(t, err)
	require.NoError(t, desc.Validate())
}

func TestReconcileSandboxTransitionsExitedVMToTerminalFailed(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-rec-exit", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)
	rec.RecoveryRequired = true
	h.store.seed(rec)
	h.vmm.setVM(id, fakeVMRuntime{state: directvm.VMProcessExited, message: "exited while fenced"})

	require.NoError(t, h.coord.ReconcileSandbox(ctx, id))

	updated, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)
	require.Equal(t, directvm.InstancePhaseTerminalFailed, updated.Phase)
	require.False(t, updated.RecoveryRequired)
	require.Equal(t, "exited while fenced", updated.FailureMessage)
}

func TestRecoverPreparingReclaimsOrphanedSeparateDisk(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-orphan-disk", 1, 1)
	cfg := makeEnsureInput(id, "ubuntu:22.04").Sandbox

	// Simulate a crash after separate-disk ownership was persisted and
	// InstanceStorage.Prepare created the disk, before Starting was committed.
	diskRef := directvm.DiskRef{Identity: id, Path: "/var/lib/directvm/disks/sb-orphan-disk.ext4", Provider: "native"}
	h.storage.disks[attemptKey(id)] = directvm.DiskAttachment{Ref: diskRef, Path: diskRef.Path}
	h.store.seed(directvm.InstanceRecord{
		Attempt:      directvm.VMRef{Identity: id, ContainerID: id.RuntimeInstanceID},
		Config:       cfg,
		Phase:        directvm.InstancePhasePreparing,
		Source:       directvm.ArtifactRef{Ref: cfg.Desired.Image, Digest: "sha256:disk-1", Provider: "native"},
		SeparateDisk: &directvm.DiskAttachment{Ref: diskRef},
		CreatedAt:    h.now.Unix(),
	})

	recovered, err := h.coord.Recover(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, recovered)
	require.Contains(t, h.storage.recovered, attemptKey(id))
	require.Contains(t, h.storage.released, attemptKey(id))
	require.Empty(t, h.storage.disks, "orphaned separate disk must be reclaimed during Preparing recovery")
	_, exists := h.store.get(id.SandboxUID)
	require.False(t, exists)
}

func TestRecoverStartingCheckpointCompletesPendingPlatformStateImport(t *testing.T) {
	t.Parallel()

	seedStartingCheckpoint := func(t *testing.T, uid string, fenced bool) (*testHarness, fastletapi.SandboxIdentity, *fastletapi.EnsureSandboxInput) {
		t.Helper()
		h := newTestHarness(t)
		ctx := context.Background()
		id := makeIdentity(uid, 2, 1)
		input := makeEnsureInput(id, "tpl-full:v1")
		input.Sandbox.Desired.Restore = &fastletapi.RestoreSpec{
			ManifestRef:    "s3://checkpoints/tenant-a/" + uid + "/manifest.json",
			ArtifactDigest: "sha256:ckpt-1",
		}
		slot, err := h.network.Acquire(ctx, fastletnetwork.Owner{
			SandboxUID:         id.SandboxUID,
			SandboxName:        id.Name,
			SandboxNamespace:   id.Namespace,
			InstanceGeneration: id.InstanceGeneration,
			RuntimeInstanceID:  id.RuntimeInstanceID,
			AssignmentAttempt:  id.AssignmentAttempt,
			ResidualProcess:    runtimecatalog.ResidualProcessFirecracker,
		})
		require.NoError(t, err)
		h.vmm.setVM(id, fakeVMRuntime{state: directvm.VMProcessRunning, bootVerified: true, pid: 4242})
		h.store.seed(directvm.InstanceRecord{
			Attempt: directvm.VMRef{Identity: id, ContainerID: id.RuntimeInstanceID},
			Config:  input.Sandbox,
			Phase:   directvm.InstancePhaseStarting,
			Source:  directvm.ArtifactRef{Ref: input.Sandbox.Desired.Restore.ManifestRef, Digest: input.Sandbox.Desired.Restore.ArtifactDigest},
			Prepared: &directvm.PreparedBoot{
				Boot: directvm.BootParameters{Kind: directvm.BootKindCheckpoint},
				StateFiles: &directvm.VMStateFiles{
					StatePath:  "/cache/vmstate",
					MemoryPath: "/cache/memory",
					PlatformState: map[runtimecontract.StateKind]string{
						runtimecontract.StateKindVault:  "/cache/vault.json",
						runtimecontract.StateKindPolicy: "/cache/policy.json",
					},
				},
			},
			Allocation:                 fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{SlotID: slot.ID, IP: slot.IP}},
			PendingPlatformStateImport: true,
			RecoveryRequired:           fenced,
			CreatedAt:                  h.now.Unix(),
		})
		h.events.reset()
		return h, id, input
	}

	t.Run("Recover replays pending checkpoint import before committing Running", func(t *testing.T) {
		t.Parallel()
		h, id, _ := seedStartingCheckpoint(t, "sb-rec-import", false)

		recovered, err := h.coord.Recover(context.Background(), nil)
		require.NoError(t, err)
		require.Len(t, recovered, 1)
		require.True(t, recovered[0].Observation.VerifiedRunning())
		require.Equal(t, []runtimecontract.StateKind{runtimecontract.StateKindVault, runtimecontract.StateKindPolicy}, h.stateMover.imported)

		events := h.events.snapshot()
		require.Less(t, indexOf(events, "stateMover.Import:policy"), indexOf(events, "store.Commit:Running"))
		rec, ok := h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.False(t, rec.PendingPlatformStateImport)
	})

	t.Run("EnsureSandbox replay completes pending checkpoint import before Running", func(t *testing.T) {
		t.Parallel()
		h, id, input := seedStartingCheckpoint(t, "sb-ensure-import", false)

		sb, err := h.coord.EnsureSandbox(context.Background(), input)
		require.NoError(t, err)
		require.True(t, sb.Observation.VerifiedRunning())
		require.Equal(t, []runtimecontract.StateKind{runtimecontract.StateKindVault, runtimecontract.StateKindPolicy}, h.stateMover.imported)
		rec, ok := h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.False(t, rec.PendingPlatformStateImport)
	})

	t.Run("ReconcileSandbox completes pending checkpoint import before clearing fence", func(t *testing.T) {
		t.Parallel()
		h, id, _ := seedStartingCheckpoint(t, "sb-live-import", true)

		require.NoError(t, h.coord.ReconcileSandbox(context.Background(), id))
		require.Equal(t, []runtimecontract.StateKind{runtimecontract.StateKindVault, runtimecontract.StateKindPolicy}, h.stateMover.imported)
		rec, ok := h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.Equal(t, directvm.InstancePhaseRunning, rec.Phase)
		require.False(t, rec.PendingPlatformStateImport)
		require.False(t, rec.RecoveryRequired)
	})
}

func TestRecoverFencedExitedAttemptReturnsClearedFencesMatchingInspect(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-fenced-exit", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)
	rec.RecoveryRequired = true
	rec.BootRecoveryPending = true
	rec.CaptureFenced = true
	h.store.seed(rec)
	h.vmm.setVM(id, fakeVMRuntime{state: directvm.VMProcessExited, message: "died while fenced"})

	recovered, err := h.coord.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.Equal(t, runtimecontract.ObservationTerminalFailed, recovered[0].Observation.State)
	require.False(t, recovered[0].RecoveryRequired, "recovered terminal sandbox must not retain stale RecoveryRequired")
	require.False(t, recovered[0].BootRecoveryPending, "recovered terminal sandbox must not retain stale BootRecoveryPending")

	inspected, err := h.coord.InspectSandbox(ctx, id)
	require.NoError(t, err)
	require.Equal(t, inspected.Observation, recovered[0].Observation)
	require.Equal(t, inspected.RecoveryRequired, recovered[0].RecoveryRequired)
	require.Equal(t, inspected.BootRecoveryPending, recovered[0].BootRecoveryPending)
}

func TestReconcileSandboxRunsRecoverCaptureBeforeExitedTerminalization(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-reconcile-exited-fence", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)
	rec.RecoveryRequired = true
	rec.CaptureFenced = true
	h.store.seed(rec)
	h.vmm.setVM(id, fakeVMRuntime{state: directvm.VMProcessExited, captureInFlight: true, message: "exited during capture"})

	h.events.reset()
	require.NoError(t, h.coord.ReconcileSandbox(ctx, id))
	require.Contains(t, h.events.snapshot(), "vmm.RecoverCapture")

	inspected, err := h.coord.InspectSandbox(ctx, id)
	require.NoError(t, err)
	require.False(t, inspected.RecoveryRequired)
	require.Equal(t, runtimecontract.ObservationTerminalFailed, inspected.Observation.State)
}

func TestRecoverPreservesIntentionalCheckpointPauseUntilDeleteOrReconcile(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-recover-intentional-pause", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	_, err = h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:  id.SandboxUID,
		Identity:   &id,
		SnapshotID: "ckpt-restart-1",
		SnapshotIdentity: &fastletapi.SnapshotIdentity{
			SnapshotUID: "ckpt-uid-restart-1",
			Namespace:   id.Namespace,
			Name:        "ckpt-restart-1",
			Sandbox:     id,
		},
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: true,
	})
	require.NoError(t, err)

	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)
	require.Equal(t, "ckpt-uid-restart-1", rec.PausedForCheckpoint)

	// Same-Pod restart recovery must preserve the deliberate checkpoint pause
	// without calling RecoverCapture or setting RecoveryRequired.
	h.events.reset()
	recovered, err := h.coord.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.NotContains(t, h.events.snapshot(), "vmm.RecoverCapture")
	require.Contains(t, h.events.snapshot(), "artifacts.RecoverBoot")
	require.False(t, recovered[0].RecoveryRequired)
	require.Equal(t, runtimecontract.ObservationUnknown, recovered[0].Observation.State)

	// Automatic ReconcileSandbox must NOT thaw an intentionally paused VM while
	// its checkpoint recovery handle is present.
	h.events.reset()
	require.NoError(t, h.coord.ReconcileSandbox(ctx, id))
	require.NotContains(t, h.events.snapshot(), "vmm.RecoverCapture")
	rec, ok = h.store.get(id.SandboxUID)
	require.True(t, ok)
	require.Equal(t, "ckpt-uid-restart-1", rec.PausedForCheckpoint)

	// Checkpoint-scoped reconciliation for an unrelated/stale checkpoint is a
	// safe no-op and never thaws the active checkpoint's paused VM.
	require.NoError(t, h.coord.ReconcileCheckpointPause(ctx, id, "stale-other-ckpt"))
	require.NotContains(t, h.events.snapshot(), "vmm.RecoverCapture")
	rec, ok = h.store.get(id.SandboxUID)
	require.True(t, ok)
	require.Equal(t, "ckpt-uid-restart-1", rec.PausedForCheckpoint)

	// Explicit checkpoint-scoped ReconcileCheckpointPause for the owning
	// checkpoint resumes the paused VM and clears the marker.
	require.NoError(t, h.coord.ReconcileCheckpointPause(ctx, id, "ckpt-uid-restart-1"))
	rec, ok = h.store.get(id.SandboxUID)
	require.True(t, ok)
	require.Empty(t, rec.PausedForCheckpoint)
	inspected, err := h.coord.InspectSandbox(ctx, id)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationRunningVerified, inspected.Observation.State)
}

func TestRecoverIntentionalCheckpointPauseRequiresRecoveryHandle(t *testing.T) {
	t.Parallel()

	t.Run("missing_handle_resumes_vm_and_clears_marker", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		ctx := context.Background()
		id := makeIdentity("sb-recover-no-handle", 1, 1)
		_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
		require.NoError(t, err)

		_, err = h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
			SandboxID:  id.SandboxUID,
			Identity:   &id,
			SnapshotID: "ckpt-no-handle",
			SnapshotIdentity: &fastletapi.SnapshotIdentity{
				SnapshotUID: "ckpt-uid-no-handle",
				Namespace:   id.Namespace,
				Name:        "ckpt-no-handle",
				Sandbox:     id,
			},
			Mode:       fastletapi.SnapshotModeFull,
			Kind:       fastletapi.SnapshotKindCheckpoint,
			KeepPaused: true,
		})
		require.NoError(t, err)

		// Simulate a crash after PausedForCheckpoint was committed but before
		// .publish-task.json became durable on disk.
		h.artifacts.hasRecoveryHandleFn = func(_ context.Context, gotID fastletapi.SandboxIdentity, gotCkpt string) (bool, error) {
			require.Equal(t, id, gotID)
			require.Equal(t, "ckpt-uid-no-handle", gotCkpt)
			return false, nil
		}

		h.events.reset()
		recovered, err := h.coord.Recover(ctx, nil)
		require.NoError(t, err)
		require.Len(t, recovered, 1)
		require.Contains(t, h.events.snapshot(), "vmm.RecoverCapture")
		require.False(t, recovered[0].RecoveryRequired)
		require.Equal(t, runtimecontract.ObservationRunningVerified, recovered[0].Observation.State)

		rec, ok := h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.Empty(t, rec.PausedForCheckpoint)
	})

	t.Run("handle_lookup_error_fails_closed_without_resuming", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		ctx := context.Background()
		id := makeIdentity("sb-recover-handle-err", 1, 1)
		_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
		require.NoError(t, err)

		_, err = h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
			SandboxID:  id.SandboxUID,
			Identity:   &id,
			SnapshotID: "ckpt-handle-err",
			SnapshotIdentity: &fastletapi.SnapshotIdentity{
				SnapshotUID: "ckpt-uid-handle-err",
				Namespace:   id.Namespace,
				Name:        "ckpt-handle-err",
				Sandbox:     id,
			},
			Mode:       fastletapi.SnapshotModeFull,
			Kind:       fastletapi.SnapshotKindCheckpoint,
			KeepPaused: true,
		})
		require.NoError(t, err)

		h.artifacts.hasRecoveryHandleFn = func(_ context.Context, _ fastletapi.SandboxIdentity, _ string) (bool, error) {
			return false, errors.New("transient staging read error")
		}

		h.events.reset()
		recovered, err := h.coord.Recover(ctx, nil)
		require.NoError(t, err)
		require.Len(t, recovered, 1)
		require.NotContains(t, h.events.snapshot(), "vmm.RecoverCapture")
		require.True(t, recovered[0].RecoveryRequired)
		require.Equal(t, runtimecontract.ObservationUnknown, recovered[0].Observation.State)

		// Subsequent heartbeat ReconcileSandbox while the handle lookup error
		// persists must remain fail-closed without thawing the VM.
		h.events.reset()
		require.ErrorContains(t, h.coord.ReconcileSandbox(ctx, id), "transient staging read error")
		require.NotContains(t, h.events.snapshot(), "vmm.RecoverCapture")

		// A repeated startup Recover while RecoveryRequired=true must still
		// revalidate the checkpoint handle (never fall through to RecoverCapture)
		// and clear RecoveryRequired once the handle lookup succeeds.
		h.artifacts.hasRecoveryHandleFn = func(_ context.Context, _ fastletapi.SandboxIdentity, _ string) (bool, error) {
			return true, nil
		}
		h.events.reset()
		repeated, err := h.coord.Recover(ctx, nil)
		require.NoError(t, err)
		require.Len(t, repeated, 1)
		require.NotContains(t, h.events.snapshot(), "vmm.RecoverCapture")
		require.False(t, repeated[0].RecoveryRequired)
		require.Equal(t, runtimecontract.ObservationUnknown, repeated[0].Observation.State)
		rec, ok := h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.False(t, rec.RecoveryRequired)
		require.Equal(t, "ckpt-uid-handle-err", rec.PausedForCheckpoint)

		// Also verify heartbeat ReconcileSandbox clears RecoveryRequired without
		// thawing when the handle is confirmed present.
		rec.RecoveryRequired = true
		h.store.seed(rec)
		h.events.reset()
		require.NoError(t, h.coord.ReconcileSandbox(ctx, id))
		require.NotContains(t, h.events.snapshot(), "vmm.RecoverCapture")
		rec, ok = h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.False(t, rec.RecoveryRequired)
		require.Equal(t, "ckpt-uid-handle-err", rec.PausedForCheckpoint)

		// Only if the handle is confirmed absent does ReconcileSandbox thaw.
		h.artifacts.hasRecoveryHandleFn = func(_ context.Context, _ fastletapi.SandboxIdentity, _ string) (bool, error) {
			return false, nil
		}
		h.events.reset()
		require.NoError(t, h.coord.ReconcileSandbox(ctx, id))
		require.Contains(t, h.events.snapshot(), "vmm.RecoverCapture")
		rec, ok = h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.Empty(t, rec.PausedForCheckpoint)
	})
}

func indexOf(items []string, target string) int {
	for i, item := range items {
		if item == target {
			return i
		}
	}
	return -1
}

var _ = fastletapi.SandboxIdentity{}

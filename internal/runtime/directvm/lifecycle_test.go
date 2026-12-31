package directvm_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func TestNewValidationAndBackendAssembly(t *testing.T) {
	t.Parallel()

	events := &eventLog{}
	_, err := directvm.New(directvm.Config{})
	require.ErrorIs(t, err, runtimecontract.ErrInvalidConfig)

	_, err = directvm.New(directvm.Config{Artifacts: newFakeArtifactStore(events)})
	require.ErrorIs(t, err, runtimecontract.ErrInvalidConfig)

	_, err = directvm.New(directvm.Config{
		Artifacts: newFakeArtifactStore(events),
		Store:     newFakeInstanceStore(events),
	})
	require.ErrorIs(t, err, runtimecontract.ErrInvalidConfig)

	// Without VMMState, Backend suppresses snapshot capabilities and leaves Snapshots nil.
	coord, err := directvm.New(directvm.Config{
		Artifacts: newFakeArtifactStore(events),
		Store:     newFakeInstanceStore(events),
		VMM:       newFakeVMM(events),
		NodeCapabilities: runtimecontract.NodeCapabilities{
			RootfsOnlySnapshots:       true,
			NativeRootfsOnlySnapshots: true,
			RootfsBootCreate:          true,
		},
	})
	require.NoError(t, err)
	backend := coord.Backend()
	require.NotNil(t, backend.Runtime)
	require.Nil(t, backend.Capabilities.Snapshots)
	require.NotNil(t, backend.Capabilities.Access)
	require.NotNil(t, backend.Capabilities.LiveRecovery)
	require.NotNil(t, backend.Capabilities.TerminalFailure)
	require.False(t, backend.Capabilities.Node.RootfsOnlySnapshots)
	require.False(t, backend.Capabilities.Node.NativeRootfsOnlySnapshots)
	require.True(t, backend.Capabilities.Node.RootfsBootCreate)
	require.Equal(t, []string{fastletapi.CapabilityRootfsBootCreate}, backend.Capabilities.Node.HeartbeatTokens())
}

func TestColdBootCreateInspectAccessAndDeleteOrdering(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-cold", 1, 1)
	input := makeEnsureInput(id, "ubuntu:22.04")

	sb, err := h.coord.EnsureSandbox(ctx, input)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationRunningVerified, sb.Observation.State)
	require.True(t, sb.Observation.VerifiedRunning())
	require.Positive(t, sb.PID)
	require.NotEmpty(t, sb.Allocation.Network.SlotID)
	require.Equal(t, 1, h.guestInfra.calls)
	require.Equal(t, 0, h.restoreInfra.calls)

	require.Equal(t, []string{
		"artifacts.ResolveBoot",
		"store.Commit:Preparing",
		"artifacts.PrepareBoot",
		"store.Commit:Preparing",
		"storage.Prepare",
		"network.Acquire",
		"cgroup.EnsureSandbox",
		"infra.PrepareInstance",
		"store.Commit:Starting",
		"guestInfra.DeliverOffline",
		"vmm.Start",
		"vmm.Inspect",
		"store.Commit:Running",
	}, h.events.snapshot())

	// InspectSandbox & ListSandboxes observe the verified running attempt.
	inspected, err := h.coord.InspectSandbox(ctx, id)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationRunningVerified, inspected.Observation.State)

	list, err := h.coord.ListSandboxes(ctx)
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, id.SandboxUID, list[0].Config.Identity.SandboxUID)

	// Fence-aware GetAccessDescriptor succeeds for the exact running attempt.
	desc, err := h.coord.GetAccessDescriptor(ctx, id)
	require.NoError(t, err)
	require.NoError(t, desc.Validate())
	require.Equal(t, sb.Allocation.Network.IP, desc.Address)

	// DeleteSandbox runs Stop -> Cleanup -> Releases -> Forget in strict order.
	h.events.reset()
	require.NoError(t, h.coord.DeleteSandbox(ctx, id))
	require.Equal(t, []string{
		"vmm.Stop",
		"vmm.Cleanup",
		"infra.RemoveInstance",
		"cgroup.RemoveSandbox",
		"network.Release",
		"storage.Release",
		"artifacts.ReleaseBoot",
		"store.Forget",
	}, h.events.snapshot())

	_, err = h.coord.InspectSandbox(ctx, id)
	require.ErrorIs(t, err, runtimecontract.ErrSandboxNotFound)
}

func TestRootfsOnlyBootUsesStartAndOfflineInfra(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	h.artifacts.bootKind = directvm.BootKindRootfsOnly
	ctx := context.Background()
	id := makeIdentity("sb-rootfs", 1, 1)

	sb, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "tpl-rootfs:v1"))
	require.NoError(t, err)
	require.True(t, sb.Observation.VerifiedRunning())
	require.Contains(t, h.events.snapshot(), "guestInfra.DeliverOffline")
	require.Contains(t, h.events.snapshot(), "vmm.Start")
	require.NotContains(t, h.events.snapshot(), "vmm.Restore")
}

func TestFullRestoreAndCheckpointResumeWithDegradedImport(t *testing.T) {
	t.Parallel()

	var degraded []runtimecontract.StateKind
	h := newTestHarness(t, func(cfg *directvm.Config) {
		cfg.OnImportStateError = func(_ string, kind runtimecontract.StateKind, _ error) {
			degraded = append(degraded, kind)
		}
	})
	h.artifacts.bootKind = directvm.BootKindCheckpoint
	h.artifacts.guestNetwork = &directvm.GuestNetworkSpec{Iface: "eth0", MAC: "02:00:00:00:00:01", IP: "10.0.0.2"}
	h.artifacts.stateFiles = &directvm.VMStateFiles{
		StatePath:  "/cache/vmstate",
		MemoryPath: "/cache/memory",
		PlatformState: map[runtimecontract.StateKind]string{
			runtimecontract.StateKindVault:  "/cache/vault.json",
			runtimecontract.StateKindPolicy: "/cache/policy.json",
		},
	}
	h.stateMover.importErrKind = runtimecontract.StateKindPolicy
	h.stateMover.importErr = errors.New("egress policy handler unavailable")

	ctx := context.Background()
	id := makeIdentity("sb-resume", 2, 1)
	input := makeEnsureInput(id, "tpl-full:v1")
	input.Sandbox.Desired.Restore = &fastletapi.RestoreSpec{
		ManifestRef:    "s3://checkpoints/tenant-a/sb-resume/manifest.json",
		ArtifactDigest: "sha256:ckpt-1",
	}

	sb, err := h.coord.EnsureSandbox(ctx, input)
	require.NoError(t, err, "degraded policy state import must not fail restore")
	require.True(t, sb.Observation.VerifiedRunning())
	require.Equal(t, 1, h.restoreInfra.calls)
	require.Equal(t, 0, h.guestInfra.calls, "restore must not run offline disk mutation")
	require.Equal(t, "10.0.0.2", h.network.appliedGuests[id.SandboxUID])
	require.Equal(t, []runtimecontract.StateKind{runtimecontract.StateKindPolicy}, degraded)
	require.Contains(t, h.events.snapshot(), "vmm.Restore")
	require.NotContains(t, h.events.snapshot(), "vmm.Start")
}

func TestVaultImportFailureAbortsCreateAndRollsBack(t *testing.T) {
	t.Parallel()

	t.Run("checkpoint vault import failure aborts pre-launch before VMM restore and releases disk and network slot", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		h.artifacts.bootKind = directvm.BootKindCheckpoint
		h.artifacts.stateFiles = &directvm.VMStateFiles{
			StatePath:  "/cache/vmstate",
			MemoryPath: "/cache/memory",
			PlatformState: map[runtimecontract.StateKind]string{
				runtimecontract.StateKindVault:  "/cache/vault.json",
				runtimecontract.StateKindPolicy: "/cache/policy.json",
			},
		}
		h.stateMover.importErrKind = runtimecontract.StateKindVault
		h.stateMover.importErr = errors.New("vault decrypt failed: unknown kid")

		ctx := context.Background()
		id := makeIdentity("sb-vault-fail", 2, 1)
		input := makeEnsureInput(id, "tpl-full:v1")
		input.Sandbox.Desired.Restore = &fastletapi.RestoreSpec{
			ManifestRef:    "s3://checkpoints/tenant-a/sb-vault-fail/manifest.json",
			ArtifactDigest: "sha256:ckpt-1",
		}

		_, err := h.coord.EnsureSandbox(ctx, input)
		require.ErrorContains(t, err, "import vault state")
		require.ErrorContains(t, err, "unknown kid")

		events := h.events.snapshot()
		require.NotContains(t, events, "vmm.Restore", "VAULT_IMPORT failure must abort before thawing guest vCPUs")
		require.NotContains(t, events, "vmm.Start")
		require.NotContains(t, events, "store.Commit:Running")
		_, exists := h.store.get(id.SandboxUID)
		require.False(t, exists, "rollbackPreLaunch must forget failed restore record")
		_, hasSlot := h.network.Lookup(id.SandboxUID)
		require.False(t, hasSlot, "rollbackPreLaunch must release network slot")
		require.Contains(t, h.storage.released, attemptKey(id))
	})

	t.Run("missing StateMover fails closed when artifact carries vault.json", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t, func(cfg *directvm.Config) {
			cfg.StateMover = nil
		})
		h.artifacts.bootKind = directvm.BootKindCheckpoint
		h.artifacts.stateFiles = &directvm.VMStateFiles{
			StatePath:  "/cache/vmstate",
			MemoryPath: "/cache/memory",
			PlatformState: map[runtimecontract.StateKind]string{
				runtimecontract.StateKindVault: "/cache/vault.json",
			},
		}

		id := makeIdentity("sb-no-mover", 2, 1)
		input := makeEnsureInput(id, "tpl-full:v1")
		input.Sandbox.Desired.Restore = &fastletapi.RestoreSpec{
			ManifestRef:    "s3://checkpoints/tenant-a/sb-no-mover/manifest.json",
			ArtifactDigest: "sha256:ckpt-1",
		}

		_, err := h.coord.EnsureSandbox(context.Background(), input)
		require.ErrorContains(t, err, "no StateMover configured")
		_, exists := h.store.get(id.SandboxUID)
		require.False(t, exists)
		_, hasSlot := h.network.Lookup(id.SandboxUID)
		require.False(t, hasSlot)
	})

	t.Run("template vault import failure rolls back fresh clone", func(t *testing.T) {
		t.Parallel()
		var tmplMover *fakeTemplateStateMover
		h := newTestHarness(t, func(cfg *directvm.Config) {
			tmplMover = &fakeTemplateStateMover{
				fakeStateMover:        cfg.StateMover.(*fakeStateMover),
				templateImportErrKind: runtimecontract.StateKindVault,
				templateImportErr:     errors.New("wrong pool keyring"),
			}
			cfg.StateMover = tmplMover
		})
		h.artifacts.bootKind = directvm.BootKindRootfsOnly
		h.artifacts.platformState = map[runtimecontract.StateKind]string{
			runtimecontract.StateKindVault: "/cache/tpl-vault.json",
		}

		id := makeIdentity("sb-tpl-vault-fail", 1, 1)
		_, err := h.coord.EnsureSandbox(context.Background(), makeEnsureInput(id, "tpl-rootfs:v1"))
		require.ErrorContains(t, err, "wrong pool keyring")
		require.Equal(t, []runtimecontract.StateKind{runtimecontract.StateKindVault}, tmplMover.templateImported)
		_, exists := h.store.get(id.SandboxUID)
		require.False(t, exists)
		_, hasSlot := h.network.Lookup(id.SandboxUID)
		require.False(t, hasSlot)
	})
}

func TestRestoreRejectsUnqualifiedGuestInfraBeforeStart(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t, func(cfg *directvm.Config) {
		cfg.RestoreInfra = nil
	})
	h.artifacts.bootKind = directvm.BootKindFull
	h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/s", MemoryPath: "/m"}

	ctx := context.Background()
	id := makeIdentity("sb-unqualified", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "tpl-full:v1"))
	require.ErrorIs(t, err, directvm.ErrRestoreInfraUnqualified)
	require.NotContains(t, h.events.snapshot(), "vmm.Restore")
	require.NotContains(t, h.events.snapshot(), "guestInfra.DeliverOffline")
	// Rollback released resources and forgot the record.
	_, exists := h.store.get(id.SandboxUID)
	require.False(t, exists)
	_, hasSlot := h.network.Lookup(id.SandboxUID)
	require.False(t, hasSlot)
}

func TestEnsureSandboxIdempotencyProfileDriftAndIdentityConflict(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-idem", 1, 1)
	input := makeEnsureInput(id, "ubuntu:22.04")

	first, err := h.coord.EnsureSandbox(ctx, input)
	require.NoError(t, err)

	// Same identity and profile replays idempotently without starting a second VM.
	h.events.reset()
	replayed, err := h.coord.EnsureSandbox(ctx, input)
	require.NoError(t, err)
	require.Equal(t, first.PID, replayed.PID)
	require.True(t, replayed.Observation.VerifiedRunning())
	require.NotContains(t, h.events.snapshot(), "vmm.Start")

	// Drifted profile on same identity is rejected with ErrSandboxProfileMismatch.
	drifted := makeEnsureInput(id, "ubuntu:22.04")
	drifted.Sandbox.Limits.Memory = "4Gi"
	_, err = h.coord.EnsureSandbox(ctx, drifted)
	require.ErrorIs(t, err, runtimecontract.ErrSandboxProfileMismatch)

	// Different attempt identity for same UID is rejected without disturbing current attempt.
	other := makeEnsureInput(makeIdentity("sb-idem", 2, 1), "ubuntu:22.04")
	_, err = h.coord.EnsureSandbox(ctx, other)
	require.ErrorIs(t, err, runtimecontract.ErrSandboxAlreadyExists)
}

func TestLostLaunchResponseAndStaleDeleteLeavesNewerAttemptUntouched(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	staleID := makeIdentity("sb-stale", 1, 1)
	newerID := makeIdentity("sb-stale", 2, 1)

	sb, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(newerID, "ubuntu:22.04"))
	require.NoError(t, err)
	require.True(t, sb.Observation.VerifiedRunning())

	h.events.reset()
	err = h.coord.DeleteSandbox(ctx, staleID)
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
	require.Empty(t, h.events.snapshot(), "stale delete must perform zero side effects")

	// Newer attempt remains intact and routable.
	desc, err := h.coord.GetAccessDescriptor(ctx, newerID)
	require.NoError(t, err)
	require.NoError(t, desc.Validate())
}

func TestResolveAndPrepareFailureRollbacks(t *testing.T) {
	t.Parallel()

	t.Run("ResolveBoot failure causes zero side effects", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		h.artifacts.resolveErr = runtimecontract.ErrImageNotReady
		id := makeIdentity("sb-res-fail", 1, 1)

		_, err := h.coord.EnsureSandbox(context.Background(), makeEnsureInput(id, "missing:v1"))
		require.ErrorIs(t, err, runtimecontract.ErrImageNotReady)
		require.Equal(t, []string{"artifacts.ResolveBoot"}, h.events.snapshot())
		_, exists := h.store.get(id.SandboxUID)
		require.False(t, exists)
	})

	t.Run("PrepareBoot failure with failed ReleaseBoot preserves record for retry", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		h.artifacts.prepareErr = errors.New("overlaybd attach failed")
		h.artifacts.releaseErr = errors.New("overlaybd daemon unavailable")
		id := makeIdentity("sb-prep-fail", 1, 1)

		_, err := h.coord.EnsureSandbox(context.Background(), makeEnsureInput(id, "oci://tpl"))
		require.Error(t, err)

		rec, exists := h.store.get(id.SandboxUID)
		require.True(t, exists, "failed rollback release must preserve Preparing record")
		require.Equal(t, directvm.InstancePhasePreparing, rec.Phase)
	})

	t.Run("InstanceStorage.Prepare failure rolls back separate disk by persisted owner", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		h.storage.prepareErr = errors.New("lost storage prepare response")
		h.storage.releaseErr = errors.New("storage backend busy")
		id := makeIdentity("sb-disk-fail", 1, 1)

		_, err := h.coord.EnsureSandbox(context.Background(), makeEnsureInput(id, "ubuntu:22.04"))
		require.Error(t, err)
		require.Contains(t, h.events.snapshot(), "storage.Release")

		rec, exists := h.store.get(id.SandboxUID)
		require.True(t, exists, "failed separate-disk release must preserve Preparing record with DiskRef")
		require.NotNil(t, rec.SeparateDisk)
		require.Equal(t, id, rec.SeparateDisk.Ref.Identity)
	})
}

func TestDeleteSandboxSafetyGates(t *testing.T) {
	t.Parallel()

	t.Run("VMM.Stop failure blocks Cleanup, releases, and Forget", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		ctx := context.Background()
		id := makeIdentity("sb-stop-fail", 1, 1)
		_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
		require.NoError(t, err)

		h.vmm.stopErr = errors.New("process stuck in D-state")
		h.events.reset()
		err = h.coord.DeleteSandbox(ctx, id)
		require.ErrorIs(t, err, directvm.ErrExitUnconfirmed)
		require.Equal(t, []string{"vmm.Stop"}, h.events.snapshot())

		_, exists := h.store.get(id.SandboxUID)
		require.True(t, exists)
		_, hasSlot := h.network.Lookup(id.SandboxUID)
		require.True(t, hasSlot)
	})

	t.Run("resource release failure preserves record for retry", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		ctx := context.Background()
		id := makeIdentity("sb-rel-fail", 1, 1)
		_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
		require.NoError(t, err)

		h.artifacts.releaseErr = errors.New("release failed")
		err = h.coord.DeleteSandbox(ctx, id)
		require.Error(t, err)

		_, exists := h.store.get(id.SandboxUID)
		require.True(t, exists, "record must survive failed resource release for retry")

		// Retry succeeds once release recovers.
		h.artifacts.releaseErr = nil
		require.NoError(t, h.coord.DeleteSandbox(ctx, id))
		_, exists = h.store.get(id.SandboxUID)
		require.False(t, exists)
	})
}

func TestAmbiguousInspectYieldsUnknownAndBlocksAccess(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-ambig", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	h.vmm.inspectErr = errors.New("ambiguous control socket")

	inspected, err := h.coord.InspectSandbox(ctx, id)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationUnknown, inspected.Observation.State)
	require.False(t, inspected.Observation.VerifiedRunning())
	require.False(t, inspected.Observation.Terminal())

	_, err = h.coord.GetAccessDescriptor(ctx, id)
	require.Error(t, err)

	// ListSandboxes still reports the owned attempt as Unknown rather than omitting it.
	list, err := h.coord.ListSandboxes(ctx)
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, runtimecontract.ObservationUnknown, list[0].Observation.State)
}

func TestAccessDescriptorRejectsMismatchedSlotOwnerAndFences(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-access", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	// Mutate slot owner to a different generation -> access must be rejected.
	h.network.mu.Lock()
	h.network.slots[id.SandboxUID].Owner.InstanceGeneration = 99
	h.network.mu.Unlock()

	_, err = h.coord.GetAccessDescriptor(ctx, id)
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)

	// Restore slot owner, then test each fence flag.
	h.network.mu.Lock()
	h.network.slots[id.SandboxUID].Owner.InstanceGeneration = id.InstanceGeneration
	h.network.mu.Unlock()

	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)

	rec.CaptureFenced = true
	h.store.seed(rec)
	_, err = h.coord.GetAccessDescriptor(ctx, id)
	require.ErrorIs(t, err, directvm.ErrCaptureFenced)

	rec.CaptureFenced = false
	rec.BootRecoveryPending = true
	h.store.seed(rec)
	_, err = h.coord.GetAccessDescriptor(ctx, id)
	require.ErrorIs(t, err, directvm.ErrBootRecoveryPending)

	rec.BootRecoveryPending = false
	rec.RecoveryRequired = true
	h.store.seed(rec)
	_, err = h.coord.GetAccessDescriptor(ctx, id)
	require.ErrorIs(t, err, directvm.ErrRecoveryRequired)
}

func TestPerUIDSerializationUnderConcurrency(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-race", 1, 1)
	input := makeEnsureInput(id, "ubuntu:22.04")

	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = h.coord.EnsureSandbox(ctx, input)
		}(i)
	}
	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}
	list, err := h.coord.ListSandboxes(ctx)
	require.NoError(t, err)
	require.Len(t, list, 1)
}

func TestPostLaunchUnconfirmedStopFencesAttemptInsteadOfReleasing(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	h.vmm.startErr = errors.New("start timed out after fork")
	h.vmm.stopErr = errors.New("kill failed")
	ctx := context.Background()
	id := makeIdentity("sb-fence-boot", 1, 1)

	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.Error(t, err)

	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok, "unconfirmed stop must keep record instead of forgetting")
	require.True(t, rec.RecoveryRequired)
	require.True(t, rec.BootRecoveryPending)
	_, hasSlot := h.network.Lookup(id.SandboxUID)
	require.True(t, hasSlot, "network slot must not be released while VM exit is unconfirmed")
}

func TestDeleteSandboxReconcilesCaptureFenceBeforeStop(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-del-capture-fence", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)
	rec.CaptureFenced = true
	h.store.seed(rec)
	h.vmm.recoverCaptureErr = errors.New("quarantined capture cannot resume")

	h.events.reset()
	err = h.coord.DeleteSandbox(ctx, id)
	require.ErrorIs(t, err, directvm.ErrCaptureFenced)
	require.NotContains(t, h.events.snapshot(), "vmm.Stop", "delete must not kill a live VM behind an unreconciled capture fence")
	require.Contains(t, h.events.snapshot(), "vmm.RecoverCapture")

	h.vmm.recoverCaptureErr = nil
	h.events.reset()
	require.NoError(t, h.coord.DeleteSandbox(ctx, id))
	events := h.events.snapshot()
	require.Contains(t, events, "vmm.RecoverCapture")
	require.Contains(t, events, "vmm.Stop")
	require.Less(t, indexOf(events, "vmm.RecoverCapture"), indexOf(events, "vmm.Stop"))
}

func TestEnsureSandboxNotifiesNetworkAllocatedBeforeVMMLaunch(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		bootKind  directvm.BootKind
		guestNet  *directvm.GuestNetworkSpec
		stateFile *directvm.VMStateFiles
		launchEv  string
		wantApply bool
	}{
		{
			name:     "cold boot",
			bootKind: directvm.BootKindCold,
			launchEv: "vmm.Start",
		},
		{
			name:     "full restore after apply guest",
			bootKind: directvm.BootKindFull,
			guestNet: &directvm.GuestNetworkSpec{Iface: "eth0", MAC: "02:00:00:00:00:01", IP: "10.0.0.2"},
			stateFile: &directvm.VMStateFiles{
				StatePath:  "/cache/vmstate",
				MemoryPath: "/cache/memory",
			},
			launchEv:  "vmm.Restore",
			wantApply: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newTestHarness(t)
			h.artifacts.bootKind = tc.bootKind
			h.artifacts.guestNetwork = tc.guestNet
			h.artifacts.stateFiles = tc.stateFile

			var gotAlloc fastletapi.NetworkAllocation
			var calls int
			ctx := runtimecontract.WithCreateHooks(context.Background(), runtimecontract.CreateHooks{
				OnNetworkAllocated: func(alloc fastletapi.NetworkAllocation) {
					calls++
					gotAlloc = alloc
					h.events.add("hook.OnNetworkAllocated")
				},
			})

			id := makeIdentity("sb-net-hook", 1, 1)
			sb, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "tpl:v1"))
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			require.Equal(t, sb.Allocation.Network, gotAlloc)
			require.NotEmpty(t, gotAlloc.IP)

			events := h.events.snapshot()
			hookIdx := indexOf(events, "hook.OnNetworkAllocated")
			require.Greater(t, hookIdx, indexOf(events, "network.Acquire"))
			if tc.wantApply {
				require.Greater(t, hookIdx, indexOf(events, "network.ApplyGuest"))
			}
			require.Less(t, hookIdx, indexOf(events, tc.launchEv))
		})
	}
}

func TestEnsureSandboxSkipsOnNetworkAllocatedWhenCarryingPlatformState(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		bootKind      directvm.BootKind
		platformState map[runtimecontract.StateKind]string
		stateFiles    *directvm.VMStateFiles
	}{
		{
			name:     "template clone carrying platform state",
			bootKind: directvm.BootKindRootfsOnly,
			platformState: map[runtimecontract.StateKind]string{
				runtimecontract.StateKindPolicy: "/cache/policy.json",
			},
		},
		{
			name:     "checkpoint restore carrying state files platform state",
			bootKind: directvm.BootKindCheckpoint,
			stateFiles: &directvm.VMStateFiles{
				StatePath:  "/cache/vmstate",
				MemoryPath: "/cache/memory",
				PlatformState: map[runtimecontract.StateKind]string{
					runtimecontract.StateKindVault:  "/cache/vault.json",
					runtimecontract.StateKindPolicy: "/cache/policy.json",
				},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newTestHarness(t)
			h.artifacts.bootKind = tc.bootKind
			h.artifacts.platformState = tc.platformState
			h.artifacts.stateFiles = tc.stateFiles

			var calls int
			ctx := runtimecontract.WithCreateHooks(context.Background(), runtimecontract.CreateHooks{
				OnNetworkAllocated: func(fastletapi.NetworkAllocation) {
					calls++
				},
			})

			id := makeIdentity("sb-carried-state", 1, 1)
			input := makeEnsureInput(id, "tpl:v1")
			if tc.bootKind == directvm.BootKindCheckpoint {
				input.Sandbox.Desired.Restore = &fastletapi.RestoreSpec{
					ManifestRef:    "s3://checkpoints/tenant-a/sb-carried-state/manifest.json",
					ArtifactDigest: "sha256:ckpt-1",
				}
			}

			sb, err := h.coord.EnsureSandbox(ctx, input)
			require.NoError(t, err)
			require.True(t, sb.Observation.VerifiedRunning())
			require.Zero(t, calls, "OnNetworkAllocated must be skipped when boot artifact carries platform state")
		})
	}
}

func TestEnsureSandboxRollbackCallsBeforeNetworkReleaseBeforeSlotRelease(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		preLaunch bool
		retireErr error
	}{
		{name: "pre-launch rollback retires before slot release", preLaunch: true},
		{name: "pre-launch rollback pins slot on retire error", preLaunch: true, retireErr: errors.New("action delete timed out")},
		{name: "post-launch rollback retires before slot release", preLaunch: false},
		{name: "post-launch rollback pins slot on retire error", preLaunch: false, retireErr: errors.New("action delete timed out")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newTestHarness(t)
			if tc.preLaunch {
				h.cgroups.ensureErr = errors.New("cgroup create failed")
			} else {
				h.vmm.startErr = errors.New("vmm start failed")
			}

			var beforeReleaseCalls int
			ctx := runtimecontract.WithCreateHooks(context.Background(), runtimecontract.CreateHooks{
				OnNetworkAllocated: func(fastletapi.NetworkAllocation) {
					h.events.add("hook.OnNetworkAllocated")
				},
				BeforeNetworkRelease: func(context.Context) error {
					beforeReleaseCalls++
					h.events.add("hook.BeforeNetworkRelease")
					return tc.retireErr
				},
			})

			id := makeIdentity("sb-rollback-hook", 1, 1)
			_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "tpl:v1"))
			require.Error(t, err)
			require.Equal(t, 1, beforeReleaseCalls)

			events := h.events.snapshot()
			retireIdx := indexOf(events, "hook.BeforeNetworkRelease")
			require.Greater(t, retireIdx, indexOf(events, "hook.OnNetworkAllocated"))
			if tc.retireErr == nil {
				releaseIdx := indexOf(events, "network.Release")
				require.Greater(t, releaseIdx, retireIdx, "BeforeNetworkRelease must finish before network.Release")
				_, hasSlot := h.network.Lookup(id.SandboxUID)
				require.False(t, hasSlot)
			} else {
				require.NotContains(t, events, "network.Release", "network slot must not be released when BeforeNetworkRelease fails")
				_, hasSlot := h.network.Lookup(id.SandboxUID)
				require.True(t, hasSlot, "network slot must remain bound when BeforeNetworkRelease fails")
				_, hasRecord := h.store.get(id.SandboxUID)
				require.True(t, hasRecord, "durable record must remain intact for retry cleanup")
			}
		})
	}
}

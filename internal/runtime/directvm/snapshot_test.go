package directvm_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func TestHeartbeatCapabilitiesIndependentOfCheckSnapshot(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-elig", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	// Heartbeat tokens advertise RootfsOnlySnapshots independently of per-instance eligibility.
	tokens := h.coord.Backend().Capabilities.Node.HeartbeatTokens()
	require.Contains(t, tokens, fastletapi.CapabilityRootfsOnlySnapshots)
	require.Contains(t, tokens, fastletapi.CapabilityNativeRootfsOnlySnapshots)
	require.Contains(t, tokens, fastletapi.CapabilityRootfsBootCreate)
	require.Contains(t, tokens, fastletapi.CapabilityPublishingLocalConsume)

	// Backing-specific CheckSnapshot rejects an ineligible instance without pausing or mutating.
	h.artifacts.checkSnapshotFn = func(_ context.Context, _ directvm.InstanceRecord, _ *runtimecontract.SnapshotInput) error {
		return runtimecontract.ErrInsufficientStorage
	}
	h.events.reset()

	err = h.coord.CheckSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &id,
		Mode:         fastletapi.SnapshotModeRootfsOnly,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-a",
	})
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
	require.NotContains(t, h.events.snapshot(), "vmm.Capture")
	require.NotContains(t, h.events.snapshot(), "store.Commit:Running")

	// Identity mismatch is also rejected before any side effects.
	h.artifacts.checkSnapshotFn = nil
	wrongID := makeIdentity("sb-elig", 2, 1)
	err = h.coord.CheckSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &wrongID,
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-a",
	})
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
}

func TestRootfsOnlyCaptureFromOCIFullRestoreUsesJointProviderCutter(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	jointCutter := &fakeRootfsCutter{name: "overlaybd-joint", events: h.events}
	h.artifacts.bootKind = directvm.BootKindFull
	h.artifacts.jointAttachment = true
	h.artifacts.jointCutter = jointCutter
	h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/dev/snap/vmstate", MemoryPath: "/dev/snap/mem"}

	ctx := context.Background()
	id := makeIdentity("sb-oci-full", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "oci://registry/tpl-full:v1"))
	require.NoError(t, err)
	// Confirm separate InstanceStorage was never used for the joint attachment.
	require.Empty(t, h.storage.disks)

	result, err := h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &id,
		SnapshotID:   "snap-rootfs-1",
		Mode:         fastletapi.SnapshotModeRootfsOnly,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-derived-rootfs",
	})
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, result.Mode)
	require.Equal(t, "s3://templates/tpl-derived-rootfs/manifest.json", result.ManifestRef)

	require.Equal(t, 1, jointCutter.callCount(), "joint attachment provider's RootfsCutter must supply the cut")
	require.Equal(t, 0, h.storage.cutter.callCount(), "InstanceStorage cutter must not be used for a jointly attached disk")
}

func TestRootfsOnlyRejectsJointDiskWithoutCutterEvenWhenStorageHasCutter(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	h.artifacts.bootKind = directvm.BootKindFull
	h.artifacts.jointAttachment = true
	h.artifacts.jointCutter = nil
	h.artifacts.stateFiles = &directvm.VMStateFiles{StatePath: "/dev/snap/vmstate", MemoryPath: "/dev/snap/mem"}

	ctx := context.Background()
	id := makeIdentity("sb-joint-nocut", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "oci://registry/tpl-full:v1"))
	require.NoError(t, err)

	err = h.coord.CheckSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &id,
		Mode:         fastletapi.SnapshotModeRootfsOnly,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-no-cut",
	})
	require.ErrorIs(t, err, runtimecontract.ErrSnapshotUnsupported)
}

func TestRootfsOnlyCaptureFromSeparateDiskUsesStorageCutter(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-sep-disk", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	result, err := h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &id,
		SnapshotID:   "snap-sep-1",
		Mode:         fastletapi.SnapshotModeRootfsOnly,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-sep-rootfs",
	})
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, result.Mode)
	require.Equal(t, 1, h.storage.cutter.callCount())
}

func TestCheckpointCaptureExportsStateCallsOnPublishingAfterFenceAndPublishesOwner(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-ckpt", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	// Verify GetAccessDescriptor fails fast with ErrCaptureFenced while VMMState.Capture runs.
	var accessErrDuringCapture error
	h.vmm.onCapture = func(capCtx context.Context, _ directvm.CaptureSpec) {
		_, accessErrDuringCapture = h.coord.GetAccessDescriptor(capCtx, id)
	}

	var (
		publishingCalled     bool
		accessErrDuringPub   error
		publishingLocalReady bool
	)
	h.events.reset()

	result, err := h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:  id.SandboxUID,
		Identity:   &id,
		SnapshotID: "ckpt-1",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		OnPublishing: func(info runtimecontract.SnapshotPublishingInfo) {
			h.events.add("callback.OnPublishing")
			publishingCalled = true
			publishingLocalReady = info.LocalConsumable
			// Fence must already be cleared before OnPublishing fires.
			_, accessErrDuringPub = h.coord.GetAccessDescriptor(ctx, id)
		},
	})
	require.NoError(t, err)
	require.ErrorIs(t, accessErrDuringCapture, directvm.ErrCaptureFenced)
	require.True(t, publishingCalled)
	require.True(t, publishingLocalReady)
	require.NoError(t, accessErrDuringPub, "source fence must be released before OnPublishing")

	// Verify ordering: Capture -> Export(vault, policy) -> Commit(unfenced) -> OnPublishing -> PublishCheckpoint.
	events := h.events.snapshot()
	capIdx := indexOf(events, "vmm.Capture")
	vaultIdx := indexOf(events, "stateMover.Export:vault")
	policyIdx := indexOf(events, "stateMover.Export:policy")
	pubCbIdx := indexOf(events, "callback.OnPublishing")
	publishIdx := indexOf(events, "artifacts.PublishCheckpoint")
	require.Greater(t, vaultIdx, capIdx)
	require.Greater(t, policyIdx, vaultIdx)
	require.Greater(t, pubCbIdx, policyIdx)
	require.Greater(t, publishIdx, pubCbIdx)

	require.Len(t, h.artifacts.checkpoints, 1)
	ckpt := h.artifacts.checkpoints[0]
	require.Equal(t, artifacts.CheckpointOwner{SandboxUID: id.SandboxUID, Namespace: id.Namespace}, ckpt.owner)
	require.Contains(t, ckpt.artifact.PlatformState, runtimecontract.StateKindVault)
	require.Contains(t, ckpt.artifact.PlatformState, runtimecontract.StateKindPolicy)
	require.Equal(t, "ckpt-1", result.SnapshotID)
	require.Equal(t, fastletapi.SnapshotModeFull, result.Mode)
}

func TestTemplateCaptureNeverExportsPlatformState(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-tpl", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	result, err := h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &id,
		SnapshotID:   "tpl-snap-1",
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "shared-tpl",
	})
	require.NoError(t, err)
	require.Equal(t, "s3://templates/shared-tpl/manifest.json", result.ManifestRef)
	require.Empty(t, h.stateMover.exported, "template snapshots must never export vault or policy state")
	require.Len(t, h.artifacts.templates, 1)
	require.Empty(t, h.artifacts.templates[0].artifact.PlatformState)
}

func TestCheckpointStateExportFailureBlocksPublicationAndPreservesSandbox(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-export-fail", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	h.stateMover.exportErrKind = runtimecontract.StateKindVault
	h.stateMover.exportErr = errors.New("vault handler returned 500")
	onPublishingCalled := false

	_, err = h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:  id.SandboxUID,
		Identity:   &id,
		SnapshotID: "ckpt-fail",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		OnPublishing: func(_ runtimecontract.SnapshotPublishingInfo) {
			onPublishingCalled = true
		},
	})
	require.Error(t, err)
	require.False(t, onPublishingCalled)
	require.Empty(t, h.artifacts.checkpoints, "export failure must block checkpoint publication")

	// Source Sandbox stays unfenced and alive so the checkpoint can be retried.
	desc, err := h.coord.GetAccessDescriptor(ctx, id)
	require.NoError(t, err)
	require.NoError(t, desc.Validate())
}

func TestFailedCaptureRunsRecoverCaptureAndFencesOnRecoveryFailure(t *testing.T) {
	t.Parallel()

	t.Run("successful RecoverCapture clears fence", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		ctx := context.Background()
		id := makeIdentity("sb-cap-rec", 1, 1)
		_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
		require.NoError(t, err)

		h.vmm.captureErr = errors.New("disk freeze timeout")
		_, err = h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
			SandboxID:    id.SandboxUID,
			Identity:     &id,
			SnapshotID:   "snap-fail-1",
			Mode:         fastletapi.SnapshotModeFull,
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: "tpl-fail",
		})
		require.Error(t, err)
		require.Contains(t, h.events.snapshot(), "vmm.RecoverCapture")

		desc, err := h.coord.GetAccessDescriptor(ctx, id)
		require.NoError(t, err)
		require.NoError(t, desc.Validate())
	})

	t.Run("failed RecoverCapture keeps source fenced until live reconciliation", func(t *testing.T) {
		t.Parallel()
		h := newTestHarness(t)
		ctx := context.Background()
		id := makeIdentity("sb-cap-stuck", 1, 1)
		_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
		require.NoError(t, err)

		h.vmm.captureErr = errors.New("snapshot write error")
		h.vmm.recoverCaptureErr = errors.New("vmm resume failed")
		_, err = h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
			SandboxID:    id.SandboxUID,
			Identity:     &id,
			SnapshotID:   "snap-stuck-1",
			Mode:         fastletapi.SnapshotModeFull,
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: "tpl-stuck",
		})
		require.Error(t, err)

		rec, ok := h.store.get(id.SandboxUID)
		require.True(t, ok)
		require.True(t, rec.RecoveryRequired)
		require.True(t, rec.CaptureFenced)

		_, err = h.coord.GetAccessDescriptor(ctx, id)
		require.ErrorIs(t, err, directvm.ErrCaptureFenced)

		// Once RecoverCapture succeeds via ReconcileSandbox, traffic resumes.
		h.vmm.recoverCaptureErr = nil
		require.NoError(t, h.coord.ReconcileSandbox(ctx, id))
		_, err = h.coord.GetAccessDescriptor(ctx, id)
		require.NoError(t, err)
	})
}

func TestDeleteSnapshotCleansLocalStagingOnly(t *testing.T) {
	t.Parallel()

	h := newTestHarness(t)
	ctx := context.Background()
	id := makeIdentity("sb-del-snap", 1, 1)
	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "ubuntu:22.04"))
	require.NoError(t, err)

	_, err = h.coord.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		Identity:     &id,
		SnapshotID:   "snap-local-1",
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-keep",
	})
	require.NoError(t, err)

	stagingPath := filepath.Join(h.stagingRoot, "snap-local-1")
	_, err = os.Stat(stagingPath)
	require.NoError(t, err)

	require.ErrorIs(t, h.coord.DeleteSnapshot(ctx, "../escape"), runtimecontract.ErrInvalidConfig)
	require.NoError(t, h.coord.DeleteSnapshot(ctx, "snap-local-1"))
	_, err = os.Stat(stagingPath)
	require.True(t, os.IsNotExist(err))
	// Published artifact in ArtifactStore is untouched.
	require.Len(t, h.artifacts.templates, 1)
}

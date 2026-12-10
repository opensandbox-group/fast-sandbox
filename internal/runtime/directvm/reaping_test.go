package directvm_test

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func TestStopAndMarkReapingAndReapSandbox(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t)
	id := makeIdentity("sb-reap", 1, 1)

	sb, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "alpine:latest"))
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationRunningVerified, sb.Observation.State)

	h.events.reset()
	require.NoError(t, h.coord.StopAndMarkReaping(ctx, id))

	events := h.events.snapshot()
	require.Contains(t, events, "vmm.Stop")
	require.Contains(t, events, "store.Commit:Reaping")
	require.NotContains(t, events, "vmm.Cleanup")
	require.NotContains(t, events, "network.Release")
	require.NotContains(t, events, "cgroup.RemoveSandbox")
	require.NotContains(t, events, "artifacts.ReleaseBoot")
	require.NotContains(t, events, "store.Forget")

	rec, ok := h.store.get(id.SandboxUID)
	require.True(t, ok)
	require.Equal(t, directvm.InstancePhaseReaping, rec.Phase)
	require.Equal(t, 0, rec.PID)
	require.False(t, rec.CaptureFenced)

	// Reaping attempts are no longer visible as live sandboxes.
	_, err = h.coord.InspectSandbox(ctx, id)
	require.ErrorIs(t, err, runtimecontract.ErrSandboxNotFound)
	listed, err := h.coord.ListSandboxes(ctx)
	require.NoError(t, err)
	require.Empty(t, listed)

	// Repeated StopAndMarkReaping is idempotent without re-stopping the VMM.
	h.events.reset()
	require.NoError(t, h.coord.StopAndMarkReaping(ctx, id))
	require.NotContains(t, h.events.snapshot(), "vmm.Stop")

	// ReapSandbox performs slow resource reclamation without calling VMM.Stop again.
	h.events.reset()
	require.NoError(t, h.coord.ReapSandbox(ctx, id))
	reapEvents := h.events.snapshot()
	require.NotContains(t, reapEvents, "vmm.Stop")
	require.Contains(t, reapEvents, "vmm.Cleanup")
	require.Contains(t, reapEvents, "network.Release")
	require.Contains(t, reapEvents, "cgroup.RemoveSandbox")
	require.Contains(t, reapEvents, "artifacts.ReleaseBoot")
	require.Contains(t, reapEvents, "store.Forget")

	_, ok = h.store.get(id.SandboxUID)
	require.False(t, ok)

	// Repeated ReapSandbox after Forget is a no-op.
	h.events.reset()
	require.NoError(t, h.coord.ReapSandbox(ctx, id))
	require.Empty(t, h.events.snapshot())
}

func TestRecoverReapingAttemptCleansUpWithoutReadmitting(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t)
	id := makeIdentity("sb-recover-reaping", 1, 1)

	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "alpine:latest"))
	require.NoError(t, err)
	require.NoError(t, h.coord.StopAndMarkReaping(ctx, id))

	h.events.reset()
	recovered, err := h.coord.Recover(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, recovered)

	events := h.events.snapshot()
	require.Contains(t, events, "vmm.Stop")
	require.Contains(t, events, "vmm.Cleanup")
	require.Contains(t, events, "network.Release")
	require.Contains(t, events, "cgroup.RemoveSandbox")
	require.Contains(t, events, "artifacts.ReleaseBoot")
	require.Contains(t, events, "store.Forget")

	_, ok := h.store.get(id.SandboxUID)
	require.False(t, ok)
}

func TestRecoverReapingToleratesAlreadyDeletedDiskAndBootResources(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t)
	id := makeIdentity("sb-recover-partial-reap", 1, 1)

	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id, "alpine:latest"))
	require.NoError(t, err)
	require.NoError(t, h.coord.StopAndMarkReaping(ctx, id))

	// Simulate a crash after ReapSandbox already removed the writable disk and
	// OCI/native boot artifacts but before store.Forget completed.
	h.storage.recoverErr = os.ErrNotExist
	h.artifacts.recoverErr = os.ErrNotExist

	h.events.reset()
	recovered, err := h.coord.Recover(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, recovered)

	events := h.events.snapshot()
	require.NotContains(t, events, "storage.Recover")
	require.NotContains(t, events, "artifacts.RecoverBoot")
	require.Contains(t, events, "vmm.Stop")
	require.Contains(t, events, "vmm.Cleanup")
	require.Contains(t, events, "storage.Release")
	require.Contains(t, events, "artifacts.ReleaseBoot")
	require.Contains(t, events, "store.Forget")

	_, ok := h.store.get(id.SandboxUID)
	require.False(t, ok)
}

func TestEnsureSandboxReapsStaleReapingPriorIncarnation(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t)
	id1 := makeIdentity("sb-reap-replace", 1, 1)
	id2 := makeIdentity("sb-reap-replace", 2, 2)

	_, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id1, "alpine:latest"))
	require.NoError(t, err)
	require.NoError(t, h.coord.StopAndMarkReaping(ctx, id1))

	// Same identity must not revive a reaping attempt.
	_, err = h.coord.EnsureSandbox(ctx, makeEnsureInput(id1, "alpine:latest"))
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)

	// Newer incarnation finishes reaping the old attempt before creating the new VM.
	h.events.reset()
	sb2, err := h.coord.EnsureSandbox(ctx, makeEnsureInput(id2, "alpine:latest"))
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationRunningVerified, sb2.Observation.State)
	require.Equal(t, id2, sb2.Config.Identity)

	events := h.events.snapshot()
	require.Contains(t, events, "vmm.Cleanup")
	require.Contains(t, events, "store.Forget")
	require.Contains(t, events, "vmm.Start")

	rec, ok := h.store.get(id2.SandboxUID)
	require.True(t, ok)
	require.Equal(t, directvm.InstancePhaseRunning, rec.Phase)
	require.Equal(t, id2, rec.Config.Identity)
}

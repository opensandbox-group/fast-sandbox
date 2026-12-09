package containerd

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// newRecoveryRuntime returns a BackendRuntime wired to the manager with a
// temporary owner anchor root so tests never touch the default host path.
func newRecoveryRuntime(t *testing.T, manager *fastletnetwork.Manager) *BackendRuntime {
	t.Helper()
	runtime := newTestContainerdRuntime()
	runtime.fastletPodUID = inventoryTestPodUID
	runtime.networkManager = manager
	runtime.ownerAnchorRoot = t.TempDir()
	return runtime
}

func TestRecoverRuntimeResourcesWithoutManagerIsNoOp(t *testing.T) {
	runtime := newTestContainerdRuntime()
	// Anchor convergence and backfill run without a network manager; keep the
	// run hermetic instead of touching the default host anchor root.
	runtime.ownerAnchorRoot = t.TempDir()
	metadata := recoverMetadataFor(&fastletnetwork.Slot{Owner: fastletnetwork.Owner{SandboxUID: recoverTestSandboxUID}})
	require.NoError(t, runtime.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil))
}

func TestRecoverRuntimeResourcesRetainsMatchingSandbox(t *testing.T) {
	driver := newRecoveryRuntime(t, newRecoverNetworkManager(t))

	slot := acquireRecoverSlot(t, driver.networkManager)
	metadata := recoverMetadataFor(slot)

	require.NoError(t, driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil))
	require.Equal(t, 1, driver.networkManager.Snapshot().Bound, "the bound slot must survive recovery")

	// A Fastlet restart re-runs recovery against the same inventory and
	// must stay idempotent.
	require.NoError(t, driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil))
	require.Equal(t, 1, driver.networkManager.Snapshot().Bound)

	// The legacy runtime was re-anchored: its ownership is now trackable
	// through teardown.
	anchor, err := driver.anchorStore().load(recoverTestSandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor)
	require.Equal(t, ownerAnchorPhaseActive, anchor.Phase)
	require.Equal(t, slot.ID, anchor.Allocation.Network.SlotID)
}

func TestRecoverRuntimeResourcesRejectsDescriptorDrift(t *testing.T) {
	drifts := []struct {
		name  string
		shift func(*SandboxMetadata)
	}{
		{"missing slot", func(m *SandboxMetadata) { m.Config.Identity.SandboxUID = "sandbox-orphan" }},
		{"empty slot id", func(m *SandboxMetadata) { m.Allocation.Network.SlotID = "" }},
		{"slot id mismatch", func(m *SandboxMetadata) { m.Allocation.Network.SlotID = "slot-other" }},
		{"netns path mismatch", func(m *SandboxMetadata) { m.Allocation.Network.NamespacePath = "/host/netns/other" }},
		{"ip mismatch", func(m *SandboxMetadata) { m.Allocation.Network.IP = "172.30.0.250" }},
	}
	for _, drift := range drifts {
		t.Run(drift.name, func(t *testing.T) {
			driver := newRecoveryRuntime(t, newRecoverNetworkManager(t))

			slot := acquireRecoverSlot(t, driver.networkManager)
			metadata := recoverMetadataFor(slot)
			drift.shift(metadata)

			err := driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil)
			require.ErrorIs(t, err, fastletnetwork.ErrStateInconsistent)
			require.Equal(t, 1, driver.networkManager.Snapshot().Bound, "a drift failure must not release the slot")
		})
	}
}

func TestRecoverRuntimeResourcesSkipsNilInventoryEntries(t *testing.T) {
	driver := newRecoveryRuntime(t, newRecoverNetworkManager(t))

	slot := acquireRecoverSlot(t, driver.networkManager)
	metadata := recoverMetadataFor(slot)

	require.NoError(t, driver.recoverRuntimeResources(context.Background(),
		[]*SandboxMetadata{nil, metadata, nil}, nil))
	require.Equal(t, 1, driver.networkManager.Snapshot().Bound)
}

func TestRecoverRuntimeResourcesFencesStaleOwnerGeneration(t *testing.T) {
	// The durable network descriptor matches, but the inventory carries a
	// newer instance generation than the slot owner: recovery must forward
	// the full owner identity so Reconcile rejects a stale generation from
	// adopting a live slot.
	driver := newRecoveryRuntime(t, newRecoverNetworkManager(t))

	slot := acquireRecoverSlot(t, driver.networkManager)
	metadata := recoverMetadataFor(slot)
	metadata.Config.Identity.InstanceGeneration = 2

	err := driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil)
	require.ErrorIs(t, err, fastletnetwork.ErrStateInconsistent)
	require.Equal(t, 1, driver.networkManager.Snapshot().Bound)
}

func TestRecoverRuntimeResourcesDefaultsMissingIdentityCounters(t *testing.T) {
	// Durable rows persisted before generation/attempt fencing exist carry
	// zero counters; recovery must reconcile them as generation 1 / attempt 1.
	driver := newRecoveryRuntime(t, newRecoverNetworkManager(t))

	slot := acquireRecoverSlot(t, driver.networkManager)
	metadata := recoverMetadataFor(slot)
	metadata.Config.Identity.InstanceGeneration = 0
	metadata.Config.Identity.AssignmentAttempt = 0

	require.NoError(t, driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil))
	require.Equal(t, 1, driver.networkManager.Snapshot().Bound)
}

func TestRecoverRuntimeResourcesConvergesResidualOwnerAnchor(t *testing.T) {
	// The containerd container is already gone but the Active anchor of the
	// bound attempt survived a crash: recovery must release the slot by
	// owner and remove the anchor before any destructive reconciliation.
	manager := newRecoverNetworkManager(t)
	driver := newAnchoredRuntime(t, newFakeContainerStore(), newFakeTaskClient(), manager)
	store := driver.anchorStore()

	slot := acquireRecoverSlot(t, driver.networkManager)
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: identityFromOwner(slot.Owner, inventoryTestPodUID), Allocation: allocationFromSlot(slot),
	}))

	require.NoError(t, driver.recoverRuntimeResources(context.Background(), nil, nil))
	require.Equal(t, 0, driver.networkManager.Snapshot().Bound, "the anchor's slot must be released by owner")
	require.Equal(t, 0, driver.networkManager.Snapshot().Destroying)
	anchor, err := store.load(recoverTestSandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor, "the converged teardown must remove its anchor")
}

func TestRecoverRuntimeResourcesConvergesAbandonedCreatingAnchor(t *testing.T) {
	// A crash between the Creating anchor and container creation leaves a
	// bound slot owned by an attempt that never committed: recovery releases
	// the slot through the anchor and removes the record.
	manager := newRecoverNetworkManager(t)
	driver := newAnchoredRuntime(t, newFakeContainerStore(), newFakeTaskClient(), manager)
	store := driver.anchorStore()

	slot := acquireRecoverSlot(t, driver.networkManager)
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseCreating,
		Identity: identityFromOwner(slot.Owner, inventoryTestPodUID),
	}))

	require.NoError(t, driver.recoverRuntimeResources(context.Background(), nil, nil))
	require.Equal(t, 0, driver.networkManager.Snapshot().Bound)
	anchor, err := store.load(recoverTestSandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor)
}

func TestRecoverRuntimeResourcesFailsClosedOnCorruptOwnerAnchor(t *testing.T) {
	// One unreadable anchor must abort recovery before destructive slot
	// reconciliation: both the bound live slot and the not-yet-reconciled
	// orphan slot survive the failed recovery.
	manager := newNetworkManagerOfCapacity(t, 2, nil)
	driver := newRecoveryRuntime(t, manager)
	store := driver.anchorStore()

	liveSlot := acquireRecoverSlot(t, manager)
	_, err := manager.Acquire(context.Background(), fastletnetwork.Owner{
		SandboxUID: "sandbox-orphan", SandboxName: "orphan", SandboxNamespace: "tenant-a",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-1", AssignmentAttempt: 1,
	})
	require.NoError(t, err)
	metadata := recoverMetadataFor(liveSlot)
	require.NoError(t, writeCorruptAnchor(store, "sandbox-corrupt"))

	err = driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil)
	require.ErrorContains(t, err, "parse owner anchor")
	require.Equal(t, 2, manager.Snapshot().Bound, "recovery must not reach Reconcile: no slot may be destroyed")
	anchor, err := store.load(recoverTestSandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor, "no anchor may be written while the ownership evidence is incomplete")

	// Once the corruption is gone, the healthy path destroys the orphan slot
	// through Reconcile and keeps the live attempt's bound slot.
	require.NoError(t, store.remove("sandbox-corrupt"))
	require.NoError(t, driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil))
	require.Equal(t, 1, manager.Snapshot().Bound)
	anchor, err = store.load(recoverTestSandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor, "the live attempt is re-anchored on the healthy path")
}

func writeCorruptAnchor(store *ownerAnchorStore, sandboxUID string) error {
	path, err := store.anchorPath(sandboxUID)
	if err != nil {
		return err
	}
	return atomicWriteFile(path, []byte(`{"version":1,"phase":`), 0600)
}

func TestRecoverRuntimeResourcesHoldsLiveSandboxWithPendingDeleteAnchor(t *testing.T) {
	// A Deleting anchor whose container is still alive records an exit that
	// is not confirmed. Recovery must hold the anchor and the live attempt:
	// the ordinary delete path converges the teardown behind its own fences.
	manager := newRecoverNetworkManager(t)

	slot := acquireRecoverSlot(t, manager)
	allocation := allocationFromSlot(slot)
	identity := identityFromOwner(slot.Owner, inventoryTestPodUID)
	identity.RouteGeneration = 1
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = stoppedTaskFixture(identity.SandboxUID)
	liveStore := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	driver := newAnchoredRuntime(t, liveStore, tasks, manager)
	store := driver.anchorStore()
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseDeleting,
		Identity: identity, Allocation: allocation,
	}))

	metadata := recoverMetadataFor(slot)
	metadata.Config.Identity = identity
	metadata.Allocation = allocation
	require.NoError(t, driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil))
	require.Equal(t, 1, manager.Snapshot().Bound, "a pending delete must not release the live slot")
	require.True(t, liveStore.has(identity.SandboxUID), "an unconfirmed exit must not delete the live container")
	anchor, err := store.load(recoverTestSandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor)
	require.Equal(t, ownerAnchorPhaseDeleting, anchor.Phase, "recovery must hold the pending teardown record")
}

func TestRecoverRuntimeResourcesReAnchorsNewerAttemptOverStaleAnchor(t *testing.T) {
	// A mixed-version replacement left a stale attempt-1 anchor while a
	// newer attempt-2 container is live and owns the slot. Recovery must not
	// touch the live attempt: it only re-anchors the live attempt identity.
	manager := newRecoverNetworkManager(t)

	liveOwner := fastletnetwork.Owner{
		SandboxUID: recoverTestSandboxUID, SandboxName: recoverTestSandboxUID, SandboxNamespace: "tenant-a",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-1", AssignmentAttempt: 2,
	}
	slot, err := manager.Acquire(context.Background(), liveOwner)
	require.NoError(t, err)
	liveIdentity := identityFromOwner(liveOwner, inventoryTestPodUID)
	liveIdentity.RouteGeneration = 1
	allocation := allocationFromSlot(slot)

	tasks := newFakeTaskClient()
	driver := newAnchoredRuntime(t, newFakeContainerStore(anchoredContainerFixture(liveIdentity, allocation)), tasks, manager)
	store := driver.anchorStore()
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: anchoredIdentity(recoverTestSandboxUID, 1, 1), Allocation: allocation,
	}))

	metadata := recoverMetadataFor(slot)
	metadata.Config.Identity = liveIdentity
	metadata.Allocation = allocation
	require.NoError(t, driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil))
	require.Equal(t, 1, manager.Snapshot().Bound, "the live attempt's slot must survive")

	anchor, err := store.load(recoverTestSandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor)
	require.Equal(t, ownerAnchorPhaseActive, anchor.Phase)
	require.Equal(t, int64(2), anchor.Identity.AssignmentAttempt, "the anchor must record the live attempt")
}

func TestRecoverRuntimeResourcesReAnchorsNewerAttemptOverStaleAnchorWithoutNetworkManager(t *testing.T) {
	liveIdentity := anchoredIdentity(recoverTestSandboxUID, 1, 2)
	liveIdentity.RouteGeneration = 1
	driver := newAnchoredRuntime(t, newFakeContainerStore(anchoredContainerFixture(liveIdentity, fastletapi.RuntimeAllocation{})), newFakeTaskClient(), nil)
	store := driver.anchorStore()
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: anchoredIdentity(recoverTestSandboxUID, 1, 1),
	}))

	metadata := &SandboxMetadata{
		Config:      fastletapi.RuntimeSandboxConfig{Identity: liveIdentity},
		ContainerID: recoverTestSandboxUID,
		Phase:       "running",
	}
	require.NoError(t, driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil))

	anchor, err := store.load(recoverTestSandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor)
	require.Equal(t, ownerAnchorPhaseActive, anchor.Phase)
	require.Equal(t, int64(2), anchor.Identity.AssignmentAttempt)
}

func TestRecoverRuntimeResourcesRejectsAnchorNewerThanLiveRuntime(t *testing.T) {
	// An anchor recording a newer attempt than the live runtime is an
	// ambiguous mixed-version state: recovery must fail closed instead of
	// guessing which attempt owns the slot.
	manager := newRecoverNetworkManager(t)
	driver := newRecoveryRuntime(t, manager)
	store := driver.anchorStore()

	slot := acquireRecoverSlot(t, manager)
	identity := identityFromOwner(slot.Owner, inventoryTestPodUID)
	identity.AssignmentAttempt = 3
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: identity, Allocation: allocationFromSlot(slot),
	}))

	metadata := recoverMetadataFor(slot)
	err := driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{metadata}, nil)
	require.ErrorIs(t, err, fastletnetwork.ErrStateInconsistent)
	require.Equal(t, 1, manager.Snapshot().Bound, "an ambiguous state must not release the slot")
}

func TestRecoverRuntimeResourcesBackfillsAnchorsForLegacyContainers(t *testing.T) {
	// Containers created before owner anchors existed must not be treated as
	// orphans: recovery keeps their slots and backfills an anchor so the
	// next teardown stays trackable.
	manager := newRecoverNetworkManager(t)

	slot := acquireRecoverSlot(t, manager)
	allocation := allocationFromSlot(slot)
	identity := identityFromOwner(slot.Owner, inventoryTestPodUID)
	identity.RouteGeneration = 1
	container := anchoredContainerFixture(identity, allocation)
	driver := newAnchoredRuntime(t, newFakeContainerStore(container), newFakeTaskClient(), manager)
	store := driver.anchorStore()

	require.NoError(t, driver.recoverRuntimeResources(context.Background(), []*SandboxMetadata{recoverMetadataFor(slot)}, nil))
	require.Equal(t, 1, manager.Snapshot().Bound, "a legacy container must keep its bound slot")

	anchor, err := store.load(recoverTestSandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor)
	require.Equal(t, ownerAnchorPhaseActive, anchor.Phase)
	require.Equal(t, identity.SandboxUID, anchor.Identity.SandboxUID)
	require.Equal(t, allocation.Network.SlotID, anchor.Allocation.Network.SlotID)
}

func TestRecoverRuntimeResourcesConvergesContainerGoneResidualViaInventory(t *testing.T) {
	// Full end-to-end residual convergence through the in-memory containerd:
	// the container and task were already deleted when the process crashed,
	// so only the Deleting anchor and its bound slot survived.
	manager := newRecoverNetworkManager(t)

	slot := acquireRecoverSlot(t, manager)
	allocation := allocationFromSlot(slot)
	identity := identityFromOwner(slot.Owner, inventoryTestPodUID)
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = stoppedTaskFixture(identity.SandboxUID)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	driver := newAnchoredRuntime(t, objects, tasks, manager)
	store := driver.anchorStore()
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseDeleting,
		Identity: identity, Allocation: allocation,
	}))

	// Simulate the crash window: container and task are gone, the anchor and
	// bound slot are not.
	objects.remove(identity.SandboxUID)
	tasks.mu.Lock()
	delete(tasks.tasks, identity.SandboxUID)
	tasks.mu.Unlock()

	require.NoError(t, driver.recoverRuntimeResources(context.Background(), nil, nil))
	require.Equal(t, 0, manager.Snapshot().Bound, "the anchor's slot must be released by its owner")
	anchor, err := store.load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor, "the converged teardown must not leave an anchor")
}

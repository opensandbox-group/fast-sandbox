package containerd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	tasktypes "github.com/containerd/containerd/api/types/task"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/snapshots"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	infracatalog "fast-sandbox/internal/catalog/infra"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func TestEnsureContainerdSandboxAbsentAlreadyAbsent(t *testing.T) {
	backend := newFakeContainerdDeleteBackend(false, false, nil)

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.NoError(t, err)
	require.Equal(t, 1, backend.removeSnapshotCalls)
	require.Equal(t, 2, backend.loadContainerCalls)
}

func TestEnsureContainerdSandboxAbsentTaskNotFound(t *testing.T) {
	backend := newFakeContainerdDeleteBackend(true, true, nil)
	backend.container.taskErr = errdefs.ErrNotFound

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.NoError(t, err)
	require.True(t, backend.container.deleteCalled)
	require.False(t, backend.containerExists)
	require.False(t, backend.snapshotExists)
}

func TestEnsureContainerdSandboxAbsentUnknownTaskLoadErrorConvergesWhenContainerIsDeleted(t *testing.T) {
	backend := newFakeContainerdDeleteBackend(true, true, nil)
	backend.container.taskErr = errors.New("task service unavailable")

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.NoError(t, err)
	require.True(t, backend.container.deleteCalled)
}

func TestEnsureContainerdSandboxAbsentStoppedTaskIsNotSignalled(t *testing.T) {
	task := &fakeContainerdDeleteTask{status: containerd.Status{Status: containerd.Stopped}}
	backend := newFakeContainerdDeleteBackend(true, true, task)

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.NoError(t, err)
	require.Empty(t, task.signals)
	require.True(t, task.deleteCalled)
	require.True(t, backend.container.deleteCalled)
}

func TestEnsureContainerdSandboxAbsentRunningTaskStopsGracefully(t *testing.T) {
	waitCh := make(chan containerd.ExitStatus)
	task := &fakeContainerdDeleteTask{
		status: containerd.Status{Status: containerd.Running},
		waitCh: waitCh,
		onKill: func(signal syscall.Signal) {
			if signal == syscall.SIGTERM {
				close(waitCh)
			}
		},
	}
	backend := newFakeContainerdDeleteBackend(true, true, task)

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Second)

	require.NoError(t, err)
	require.Equal(t, []syscall.Signal{syscall.SIGTERM}, task.signals)
	require.True(t, task.deleteCalled)
}

func TestEnsureContainerdSandboxAbsentRunningTaskIsForceKilledAfterTimeout(t *testing.T) {
	exitCh := make(chan containerd.ExitStatus, 1)
	task := &fakeContainerdDeleteTask{
		status: containerd.Status{Status: containerd.Running},
		waitCh: exitCh, pendingExit: exitCh, requireExitWaitBeforeDelete: true,
		onKill: func(signal syscall.Signal) {
			if signal == syscall.SIGKILL {
				exitCh <- containerd.ExitStatus{}
			}
		},
	}
	backend := newFakeContainerdDeleteBackend(true, true, task)

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.NoError(t, err)
	require.Equal(t, []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL}, task.signals)
	require.False(t, task.deleteBeforeExitWait, "SIGKILL exit must be consumed before Task.Delete")
	require.True(t, task.deleteCalled)
}

func TestEnsureContainerdSandboxAbsentWaitFailureStillForcesTaskDeletion(t *testing.T) {
	task := &fakeContainerdDeleteTask{
		status:  containerd.Status{Status: containerd.Running},
		waitErr: errors.New("wait service unavailable"),
	}
	backend := newFakeContainerdDeleteBackend(true, true, task)

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.NoError(t, err)
	require.Equal(t, []syscall.Signal{syscall.SIGTERM}, task.signals)
	require.True(t, task.deleteCalled)
}

func TestEnsureContainerdSandboxAbsentUnknownTaskStatusConvergesAfterForcedDelete(t *testing.T) {
	task := &fakeContainerdDeleteTask{
		statusErr: errors.New("status service unavailable"),
	}
	backend := newFakeContainerdDeleteBackend(true, true, task)

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.NoError(t, err)
	require.Empty(t, task.signals)
	require.True(t, task.deleteCalled)
}

func TestEnsureContainerdSandboxAbsentIgnoresCleanupErrorsAfterVerifiedAbsence(t *testing.T) {
	task := &fakeContainerdDeleteTask{
		status:    containerd.Status{Status: containerd.Stopped},
		deleteErr: errors.New("task delete transport error"),
	}
	backend := newFakeContainerdDeleteBackend(true, true, task)
	backend.container.deleteErr = errors.New("container delete transport error")
	backend.container.removeEvenOnDeleteError = true
	backend.removeSnapshotErr = errors.New("snapshot delete transport error")
	backend.removeEvenOnSnapshotError = true

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.NoError(t, err)
}

func TestEnsureContainerdSandboxAbsentFailsWhenContainerRemains(t *testing.T) {
	backend := newFakeContainerdDeleteBackend(true, false, nil)
	backend.container.taskErr = errdefs.ErrNotFound
	backend.container.deleteErr = errors.New("container busy")

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.ErrorContains(t, err, "container busy")
	require.ErrorContains(t, err, "still exists after deletion")
}

func TestEnsureContainerdSandboxAbsentFailsWhenSnapshotRemains(t *testing.T) {
	backend := newFakeContainerdDeleteBackend(false, true, nil)
	backend.removeSnapshotErr = errors.New("snapshot busy")

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.ErrorContains(t, err, "snapshot busy")
	require.ErrorContains(t, err, "still exists after deletion")
}

func TestEnsureContainerdSandboxAbsentFailsWhenVerificationIsUnavailable(t *testing.T) {
	backend := newFakeContainerdDeleteBackend(false, false, nil)
	backend.verifyContainerErr = errors.New("containerd unavailable")
	backend.verifySnapshotErr = errors.New("snapshotter unavailable")

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.ErrorContains(t, err, "containerd unavailable")
	require.ErrorContains(t, err, "snapshotter unavailable")
}

func TestEnsureContainerdSandboxAbsentDoesNotRemoveSnapshotAfterUnknownLoadFailure(t *testing.T) {
	backend := newFakeContainerdDeleteBackend(true, true, nil)
	backend.initialContainerErr = errors.New("containerd unavailable")

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond)

	require.ErrorContains(t, err, "load container")
	require.Zero(t, backend.removeSnapshotCalls)
	require.True(t, backend.snapshotExists)
}

func TestEnsureContainerdSandboxAbsentIsRepeatable(t *testing.T) {
	backend := newFakeContainerdDeleteBackend(true, true, &fakeContainerdDeleteTask{
		status: containerd.Status{Status: containerd.Stopped},
	})

	require.NoError(t, ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond))
	require.NoError(t, ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "snapshot", time.Millisecond))
}

func TestEnsureContainerdSandboxAbsentPrefersContainerSnapshotKey(t *testing.T) {
	backend := newFakeContainerdDeleteBackend(true, true, nil)
	backend.container.taskErr = errdefs.ErrNotFound
	backend.container.snapshotKey = "sandbox-legacy-snapshot"

	err := ensureContainerdSandboxAbsent(context.Background(), backend, "sandbox", "sandbox-attempt-snapshot", time.Millisecond)

	require.NoError(t, err)
	require.Equal(t, []string{"sandbox-legacy-snapshot"}, backend.removedSnapshots)
	require.Equal(t, []string{"sandbox-legacy-snapshot"}, backend.statedSnapshots)
}

// failingRegistryProvider makes every image pull fail deterministically so
// EnsureSandbox tests can drive the create path into its failure teardown
// without touching the network.
type failingRegistryProvider struct{}

func (failingRegistryProvider) Credentials(string) (registryconfig.Credential, bool, error) {
	return registryconfig.Credential{}, false, errors.New("registry unavailable")
}

func newAnchoredDeleteFixture(t *testing.T) (*BackendRuntime, *fakeContainerStore, *fakeSnapshotter) {
	t.Helper()
	manager := newRecoverNetworkManager(t)
	slot := acquireRecoverSlot(t, manager)
	allocation := allocationFromSlot(slot)
	identity := identityFromOwner(slot.Owner, inventoryTestPodUID)
	identity.RouteGeneration = 1

	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = stoppedTaskFixture(identity.SandboxUID)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	runtime := newAnchoredRuntime(t, objects, tasks, manager)
	snapshotter, ok := runtime.client.SnapshotService(runtime.snapshotter()).(*fakeSnapshotter)
	require.True(t, ok, "the anchored runtime must be backed by the fake snapshotter")
	return runtime, objects, snapshotter
}

func anchorFixtureIdentity() fastletapi.SandboxIdentity {
	return anchoredIdentity(recoverTestSandboxUID, 1, 1)
}

func TestDeleteSandboxRemovesOwnerAnchorAfterVerifiedTeardown(t *testing.T) {
	runtime, objects, snapshotter := newAnchoredDeleteFixture(t)
	slot, ok := runtime.networkManager.Lookup(recoverTestSandboxUID)
	require.True(t, ok)
	identity := identityFromOwner(slot.Owner, inventoryTestPodUID)
	identity.RouteGeneration = 1
	allocation := allocationFromSlot(slot)
	store := runtime.anchorStore()
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: identity, Allocation: allocation,
	}))

	require.NoError(t, runtime.DeleteSandbox(context.Background(), identity))
	require.False(t, objects.has(identity.SandboxUID), "the container must be deleted")
	require.False(t, snapshotter.hasSnapshot(snapShotName(identity.SandboxUID)), "the snapshot must be removed")
	require.Equal(t, 0, runtime.networkManager.Snapshot().Bound, "the slot must be released by owner")
	anchor, err := store.load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor, "a verified teardown must remove its owner anchor")
}

func TestDeleteSandboxRetainsOwnerAnchorWhenSlotReleaseFails(t *testing.T) {
	// The first delete releases the containerd objects, then fails on the
	// slot destroy: the anchor must survive on disk as the only owner
	// evidence of the unfinished teardown, and the retry must converge.
	identity := anchorFixtureIdentity()

	runDeleteWithFlakyRelease := func(t *testing.T) (*BackendRuntime, *ownerAnchorStore) {
		t.Helper()
		manager := newNetworkManagerOfCapacity(t, 1, newFlakyDestroyNetDriver(1))
		slot := acquireRecoverSlot(t, manager)
		allocation := allocationFromSlot(slot)
		tasks := newFakeTaskClient()
		tasks.tasks[identity.SandboxUID] = stoppedTaskFixture(identity.SandboxUID)
		runtime := newAnchoredRuntime(t, newFakeContainerStore(anchoredContainerFixture(identity, allocation)), tasks, manager)
		store := runtime.anchorStore()
		require.NoError(t, store.save(&ownerAnchor{
			Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
			Identity: identity, Allocation: allocation,
		}))
		return runtime, store
	}

	runtime, store := runDeleteWithFlakyRelease(t)
	err := runtime.DeleteSandbox(context.Background(), identity)
	require.ErrorContains(t, err, "release network slot")
	anchor, anchorErr := store.load(identity.SandboxUID)
	require.NoError(t, anchorErr)
	require.NotNil(t, anchor)
	require.Equal(t, ownerAnchorPhaseDeleting, anchor.Phase,
		"a failed teardown must keep its owner anchor for retry or restart recovery")
	require.Equal(t, 1, runtime.networkManager.Snapshot().Destroying)

	// The retry releases the stuck slot by owner and removes the anchor.
	require.NoError(t, runtime.DeleteSandbox(context.Background(), identity))
	anchor, anchorErr = store.load(identity.SandboxUID)
	require.NoError(t, anchorErr)
	require.Nil(t, anchor)
	require.Equal(t, 0, runtime.networkManager.Snapshot().Destroying)
}

func TestDeleteSandboxFailureConvergesThroughRestartRecovery(t *testing.T) {
	// Same failed first delete as the retry case, but the convergence comes
	// from a restart recovery instead of a repeated delete.
	identity := anchorFixtureIdentity()
	manager := newNetworkManagerOfCapacity(t, 1, newFlakyDestroyNetDriver(1))
	slot := acquireRecoverSlot(t, manager)
	allocation := allocationFromSlot(slot)
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = stoppedTaskFixture(identity.SandboxUID)
	runtime := newAnchoredRuntime(t, newFakeContainerStore(anchoredContainerFixture(identity, allocation)), tasks, manager)
	store := runtime.anchorStore()
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: identity, Allocation: allocation,
	}))

	require.ErrorContains(t, runtime.DeleteSandbox(context.Background(), identity), "release network slot")

	require.NoError(t, runtime.recoverRuntimeResources(context.Background(), nil))
	require.Equal(t, 0, manager.Snapshot().Destroying, "recovery must converge the recorded teardown")
	anchor, err := store.load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor)
}

func TestDeleteSandboxAlignsStaleAnchorToLiveAttempt(t *testing.T) {
	// A stale attempt-1 anchor must never point the release or the per-UID
	// cleanup at the wrong incarnation: the delete re-anchors to the live
	// attempt-2 before tearing it down.
	manager := newRecoverNetworkManager(t)
	slot, err := manager.Acquire(context.Background(), fastletnetwork.Owner{
		SandboxUID: recoverTestSandboxUID, SandboxName: recoverTestSandboxUID, SandboxNamespace: "tenant-a",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-1", AssignmentAttempt: 2,
	})
	require.NoError(t, err)
	allocation := allocationFromSlot(slot)
	liveIdentity := identityFromOwner(slot.Owner, inventoryTestPodUID)
	liveIdentity.RouteGeneration = 1

	tasks := newFakeTaskClient()
	tasks.tasks[liveIdentity.SandboxUID] = stoppedTaskFixture(liveIdentity.SandboxUID)
	objects := newFakeContainerStore(anchoredContainerFixture(liveIdentity, allocation))
	runtime := newAnchoredRuntime(t, objects, tasks, manager)
	store := runtime.anchorStore()
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseDeleting,
		Identity: anchoredIdentity(recoverTestSandboxUID, 1, 1), Allocation: allocation,
	}))

	require.NoError(t, runtime.DeleteSandbox(context.Background(), liveIdentity))
	require.False(t, objects.has(liveIdentity.SandboxUID))
	require.Equal(t, 0, manager.Snapshot().Bound, "the live attempt's slot must be released")
	anchor, err := store.load(liveIdentity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor)
}

func TestDeleteSandboxIsIdempotentWithoutOwnedResources(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	runtime := newAnchoredRuntime(t, newFakeContainerStore(), newFakeTaskClient(), manager)
	store := runtime.anchorStore()

	require.NoError(t, runtime.DeleteSandbox(context.Background(), anchoredIdentity("sandbox-missing", 1, 1)))
	anchor, err := store.load("sandbox-missing")
	require.NoError(t, err)
	require.Nil(t, anchor, "a delete of unowned state must not persist an anchor")
	require.Equal(t, 1, manager.Snapshot().Clean, "the clean pool must be untouched")
}

func TestEnsureSandboxFailsClosedOnPendingTeardownAnchor(t *testing.T) {
	// An Ensure retry must not resurrect a Sandbox whose deleting anchor is
	// still pending for the same attempt.
	manager := newRecoverNetworkManager(t)
	slot := acquireRecoverSlot(t, manager)
	allocation := allocationFromSlot(slot)
	identity := identityFromOwner(slot.Owner, inventoryTestPodUID)
	identity.RouteGeneration = 1

	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	runtime := newAnchoredRuntime(t, objects, newFakeTaskClient(), manager)
	store := runtime.anchorStore()
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseDeleting,
		Identity: identity, Allocation: allocation,
	}))

	_, err := runtime.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{Identity: identity},
	})
	require.ErrorContains(t, err, "pending teardown owner anchor")
	require.Equal(t, 1, manager.Snapshot().Bound)
}

func TestEnsureSandboxReplaceRunsTeardownBeforeRecreating(t *testing.T) {
	// The replace path must verify the old attempt's teardown (container,
	// slot, anchor) before the new attempt acquires anything. The new create
	// fails deterministically at image preparation; the converged failure
	// state proves the ordering. Capacity 2 keeps a clean slot ready without
	// depending on the asynchronous replenish worker.
	manager := newNetworkManagerOfCapacity(t, 2, nil)
	slot := acquireRecoverSlot(t, manager)
	allocation := allocationFromSlot(slot)
	staleIdentity := identityFromOwner(slot.Owner, inventoryTestPodUID)
	staleIdentity.RouteGeneration = 1

	tasks := newFakeTaskClient()
	tasks.tasks[staleIdentity.SandboxUID] = stoppedTaskFixture(staleIdentity.SandboxUID)
	objects := newFakeContainerStore(anchoredContainerFixture(staleIdentity, allocation))
	runtime := newAnchoredRuntime(t, objects, tasks, manager)
	runtime.registryProvider = failingRegistryProvider{}
	store := runtime.anchorStore()

	replacement := anchoredIdentity(recoverTestSandboxUID, 1, 2)
	sandbox, err := runtime.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{Identity: replacement, Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"}},
	})
	require.Nil(t, sandbox)
	require.ErrorContains(t, err, "registry unavailable", "the new attempt must be created after the replace teardown")
	require.False(t, objects.has(staleIdentity.SandboxUID), "the stale attempt's container must be gone before the new create")
	require.Equal(t, 0, manager.Snapshot().Bound, "both the stale and the failed new slot must be released")
	anchor, anchorErr := store.load(replacement.SandboxUID)
	require.NoError(t, anchorErr)
	require.Nil(t, anchor, "the failed new attempt must not leave an anchor")
}

func TestEnsureSandboxConvergesPendingTeardownBeforeCreate(t *testing.T) {
	// A retained Deleting anchor (container gone, slot still bound) must be
	// converged before the create path commits new ownership: a newer-attempt
	// Ensure releases the recorded slot by owner instead of overwriting the
	// pending-teardown record, then proceeds with its own create.
	manager := newNetworkManagerOfCapacity(t, 2, nil)
	pendingOwner := fastletnetwork.Owner{
		SandboxUID: recoverTestSandboxUID, SandboxName: recoverTestSandboxUID, SandboxNamespace: "tenant-a",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-1", AssignmentAttempt: 1,
	}
	pendingSlot, err := manager.Acquire(context.Background(), pendingOwner)
	require.NoError(t, err)
	tasks := newFakeTaskClient()
	runtime := newAnchoredRuntime(t, newFakeContainerStore(), tasks, manager)
	runtime.registryProvider = failingRegistryProvider{}
	store := runtime.anchorStore()
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseDeleting,
		Identity: identityFromOwner(pendingOwner, inventoryTestPodUID), Allocation: allocationFromSlot(pendingSlot),
	}))

	requested := anchoredIdentity(recoverTestSandboxUID, 1, 2)
	_, err = runtime.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: requested, Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
		},
	})
	require.ErrorContains(t, err, "registry unavailable",
		"the create must run after the pending teardown converged, not fail on the retained slot")
	require.Equal(t, 0, manager.Snapshot().Bound, "the pending slot must be released by owner before the new acquire")
	anchor, anchorErr := store.load(requested.SandboxUID)
	require.NoError(t, anchorErr)
	require.Nil(t, anchor, "the converged teardown must not leave a record behind")
}

func TestEnsureSandboxFailsClosedWhenPendingTeardownCannotConverge(t *testing.T) {
	// If the recorded teardown cannot converge (slot destroy fails), the
	// create must fail and the retained anchor must stay untouched on disk;
	// a retry after the transient failure converges and continues.
	manager := newNetworkManagerOfCapacity(t, 2, newFlakyDestroyNetDriver(1))
	pendingOwner := fastletnetwork.Owner{
		SandboxUID: recoverTestSandboxUID, SandboxName: recoverTestSandboxUID, SandboxNamespace: "tenant-a",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-1", AssignmentAttempt: 1,
	}
	pendingSlot, err := manager.Acquire(context.Background(), pendingOwner)
	require.NoError(t, err)
	tasks := newFakeTaskClient()
	runtime := newAnchoredRuntime(t, newFakeContainerStore(), tasks, manager)
	runtime.registryProvider = failingRegistryProvider{}
	store := runtime.anchorStore()
	identity := identityFromOwner(pendingOwner, inventoryTestPodUID)
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseDeleting,
		Identity: identity, Allocation: allocationFromSlot(pendingSlot),
	}))

	_, err = runtime.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: identity, Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
		},
	})
	require.ErrorContains(t, err, "converge retained teardown")
	anchor, anchorErr := store.load(identity.SandboxUID)
	require.NoError(t, anchorErr)
	require.NotNil(t, anchor)
	require.Equal(t, ownerAnchorPhaseDeleting, anchor.Phase,
		"a failed convergence must not overwrite or erase the pending-teardown record")
	require.Equal(t, 1, manager.Snapshot().Destroying)

	// The retry converges the recorded teardown and proceeds into the create
	// path, which fails deterministically at image preparation.
	_, err = runtime.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: identity, Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
		},
	})
	require.ErrorContains(t, err, "registry unavailable")
	anchor, anchorErr = store.load(identity.SandboxUID)
	require.NoError(t, anchorErr)
	require.Nil(t, anchor)
	require.Equal(t, 0, manager.Snapshot().Destroying)
}

func TestEnsureSandboxAndDeleteSandboxSerializePerUID(t *testing.T) {
	// Concurrent delete and create for one UID strictly serialize on the
	// lifecycle lock and converge to the same clean state regardless of the
	// interleaving.
	manager := newNetworkManagerOfCapacity(t, 1, nil)
	objects := newFakeContainerStore()
	runtime := newAnchoredRuntime(t, objects, newFakeTaskClient(), manager)
	runtime.registryProvider = failingRegistryProvider{}
	store := runtime.anchorStore()

	identity := anchoredIdentity(recoverTestSandboxUID, 1, 1)
	ensureDone := make(chan error, 1)
	deleteDone := make(chan error, 1)
	go func() {
		_, err := runtime.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{
			Sandbox: fastletapi.RuntimeSandboxConfig{
				Identity: identity, Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
			},
		})
		ensureDone <- err
	}()
	go func() {
		deleteDone <- runtime.DeleteSandbox(context.Background(), identity)
	}()
	ensureErr := <-ensureDone
	deleteErr := <-deleteDone
	// The create path fails deterministically at image preparation; whichever
	// order ran, the teardown of each step converged the shared state.
	require.ErrorContains(t, ensureErr, "registry unavailable")
	require.NoError(t, deleteErr)

	require.False(t, objects.has(identity.SandboxUID))
	require.Equal(t, 0, manager.Snapshot().Bound, "no slot may survive the interleaving")
	anchor, err := store.load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor, "no anchor may survive the interleaving")
}

type fakeContainerdDeleteBackend struct {
	container                 *fakeContainerdDeleteContainer
	containerExists           bool
	snapshotExists            bool
	initialContainerErr       error
	verifyContainerErr        error
	verifySnapshotErr         error
	removeSnapshotErr         error
	removeEvenOnSnapshotError bool
	loadContainerCalls        int
	removeSnapshotCalls       int
	removedSnapshots          []string
	statedSnapshots           []string
}

func newFakeContainerdDeleteBackend(containerExists, snapshotExists bool, task *fakeContainerdDeleteTask) *fakeContainerdDeleteBackend {
	backend := &fakeContainerdDeleteBackend{
		containerExists: containerExists,
		snapshotExists:  snapshotExists,
	}
	backend.container = &fakeContainerdDeleteContainer{backend: backend, task: task}
	return backend
}

func (b *fakeContainerdDeleteBackend) LoadContainer(context.Context, string) (containerdDeleteContainer, error) {
	b.loadContainerCalls++
	if b.loadContainerCalls == 1 && b.initialContainerErr != nil {
		return nil, b.initialContainerErr
	}
	if b.loadContainerCalls > 1 && b.verifyContainerErr != nil {
		return nil, b.verifyContainerErr
	}
	if !b.containerExists {
		return nil, errdefs.ErrNotFound
	}
	return b.container, nil
}

func (b *fakeContainerdDeleteBackend) RemoveSnapshot(_ context.Context, name string) error {
	b.removeSnapshotCalls++
	b.removedSnapshots = append(b.removedSnapshots, name)
	if !b.snapshotExists {
		return errdefs.ErrNotFound
	}
	if b.removeSnapshotErr != nil {
		if b.removeEvenOnSnapshotError {
			b.snapshotExists = false
		}
		return b.removeSnapshotErr
	}
	b.snapshotExists = false
	return nil
}

func (b *fakeContainerdDeleteBackend) StatSnapshot(_ context.Context, name string) error {
	b.statedSnapshots = append(b.statedSnapshots, name)
	if b.verifySnapshotErr != nil {
		return b.verifySnapshotErr
	}
	if !b.snapshotExists {
		return errdefs.ErrNotFound
	}
	return nil
}

type fakeContainerdDeleteContainer struct {
	backend                 *fakeContainerdDeleteBackend
	snapshotKey             string
	task                    *fakeContainerdDeleteTask
	taskErr                 error
	deleteErr               error
	removeEvenOnDeleteError bool
	deleteCalled            bool
}

func (c *fakeContainerdDeleteContainer) SnapshotKey() string {
	return c.snapshotKey
}

func (c *fakeContainerdDeleteContainer) Task(context.Context) (containerdDeleteTask, error) {
	if c.taskErr != nil {
		return nil, c.taskErr
	}
	return c.task, nil
}

func (c *fakeContainerdDeleteContainer) Delete(context.Context) error {
	c.deleteCalled = true
	if c.deleteErr != nil {
		if c.removeEvenOnDeleteError {
			c.backend.containerExists = false
		}
		return c.deleteErr
	}
	c.backend.containerExists = false
	// containerd.WithSnapshotCleanup normally removes this snapshot. The
	// explicit backend removal remains necessary for orphaned/partial states.
	c.backend.snapshotExists = false
	return nil
}

type fakeContainerdDeleteTask struct {
	status                      containerd.Status
	statusErr                   error
	waitCh                      <-chan containerd.ExitStatus
	waitErr                     error
	killErr                     map[syscall.Signal]error
	deleteErr                   error
	signals                     []syscall.Signal
	deleteCalled                bool
	onKill                      func(syscall.Signal)
	pendingExit                 chan containerd.ExitStatus
	requireExitWaitBeforeDelete bool
	deleteBeforeExitWait        bool
}

func (t *fakeContainerdDeleteTask) Status(context.Context) (containerd.Status, error) {
	return t.status, t.statusErr
}

func (t *fakeContainerdDeleteTask) Wait(context.Context) (<-chan containerd.ExitStatus, error) {
	return t.waitCh, t.waitErr
}

func (t *fakeContainerdDeleteTask) Kill(_ context.Context, signal syscall.Signal) error {
	t.signals = append(t.signals, signal)
	if t.onKill != nil {
		t.onKill(signal)
	}
	return t.killErr[signal]
}

func (t *fakeContainerdDeleteTask) Delete(context.Context) error {
	t.deleteCalled = true
	if t.requireExitWaitBeforeDelete && len(t.pendingExit) > 0 {
		t.deleteBeforeExitWait = true
	}
	return t.deleteErr
}

func TestEnsureSandboxCreateHooksOnNetworkAllocatedAndBeforeNetworkRelease(t *testing.T) {
	for _, tc := range []struct {
		name      string
		retireErr error
	}{
		{name: "retires before slot release"},
		{name: "keeps slot and anchor pinned on retire error", retireErr: errors.New("early set_binding still in flight")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := newNetworkManagerOfCapacity(t, 1, nil)
			runtime := newAnchoredRuntime(t, newFakeContainerStore(), newFakeTaskClient(), manager)
			runtime.registryProvider = failingRegistryProvider{}
			store := runtime.anchorStore()

			var order []string
			var gotAlloc fastletapi.NetworkAllocation
			var boundAtRetire int
			ctx := runtimecontract.WithCreateHooks(context.Background(), runtimecontract.CreateHooks{
				OnNetworkAllocated: func(alloc fastletapi.NetworkAllocation) {
					order = append(order, "OnNetworkAllocated")
					gotAlloc = alloc
				},
				BeforeNetworkRelease: func(context.Context) error {
					order = append(order, "BeforeNetworkRelease")
					boundAtRetire = manager.Snapshot().Bound
					return tc.retireErr
				},
			})

			identity := anchoredIdentity("sb-containerd-hooks", 1, 1)
			sb, err := runtime.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{
				Sandbox: fastletapi.RuntimeSandboxConfig{
					Identity: identity,
					Desired:  fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
				},
			})
			require.Nil(t, sb)
			require.Error(t, err)
			require.Equal(t, []string{"OnNetworkAllocated", "BeforeNetworkRelease"}, order)
			require.NotEmpty(t, gotAlloc.IP)
			require.Equal(t, 1, boundAtRetire, "network slot must still be bound when BeforeNetworkRelease runs")

			anchor, anchorErr := store.load(identity.SandboxUID)
			require.NoError(t, anchorErr)
			if tc.retireErr == nil {
				require.Equal(t, 0, manager.Snapshot().Bound, "slot must be released after BeforeNetworkRelease succeeds")
				require.Nil(t, anchor, "owner anchor must be removed after clean rollback")
			} else {
				require.ErrorIs(t, err, tc.retireErr)
				require.Equal(t, 1, manager.Snapshot().Bound, "slot must remain bound when BeforeNetworkRelease fails")
				require.NotNil(t, anchor, "owner anchor must remain intact when BeforeNetworkRelease fails")
			}
		})
	}
}

type noopInfraResolver struct{}

func (noopInfraResolver) Prepare(context.Context, infracatalog.ArtifactSource, *infra.ArtifactStore) (infra.PreparedSource, error) {
	return infra.PreparedSource{}, nil
}

func TestDeleteSandboxForIdentityFencesNonGPUContainerAndAuxiliaryResources(t *testing.T) {
	const sandboxID = "sandbox-non-gpu"
	ctx := t.Context()

	identity := fastletapi.SandboxIdentity{
		SandboxUID: sandboxID, Namespace: "tenant-a", Name: "sb-1",
		FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-1",
		InstanceGeneration: 1, AssignmentAttempt: 1, RouteGeneration: 1,
	}
	replacement := identity
	replacement.AssignmentAttempt = 2
	replacement.RuntimeInstanceID = "runtime-2"

	infraRoot := t.TempDir()
	infraStore, err := infra.NewArtifactStore(filepath.Join(infraRoot, "pod"), filepath.Join(infraRoot, "host"))
	require.NoError(t, err)
	profile, err := runtimecatalog.Builtin().Resolve(apiv1alpha2.RuntimeContainer)
	require.NoError(t, err)
	plan, err := infracatalog.Compile(nil, profile)
	require.NoError(t, err)
	infraMgr, err := infra.NewManagerWithConfig(infra.ManagerConfig{
		Plan: plan, RuntimeProfile: profile, Store: infraStore, Resolver: noopInfraResolver{},
	})
	require.NoError(t, err)
	require.NoError(t, infraMgr.Prepare(ctx))

	oldInfraDir := filepath.Join(infraRoot, "pod", "instances", sandboxID, "1-1")
	newInfraDir := filepath.Join(infraRoot, "pod", "instances", sandboxID, "1-2")
	require.NoError(t, os.MkdirAll(oldInfraDir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(oldInfraDir, "infra.json"), []byte("{}"), 0o600))
	require.NoError(t, os.MkdirAll(newInfraDir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(newInfraDir, "infra.json"), []byte("{}"), 0o600))

	netMgr := newRecoverNetworkManager(t)
	driver := newTestContainerdRuntime()
	driver.fastletPodUID = "pod-a"
	driver.ownerAnchorRoot = t.TempDir()
	driver.config.Namespace, driver.config.Snapshotter = "k8s.io", "overlayfs"
	driver.networkManager = netMgr
	driver.infraMgr = infraMgr

	config := fastletapi.RuntimeSandboxConfig{
		Identity: identity,
		Desired:  fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
	}
	slot, err := netMgr.Acquire(ctx, driver.networkOwner(&config))
	require.NoError(t, err)

	alloc := fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{SlotID: slot.ID}}
	store := &gpuFailureStore{
		present: true,
		task:    false,
		state:   tasktypes.Status_STOPPED,
		container: containers.Container{
			ID: sandboxID, Image: "alpine:latest", Labels: driver.prepareLabels(&config, alloc),
		},
	}
	driver.client, err = containerd.New("", containerd.WithServices(
		containerd.WithContainerStore(store),
		containerd.WithTaskClient(&gpuFailureTasks{store: store}),
		containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": &missingGPUSnapshotter{}}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, driver.client.Close()) })

	// 1. Mismatched runtime identities must not delete a non-GPU container or its auxiliary resources.
	for name, wrong := range map[string]fastletapi.SandboxIdentity{
		"runtimeInstanceID": func() fastletapi.SandboxIdentity { c := identity; c.RuntimeInstanceID = "wrong"; return c }(),
		"attempt":           replacement,
		"generation":        func() fastletapi.SandboxIdentity { c := identity; c.InstanceGeneration = 2; return c }(),
		"fastletPodUID":     func() fastletapi.SandboxIdentity { c := identity; c.FastletPodUID = "pod-b"; return c }(),
		"routeGeneration":   func() fastletapi.SandboxIdentity { c := identity; c.RouteGeneration = 2; return c }(),
	} {
		t.Run("mismatch_"+name, func(t *testing.T) {
			err := driver.DeleteSandbox(ctx, wrong)
			require.Error(t, err)
			require.True(t, store.present)
			_, bound := netMgr.Lookup(sandboxID)
			require.True(t, bound)
			require.DirExists(t, oldInfraDir)
			require.DirExists(t, newInfraDir)
		})
	}

	// A direct caller can omit the initial route generation on retries.
	config.Identity.RouteGeneration = 0
	existing, err := driver.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{Sandbox: config})
	require.NoError(t, err)
	require.EqualValues(t, 1, existing.Config.Identity.RouteGeneration)
	require.Zero(t, config.Identity.RouteGeneration)

	// Matching identity deletes the container, network slot, and only its own infra instance.
	require.NoError(t, driver.DeleteSandbox(ctx, existing.Config.Identity))
	netMgr.Quiesce()
	require.False(t, store.present)
	snap := netMgr.Snapshot()
	require.Zero(t, snap.Bound)
	require.Zero(t, snap.Destroying)
	require.NoDirExists(t, oldInfraDir)
	require.DirExists(t, newInfraDir)

	// 3. When the container is already absent, a stale DeleteSandbox must not release a newer network slot.
	newCfg := fastletapi.RuntimeSandboxConfig{Identity: replacement}
	_, err = netMgr.Acquire(ctx, driver.networkOwner(&newCfg))
	require.NoError(t, err)
	err = driver.DeleteSandbox(ctx, identity)
	require.ErrorIs(t, err, ErrIdentityMismatch)
	_, bound := netMgr.Lookup(sandboxID)
	require.True(t, bound)
	require.DirExists(t, newInfraDir)

	// 4. Matching identity for the replacement cleans up its slot and infra instance.
	require.NoError(t, driver.DeleteSandbox(ctx, replacement))
	netMgr.Quiesce()
	snap = netMgr.Snapshot()
	require.Zero(t, snap.Bound)
	require.Zero(t, snap.Destroying)
	require.NoDirExists(t, newInfraDir)
}

func TestEnsureExistingSandboxReplacesEarlierCPUAssignment(t *testing.T) {
	driver := newTestContainerdRuntime()
	driver.fastletPodUID = "pod-a"
	driver.ownerAnchorRoot = t.TempDir()
	driver.config.Snapshotter = "overlayfs"
	config := fastletapi.RuntimeSandboxConfig{
		Identity: fastletapi.SandboxIdentity{
			SandboxUID: "sandbox-a", Namespace: "tenant-a", Name: "sandbox",
			FastletPodUID: "pod-a", RuntimeInstanceID: "old-runtime", InstanceGeneration: 1, AssignmentAttempt: 2,
		},
	}
	store := &gpuFailureStore{
		present: true,
		container: containers.Container{
			ID: config.Identity.SandboxUID, Labels: driver.prepareLabels(&config, fastletapi.RuntimeAllocation{}),
		},
	}
	var err error
	driver.client, err = containerd.New("", containerd.WithServices(
		containerd.WithContainerStore(store),
		containerd.WithTaskClient(&gpuFailureTasks{store: store}),
		containerd.WithImageStore(missingCreateImageStore{}),
		containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": &missingGPUSnapshotter{}}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, driver.client.Close()) })

	driver.fastletPodUID = "pod-b"
	config.Identity.FastletPodUID = "pod-b"
	config.Identity.RuntimeInstanceID = "new-runtime"
	for _, attempt := range []int64{1, 2} {
		config.Identity.AssignmentAttempt = attempt
		_, err = driver.EnsureSandbox(t.Context(), &fastletapi.EnsureSandboxInput{Sandbox: config})
		require.ErrorContains(t, err, "without a newer Sandbox assignment")
		require.True(t, store.present)
	}
	driver.registryProvider = createRegistryProvider(func(string) (registryconfig.Credential, bool, error) {
		return registryconfig.Credential{}, false, errors.New("stop before pull")
	})
	config.Identity.AssignmentAttempt = 3
	_, err = driver.EnsureSandbox(t.Context(), &fastletapi.EnsureSandboxInput{Sandbox: config})
	require.ErrorContains(t, err, "stop before pull")
	require.False(t, store.present)
}

func TestCanceledEnsureSandboxReleasesNetworkSlot(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := fastletnetwork.DefaultConfig(1, "pod-a")
	cfg.PrivateCIDR = "172.30.0.0/24"
	cfg.StateRoot = t.TempDir()
	cfg.NetNSRoot = filepath.Join(cfg.StateRoot, "netns")
	cfg.HostNetNSRoot = filepath.Join(cfg.StateRoot, "host-netns")
	netMgr, err := fastletnetwork.NewManager(cfg, noopNetDriver{}, fastletnetwork.NewFileStateStore(cfg.StateRoot))
	require.NoError(t, err)
	require.NoError(t, netMgr.Initialize(ctx))
	t.Cleanup(netMgr.Quiesce)

	driver := newTestContainerdRuntime()
	driver.ownerAnchorRoot = t.TempDir()
	driver.networkManager = netMgr
	driver.client, err = containerd.New("", containerd.WithServices(
		containerd.WithContainerStore(&missingGPUContainerStore{}),
		containerd.WithImageStore(missingCreateImageStore{}),
		containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": &missingGPUSnapshotter{}}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, driver.client.Close()) })

	input := &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{
		Identity: fastletapi.SandboxIdentity{
			SandboxUID: "sandbox-a", Namespace: "tenant-a", Name: "sandbox",
			FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-a", InstanceGeneration: 1, AssignmentAttempt: 1,
		},
		Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
	}}
	driver.registryProvider = createRegistryProvider(func(string) (registryconfig.Credential, bool, error) {
		_, bound := netMgr.Lookup(input.Sandbox.Identity.SandboxUID)
		require.True(t, bound)
		cancel()
		return registryconfig.Credential{}, false, context.Canceled
	})
	_, err = driver.EnsureSandbox(ctx, input)
	require.ErrorIs(t, err, context.Canceled)
	snap := netMgr.Snapshot()
	require.Zero(t, snap.Bound)
	require.Zero(t, snap.Destroying)
}

func TestDeleteSandboxForIdentityAllowsRecoveredLegacyCPUContainer(t *testing.T) {
	ctx := t.Context()
	newLegacyDriver := func(t *testing.T) (*BackendRuntime, *gpuFailureStore, *fastletnetwork.Manager) {
		t.Helper()
		cfg := fastletnetwork.DefaultConfig(1, "pod-a")
		cfg.PrivateCIDR = "172.30.1.0/24"
		cfg.StateRoot = t.TempDir()
		cfg.NetNSRoot = filepath.Join(cfg.StateRoot, "netns")
		cfg.HostNetNSRoot = filepath.Join(cfg.StateRoot, "host-netns")
		netMgr, err := fastletnetwork.NewManager(cfg, noopNetDriver{}, fastletnetwork.NewFileStateStore(cfg.StateRoot))
		require.NoError(t, err)
		require.NoError(t, netMgr.Initialize(ctx))
		t.Cleanup(netMgr.Quiesce)

		// Legacy slots persisted before runtimeInstanceId existed have an empty RuntimeInstanceID.
		_, err = netMgr.Acquire(ctx, fastletnetwork.Owner{
			SandboxUID: "legacy-sandbox", SandboxNamespace: "tenant-a", SandboxName: "legacy",
			InstanceGeneration: 1, AssignmentAttempt: 1,
		})
		require.NoError(t, err)

		store := &gpuFailureStore{
			present: true,
			container: containers.Container{
				ID: "legacy-sandbox",
				Labels: map[string]string{
					"fast-sandbox.io/managed":           "true",
					"fast-sandbox.io/sandbox-namespace": "tenant-a",
					"fast-sandbox.io/sandbox-name":      "legacy",
				},
			},
		}
		driver := newTestContainerdRuntime()
		driver.fastletPodUID = "pod-a"
		driver.ownerAnchorRoot = t.TempDir()
		driver.networkManager = netMgr
		driver.client, err = containerd.New("", containerd.WithServices(
			containerd.WithContainerStore(store),
			containerd.WithTaskClient(&gpuFailureTasks{store: store}),
			containerd.WithImageStore(missingCreateImageStore{}),
			containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": &missingGPUSnapshotter{}}),
		))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, driver.client.Close()) })
		return driver, store, netMgr
	}

	t.Run("recovered delete releases legacy slot and rejects mismatched owner", func(t *testing.T) {
		driver, store, netMgr := newLegacyDriver(t)
		recovered := containerdRuntimeIdentity(store.container.ID, store.container.Labels)
		runtimecontract.NormalizeLegacyIdentity(&recovered)
		mismatched := recovered
		mismatched.RuntimeInstanceID = "other-runtime"
		require.ErrorIs(t, driver.DeleteSandbox(ctx, mismatched), ErrIdentityMismatch)
		require.True(t, store.present)
		_, exists := netMgr.Lookup(store.container.ID)
		require.True(t, exists)

		require.NoError(t, driver.DeleteSandbox(ctx, recovered))
		require.False(t, store.present)
		snap := netMgr.Snapshot()
		require.Zero(t, snap.Bound)
		require.Zero(t, snap.Destroying)
	})

	t.Run("EnsureSandbox replaces stale legacy container and releases legacy slot", func(t *testing.T) {
		driver, store, netMgr := newLegacyDriver(t)
		driver.registryProvider = createRegistryProvider(func(string) (registryconfig.Credential, bool, error) {
			return registryconfig.Credential{}, false, errors.New("stop before pull")
		})
		_, err := driver.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{
			Sandbox: fastletapi.RuntimeSandboxConfig{
				Identity: fastletapi.SandboxIdentity{
					SandboxUID: "legacy-sandbox", Namespace: "tenant-a", Name: "legacy",
					FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-new",
					InstanceGeneration: 2, AssignmentAttempt: 1, RouteGeneration: 1,
				},
				Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
			},
		})
		require.Error(t, err)
		netMgr.Quiesce()
		require.False(t, store.present)
		snap := netMgr.Snapshot()
		require.Zero(t, snap.Bound)
		require.Zero(t, snap.Destroying)
	})
}

type missingCreateImageStore struct{ images.Store }

func (missingCreateImageStore) Get(context.Context, string) (images.Image, error) {
	return images.Image{}, errdefs.ErrNotFound
}

type createRegistryProvider func(string) (registryconfig.Credential, bool, error)

func (f createRegistryProvider) Credentials(reference string) (registryconfig.Credential, bool, error) {
	return f(reference)
}

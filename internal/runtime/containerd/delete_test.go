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

func (b *fakeContainerdDeleteBackend) RemoveSnapshot(context.Context, string) error {
	b.removeSnapshotCalls++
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

func (b *fakeContainerdDeleteBackend) StatSnapshot(context.Context, string) error {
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
	task                    *fakeContainerdDeleteTask
	taskErr                 error
	deleteErr               error
	removeEvenOnDeleteError bool
	deleteCalled            bool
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
	driver.config.Namespace, driver.config.Snapshotter = "k8s.io", "overlayfs"
	driver.SetNetworkManager(netMgr)
	driver.SetInfraManager(infraMgr)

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
	t.Cleanup(func() { require.NoError(t, driver.Close()) })

	// 1. Mismatched runtime identities must not delete a non-GPU container or its auxiliary resources.
	for name, wrong := range map[string]fastletapi.SandboxIdentity{
		"runtimeInstanceID": func() fastletapi.SandboxIdentity { c := identity; c.RuntimeInstanceID = "wrong"; return c }(),
		"attempt":           replacement,
		"generation":        func() fastletapi.SandboxIdentity { c := identity; c.InstanceGeneration = 2; return c }(),
		"fastletPodUID":     func() fastletapi.SandboxIdentity { c := identity; c.FastletPodUID = "pod-b"; return c }(),
		"routeGeneration":   func() fastletapi.SandboxIdentity { c := identity; c.RouteGeneration = 2; return c }(),
	} {
		t.Run("mismatch_"+name, func(t *testing.T) {
			err := driver.DeleteSandboxForIdentity(ctx, wrong)
			require.Error(t, err)
			require.True(t, store.present)
			_, bound := netMgr.Lookup(sandboxID)
			require.True(t, bound)
			require.DirExists(t, oldInfraDir)
			require.DirExists(t, newInfraDir)
		})
	}

	// A direct Driver caller can omit the initial route generation on retries.
	config.Identity.RouteGeneration = 0
	existing, err := driver.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{Sandbox: config})
	require.NoError(t, err)
	require.EqualValues(t, 1, existing.Config.Identity.RouteGeneration)
	require.Zero(t, config.Identity.RouteGeneration)

	// Matching identity deletes the container, network slot, and only its own infra instance.
	require.NoError(t, driver.DeleteSandboxForIdentity(ctx, config.Identity))
	netMgr.Quiesce()
	require.False(t, store.present)
	_, bound := netMgr.LookupForCleanup(sandboxID)
	require.False(t, bound)
	require.NoDirExists(t, oldInfraDir)
	require.DirExists(t, newInfraDir)

	// 3. When the container is already absent, a stale DeleteSandboxForIdentity must not release a newer network slot.
	newCfg := fastletapi.RuntimeSandboxConfig{Identity: replacement}
	_, err = netMgr.Acquire(ctx, driver.networkOwner(&newCfg))
	require.NoError(t, err)
	err = driver.DeleteSandboxForIdentity(ctx, identity)
	require.ErrorIs(t, err, fastletnetwork.ErrOwnerConflict)
	_, bound = netMgr.Lookup(sandboxID)
	require.True(t, bound)
	require.DirExists(t, newInfraDir)

	// 4. Unfenced DeleteSandbox still cleans up a non-GPU sandbox and all its resources.
	require.NoError(t, driver.DeleteSandbox(ctx, sandboxID))
	netMgr.Quiesce()
	_, bound = netMgr.LookupForCleanup(sandboxID)
	require.False(t, bound)
	require.NoDirExists(t, newInfraDir)
}

func TestEnsureExistingSandboxReplacesEarlierCPUAssignment(t *testing.T) {
	driver := newTestContainerdRuntime()
	driver.fastletPodUID = "pod-a"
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
		containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": &missingGPUSnapshotter{}}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, driver.Close()) })

	driver.fastletPodUID = "pod-b"
	config.Identity.FastletPodUID = "pod-b"
	config.Identity.RuntimeInstanceID = "new-runtime"
	for _, attempt := range []int64{1, 2} {
		config.Identity.AssignmentAttempt = attempt
		_, err = driver.EnsureSandbox(t.Context(), &fastletapi.EnsureSandboxInput{Sandbox: config})
		require.ErrorContains(t, err, "without a newer Sandbox assignment")
		require.True(t, store.present)
	}
	config.Identity.AssignmentAttempt = 3
	_, err = driver.ensureExistingSandbox(t.Context(), &fastletapi.EnsureSandboxInput{Sandbox: config})
	require.ErrorIs(t, err, ErrSandboxNotFound)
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
	driver.SetNetworkManager(netMgr)
	driver.client, err = containerd.New("", containerd.WithServices(
		containerd.WithContainerStore(&missingGPUContainerStore{}),
		containerd.WithImageStore(missingCreateImageStore{}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, driver.Close()) })

	input := &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{
		Identity: fastletapi.SandboxIdentity{
			SandboxUID: "sandbox-a", Namespace: "tenant-a", Name: "sandbox",
			FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-a", InstanceGeneration: 1, AssignmentAttempt: 1,
		},
		Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
	}}
	driver.SetRegistryProvider(createRegistryProvider(func(string) (registryconfig.Credential, bool, error) {
		_, bound := netMgr.Lookup(input.Sandbox.Identity.SandboxUID)
		require.True(t, bound)
		cancel()
		return registryconfig.Credential{}, false, context.Canceled
	}))
	_, err = driver.EnsureSandbox(ctx, input)
	require.ErrorIs(t, err, context.Canceled)
	_, exists := netMgr.LookupForCleanup(input.Sandbox.Identity.SandboxUID)
	require.False(t, exists)
}

func TestDeleteSandboxForIdentityAllowsRecoveredLegacyCPUContainer(t *testing.T) {
	ctx := t.Context()
	newLegacyDriver := func(t *testing.T) (*Driver, *gpuFailureStore, *fastletnetwork.Manager) {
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
		driver.SetNetworkManager(netMgr)
		driver.client, err = containerd.New("", containerd.WithServices(
			containerd.WithContainerStore(store),
			containerd.WithTaskClient(&gpuFailureTasks{store: store}),
			containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": &missingGPUSnapshotter{}}),
		))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, driver.Close()) })
		return driver, store, netMgr
	}

	t.Run("recovered delete releases legacy slot and rejects mismatched owner", func(t *testing.T) {
		driver, store, netMgr := newLegacyDriver(t)
		recovered := runtimecontract.NormalizeRecoveredIdentity(containerdRuntimeIdentity(store.container.ID, store.container.Labels))
		mismatched := recovered
		mismatched.RuntimeInstanceID = "other-runtime"
		require.ErrorIs(t, driver.DeleteSandboxForIdentity(ctx, mismatched), fastletnetwork.ErrOwnerConflict)
		require.True(t, store.present)
		_, exists := netMgr.LookupForCleanup(store.container.ID)
		require.True(t, exists)

		require.NoError(t, driver.DeleteSandboxForIdentity(ctx, recovered))
		require.False(t, store.present)
		_, exists = netMgr.LookupForCleanup(store.container.ID)
		require.False(t, exists)
	})

	t.Run("ensureExistingSandbox replaces stale legacy container and releases legacy slot", func(t *testing.T) {
		driver, store, netMgr := newLegacyDriver(t)
		_, err := driver.ensureExistingSandbox(ctx, &fastletapi.EnsureSandboxInput{
			Sandbox: fastletapi.RuntimeSandboxConfig{
				Identity: fastletapi.SandboxIdentity{
					SandboxUID: "legacy-sandbox", Namespace: "tenant-a", Name: "legacy",
					FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-new",
					InstanceGeneration: 2, AssignmentAttempt: 1, RouteGeneration: 1,
				},
				Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
			},
		})
		require.ErrorIs(t, err, ErrSandboxNotFound)
		require.False(t, store.present)
		_, exists := netMgr.LookupForCleanup(store.container.ID)
		require.False(t, exists)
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

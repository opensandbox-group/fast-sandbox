package containerd

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	tasktypes "github.com/containerd/containerd/api/types/task"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/containerd/v2/core/snapshots"
	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// readyProbe stands in for the independently wired health check so recovery
// tests can pass its gate without a live containerd connection.
func readyProbe(context.Context) runtimecontract.CapabilityReport {
	return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady, Reason: "TestProbeReady"}
}

// unavailableProbe fails the recovery gate the way a degraded daemon does.
func unavailableProbe(context.Context) runtimecontract.CapabilityReport {
	return runtimecontract.CapabilityReport{
		State: runtimecatalog.CapabilityDegraded, Reason: "ContainerdUnavailable", Message: "injected probe failure",
	}
}

// newBackendRuntime wires a BackendRuntime over the in-memory containerd
// harness, mirroring what OpenBackend assembles with an independently wired
// probe. A nil probe defaults to readyProbe.
func newBackendRuntime(
	t *testing.T,
	objects *fakeContainerStore,
	tasks *fakeTaskClient,
	manager *fastletnetwork.Manager,
	probe runtimecontract.ProbeFunc,
) *BackendRuntime {
	t.Helper()
	runtime := newAnchoredRuntime(t, objects, tasks, manager)
	if probe == nil {
		probe = readyProbe
	}
	runtime.probe = probe
	return runtime
}

// newInMemoryContainerdClient builds a pre-opened client for OpenBackend tests
// so assembly never dials a real socket.
func newInMemoryContainerdClient(t *testing.T) *containerd.Client {
	t.Helper()
	client, err := containerd.New("", containerd.WithDefaultRuntime("io.containerd.runc.v2"), containerd.WithServices(
		containerd.WithContainerStore(newFakeContainerStore()),
		containerd.WithTaskClient(newFakeTaskClient()),
		containerd.WithImageClient(notFoundImagesClient{}),
		containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": newFakeSnapshotter()}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client
}

// backendAttempt resolves the identity of one attempt and, when a manager is
// present, acquires its matching network slot as a pre-restart create would.
func backendAttempt(
	t *testing.T,
	manager *fastletnetwork.Manager,
	uid string,
	generation, attempt int64,
) (fastletapi.SandboxIdentity, fastletapi.RuntimeAllocation, *fastletnetwork.Slot) {
	t.Helper()
	identity := anchoredIdentity(uid, generation, attempt)
	if manager == nil {
		return identity, fastletapi.RuntimeAllocation{}, nil
	}
	slot, err := manager.Acquire(context.Background(), fastletnetwork.Owner{
		SandboxUID: identity.SandboxUID, SandboxName: identity.Name, SandboxNamespace: identity.Namespace,
		InstanceGeneration: identity.InstanceGeneration, RuntimeInstanceID: identity.RuntimeInstanceID,
		AssignmentAttempt: identity.AssignmentAttempt,
	})
	require.NoError(t, err)
	return identity, allocationFromSlot(slot), slot
}

// backendTask is the task fixture behind one attempt observation.
func backendTask(uid string, status tasktypes.Status) *tasktypes.Process {
	return &tasktypes.Process{ID: uid, Pid: 4321, Status: status}
}

func saveActiveAnchor(t *testing.T, store *ownerAnchorStore, identity fastletapi.SandboxIdentity, allocation fastletapi.RuntimeAllocation) {
	t.Helper()
	require.NoError(t, store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: identity, Allocation: allocation,
	}))
}

func TestOpenBackendAssemblesBuiltinProfiles(t *testing.T) {
	for _, name := range []apiv1alpha2.RuntimeName{
		apiv1alpha2.RuntimeContainer, apiv1alpha2.RuntimeGVisor,
		apiv1alpha2.RuntimeKataFc, apiv1alpha2.RuntimeKataDragonball,
	} {
		t.Run(string(name), func(t *testing.T) {
			profile, err := runtimecatalog.Builtin().Resolve(name)
			require.NoError(t, err)
			require.NotNil(t, profile.Containerd)

			client := newInMemoryContainerdClient(t)
			assembled, err := OpenBackend(context.Background(), BackendConfig{
				Profile:          profile,
				Client:           client,
				FastletPodName:   "fastlet-0",
				FastletPodUID:    "pod-1",
				FastletNamespace: "fast-sandbox-system",
				PodCgroup:        &podcgroup.Layout{},
			})
			require.NoError(t, err)

			runtime, ok := assembled.Backend.Runtime.(*BackendRuntime)
			require.True(t, ok)
			require.Equal(t, profile.Name, runtime.runtimeName)
			require.Equal(t, profile.ProfileHash, runtime.runtimeProfileHash)
			require.Equal(t, profile.Containerd.Handler, runtime.config.Handler)
			require.Equal(t, profile.Containerd.RuntimePath, runtime.config.RuntimePath)
			require.Equal(t, profile.Containerd.ConfigPath, runtime.config.ConfigPath)
			require.Equal(t, profile.Containerd.NeedsTTY, runtime.config.NeedsTTY)
			require.Equal(t, profile.Containerd.OptionsType, runtime.config.OptionsType)
			wantSnapshotter := profile.Containerd.Snapshotter
			if wantSnapshotter == "" {
				wantSnapshotter = "overlayfs"
			}
			require.Equal(t, wantSnapshotter, runtime.snapshotter())
			require.Equal(t, profile.ResidualProcess, runtime.residualProcess)
			require.Equal(t, profile.Containerd.Namespace, runtime.containerdNamespace())
			require.Equal(t, defaultContainerdSocket, runtime.socketPath)
			require.Equal(t, "fast-sandbox-system", runtime.fastletNamespace,
				"the Fastlet Kubernetes namespace is injected separately from the containerd daemon namespace")

			// Containerd serves cache, access, and admission; it cannot
			// snapshot a running Sandbox, so Node stays empty and every
			// unserved capability stays nil for Fastlet's admission checks.
			require.Equal(t, runtimecontract.NodeCapabilities{}, assembled.Backend.Capabilities.Node)
			require.NotNil(t, assembled.Backend.Capabilities.Cache)
			require.NotNil(t, assembled.Backend.Capabilities.Access)
			require.NotNil(t, assembled.Backend.Capabilities.ResourceAdmission)
			require.Nil(t, assembled.Backend.Capabilities.Snapshots)
			require.Nil(t, assembled.Backend.Capabilities.ImageDelivery)
			require.Nil(t, assembled.Backend.Capabilities.CheckpointDelivery)
			require.Nil(t, assembled.Backend.Capabilities.LiveRecovery)
			require.Nil(t, assembled.Backend.Capabilities.TerminalFailure)

			// A caller-provided client is not owned by the assembly, so Close
			// must leave it usable.
			require.NoError(t, assembled.Close())
			_, err = client.Containers(context.Background())
			require.NoError(t, err, "Close must not close a caller-provided client")
		})
	}
}

func TestOpenBackendUsesConfiguredOrDefaultSocketPath(t *testing.T) {
	profile, err := runtimecatalog.Builtin().Resolve(apiv1alpha2.RuntimeGVisor)
	require.NoError(t, err)

	assembled, err := OpenBackend(context.Background(), BackendConfig{
		Profile: profile, Client: newInMemoryContainerdClient(t), PodCgroup: &podcgroup.Layout{},
	})
	require.NoError(t, err)
	require.Equal(t, defaultContainerdSocket, assembled.Backend.Runtime.(*BackendRuntime).socketPath)

	assembled, err = OpenBackend(context.Background(), BackendConfig{
		Profile: profile, Client: newInMemoryContainerdClient(t), SocketPath: "/run/containerd/custom.sock",
		PodCgroup: &podcgroup.Layout{},
	})
	require.NoError(t, err)
	require.Equal(t, "/run/containerd/custom.sock", assembled.Backend.Runtime.(*BackendRuntime).socketPath)
}

func TestOpenBackendRejectsProfileWithoutContainerdConfig(t *testing.T) {
	_, err := OpenBackend(context.Background(), BackendConfig{Profile: runtimecatalog.RuntimeProfile{Name: "broken"}})
	require.ErrorContains(t, err, "has no private configuration")
}

func TestOpenBackendFailsBeforeOpeningCallerResources(t *testing.T) {
	// Assembly orders every fallible step before the daemon client is opened,
	// so a failed assembly cannot leak resources: the Pod cgroup discovery
	// error surfaces with the caller-provided client untouched.
	profile, err := runtimecatalog.Builtin().Resolve(apiv1alpha2.RuntimeContainer)
	require.NoError(t, err)
	client := newInMemoryContainerdClient(t)

	_, err = OpenBackend(context.Background(), BackendConfig{Profile: profile, FastletPodUID: "pod/invalid", Client: client})
	require.ErrorContains(t, err, "discover Fastlet Pod cgroup")

	_, err = client.Containers(context.Background())
	require.NoError(t, err, "the caller-provided client must stay usable after a failed assembly")
}

func TestBackendInspectMapsObservationStates(t *testing.T) {
	testCases := []struct {
		name       string
		withTask   bool
		taskStatus tasktypes.Status
		wantState  runtimecontract.ObservationState
		wantPID    int
	}{
		{"running", true, tasktypes.Status_RUNNING, runtimecontract.ObservationRunningVerified, 4321},
		{"created", true, tasktypes.Status_CREATED, runtimecontract.ObservationStarting, 4321},
		{"stopped", true, tasktypes.Status_STOPPED, runtimecontract.ObservationExitedConfirmed, 4321},
		{"paused", true, tasktypes.Status_PAUSED, runtimecontract.ObservationUnknown, 4321},
		{"pausing", true, tasktypes.Status_PAUSING, runtimecontract.ObservationUnknown, 4321},
		{"unrecognized", true, tasktypes.Status(42), runtimecontract.ObservationUnknown, 4321},
		{"task missing", false, 0, runtimecontract.ObservationExitedConfirmed, 0},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			identity, allocation, _ := backendAttempt(t, nil, recoverTestSandboxUID, 1, 1)
			objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
			tasks := newFakeTaskClient()
			if testCase.withTask {
				tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, testCase.taskStatus)
			}
			backend := newBackendRuntime(t, objects, tasks, nil, nil)

			sandbox, err := backend.InspectSandbox(context.Background(), identity)
			require.NoError(t, err)
			require.Equal(t, testCase.wantState, sandbox.Observation.State)
			require.Equal(t, testCase.wantState == runtimecontract.ObservationRunningVerified, sandbox.Observation.VerifiedRunning())
			require.Equal(t, testCase.wantPID, sandbox.PID)
			require.Equal(t, identity.SandboxUID, sandbox.ContainerID)
			require.False(t, sandbox.Recovered)
			if sandbox.Observation.State == runtimecontract.ObservationUnknown {
				require.NotEmpty(t, sandbox.Observation.Message, "an ambiguous observation must carry a diagnostic")
			}
		})
	}
}

func TestBackendInspectFencesExactIdentity(t *testing.T) {
	identity, allocation, _ := backendAttempt(t, nil, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, nil, nil)
	ctx := context.Background()

	stale := identity
	stale.AssignmentAttempt = 2
	_, err := backend.InspectSandbox(ctx, stale)
	require.ErrorIs(t, err, ErrSandboxNotFound, "a stale caller must not learn about another attempt")

	foreignPod := identity
	foreignPod.FastletPodUID = "pod-other"
	_, err = backend.InspectSandbox(ctx, foreignPod)
	require.ErrorIs(t, err, ErrIdentityMismatch)

	_, err = backend.InspectSandbox(ctx, fastletapi.SandboxIdentity{})
	require.ErrorIs(t, err, runtimecontract.ErrInvalidConfig)

	sandbox, err := backend.InspectSandbox(ctx, identity)
	require.NoError(t, err)
	require.Equal(t, identity, sandbox.Config.Identity)
}

func TestBackendInspectPropagatesDaemonFailure(t *testing.T) {
	identity, allocation, _ := backendAttempt(t, nil, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	objects.failGet(identity.SandboxUID, 0, inventoryTestUnavailable)
	backend := newBackendRuntime(t, objects, newFakeTaskClient(), nil, nil)

	_, err := backend.InspectSandbox(context.Background(), identity)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrSandboxNotFound, "a failed observation must not read as absence")
}

func TestBackendEnsureSandboxProjectsExistingRuntime(t *testing.T) {
	identity, allocation, _ := backendAttempt(t, nil, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, nil, nil)
	ctx := context.Background()

	sandbox, err := backend.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{Identity: identity}})
	require.NoError(t, err)
	require.True(t, sandbox.Observation.VerifiedRunning())
	require.Equal(t, fastletapi.UserProcessStartExistingRuntime, sandbox.UserProcessStartSource)
	require.False(t, sandbox.Recovered)
	require.Equal(t, identity.SandboxUID, sandbox.Config.Identity.SandboxUID)
	anchor, err := backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor)
	require.Equal(t, ownerAnchorPhaseActive, anchor.Phase)
	require.Equal(t, allocation.Network.SlotID, anchor.Allocation.Network.SlotID)

	drifted := &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{
		Identity: identity, Limits: fastletapi.SandboxRuntimeLimits{CPU: "1"},
	}}
	_, err = backend.EnsureSandbox(ctx, drifted)
	require.ErrorIs(t, err, ErrSandboxProfileMismatch)
}

func TestBackendDeleteFencesStaleIdentityBeforeAnyDestructiveStep(t *testing.T) {
	for _, testCase := range []struct {
		name          string
		containerGone bool
	}{
		{"live container", false},
		{"anchor only", true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			manager := newRecoverNetworkManager(t)
			identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
			objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
			tasks := newFakeTaskClient()
			tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_STOPPED)
			backend := newBackendRuntime(t, objects, tasks, manager, nil)
			saveActiveAnchor(t, backend.anchorStore(), identity, allocation)
			if testCase.containerGone {
				objects.remove(identity.SandboxUID)
			}

			stale := identity
			stale.AssignmentAttempt = 2
			err := backend.DeleteSandbox(context.Background(), stale)
			require.ErrorIs(t, err, ErrIdentityMismatch)

			require.Equal(t, 1, manager.Snapshot().Bound, "a rejected delete must not release the slot")
			anchor, err := backend.anchorStore().load(identity.SandboxUID)
			require.NoError(t, err)
			require.NotNil(t, anchor, "a rejected delete must not remove the owner anchor")
			require.Equal(t, ownerAnchorPhaseActive, anchor.Phase)
			if !testCase.containerGone {
				require.True(t, objects.has(identity.SandboxUID), "a rejected delete must not delete the container")
			}
		})
	}
}

func TestBackendDeleteIsIdempotentForUnownedUID(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	backend := newBackendRuntime(t, newFakeContainerStore(), newFakeTaskClient(), manager, nil)

	require.NoError(t, backend.DeleteSandbox(context.Background(), anchoredIdentity("sandbox-missing", 1, 1)))
	require.Equal(t, 1, manager.Snapshot().Clean, "the clean pool must be untouched")
	anchor, err := backend.anchorStore().load("sandbox-missing")
	require.NoError(t, err)
	require.Nil(t, anchor, "an idempotent delete must not persist ownership")
}

func TestBackendDeleteReleasesLegacySlotOnlyOwnership(t *testing.T) {
	// A pre-anchor legacy runtime lost its container while its bound slot
	// survived: the delete must fence the slot-only evidence against the
	// request and release it (the legacy teardown synthesizes its scope from
	// the slot owner) instead of declaring the deletion complete with
	// capacity still held.
	manager := newRecoverNetworkManager(t)
	identity, _, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	backend := newBackendRuntime(t, newFakeContainerStore(), newFakeTaskClient(), manager, nil)

	require.NoError(t, backend.DeleteSandbox(context.Background(), identity))
	require.Equal(t, 0, manager.Snapshot().Bound, "the surviving slot must be released")
	anchor, err := backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor, "the converged slot-only teardown must not leave an anchor")
}

func TestBackendDeleteRejectsForeignSlotOnlyOwnership(t *testing.T) {
	// Without a container or anchor, the bound slot is the only ownership
	// evidence: a delete whose attempt does not match the slot owner must be
	// rejected instead of silently releasing another attempt's capacity.
	manager := newRecoverNetworkManager(t)
	_, err := manager.Acquire(context.Background(), fastletnetwork.Owner{
		SandboxUID: recoverTestSandboxUID, SandboxName: recoverTestSandboxUID, SandboxNamespace: "tenant-a",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-1", AssignmentAttempt: 2,
	})
	require.NoError(t, err)
	backend := newBackendRuntime(t, newFakeContainerStore(), newFakeTaskClient(), manager, nil)

	require.ErrorIs(t, backend.DeleteSandbox(context.Background(), anchoredIdentity(recoverTestSandboxUID, 1, 1)), ErrIdentityMismatch)
	require.Equal(t, 1, manager.Snapshot().Bound, "the foreign attempt's slot must not be released")
}

func TestBackendDeleteRejectsSlotOwnedByAnotherAttempt(t *testing.T) {
	// The container and anchor record attempt 1 while the bound slot records
	// attempt 2: a delete of attempt 1 must be rejected before the teardown
	// can copy the foreign slot owner into its release scope.
	manager := newRecoverNetworkManager(t)
	slot, err := manager.Acquire(context.Background(), fastletnetwork.Owner{
		SandboxUID: recoverTestSandboxUID, SandboxName: recoverTestSandboxUID, SandboxNamespace: "tenant-a",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-1", AssignmentAttempt: 2,
	})
	require.NoError(t, err)
	identity := anchoredIdentity(recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocationFromSlot(slot)))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = stoppedTaskFixture(identity.SandboxUID)
	backend := newBackendRuntime(t, objects, tasks, manager, nil)
	saveActiveAnchor(t, backend.anchorStore(), identity, allocationFromSlot(slot))

	require.ErrorIs(t, backend.DeleteSandbox(context.Background(), identity), ErrIdentityMismatch)
	require.True(t, objects.has(identity.SandboxUID), "a rejected delete must not delete the container")
	require.Equal(t, 1, manager.Snapshot().Bound, "the foreign attempt's slot must not be released")
	anchor, err := backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor, "a rejected delete must not remove the owner anchor")
}

func TestBackendDeleteTeardownsMatchingIdentity(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = stoppedTaskFixture(identity.SandboxUID)
	backend := newBackendRuntime(t, objects, tasks, manager, nil)
	saveActiveAnchor(t, backend.anchorStore(), identity, allocation)
	snapshotter := backend.client.SnapshotService(backend.snapshotter()).(*fakeSnapshotter)

	require.NoError(t, backend.DeleteSandbox(context.Background(), identity))

	require.False(t, objects.has(identity.SandboxUID), "the container must be deleted")
	require.False(t, snapshotter.hasSnapshot(snapShotName(identity.SandboxUID)), "the snapshot must be removed")
	require.Equal(t, 0, manager.Snapshot().Bound, "the slot must be released by owner")
	anchor, err := backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor, "a verified teardown must remove its owner anchor")
}

func TestBackendListSandboxesScopesToFastletPod(t *testing.T) {
	identity, allocation, _ := backendAttempt(t, nil, recoverTestSandboxUID, 1, 1)
	foreign := anchoredIdentity("sandbox-foreign", 1, 1)
	foreign.FastletPodUID = "pod-other"
	objects := newFakeContainerStore(
		anchoredContainerFixture(identity, allocation),
		anchoredContainerFixture(foreign, fastletapi.RuntimeAllocation{}),
	)
	backend := newBackendRuntime(t, objects, newFakeTaskClient(), nil, nil)

	sandboxes, err := backend.ListSandboxes(context.Background())
	require.NoError(t, err)
	require.Len(t, sandboxes, 1)
	require.Equal(t, identity.SandboxUID, sandboxes[0].Config.Identity.SandboxUID)
}

func TestBackendGetAccessDescriptorGrantsVerifiedRunningAttempt(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	identity, allocation, slot := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, manager, nil)

	descriptor, err := backend.GetAccessDescriptor(context.Background(), identity)
	require.NoError(t, err)
	require.Equal(t, slot.Access, descriptor)
}

func TestBackendGetAccessDescriptorRejectsUnverifiedAttempts(t *testing.T) {
	for _, testCase := range []struct {
		name       string
		withTask   bool
		taskStatus tasktypes.Status
	}{
		{"stopped task", true, tasktypes.Status_STOPPED},
		{"created task", true, tasktypes.Status_CREATED},
		{"paused task", true, tasktypes.Status_PAUSED},
		{"missing task", false, 0},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			manager := newRecoverNetworkManager(t)
			identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
			objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
			tasks := newFakeTaskClient()
			if testCase.withTask {
				tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, testCase.taskStatus)
			}
			backend := newBackendRuntime(t, objects, tasks, manager, nil)

			_, err := backend.GetAccessDescriptor(context.Background(), identity)
			require.ErrorIs(t, err, runtimecontract.ErrRuntimeCapabilityUnavailable)
		})
	}
}

func TestBackendGetAccessDescriptorRejectsStaleIdentity(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, manager, nil)

	stale := identity
	stale.AssignmentAttempt = 2
	_, err := backend.GetAccessDescriptor(context.Background(), stale)
	require.ErrorIs(t, err, ErrSandboxNotFound)
}

func TestBackendGetAccessDescriptorRejectsForeignSlotOwner(t *testing.T) {
	// The container belongs to attempt 1 while the slot is bound to attempt 2:
	// route eligibility must refuse to hand out another attempt's access.
	manager := newRecoverNetworkManager(t)
	slot, err := manager.Acquire(context.Background(), fastletnetwork.Owner{
		SandboxUID: recoverTestSandboxUID, SandboxName: recoverTestSandboxUID, SandboxNamespace: "tenant-a",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-1", AssignmentAttempt: 2,
	})
	require.NoError(t, err)
	identity := anchoredIdentity(recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocationFromSlot(slot)))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, manager, nil)

	descriptor, err := backend.GetAccessDescriptor(context.Background(), identity)
	require.ErrorIs(t, err, ErrIdentityMismatch)
	require.Equal(t, dataplane.AccessDescriptor{}, descriptor)
}

func TestBackendGetAccessDescriptorRejectsAllocationSlotDrift(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	container := anchoredContainerFixture(identity, allocation)
	container.Labels["fast-sandbox.io/network-slot-id"] = "slot-other"
	objects := newFakeContainerStore(container)
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, manager, nil)

	_, err := backend.GetAccessDescriptor(context.Background(), identity)
	require.ErrorIs(t, err, ErrIdentityMismatch)
}

func TestBackendGetAccessDescriptorRequiresNetworkManager(t *testing.T) {
	identity, allocation, _ := backendAttempt(t, nil, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, nil, nil)

	_, err := backend.GetAccessDescriptor(context.Background(), identity)
	require.ErrorIs(t, err, ErrNetworkUnavailable)
}

func TestBackendRecoverRequiresReadyProbe(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	container := anchoredContainerFixture(identity, allocation)

	t.Run("no probe configured", func(t *testing.T) {
		backend := newBackendRuntime(t, newFakeContainerStore(container), newFakeTaskClient(), manager, nil)
		backend.probe = nil
		_, err := backend.Recover(context.Background(), nil)
		require.ErrorContains(t, err, "no independent runtime health probe is configured")
		require.Equal(t, 1, manager.Snapshot().Bound, "a gated recovery must not release the slot")
	})
	t.Run("degraded probe", func(t *testing.T) {
		backend := newBackendRuntime(t, newFakeContainerStore(container), newFakeTaskClient(), manager, unavailableProbe)
		_, err := backend.Recover(context.Background(), nil)
		require.ErrorContains(t, err, "runtime health probe reports ContainerdUnavailable")
		require.Equal(t, 1, manager.Snapshot().Bound, "a gated recovery must not release the slot")
	})
}

func TestBackendRecoverBlocksOnIncompleteInventory(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, manager, nil)
	saveActiveAnchor(t, backend.anchorStore(), identity, allocation)
	objects.failGet(identity.SandboxUID, 0, inventoryTestUnavailable)

	_, err := backend.Recover(context.Background(), nil)
	require.ErrorContains(t, err, "runtime inventory is incomplete")
	require.Equal(t, 1, manager.Snapshot().Bound, "an incomplete inventory must not reach destructive reconciliation")
	anchor, err := backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor)
}

func TestBackendRecoverBlocksOnCorruptOwnerAnchor(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, manager, nil)
	saveActiveAnchor(t, backend.anchorStore(), identity, allocation)
	require.NoError(t, writeCorruptAnchor(backend.anchorStore(), "sandbox-corrupt"))

	_, err := backend.Recover(context.Background(), nil)
	require.ErrorContains(t, err, "owner anchor evidence is incomplete")
	require.Equal(t, 1, manager.Snapshot().Bound, "incomplete anchor evidence must not reach destructive reconciliation")
}

// flakyRuntimeProcessCleaner fails the first n residual-process checks so
// recovery tests can hold the retire boundary while a VM cleanup is pending.
type flakyRuntimeProcessCleaner struct {
	mu        sync.Mutex
	remaining int
}

func (c *flakyRuntimeProcessCleaner) EnsureRuntimeProcessesAbsent(context.Context, runtimecatalog.ResidualProcessKind, string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.remaining > 0 {
		c.remaining--
		return errors.New("firecracker process still running")
	}
	return nil
}

func TestBackendRecoverConfirmsResidualExitBeforeRetiringOwner(t *testing.T) {
	// kata-fc VMs can outlive their containerd objects: recovery must confirm
	// the residual runtime process is absent before retiring the Action owner,
	// otherwise Actions are deleted for a Sandbox that can still serve.
	manager := newRecoverNetworkManager(t)
	identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	backend := newBackendRuntime(t, newFakeContainerStore(), newFakeTaskClient(), manager, nil)
	backend.residualProcess = runtimecatalog.ResidualProcessFirecracker
	cleaner := &flakyRuntimeProcessCleaner{remaining: 1}
	backend.nodeCleanup = cleaner
	saveActiveAnchor(t, backend.anchorStore(), identity, allocation)

	retired := 0
	_, err := backend.Recover(context.Background(), func(context.Context, *runtimecontract.Sandbox) error {
		retired++
		return nil
	})
	require.ErrorContains(t, err, "residual process cleanup")
	require.Zero(t, retired, "the owner must not be retired while the residual runtime may still run")
	require.Equal(t, 1, manager.Snapshot().Bound, "a pending residual cleanup must keep the slot")
	anchor, err := backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor, "a pending residual cleanup must keep the anchor for retry")

	sandboxes, err := backend.Recover(context.Background(), func(context.Context, *runtimecontract.Sandbox) error {
		retired++
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, retired, "the owner is retired once the residual exit is confirmed")
	require.Empty(t, sandboxes)
	require.Equal(t, 0, manager.Snapshot().Bound)
	anchor, err = backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor)
}

func TestBackendInspectFencesAbsentTaskForResidualRuntimes(t *testing.T) {
	// kata-fc VMs can outlive their containerd objects: a missing task must
	// fence the observation (Terminal() false) instead of confirming the
	// exit, while an explicitly reported STOPPED task stays a confirmed exit.
	identity, allocation, _ := backendAttempt(t, nil, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	tasks := newFakeTaskClient()
	backend := newBackendRuntime(t, objects, tasks, nil, nil)
	backend.residualProcess = runtimecatalog.ResidualProcessFirecracker
	ctx := context.Background()

	sandbox, err := backend.InspectSandbox(ctx, identity)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationUnknown, sandbox.Observation.State)
	require.False(t, sandbox.Observation.Terminal())
	require.Contains(t, sandbox.Observation.Message, "residual firecracker process")

	sandboxes, err := backend.ListSandboxes(ctx)
	require.NoError(t, err)
	require.Len(t, sandboxes, 1)
	require.Equal(t, runtimecontract.ObservationUnknown, sandboxes[0].Observation.State)

	// An explicitly reported task status is the runtime's own exit verdict.
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_STOPPED)
	sandbox, err = backend.InspectSandbox(ctx, identity)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationExitedConfirmed, sandbox.Observation.State)
	require.True(t, sandbox.Observation.Terminal())
}

func TestBackendRecoverConvergesAnchorsWithoutNetworkManager(t *testing.T) {
	// Anchors are committed before slot acquisition, so they can own
	// containerd, cgroup, and residual-process state without a network
	// manager: recovery must converge them and retire their owner instead of
	// returning early.
	identity, _, _ := backendAttempt(t, nil, recoverTestSandboxUID, 1, 1)
	backend := newBackendRuntime(t, newFakeContainerStore(), newFakeTaskClient(), nil, nil)
	saveActiveAnchor(t, backend.anchorStore(), identity, fastletapi.RuntimeAllocation{})

	retired := 0
	sandboxes, err := backend.Recover(context.Background(), func(context.Context, *runtimecontract.Sandbox) error {
		retired++
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, retired, "the container-gone anchor's owner must be retired without networking")
	require.Empty(t, sandboxes)
	anchor, err := backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor)
}

func TestBackendRecoverBackfillsAnchorsWithoutNetworkManager(t *testing.T) {
	// A live runtime without an anchor is adopted even without a network
	// manager so its containerd-owned state stays trackable through teardown.
	identity, _, _ := backendAttempt(t, nil, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, fastletapi.RuntimeAllocation{}))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, nil, nil)

	sandboxes, err := backend.Recover(context.Background(), nil)
	require.NoError(t, err)
	require.Len(t, sandboxes, 1)
	require.True(t, sandboxes[0].Recovered)
	anchor, err := backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor)
	require.Equal(t, ownerAnchorPhaseActive, anchor.Phase)
}

func TestBackendRecoverRetiresOwnerBeforeReleasingResources(t *testing.T) {
	// The container and task were lost in the crash: only the owner anchor and
	// its bound slot survived. Recovery must retire the Action owner first,
	// then release the slot by owner and remove the anchor.
	manager := newRecoverNetworkManager(t)
	identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	backend := newBackendRuntime(t, newFakeContainerStore(), newFakeTaskClient(), manager, nil)
	saveActiveAnchor(t, backend.anchorStore(), identity, allocation)

	var retired []*runtimecontract.Sandbox
	sandboxes, err := backend.Recover(context.Background(), func(_ context.Context, sandbox *runtimecontract.Sandbox) error {
		retired = append(retired, sandbox)
		return nil
	})
	require.NoError(t, err)
	require.Len(t, retired, 1)
	require.Equal(t, identity.SandboxUID, retired[0].Config.Identity.SandboxUID)
	require.Equal(t, runtimecontract.ObservationExitedConfirmed, retired[0].Observation.State)
	require.Equal(t, allocation.Network.SlotID, retired[0].Allocation.Network.SlotID)

	require.Empty(t, sandboxes, "the converged attempt is no longer live")
	require.Equal(t, 0, manager.Snapshot().Bound, "the retired attempt's slot must be released by owner")
	anchor, err := backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor)
}

func TestBackendRecoverKeepsResourcesWhenRetireOwnerFails(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	identity, allocation, _ := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	backend := newBackendRuntime(t, newFakeContainerStore(), newFakeTaskClient(), manager, nil)
	saveActiveAnchor(t, backend.anchorStore(), identity, allocation)

	failures := 1
	_, err := backend.Recover(context.Background(), func(context.Context, *runtimecontract.Sandbox) error {
		if failures > 0 {
			failures--
			return errors.New("action store unavailable")
		}
		return nil
	})
	require.ErrorContains(t, err, "retire Action owner")
	require.Equal(t, 1, manager.Snapshot().Bound, "a failed retirement must keep the slot for retry")
	anchor, err := backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor, "a failed retirement must keep the anchor for retry")

	sandboxes, err := backend.Recover(context.Background(), func(context.Context, *runtimecontract.Sandbox) error { return nil })
	require.NoError(t, err)
	require.Empty(t, sandboxes)
	require.Equal(t, 0, manager.Snapshot().Bound)
	anchor, err = backend.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor)
}

func TestBackendRecoverReturnsLiveInventoryMarkedRecovered(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	identity, allocation, slot := backendAttempt(t, manager, recoverTestSandboxUID, 1, 1)
	objects := newFakeContainerStore(anchoredContainerFixture(identity, allocation))
	tasks := newFakeTaskClient()
	tasks.tasks[identity.SandboxUID] = backendTask(identity.SandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, manager, nil)
	saveActiveAnchor(t, backend.anchorStore(), identity, allocation)

	sandboxes, err := backend.Recover(context.Background(), nil)
	require.NoError(t, err)
	require.Len(t, sandboxes, 1)
	require.True(t, sandboxes[0].Recovered)
	require.True(t, sandboxes[0].Observation.VerifiedRunning())
	require.Equal(t, slot.ID, sandboxes[0].Allocation.Network.SlotID)
	require.Equal(t, 1, manager.Snapshot().Bound, "the verified live attempt keeps its bound slot")
}

func TestBackendLegacyIdentityRecoverInspectRouteAndDelete(t *testing.T) {
	manager := newRecoverNetworkManager(t)
	ctx := context.Background()

	// Simulate a legacy container persisted before instance-generation,
	// assignment-attempt, route-generation, and runtime-instance-id labels
	// existed, together with its legacy slot owner (empty RuntimeInstanceID).
	slot, err := manager.Acquire(ctx, fastletnetwork.Owner{
		SandboxUID:         recoverTestSandboxUID,
		SandboxName:        "legacy-claim",
		SandboxNamespace:   "tenant-a",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "",
	})
	require.NoError(t, err)
	allocation := allocationFromSlot(slot)
	legacyContainer := containers.Container{
		ID:        recoverTestSandboxUID,
		Image:     "alpine:latest",
		CreatedAt: time.Unix(1720000000, 0),
		Labels: map[string]string{
			"fast-sandbox.io/managed":              "true",
			"fast-sandbox.io/sandbox-id":           recoverTestSandboxUID,
			"fast-sandbox.io/sandbox-namespace":    "tenant-a",
			"fast-sandbox.io/sandbox-name":         "legacy-claim",
			"fast-sandbox.io/fastlet-uid":          inventoryTestPodUID,
			"fast-sandbox.io/network-slot-id":      allocation.Network.SlotID,
			"fast-sandbox.io/network-netns-path":   allocation.Network.NamespacePath,
			"fast-sandbox.io/network-ip":           allocation.Network.IP,
			"fast-sandbox.io/network-gateway":      allocation.Network.Gateway,
			"fast-sandbox.io/network-dns-path":     allocation.Network.DNSPath,
			"fast-sandbox.io/network-private-cidr": allocation.Network.PrivateCIDR,
			"fast-sandbox.io/network-host-veth":    allocation.Network.HostVeth,
		},
	}

	objects := newFakeContainerStore(legacyContainer)
	tasks := newFakeTaskClient()
	tasks.tasks[recoverTestSandboxUID] = backendTask(recoverTestSandboxUID, tasktypes.Status_RUNNING)
	backend := newBackendRuntime(t, objects, tasks, manager, nil)

	sandboxes, err := backend.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, sandboxes, 1)
	require.Equal(t, 1, manager.Snapshot().Bound, "legacy live container must retain its bound slot across recovery")

	normalized := sandboxes[0].Config.Identity
	require.Equal(t, int64(1), normalized.InstanceGeneration)
	require.Equal(t, int64(1), normalized.AssignmentAttempt)
	require.Equal(t, int64(1), normalized.RouteGeneration)
	require.Equal(t, runtimecontract.LegacyRuntimeInstanceID(recoverTestSandboxUID), normalized.RuntimeInstanceID)

	inspected, err := backend.InspectSandbox(ctx, normalized)
	require.NoError(t, err)
	require.Equal(t, normalized, inspected.Config.Identity)
	require.True(t, inspected.Observation.VerifiedRunning())

	access, err := backend.GetAccessDescriptor(ctx, normalized)
	require.NoError(t, err)
	require.Equal(t, slot.Access, access)

	// A newer or modern identity must still be fenced out before deletion.
	mismatched := normalized
	mismatched.InstanceGeneration = 2
	require.ErrorIs(t, backend.DeleteSandbox(ctx, mismatched), ErrIdentityMismatch)
	require.Equal(t, 1, manager.Snapshot().Bound)

	// Deleting with the normalized legacy identity must reclaim container and slot.
	delete(tasks.tasks, recoverTestSandboxUID)
	require.NoError(t, backend.DeleteSandbox(ctx, normalized))
	require.False(t, objects.has(recoverTestSandboxUID))
	require.Equal(t, 0, manager.Snapshot().Bound)
}

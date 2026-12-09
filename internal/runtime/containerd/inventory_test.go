package containerd

import (
	"context"
	"testing"
	"time"

	tasktypes "github.com/containerd/containerd/api/types/task"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const inventoryTestPodUID = "pod-1"

// newInventoryRuntime wires an in-memory containerd client into a bare BackendRuntime.
func newInventoryRuntime(t *testing.T, store *fakeContainerStore, tasks *fakeTaskClient) *BackendRuntime {
	t.Helper()
	client, err := containerd.New("", containerd.WithServices(
		containerd.WithContainerStore(store),
		containerd.WithTaskClient(tasks),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	runtime := newTestContainerdRuntime()
	runtime.client = client
	runtime.fastletPodUID = inventoryTestPodUID
	return runtime
}

func managedContainerFixture(id, podUID string, network fastletapi.NetworkAllocation) containers.Container {
	return containers.Container{
		ID:        id,
		Image:     "alpine:latest",
		CreatedAt: time.Unix(1720000000, 0),
		Labels: map[string]string{
			"fast-sandbox.io/managed":             "true",
			"fast-sandbox.io/id":                  id,
			"fast-sandbox.io/fastlet-uid":         podUID,
			"fast-sandbox.io/sandbox-namespace":   "tenant-a",
			"fast-sandbox.io/sandbox-name":        "test-claim",
			"fast-sandbox.io/instance-generation": "1",
			"fast-sandbox.io/runtime-instance-id": "runtime-1",
			"fast-sandbox.io/assignment-attempt":  "1",
			"fast-sandbox.io/resource-cpu":        "500m",
			"fast-sandbox.io/resource-memory":     "256Mi",
			"fast-sandbox.io/resource-pids":       "128",
			"fast-sandbox.io/network-slot-id":     network.SlotID,
			"fast-sandbox.io/network-netns-path":  network.NamespacePath,
			"fast-sandbox.io/network-ip":          network.IP,
		},
	}
}

func runningTaskFixture(id string, pid uint32) *tasktypes.Process {
	return &tasktypes.Process{ID: id, Pid: pid, Status: tasktypes.Status_RUNNING}
}

// stoppedTaskFixture returns a STOPPED task so lifecycle tests can exercise
// task deletion without signaling.
func stoppedTaskFixture(id string) *tasktypes.Process {
	return &tasktypes.Process{ID: id, Status: tasktypes.Status_STOPPED}
}

func TestInspectSandboxClassifiesObservationErrors(t *testing.T) {
	const sandboxID = "sandbox-1"
	network := fastletapi.NetworkAllocation{SlotID: "slot-1", NamespacePath: "/host/netns/slot-1", IP: "172.30.0.2"}

	testCases := []struct {
		name string
		// fixture configures the stores before the inspect call.
		fixture func(store *fakeContainerStore, tasks *fakeTaskClient)
		// wantSandboxNotFound marks errors that must satisfy
		// errors.Is(err, ErrSandboxNotFound); when wantErr is also set and
		// this is false, the error must NOT be ErrSandboxNotFound.
		wantErr             bool
		wantSandboxNotFound bool
		wantPhase           string
		wantPID             int
	}{
		{
			name: "missing container reports sandbox not found",
			fixture: func(store *fakeContainerStore, _ *fakeTaskClient) {
				store.remove(sandboxID)
			},
			wantErr:             true,
			wantSandboxNotFound: true,
		},
		{
			name: "container load unavailable is not sandbox not found",
			fixture: func(store *fakeContainerStore, _ *fakeTaskClient) {
				store.failGet(sandboxID, 0, errdefs.ErrUnavailable)
			},
			wantErr: true,
		},
		{
			name: "container deleted between load and info reports sandbox not found",
			fixture: func(store *fakeContainerStore, _ *fakeTaskClient) {
				store.failGet(sandboxID, 1, errdefs.ErrNotFound)
			},
			wantErr:             true,
			wantSandboxNotFound: true,
		},
		{
			name: "container info unavailable is not sandbox not found",
			fixture: func(store *fakeContainerStore, _ *fakeTaskClient) {
				store.failGet(sandboxID, 1, errdefs.ErrUnavailable)
			},
			wantErr: true,
		},
		{
			name:      "task not found reports stopped",
			fixture:   func(*fakeContainerStore, *fakeTaskClient) {},
			wantPhase: "stopped",
		},
		{
			name: "task load unavailable is an error",
			fixture: func(_ *fakeContainerStore, tasks *fakeTaskClient) {
				tasks.failGet(sandboxID, 0, inventoryTestUnavailable)
			},
			wantErr: true,
		},
		{
			name: "task status unavailable is an error",
			fixture: func(_ *fakeContainerStore, tasks *fakeTaskClient) {
				tasks.tasks[sandboxID] = runningTaskFixture(sandboxID, 42)
				tasks.failGet(sandboxID, 1, inventoryTestUnavailable)
			},
			wantErr: true,
		},
		{
			name: "running task reports phase and pid",
			fixture: func(_ *fakeContainerStore, tasks *fakeTaskClient) {
				tasks.tasks[sandboxID] = runningTaskFixture(sandboxID, 42)
			},
			wantPhase: "running",
			wantPID:   42,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			store := newFakeContainerStore(managedContainerFixture(sandboxID, inventoryTestPodUID, network))
			tasks := newFakeTaskClient()
			testCase.fixture(store, tasks)
			runtime := newInventoryRuntime(t, store, tasks)

			metadata, _, err := runtime.inspectSandboxByID(context.Background(), sandboxID)

			if !testCase.wantErr {
				require.NoError(t, err)
				require.Equal(t, testCase.wantPhase, metadata.Phase)
				require.Equal(t, testCase.wantPID, metadata.PID)
				return
			}
			require.Error(t, err)
			if testCase.wantSandboxNotFound {
				require.ErrorIs(t, err, ErrSandboxNotFound)
			} else {
				require.NotErrorIs(t, err, ErrSandboxNotFound)
			}
		})
	}
}

func TestInspectSandboxMapsContainerMetadata(t *testing.T) {
	const sandboxID = "sandbox-1"
	network := fastletapi.NetworkAllocation{
		SlotID: "slot-1", NamespacePath: "/host/netns/slot-1", IP: "172.30.0.2", Gateway: "172.30.0.1",
		DNSPath: "/etc/resolv.conf", PrivateCIDR: "172.30.0.0/24", HostVeth: "fh1234",
	}
	store := newFakeContainerStore(managedContainerFixture(sandboxID, inventoryTestPodUID, network))
	tasks := newFakeTaskClient(runningTaskFixture(sandboxID, 42))
	runtime := newInventoryRuntime(t, store, tasks)

	metadata, _, err := runtime.inspectSandboxByID(context.Background(), sandboxID)

	require.NoError(t, err)
	require.Equal(t, sandboxID, metadata.Config.Identity.SandboxUID)
	require.Equal(t, "tenant-a", metadata.Config.Identity.Namespace)
	require.Equal(t, "test-claim", metadata.Config.Identity.Name)
	require.Equal(t, inventoryTestPodUID, metadata.Config.Identity.FastletPodUID)
	require.Equal(t, int64(1), metadata.Config.Identity.InstanceGeneration)
	require.Equal(t, "runtime-1", metadata.Config.Identity.RuntimeInstanceID)
	require.Equal(t, int64(1), metadata.Config.Identity.AssignmentAttempt)
	require.Equal(t, "alpine:latest", metadata.Config.Desired.Image)
	require.Equal(t, "500m", metadata.Config.Limits.CPU)
	require.Equal(t, "256Mi", metadata.Config.Limits.Memory)
	require.Equal(t, int64(128), metadata.Config.Limits.PIDs)
	require.Equal(t, network.SlotID, metadata.Allocation.Network.SlotID)
	require.Equal(t, network.NamespacePath, metadata.Allocation.Network.NamespacePath)
	require.Equal(t, network.IP, metadata.Allocation.Network.IP)
	require.Equal(t, int64(1720000000), metadata.CreatedAt)
	require.Equal(t, 42, metadata.PID)
	require.Equal(t, "running", metadata.Phase)
}

func TestListSandboxesFiltersAndSkipsDeletedContainers(t *testing.T) {
	network := fastletapi.NetworkAllocation{SlotID: "slot-1", NamespacePath: "/host/netns/slot-1", IP: "172.30.0.2"}

	testCases := []struct {
		name       string
		podUID     string
		fixture    func(store *fakeContainerStore, tasks *fakeTaskClient)
		wantIDs    []string
		wantStates map[string]runtimecontract.ObservationState
	}{
		{
			name:   "lists matching managed sandboxes only",
			podUID: inventoryTestPodUID,
			fixture: func(store *fakeContainerStore, tasks *fakeTaskClient) {
				store.items["sandbox-other-pod"] = managedContainerFixture("sandbox-other-pod", "pod-2", fastletapi.NetworkAllocation{})
				unmanaged := managedContainerFixture("sandbox-unmanaged", inventoryTestPodUID, fastletapi.NetworkAllocation{})
				unmanaged.Labels["fast-sandbox.io/managed"] = "false"
				store.items["sandbox-unmanaged"] = unmanaged
				tasks.tasks[recoverTestSandboxUID] = runningTaskFixture(recoverTestSandboxUID, 42)
			},
			wantIDs:    []string{recoverTestSandboxUID},
			wantStates: map[string]runtimecontract.ObservationState{recoverTestSandboxUID: runtimecontract.ObservationRunningVerified},
		},
		{
			name:   "without pod filter lists every managed sandbox",
			podUID: "",
			fixture: func(store *fakeContainerStore, tasks *fakeTaskClient) {
				store.items["sandbox-other-pod"] = managedContainerFixture("sandbox-other-pod", "pod-2", fastletapi.NetworkAllocation{})
				tasks.tasks[recoverTestSandboxUID] = runningTaskFixture(recoverTestSandboxUID, 42)
				tasks.tasks["sandbox-other-pod"] = runningTaskFixture("sandbox-other-pod", 43)
			},
			wantIDs: []string{recoverTestSandboxUID, "sandbox-other-pod"},
			wantStates: map[string]runtimecontract.ObservationState{
				recoverTestSandboxUID: runtimecontract.ObservationRunningVerified,
				"sandbox-other-pod":   runtimecontract.ObservationRunningVerified,
			},
		},
		{
			name:   "container deleted between list and info is skipped",
			podUID: inventoryTestPodUID,
			fixture: func(store *fakeContainerStore, tasks *fakeTaskClient) {
				store.items["sandbox-deleted"] = managedContainerFixture("sandbox-deleted", inventoryTestPodUID, fastletapi.NetworkAllocation{})
				store.failGet("sandbox-deleted", 0, errdefs.ErrNotFound)
				tasks.tasks[recoverTestSandboxUID] = runningTaskFixture(recoverTestSandboxUID, 42)
			},
			wantIDs:    []string{recoverTestSandboxUID},
			wantStates: map[string]runtimecontract.ObservationState{recoverTestSandboxUID: runtimecontract.ObservationRunningVerified},
		},
		{
			name:       "stopped task without pid reports exited confirmed",
			podUID:     inventoryTestPodUID,
			fixture:    func(_ *fakeContainerStore, _ *fakeTaskClient) {},
			wantIDs:    []string{recoverTestSandboxUID},
			wantStates: map[string]runtimecontract.ObservationState{recoverTestSandboxUID: runtimecontract.ObservationExitedConfirmed},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			store := newFakeContainerStore(managedContainerFixture(recoverTestSandboxUID, inventoryTestPodUID, network))
			tasks := newFakeTaskClient()
			testCase.fixture(store, tasks)
			runtime := newInventoryRuntime(t, store, tasks)
			runtime.fastletPodUID = testCase.podUID

			managed, err := runtime.ListSandboxes(context.Background())

			require.NoError(t, err)
			ids := make([]string, 0, len(managed))
			states := make(map[string]runtimecontract.ObservationState, len(managed))
			for _, sandbox := range managed {
				ids = append(ids, sandbox.Config.Identity.SandboxUID)
				states[sandbox.Config.Identity.SandboxUID] = sandbox.Observation.State
			}
			require.Equal(t, testCase.wantIDs, ids)
			require.Equal(t, testCase.wantStates, states)
		})
	}
}

func TestListSandboxesFailsClosedOnUnreadableContainer(t *testing.T) {
	// Recovery treats a missing inventory entry as an orphaned slot, so a
	// transient observation failure must abort the inventory. A live sandbox
	// holding a bound slot must never be dropped from the list on such a
	// failure.
	const sandboxID = recoverTestSandboxUID

	testCases := []struct {
		name    string
		fixture func(store *fakeContainerStore, tasks *fakeTaskClient)
	}{
		{
			name: "container info unavailable",
			fixture: func(store *fakeContainerStore, _ *fakeTaskClient) {
				store.failGet(sandboxID, 0, errdefs.ErrUnavailable)
			},
		},
		{
			name: "task load unavailable while task stays running",
			fixture: func(_ *fakeContainerStore, tasks *fakeTaskClient) {
				tasks.failGet(sandboxID, 0, inventoryTestUnavailable)
			},
		},
		{
			name: "task status unavailable while task stays running",
			fixture: func(_ *fakeContainerStore, tasks *fakeTaskClient) {
				tasks.failGet(sandboxID, 1, inventoryTestUnavailable)
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			manager := newRecoverNetworkManager(t)
			slot := acquireRecoverSlot(t, manager)
			store := newFakeContainerStore(managedContainerFixture(sandboxID, inventoryTestPodUID, fastletapi.NetworkAllocation{
				SlotID: slot.ID, NamespacePath: slot.HostNetNSPath, IP: slot.IP,
			}))
			tasks := newFakeTaskClient(runningTaskFixture(sandboxID, 42))
			testCase.fixture(store, tasks)
			runtime := newInventoryRuntime(t, store, tasks)
			runtime.networkManager = manager

			managed, err := runtime.ListSandboxes(context.Background())

			require.Error(t, err)
			require.NotErrorIs(t, err, ErrSandboxNotFound)
			require.Empty(t, managed)
			require.Equal(t, 1, manager.Snapshot().Bound, "the live sandbox must keep its bound slot")
			require.Equal(t, 0, manager.Snapshot().Clean)
		})
	}
}

func TestEnsureSandboxFailsWithoutNetworkAcquireOnInspectFailure(t *testing.T) {
	const sandboxID = recoverTestSandboxUID
	manager := newRecoverNetworkManager(t)
	store := newFakeContainerStore(managedContainerFixture(sandboxID, inventoryTestPodUID, fastletapi.NetworkAllocation{}))
	store.failGet(sandboxID, 0, errdefs.ErrUnavailable)
	tasks := newFakeTaskClient(runningTaskFixture(sandboxID, 42))
	runtime := newInventoryRuntime(t, store, tasks)
	runtime.networkManager = manager

	sandbox, err := runtime.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: fastletapi.SandboxIdentity{SandboxUID: sandboxID},
		},
	})

	require.Error(t, err)
	require.ErrorIs(t, err, errdefs.ErrUnavailable)
	require.NotErrorIs(t, err, ErrSandboxNotFound)
	require.Nil(t, sandbox)
	require.Equal(t, 1, manager.Snapshot().Clean, "a failed observation must not consume a network slot")
	require.Equal(t, 0, manager.Snapshot().Bound)
}

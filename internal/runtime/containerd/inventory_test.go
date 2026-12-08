package containerd

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	taskapi "github.com/containerd/containerd/api/services/tasks/v1"
	tasktypes "github.com/containerd/containerd/api/types/task"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const inventoryTestPodUID = "pod-1"

// inventoryTestUnavailable models a transient containerd daemon failure the
// way the live daemon reports it: a gRPC Unavailable status that the SDK maps
// onto errdefs.ErrUnavailable.
var inventoryTestUnavailable = status.Error(codes.Unavailable, "containerd unavailable")

// fakeContainerStore is an in-memory containers.Store with per-call error
// injection so tests can model deletion races and transient daemon failures
// without a live containerd.
type fakeContainerStore struct {
	containers.Store
	mu    sync.Mutex
	items map[string]containers.Container
	// getFailures maps container ID to the 0-based Get call indices that must
	// fail. Call indices are per ID: index 0 is the LoadContainer/List path,
	// index 1 the follow-up Info read.
	getFailures map[string]map[int]error
	gets        map[string]int
}

func newFakeContainerStore(items ...containers.Container) *fakeContainerStore {
	store := &fakeContainerStore{
		items:       make(map[string]containers.Container, len(items)),
		getFailures: make(map[string]map[int]error),
		gets:        make(map[string]int),
	}
	for _, item := range items {
		store.items[item.ID] = item
	}
	return store
}

func (s *fakeContainerStore) failGet(id string, call int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	failures := s.getFailures[id]
	if failures == nil {
		failures = make(map[int]error)
		s.getFailures[id] = failures
	}
	failures[call] = err
}

func (s *fakeContainerStore) remove(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.items, id)
}

func (s *fakeContainerStore) Get(_ context.Context, id string) (containers.Container, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	call := s.gets[id]
	s.gets[id] = call + 1
	if failure, ok := s.getFailures[id][call]; ok {
		return containers.Container{}, failure
	}
	item, ok := s.items[id]
	if !ok {
		return containers.Container{}, errdefs.ErrNotFound
	}
	return item, nil
}

func (s *fakeContainerStore) List(_ context.Context, _ ...string) ([]containers.Container, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.items))
	for id := range s.items {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	listed := make([]containers.Container, 0, len(ids))
	for _, id := range ids {
		listed = append(listed, s.items[id])
	}
	return listed, nil
}

// fakeTaskClient is an in-memory taskapi.TasksClient. Get serves both the
// container.Task load and the follow-up task.Status read, so injected failures
// distinguish the two observation steps by call index.
type fakeTaskClient struct {
	taskapi.TasksClient
	mu          sync.Mutex
	tasks       map[string]*tasktypes.Process
	getFailures map[string]map[int]error
	gets        map[string]int
}

func newFakeTaskClient(tasks ...*tasktypes.Process) *fakeTaskClient {
	client := &fakeTaskClient{
		tasks:       make(map[string]*tasktypes.Process, len(tasks)),
		getFailures: make(map[string]map[int]error),
		gets:        make(map[string]int),
	}
	for _, task := range tasks {
		client.tasks[task.ID] = task
	}
	return client
}

func (c *fakeTaskClient) failGet(id string, call int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	failures := c.getFailures[id]
	if failures == nil {
		failures = make(map[int]error)
		c.getFailures[id] = failures
	}
	failures[call] = err
}

func (c *fakeTaskClient) Get(_ context.Context, req *taskapi.GetRequest, _ ...grpc.CallOption) (*taskapi.GetResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	call := c.gets[req.ContainerID]
	c.gets[req.ContainerID] = call + 1
	if failure, ok := c.getFailures[req.ContainerID][call]; ok {
		return nil, failure
	}
	process, ok := c.tasks[req.ContainerID]
	if !ok {
		return nil, status.Error(codes.NotFound, "task not found")
	}
	return &taskapi.GetResponse{Process: process}, nil
}

func newInventoryDriver(t *testing.T, store *fakeContainerStore, tasks *fakeTaskClient) *Driver {
	t.Helper()
	client, err := containerd.New("", containerd.WithServices(
		containerd.WithContainerStore(store),
		containerd.WithTaskClient(tasks),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	driver := newTestContainerdRuntime()
	driver.client = client
	driver.fastletPodUID = inventoryTestPodUID
	return driver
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
			driver := newInventoryDriver(t, store, tasks)

			metadata, err := driver.InspectSandbox(context.Background(), sandboxID)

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
	driver := newInventoryDriver(t, store, tasks)

	metadata, err := driver.InspectSandbox(context.Background(), sandboxID)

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

func TestListManagedSandboxesFiltersAndSkipsDeletedContainers(t *testing.T) {
	network := fastletapi.NetworkAllocation{SlotID: "slot-1", NamespacePath: "/host/netns/slot-1", IP: "172.30.0.2"}

	testCases := []struct {
		name       string
		podUID     string
		fixture    func(store *fakeContainerStore, tasks *fakeTaskClient)
		wantIDs    []string
		wantPhases map[string]string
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
			wantPhases: map[string]string{recoverTestSandboxUID: "running"},
		},
		{
			name:   "without pod filter lists every managed sandbox",
			podUID: "",
			fixture: func(store *fakeContainerStore, tasks *fakeTaskClient) {
				store.items["sandbox-other-pod"] = managedContainerFixture("sandbox-other-pod", "pod-2", fastletapi.NetworkAllocation{})
				tasks.tasks[recoverTestSandboxUID] = runningTaskFixture(recoverTestSandboxUID, 42)
				tasks.tasks["sandbox-other-pod"] = runningTaskFixture("sandbox-other-pod", 43)
			},
			wantIDs:    []string{recoverTestSandboxUID, "sandbox-other-pod"},
			wantPhases: map[string]string{recoverTestSandboxUID: "running", "sandbox-other-pod": "running"},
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
			wantPhases: map[string]string{recoverTestSandboxUID: "running"},
		},
		{
			name:       "stopped task without pid reports stopped",
			podUID:     inventoryTestPodUID,
			fixture:    func(_ *fakeContainerStore, _ *fakeTaskClient) {},
			wantIDs:    []string{recoverTestSandboxUID},
			wantPhases: map[string]string{recoverTestSandboxUID: "stopped"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			store := newFakeContainerStore(managedContainerFixture(recoverTestSandboxUID, inventoryTestPodUID, network))
			tasks := newFakeTaskClient()
			testCase.fixture(store, tasks)
			driver := newInventoryDriver(t, store, tasks)
			driver.fastletPodUID = testCase.podUID

			managed, err := driver.ListManagedSandboxes(context.Background())

			require.NoError(t, err)
			ids := make([]string, 0, len(managed))
			phases := make(map[string]string, len(managed))
			for _, metadata := range managed {
				ids = append(ids, metadata.Config.Identity.SandboxUID)
				phases[metadata.Config.Identity.SandboxUID] = metadata.Phase
			}
			require.Equal(t, testCase.wantIDs, ids)
			require.Equal(t, testCase.wantPhases, phases)
		})
	}
}

func TestListManagedSandboxesFailsClosedOnUnreadableContainer(t *testing.T) {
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
			driver := newInventoryDriver(t, store, tasks)
			driver.SetNetworkManager(manager)

			managed, err := driver.ListManagedSandboxes(context.Background())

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
	driver := newInventoryDriver(t, store, tasks)
	driver.SetNetworkManager(manager)

	metadata, err := driver.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: fastletapi.SandboxIdentity{SandboxUID: sandboxID},
		},
	})

	require.Error(t, err)
	require.ErrorIs(t, err, errdefs.ErrUnavailable)
	require.NotErrorIs(t, err, ErrSandboxNotFound)
	require.Nil(t, metadata)
	require.Equal(t, 1, manager.Snapshot().Clean, "a failed observation must not consume a network slot")
	require.Equal(t, 0, manager.Snapshot().Bound)
}

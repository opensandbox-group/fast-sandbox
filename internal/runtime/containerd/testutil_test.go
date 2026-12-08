package containerd

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	imagesapi "github.com/containerd/containerd/api/services/images/v1"
	taskapi "github.com/containerd/containerd/api/services/tasks/v1"
	tasktypes "github.com/containerd/containerd/api/types/task"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/containerd/v2/core/snapshots"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const recoverTestSandboxUID = "sandbox-1"

// inventoryTestUnavailable models a transient containerd daemon failure the
// way the live daemon reports it: a gRPC Unavailable status that the SDK maps
// onto errdefs.ErrUnavailable.
var inventoryTestUnavailable = status.Error(codes.Unavailable, "containerd unavailable")

// noopNetDriver stands in for the host netns driver: lifecycle tests exercise
// manager bookkeeping, not host namespace commands.
type noopNetDriver struct{}

func (noopNetDriver) Prepare(context.Context, *fastletnetwork.Slot) error  { return nil }
func (noopNetDriver) Validate(context.Context, *fastletnetwork.Slot) error { return nil }
func (noopNetDriver) Destroy(context.Context, *fastletnetwork.Slot) error  { return nil }

// flakyDestroyNetDriver fails the first n Destroy calls so tests can keep an
// owner anchor on disk after a failed slot release.
type flakyDestroyNetDriver struct {
	noopNetDriver
	mu        sync.Mutex
	remaining int
}

func newFlakyDestroyNetDriver(failures int) *flakyDestroyNetDriver {
	return &flakyDestroyNetDriver{remaining: failures}
}

func (d *flakyDestroyNetDriver) Destroy(context.Context, *fastletnetwork.Slot) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.remaining > 0 {
		d.remaining--
		return errors.New("simulated netns destroy failure")
	}
	return nil
}

// memStateStore keeps slots in memory for the manager fixture.
type memStateStore struct {
	mu    sync.Mutex
	slots map[string]*fastletnetwork.Slot
}

func newMemStateStore() *memStateStore {
	return &memStateStore{slots: make(map[string]*fastletnetwork.Slot)}
}

func (s *memStateStore) LoadAll(context.Context) ([]*fastletnetwork.Slot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	slots := make([]*fastletnetwork.Slot, 0, len(s.slots))
	for _, slot := range s.slots {
		clone := *slot
		slots = append(slots, &clone)
	}
	return slots, nil
}

func (s *memStateStore) Save(_ context.Context, slot *fastletnetwork.Slot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	clone := *slot
	s.slots[slot.ID] = &clone
	return nil
}

func (s *memStateStore) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.slots, id)
	return nil
}

// sequentialIDGenerator hands out slot-1, slot-2, ... for deterministic slots.
func sequentialIDGenerator() func() (string, error) {
	var mu sync.Mutex
	next := 0
	return func() (string, error) {
		mu.Lock()
		defer mu.Unlock()
		next++
		return "slot-" + strconv.Itoa(next), nil
	}
}

// newNetworkManagerOfCapacity builds an in-process network manager with the
// given clean capacity, mirroring the driver test fixture of the Firecracker
// runtime.
func newNetworkManagerOfCapacity(t *testing.T, capacity int, driver fastletnetwork.Driver) *fastletnetwork.Manager {
	t.Helper()
	if driver == nil {
		driver = noopNetDriver{}
	}
	root := t.TempDir()
	manager, err := fastletnetwork.NewManager(fastletnetwork.Config{
		Capacity: capacity, PodUID: "pod-1", PrivateCIDR: "172.30.0.0/24",
		StateRoot: root, NetNSRoot: root + "/netns", HostNetNSRoot: root + "/host-netns",
		IDGenerator: sequentialIDGenerator(),
		Now:         func() time.Time { return time.Unix(1720000000, 0) },
	}, driver, newMemStateStore())
	require.NoError(t, err)
	require.NoError(t, manager.Initialize(context.Background()))
	t.Cleanup(func() {
		require.NoError(t, manager.Stop(context.Background()))
	})
	return manager
}

// newRecoverNetworkManager builds the single-slot manager used by recovery
// tests.
func newRecoverNetworkManager(t *testing.T) *fastletnetwork.Manager {
	return newNetworkManagerOfCapacity(t, 1, nil)
}

func acquireRecoverSlot(t *testing.T, manager *fastletnetwork.Manager) *fastletnetwork.Slot {
	t.Helper()
	slot, err := manager.Acquire(context.Background(), fastletnetwork.Owner{
		SandboxUID: recoverTestSandboxUID, SandboxName: recoverTestSandboxUID, SandboxNamespace: "tenant-a",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-1", AssignmentAttempt: 1,
	})
	require.NoError(t, err)
	return slot
}

// recoverMetadataFor returns durable inventory metadata whose network
// descriptor matches the slot exactly, as Fastlet would have persisted it.
func recoverMetadataFor(slot *fastletnetwork.Slot) *SandboxMetadata {
	return &SandboxMetadata{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: fastletapi.SandboxIdentity{
				SandboxUID: slot.Owner.SandboxUID, Namespace: slot.Owner.SandboxNamespace,
				Name: slot.Owner.SandboxName, InstanceGeneration: slot.Owner.InstanceGeneration,
				RuntimeInstanceID: slot.Owner.RuntimeInstanceID, AssignmentAttempt: slot.Owner.AssignmentAttempt,
			},
		},
		Allocation: fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{
			SlotID: slot.ID, NamespacePath: slot.HostNetNSPath, IP: slot.IP,
		}},
	}
}

// fakeSnapshotter is an in-memory snapshots.Snapshotter covering the Stat and
// Remove calls of the deletion state machine.
type fakeSnapshotter struct {
	snapshots.Snapshotter
	mu    sync.Mutex
	snaps map[string]struct{}
}

func newFakeSnapshotter(keys ...string) *fakeSnapshotter {
	snapshotter := &fakeSnapshotter{snaps: make(map[string]struct{}, len(keys))}
	for _, key := range keys {
		snapshotter.snaps[key] = struct{}{}
	}
	return snapshotter
}

func (s *fakeSnapshotter) Stat(_ context.Context, key string) (snapshots.Info, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.snaps[key]; !exists {
		return snapshots.Info{}, errdefs.ErrNotFound
	}
	return snapshots.Info{Name: key}, nil
}

func (s *fakeSnapshotter) hasSnapshot(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.snaps[key]
	return exists
}

func (s *fakeSnapshotter) Remove(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.snaps[key]; !exists {
		return errdefs.ErrNotFound
	}
	delete(s.snaps, key)
	return nil
}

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

func (s *fakeContainerStore) has(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.items[id]
	return exists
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

func (s *fakeContainerStore) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.items[id]; !exists {
		return errdefs.ErrNotFound
	}
	delete(s.items, id)
	return nil
}

// fakeTaskClient is an in-memory taskapi.TasksClient. Get serves both the
// container.Task load and the follow-up task.Status read, so injected failures
// distinguish the two observation steps by call index. Delete removes tasks so
// the deletion state machine can run end to end.
type fakeTaskClient struct {
	taskapi.TasksClient
	mu          sync.Mutex
	tasks       map[string]*tasktypes.Process
	getFailures map[string]map[int]error
	gets        map[string]int
	deleteErr   error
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

func (c *fakeTaskClient) Delete(_ context.Context, req *taskapi.DeleteTaskRequest, _ ...grpc.CallOption) (*taskapi.DeleteResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.tasks[req.ContainerID]; !exists {
		return nil, status.Error(codes.NotFound, "task not found")
	}
	if c.deleteErr != nil {
		return nil, c.deleteErr
	}
	delete(c.tasks, req.ContainerID)
	return &taskapi.DeleteResponse{}, nil
}

// notFoundImagesClient serves image lookups against an empty image store so
// the in-memory containerd client survives the prepareImage stage.
type notFoundImagesClient struct {
	imagesapi.ImagesClient
}

func (notFoundImagesClient) Get(context.Context, *imagesapi.GetImageRequest, ...grpc.CallOption) (*imagesapi.GetImageResponse, error) {
	return nil, status.Error(codes.NotFound, "image not found")
}

// newAnchoredDriver builds a driver backed by in-memory containerd services,
// a fake snapshotter, a network manager, and a temporary owner anchor root.
func newAnchoredDriver(
	t *testing.T,
	store *fakeContainerStore,
	tasks *fakeTaskClient,
	manager *fastletnetwork.Manager,
) *Driver {
	t.Helper()
	snapshotter := newFakeSnapshotter()
	client, err := containerd.New("", containerd.WithDefaultRuntime("io.containerd.runc.v2"), containerd.WithServices(
		containerd.WithContainerStore(store),
		containerd.WithTaskClient(tasks),
		containerd.WithImageClient(notFoundImagesClient{}),
		containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": snapshotter}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	driver := newTestContainerdRuntime()
	driver.client = client
	driver.fastletPodUID = inventoryTestPodUID
	if manager != nil {
		driver.SetNetworkManager(manager)
	}
	driver.SetOwnerAnchorRoot(t.TempDir())
	return driver
}

// anchoredIdentity returns the identity used across anchored lifecycle tests.
func anchoredIdentity(uid string, generation, attempt int64) fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		SandboxUID: uid, Namespace: "tenant-a", Name: "test-claim", FastletPodUID: inventoryTestPodUID,
		InstanceGeneration: generation, RuntimeInstanceID: "runtime-1", AssignmentAttempt: attempt, RouteGeneration: 1,
	}
}

// anchoredContainerFixture returns a managed container whose labels match the
// given identity and network allocation.
func anchoredContainerFixture(identity fastletapi.SandboxIdentity, allocation fastletapi.RuntimeAllocation) containers.Container {
	return containers.Container{
		ID:        identity.SandboxUID,
		Image:     "alpine:latest",
		CreatedAt: time.Unix(1720000000, 0),
		Labels: map[string]string{
			"fast-sandbox.io/managed":             "true",
			"fast-sandbox.io/id":                  identity.SandboxUID,
			"fast-sandbox.io/fastlet-uid":         identity.FastletPodUID,
			"fast-sandbox.io/sandbox-namespace":   identity.Namespace,
			"fast-sandbox.io/sandbox-name":        identity.Name,
			"fast-sandbox.io/instance-generation": fmtInt(identity.InstanceGeneration),
			"fast-sandbox.io/runtime-instance-id": identity.RuntimeInstanceID,
			"fast-sandbox.io/assignment-attempt":  fmtInt(identity.AssignmentAttempt),
			"fast-sandbox.io/route-generation":    fmtInt(identity.RouteGeneration),
			"fast-sandbox.io/network-slot-id":     allocation.Network.SlotID,
			"fast-sandbox.io/network-netns-path":  allocation.Network.NamespacePath,
			"fast-sandbox.io/network-ip":          allocation.Network.IP,
		},
	}
}

func fmtInt(value int64) string {
	return strconv.FormatInt(value, 10)
}

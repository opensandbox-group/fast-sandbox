package containerd

import (
	"context"
	"errors"
	"maps"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tasksapi "github.com/containerd/containerd/api/services/tasks/v1"
	tasktypes "github.com/containerd/containerd/api/types/task"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/containerd/v2/core/snapshots"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/fastlet/gpu"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type gpuFailureStore struct {
	containers.Store
	mu        sync.Mutex
	container containers.Container
	present   bool
	task      bool
	state     tasktypes.Status
	updateErr error
	taskErr   error
}

func (s *gpuFailureStore) Get(_ context.Context, id string) (containers.Container, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.present || id != s.container.ID {
		return containers.Container{}, errdefs.ErrNotFound
	}
	result := s.container
	result.Labels = maps.Clone(result.Labels)
	return result, nil
}

func (s *gpuFailureStore) List(ctx context.Context, _ ...string) ([]containers.Container, error) {
	item, err := s.Get(ctx, "sandbox")
	if errdefs.IsNotFound(err) {
		return nil, nil
	}
	return []containers.Container{item}, err
}

func (s *gpuFailureStore) Update(_ context.Context, item containers.Container, _ ...string) (containers.Container, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.updateErr != nil {
		return containers.Container{}, s.updateErr
	}
	if !s.present || item.ID != s.container.ID {
		return containers.Container{}, errdefs.ErrNotFound
	}
	maps.Copy(s.container.Labels, item.Labels)
	result := s.container
	result.Labels = maps.Clone(result.Labels)
	return result, nil
}

func (s *gpuFailureStore) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id != s.container.ID {
		return errdefs.ErrNotFound
	}
	s.present = false
	return nil
}

type gpuFailureTasks struct {
	tasksapi.TasksClient
	store *gpuFailureStore
}

func (s *gpuFailureTasks) Get(_ context.Context, _ *tasksapi.GetRequest, _ ...grpc.CallOption) (*tasksapi.GetResponse, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	if s.store.taskErr != nil {
		return nil, s.store.taskErr
	}
	if !s.store.task {
		return nil, status.Error(codes.NotFound, "task absent")
	}
	return &tasksapi.GetResponse{Process: &tasktypes.Process{ID: "sandbox", Pid: 1234, Status: s.store.state}}, nil
}

func (s *gpuFailureTasks) Delete(context.Context, *tasksapi.DeleteTaskRequest, ...grpc.CallOption) (*tasksapi.DeleteResponse, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	s.store.task = false
	return &tasksapi.DeleteResponse{}, nil
}

func (s *gpuFailureTasks) List(context.Context, *tasksapi.ListTasksRequest, ...grpc.CallOption) (*tasksapi.ListTasksResponse, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	if s.store.taskErr != nil {
		return nil, s.store.taskErr
	}
	response := &tasksapi.ListTasksResponse{}
	if s.store.task {
		response.Tasks = []*tasktypes.Process{{ID: "sandbox", Status: s.store.state}}
	}
	return response, nil
}

func (*gpuFailureTasks) Wait(context.Context, *tasksapi.WaitRequest, ...grpc.CallOption) (*tasksapi.WaitResponse, error) {
	return &tasksapi.WaitResponse{ExitStatus: 137}, nil
}

func (s *gpuFailureTasks) Kill(context.Context, *tasksapi.KillRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	s.store.state = tasktypes.Status_STOPPED
	return &emptypb.Empty{}, nil
}

func newGPUFailureFixture(t *testing.T) (*BackendRuntime, *gpuFailureStore, fastletapi.SandboxIdentity, string) {
	t.Helper()
	root := t.TempDir()
	manager, err := gpu.New(root, []string{testGPUUUID}, 1, "pod-a", "k8s.io", gpu.DefaultContainerdSocket)
	require.NoError(t, err)
	identity := fastletapi.SandboxIdentity{SandboxUID: "sandbox", Name: "test", Namespace: "ns", FastletPodUID: "pod-a", RuntimeInstanceID: "instance", InstanceGeneration: 1, AssignmentAttempt: 1, RouteGeneration: 1}
	allocation, err := manager.Acquire(identity)
	require.NoError(t, err)
	driver := newTestContainerdRuntime()
	driver.gpuManager, driver.fastletPodUID = manager, "pod-a"
	driver.ownerAnchorRoot = t.TempDir()
	driver.gpuCgroupRoot = emptyGPUCgroup(t)
	driver.config.Namespace, driver.config.Snapshotter = "k8s.io", "overlayfs"
	driver.probe = func(context.Context) CapabilityReport {
		return CapabilityReport{Runtime: apiv1alpha2.RuntimeContainer, State: runtimecatalog.CapabilityReady}
	}
	config := fastletapi.RuntimeSandboxConfig{Identity: identity, Desired: fastletapi.SandboxDesiredSpec{Image: "test/cuda"}}
	store := &gpuFailureStore{present: true, task: true, state: tasktypes.Status_RUNNING, container: containers.Container{
		ID: "sandbox", Image: "test/cuda", Labels: driver.prepareLabels(&config, fastletapi.RuntimeAllocation{GPU: allocation}),
	}}
	driver.client, err = containerd.New("", containerd.WithServices(
		containerd.WithContainerStore(store), containerd.WithTaskClient(&gpuFailureTasks{store: store}),
		containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": &missingGPUSnapshotter{}}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { closeTestGPURuntime(t, driver) })
	return driver, store, identity, root
}

func TestGPUUnexpectedExitReclaimsWithoutDeleteAndRetainsFailure(t *testing.T) {
	driver, store, identity, _ := newGPUFailureFixture(t)
	backend := runtimecontract.Backend{
		Runtime: driver,
		Capabilities: runtimecontract.Capabilities{
			ResourceAdmission: driver,
			TerminalFailure:   driver,
		},
	}
	manager, err := fastletsandbox.NewSandboxManagerWithBackend(backend, driver.probe, fastletsandbox.SandboxManagerConfig{
		Capacity: 1, FastletPodUID: "pod-a", RuntimeName: apiv1alpha2.RuntimeContainer, RecoverOnStart: true,
	})
	require.NoError(t, err)
	require.NoError(t, manager.Recover(context.Background()))
	live, err := driver.InspectSandbox(context.Background(), identity)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationRunningVerified, live.Observation.State, "a live Sandbox retains its GPU while running")
	store.mu.Lock()
	store.state = tasktypes.Status_STOPPED
	store.mu.Unlock()
	statuses := manager.GetSandboxStatuses(context.Background())
	require.Len(t, statuses, 1)
	require.Equal(t, fastletapi.RuntimeStateFailed, statuses[0].Runtime.State)
	require.Eventually(t, func() bool {
		admission, _, _ := manager.State()
		return admission.Used == 0 && driver.gpuManager.Available()
	}, 2*time.Second, time.Millisecond)
	inspected, err := driver.InspectSandbox(context.Background(), identity)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationTerminalFailed, inspected.Observation.State)
	require.Equal(t, identity, inspected.Config.Identity)
	_, err = driver.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{Identity: identity}})
	require.ErrorContains(t, err, "failed GPU runtime")
	metadata, _, err := driver.inspectSandboxByID(context.Background(), identity.SandboxUID)
	require.NoError(t, err)
	require.Equal(t, gpuFailedPhase, metadata.Phase)
	_, err = driver.recoverGPUInventory([]*SandboxMetadata{metadata})
	require.NoError(t, err)
	require.True(t, driver.gpuManager.Available(), "terminal metadata must not re-reserve the released device")
	require.NoError(t, driver.DeleteSandbox(context.Background(), identity))
	_, err = driver.InspectSandbox(context.Background(), identity)
	require.ErrorIs(t, err, ErrSandboxNotFound)
}

func TestGPUTerminalFailureIsFencedAndResumesAfterRestart(t *testing.T) {
	driver, store, identity, root := newGPUFailureFixture(t)
	store.state = tasktypes.Status_STOPPED
	stale := identity
	stale.RuntimeInstanceID = "other-instance"
	require.Error(t, driver.RecordTerminalFailure(context.Background(), stale, "exited"))
	store.updateErr = errors.New("metadata write failed")
	require.ErrorContains(t, driver.RecordTerminalFailure(context.Background(), identity, "exited"), "metadata write failed")
	require.False(t, driver.gpuManager.Available())
	store.updateErr = nil
	require.NoError(t, driver.RecordTerminalFailure(context.Background(), identity, "exited"))
	require.Error(t, driver.CleanupTerminalFailure(context.Background(), stale))
	require.False(t, driver.gpuManager.Available())
	require.NoError(t, driver.gpuManager.Close())
	var err error
	driver.gpuManager, err = gpu.New(root, []string{testGPUUUID}, 1, "pod-a", "k8s.io", gpu.DefaultContainerdSocket)
	require.NoError(t, err)
	var retired bool
	_, err = driver.Recover(t.Context(), func(_ context.Context, item *runtimecontract.Sandbox) error {
		require.Equal(t, identity, item.Config.Identity)
		require.False(t, driver.gpuManager.Available())
		retired = true
		return nil
	})
	require.NoError(t, err)
	require.True(t, retired)
	require.True(t, driver.gpuManager.Available())
	failed, err := driver.InspectSandbox(context.Background(), identity)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationTerminalFailed, failed.Observation.State)
	require.Equal(t, identity, failed.Config.Identity)
	require.Equal(t, "exited", failed.Observation.Message)
}

func TestGPUUnknownTaskStateDoesNotAuthorizeFailureCleanup(t *testing.T) {
	driver, store, identity, _ := newGPUFailureFixture(t)
	store.taskErr = status.Error(codes.Unavailable, "task service offline")
	_, err := driver.InspectSandbox(context.Background(), identity)
	require.Error(t, err)
	require.False(t, driver.SupportsLiveTerminalFailure())
	require.False(t, (&BackendRuntime{}).SupportsLiveTerminalFailure())
	require.Error(t, driver.RecordTerminalFailure(context.Background(), identity, "exited"))
	require.False(t, driver.gpuManager.Available())
}

func TestGPUStartupRecoveryRetiresOwnerBeforeReturningDevice(t *testing.T) {
	driver, store, identity, _ := newGPUFailureFixture(t)
	store.state = tasktypes.Status_STOPPED
	ctx := t.Context()
	retireErr := errors.New("owner retirement unavailable")
	_, err := driver.Recover(ctx, func(context.Context, *runtimecontract.Sandbox) error {
		return retireErr
	})
	require.ErrorIs(t, err, retireErr)
	require.False(t, driver.gpuManager.Available())
	failed, err := driver.InspectSandbox(ctx, identity)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationTerminalFailed, failed.Observation.State)

	_, err = driver.Recover(ctx, func(context.Context, *runtimecontract.Sandbox) error { return nil })
	require.NoError(t, err)
	replacement := identity
	replacement.RuntimeInstanceID, replacement.InstanceGeneration = "replacement", 2
	_, err = driver.gpuManager.Acquire(replacement)
	require.NoError(t, err)
	require.ErrorContains(t, driver.CleanupTerminalFailure(ctx, identity), "another runtime instance")
	require.False(t, driver.gpuManager.Available())
}

func TestGPURecoveryReclaimsCreatedTask(t *testing.T) {
	driver, store, identity, _ := newGPUFailureFixture(t)
	store.state = tasktypes.Status_CREATED
	ctx := t.Context()
	input := &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{Identity: identity}}
	_, err := driver.EnsureSandbox(ctx, input)
	require.ErrorContains(t, err, "never started")

	managed, err := driver.ListSandboxes(ctx)
	require.NoError(t, err)
	require.Len(t, managed, 1)
	require.Equal(t, runtimecontract.ObservationStarting, managed[0].Observation.State)
	_, err = driver.Recover(ctx, nil)
	require.NoError(t, err)
	failed, err := driver.InspectSandbox(ctx, identity)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationTerminalFailed, failed.Observation.State)
	require.Contains(t, failed.Observation.Message, "before the GPU task started")
	require.False(t, store.task)
	require.True(t, driver.gpuManager.Available())
	_, err = driver.EnsureSandbox(ctx, input)
	require.ErrorContains(t, err, "failed GPU runtime")
}

func TestGPUDeletePreservesTerminalRecordAfterLeaseRelease(t *testing.T) {
	driver, store, identity, _ := newGPUFailureFixture(t)
	store.state = tasktypes.Status_STOPPED
	ctx := t.Context()
	require.NoError(t, driver.RecordTerminalFailure(ctx, identity, "exited"))
	require.NoError(t, driver.CleanupTerminalFailure(ctx, identity))
	require.True(t, driver.gpuManager.Available())

	other := identity
	other.RuntimeInstanceID = "replacement"
	require.ErrorIs(t, driver.DeleteSandbox(ctx, other), ErrIdentityMismatch)
	otherDriver := newTestContainerdRuntime()
	otherDriver.client, otherDriver.config, otherDriver.fastletPodUID = driver.client, driver.config, "pod-b"
	otherDriver.ownerAnchorRoot = t.TempDir()
	other.FastletPodUID = otherDriver.fastletPodUID
	_, err := otherDriver.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{Identity: other}})
	require.ErrorContains(t, err, "cannot replace another Fastlet")
	require.ErrorIs(t, otherDriver.DeleteSandbox(ctx, other), ErrIdentityMismatch)
	failed, err := driver.InspectSandbox(ctx, identity)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ObservationTerminalFailed, failed.Observation.State)
	require.NoError(t, driver.DeleteSandbox(ctx, identity))
	_, err = driver.InspectSandbox(ctx, identity)
	require.ErrorIs(t, err, ErrSandboxNotFound)
}

func TestGPUReclaimsEarlierLocalLeaseOnlyAfterRuntimeIsAbsent(t *testing.T) {
	for _, path := range []string{"create", "retry cleanup"} {
		t.Run(path, func(t *testing.T) {
			driver, store, previous, _ := newGPUFailureFixture(t)
			ctx := t.Context()
			owner := previous
			owner.AssignmentAttempt++
			owner.RuntimeInstanceID = "replacement"
			reclaim := driver.reclaimStaleGPULease
			if path == "retry cleanup" {
				reclaim = driver.DeleteSandbox
			}

			require.ErrorContains(t, reclaim(ctx, owner), "still owned by container")
			require.True(t, store.present)
			store.present = false
			require.ErrorContains(t, reclaim(ctx, owner), "orphan task")
			require.False(t, driver.gpuManager.Available())

			store.task = false
			sameAttempt := previous
			sameAttempt.RuntimeInstanceID = "conflicting-instance"
			require.ErrorContains(t, reclaim(ctx, sameAttempt), "different runtime instance")
			require.False(t, driver.gpuManager.Available())
			require.NoError(t, reclaim(ctx, owner))
			_, err := driver.gpuManager.Acquire(owner)
			require.NoError(t, err)
			require.ErrorContains(t, reclaim(ctx, previous), "different runtime instance")
			require.False(t, driver.gpuManager.Available())
		})
	}
}

type failingDestroyNetDriver struct {
	noopNetDriver
	failDestroy atomic.Bool
}

func (d *failingDestroyNetDriver) Destroy(ctx context.Context, slot *fastletnetwork.Slot) error {
	if d.failDestroy.Load() {
		return errors.New("transient netns teardown error")
	}
	return d.noopNetDriver.Destroy(ctx, slot)
}

func TestGPUTerminalCleanupRetriesDestroyingNetworkSlot(t *testing.T) {
	driver, store, identity, _ := newGPUFailureFixture(t)
	ctx := t.Context()

	netDriver := &failingDestroyNetDriver{}
	netDriver.failDestroy.Store(true)
	cfg := fastletnetwork.DefaultConfig(1, "pod-a")
	cfg.PrivateCIDR = "172.30.2.0/24"
	cfg.StateRoot = t.TempDir()
	cfg.NetNSRoot = filepath.Join(cfg.StateRoot, "netns")
	cfg.HostNetNSRoot = filepath.Join(cfg.StateRoot, "host-netns")
	netMgr, err := fastletnetwork.NewManager(cfg, netDriver, fastletnetwork.NewFileStateStore(cfg.StateRoot))
	require.NoError(t, err)
	require.NoError(t, netMgr.Initialize(ctx))
	t.Cleanup(func() { require.NoError(t, netMgr.Stop(context.Background())) })
	driver.networkManager = netMgr

	slot, err := netMgr.Acquire(ctx, driver.ownerFromIdentity(identity))
	require.NoError(t, err)
	require.NoError(t, driver.anchorStore().save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: identity, Allocation: allocationFromSlot(slot),
	}))

	store.state = tasktypes.Status_STOPPED
	require.NoError(t, driver.RecordTerminalFailure(ctx, identity, "exited"))

	// First cleanup transitions the slot to Destroying and fails on Destroy.
	require.ErrorContains(t, driver.CleanupTerminalFailure(ctx, identity), "transient netns teardown error")
	destroying, exists := netMgr.LookupForCleanup(identity.SandboxUID)
	require.True(t, exists)
	require.Equal(t, fastletnetwork.SlotPhaseDestroying, destroying.Phase)
	anchor, err := driver.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor, "anchor must remain while the Destroying slot is still unreleased")

	// Retry while Destroy still fails must continue attempting release rather than skipping the Destroying slot.
	require.ErrorContains(t, driver.CleanupTerminalFailure(ctx, identity), "transient netns teardown error")
	anchor, err = driver.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, anchor)

	// Once Destroy recovers, retry destroys the slot, removes the anchor, and replenishes capacity.
	netDriver.failDestroy.Store(false)
	require.NoError(t, driver.CleanupTerminalFailure(ctx, identity))
	_, exists = netMgr.LookupForCleanup(identity.SandboxUID)
	require.False(t, exists)
	anchor, err = driver.anchorStore().load(identity.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor)

	netMgr.Quiesce()
	nextOwner := driver.ownerFromIdentity(fastletapi.SandboxIdentity{
		SandboxUID: "next-sandbox", Name: "next", Namespace: "ns", FastletPodUID: "pod-a",
		RuntimeInstanceID: "next-instance", InstanceGeneration: 1, AssignmentAttempt: 1, RouteGeneration: 1,
	})
	replenished, err := netMgr.Acquire(ctx, nextOwner)
	require.NoError(t, err)
	require.NotEqual(t, slot.ID, replenished.ID)
}

package containerd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	tasksapi "github.com/containerd/containerd/api/services/tasks/v1"
	tasktypes "github.com/containerd/containerd/api/types/task"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/containerd/v2/core/content"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/snapshots"
	"github.com/containerd/containerd/v2/pkg/cio"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/containerd/v2/pkg/oci"
	"github.com/containerd/errdefs"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	cdilib "tags.cncf.io/container-device-interface/pkg/cdi"

	"fast-sandbox/internal/fastlet/gpu"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const testGPUUUID = "GPU-00000000-0000-0000-0000-000000000001"
const otherGPUUUID = "GPU-00000000-0000-0000-0000-000000000002"

func emptyGPUCgroup(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	for _, name := range []string{"cgroup.controllers", "cgroup.procs"} {
		require.NoError(t, os.WriteFile(filepath.Join(root, name), nil, 0600))
	}
	return root
}

func TestGPUInjectionUsesOnlyReservedCDIDevice(t *testing.T) {
	directory := t.TempDir()
	document := map[string]any{"cdiVersion": "0.7.0", "kind": "nvidia.com/gpu", "devices": []any{
		map[string]any{"name": testGPUUUID, "containerEdits": map[string]any{"env": []string{"ASSIGNED_GPU=one"}, "deviceNodes": []any{map[string]any{"path": "/dev/test-gpu", "hostPath": "/dev/null"}}}},
		map[string]any{"name": "not-assigned", "containerEdits": map[string]any{"env": []string{"UNASSIGNED_GPU=visible"}}},
	}}
	raw, err := json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(directory, "nvidia.json"), raw, 0600))
	require.NoError(t, cdilib.Configure(cdilib.WithSpecDirs(directory), cdilib.WithAutoRefresh(false)))
	t.Cleanup(func() {
		require.NoError(t, cdilib.Configure(cdilib.WithSpecDirs(cdilib.DefaultSpecDirs...), cdilib.WithAutoRefresh(true)))
	})
	manager, err := gpu.New(t.TempDir(), []string{testGPUUUID}, 1, "pod-a", "k8s.io", gpu.DefaultContainerdSocket)
	require.NoError(t, err)
	defer manager.Close()
	driver := newTestContainerdRuntime()
	driver.fastletPodUID = "pod-a"
	require.NoError(t, driver.setGPUManager(manager))
	identity := fastletapi.SandboxIdentity{SandboxUID: "sandbox-a", FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-a", InstanceGeneration: 1, AssignmentAttempt: 1}
	input := &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{Identity: identity}}
	allocation, err := manager.Acquire(identity)
	require.NoError(t, err)
	require.NoError(t, driver.validateGPUAllocation(input, fastletapi.RuntimeAllocation{GPU: allocation}))
	spec := &oci.Spec{Process: &specs.Process{Env: []string{"USER_CONFIG=kept"}}}
	require.NoError(t, gpuSpecOpt(allocation)(context.Background(), nil, nil, spec))
	require.Contains(t, spec.Process.Env, "ASSIGNED_GPU=one")
	require.Contains(t, spec.Process.Env, "USER_CONFIG=kept")
	require.NotContains(t, spec.Process.Env, "UNASSIGNED_GPU=visible")
	require.Len(t, spec.Linux.Devices, 1)
	require.Equal(t, "/dev/test-gpu", spec.Linux.Devices[0].Path)
	require.Error(t, driver.validateGPUAllocation(input, fastletapi.RuntimeAllocation{GPU: &fastletapi.GPUAllocation{Devices: []string{"nvidia.com/gpu=all"}}}))
	require.Error(t, driver.validateGPUAllocation(input, fastletapi.RuntimeAllocation{}))
	input.Sandbox.Identity.RuntimeInstanceID = "replacement"
	require.Error(t, driver.validateGPUAllocation(input, fastletapi.RuntimeAllocation{GPU: allocation}))
}

func TestGPURecoveryDoesNotGuessMissingDeviceAssignments(t *testing.T) {
	manager, err := gpu.New(t.TempDir(), []string{testGPUUUID}, 1, "pod-a", "k8s.io", gpu.DefaultContainerdSocket)
	require.NoError(t, err)
	defer manager.Close()
	driver := newTestContainerdRuntime()
	driver.gpuManager = manager
	driver.fastletPodUID = "pod-a"
	identity := fastletapi.SandboxIdentity{SandboxUID: "a", FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-a", InstanceGeneration: 1, AssignmentAttempt: 1}
	metadata := &SandboxMetadata{Config: fastletapi.RuntimeSandboxConfig{Identity: identity}}
	require.Error(t, driver.recoverGPUs(context.Background(), []*SandboxMetadata{metadata}))
	metadata.Allocation.GPU = &fastletapi.GPUAllocation{Devices: []string{"nvidia.com/gpu=" + testGPUUUID}}
	require.NoError(t, driver.recoverGPUs(context.Background(), []*SandboxMetadata{metadata}))
	require.False(t, manager.Available())
	metadata.Config.Identity.RuntimeInstanceID = "other"
	require.Error(t, driver.recoverGPUs(context.Background(), []*SandboxMetadata{metadata}))
	require.False(t, manager.Available())
}

func TestGPURecoveryDoesNotCheckAnOldOwnerAgainstADifferentDaemon(t *testing.T) {
	driver := newTestContainerdRuntime()
	require.ErrorContains(t, driver.verifyGPUOwnerAbsent(context.Background(), gpu.Lease{Endpoint: "/other/containerd.sock"}), "different containerd endpoint")
}

func closeTestGPURuntime(t *testing.T, driver *BackendRuntime) {
	t.Helper()
	if driver.client != nil {
		require.NoError(t, driver.client.Close())
	}
	if driver.gpuManager != nil {
		require.NoError(t, driver.gpuManager.Close())
	}
}

func TestGPUFailedCreateReleasesLeaseForNextAttempt(t *testing.T) {
	driver := newTestContainerdRuntime()
	driver.fastletPodUID = "pod-a"
	driver.ownerAnchorRoot = t.TempDir()
	driver.gpuCgroupRoot = emptyGPUCgroup(t)
	var err error
	driver.gpuManager, err = gpu.New(t.TempDir(), []string{testGPUUUID}, 1, driver.fastletPodUID, driver.containerdNamespace(), driver.gpuRuntimeEndpoint())
	require.NoError(t, err)
	t.Cleanup(func() { closeTestGPURuntime(t, driver) })
	tasks := &orphanGPUTaskClient{}
	ctx, cancel := context.WithCancel(t.Context())
	store := &missingGPUContainerStore{onGet: cancel}
	driver.client, err = containerd.New("", containerd.WithServices(
		containerd.WithContainerStore(store), containerd.WithTaskClient(tasks),
	))
	require.NoError(t, err)
	cfg := fastletnetwork.DefaultConfig(1, driver.fastletPodUID)
	driver.networkManager, err = fastletnetwork.NewManager(cfg, fastletnetwork.NewLinuxNetNSDriver(fastletnetwork.LinuxDriverConfig{}), fastletnetwork.NewFileStateStore(t.TempDir()))
	require.NoError(t, err)

	identity := fastletapi.SandboxIdentity{SandboxUID: "sandbox-a", FastletPodUID: driver.fastletPodUID, RuntimeInstanceID: "runtime-a", InstanceGeneration: 1, AssignmentAttempt: 1}
	input := &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{Identity: identity}}
	_, err = driver.EnsureSandbox(ctx, input)
	require.ErrorIs(t, err, fastletnetwork.ErrNoCleanSlot)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.True(t, driver.gpuManager.Available(), "GPU lease must be released even when create fails under a canceled ctx")
	store.onGet = nil

	input.Sandbox.Identity.AssignmentAttempt++
	input.Sandbox.Identity.RuntimeInstanceID = "runtime-b"
	_, err = driver.EnsureSandbox(t.Context(), input)
	require.ErrorIs(t, err, fastletnetwork.ErrNoCleanSlot, "the new attempt must get past GPU admission")
	require.True(t, driver.gpuManager.Available())

	tasks.tasks = []*tasktypes.Process{{ID: identity.SandboxUID}}
	_, err = driver.EnsureSandbox(t.Context(), input)
	require.ErrorContains(t, err, "orphan task")
	require.False(t, driver.gpuManager.Available())
}

func TestGPUCleanupRetainsLeaseUntilOrphanTaskIsAbsent(t *testing.T) {
	for _, path := range []string{"delete", "same-pod recovery", "replacement-pod recovery"} {
		t.Run(path, func(t *testing.T) {
			const sandboxID = "sandbox-a"
			ctx := context.Background()
			driver := newTestContainerdRuntime()
			driver.fastletPodUID = "pod-a"
			driver.ownerAnchorRoot = t.TempDir()
			driver.gpuCgroupRoot = emptyGPUCgroup(t)
			driver.podCgroup = &podcgroup.Layout{Version: podcgroup.VersionV2, PodPath: "/kubepods/podb"}
			leaseNamespace := driver.containerdNamespace()
			root := t.TempDir()
			manager, err := gpu.New(root, []string{testGPUUUID}, 1, driver.fastletPodUID, leaseNamespace, driver.gpuRuntimeEndpoint())
			require.NoError(t, err)
			identity := fastletapi.SandboxIdentity{SandboxUID: sandboxID, FastletPodUID: driver.fastletPodUID, RuntimeInstanceID: "runtime-a", InstanceGeneration: 1, AssignmentAttempt: 1}
			_, err = manager.Acquire(identity)
			require.NoError(t, err)
			if path != "delete" {
				require.NoError(t, manager.Close())
				if path == "replacement-pod recovery" {
					driver.fastletPodUID = "pod-b"
					driver.config.Namespace = "new-namespace"
					driver.podCgroup.PodPath = "/kubepods/podpod-b"
				}
				manager, err = gpu.New(root, []string{testGPUUUID}, 1, driver.fastletPodUID, driver.containerdNamespace(), driver.gpuRuntimeEndpoint())
				require.NoError(t, err)
			}
			driver.gpuManager = manager

			tasks := &orphanGPUTaskClient{tasks: []*tasktypes.Process{{ID: sandboxID, Status: tasktypes.Status_RUNNING}}}
			driver.client, err = containerd.New("", containerd.WithDefaultRuntime("io.containerd.runc.v2"), containerd.WithServices(
				containerd.WithContainerStore(&missingGPUContainerStore{}),
				containerd.WithTaskClient(tasks),
				containerd.WithSnapshotters(map[string]snapshots.Snapshotter{driver.snapshotter(): &missingGPUSnapshotter{}}),
			))
			require.NoError(t, err)
			t.Cleanup(func() { closeTestGPURuntime(t, driver) })

			cleanup := func() error { return driver.recoverGPUs(ctx, nil) }
			if path == "delete" {
				cleanup = func() error { return driver.DeleteSandbox(ctx, identity) }
			}

			require.ErrorContains(t, cleanup(), "orphan task")
			require.Equal(t, leaseNamespace, tasks.namespace)
			require.False(t, manager.Available())

			tasks.err = status.Error(codes.Unavailable, "task service unavailable")
			require.ErrorContains(t, cleanup(), "task service unavailable")
			require.False(t, manager.Available())

			tasks.err = nil
			tasks.tasks = []*tasktypes.Process{{ID: "unrelated-task"}}
			oldLayout := podcgroup.Layout{Version: podcgroup.VersionV2, PodPath: "/kubepods/podpod-a"}
			path, err := oldLayout.SandboxPath(sandboxID)
			require.NoError(t, err)
			oldCgroup := filepath.Join(driver.gpuCgroupRoot, path)
			require.NoError(t, os.MkdirAll(oldCgroup, 0700))
			require.ErrorContains(t, cleanup(), "cgroup.events")
			require.False(t, manager.Available())
			events := filepath.Join(oldCgroup, "cgroup.events")
			require.NoError(t, os.WriteFile(events, []byte("populated 1\n"), 0600))
			require.ErrorContains(t, cleanup(), "populated")
			require.False(t, manager.Available())
			require.NoError(t, os.WriteFile(events, []byte("populated 0\n"), 0600))
			require.NoError(t, cleanup())
			require.True(t, manager.Available())
			require.NoError(t, cleanup())
		})
	}
}

func TestGPUReclaimsDisjointForeignLeaseAfterOwnerExits(t *testing.T) {
	driver := newTestContainerdRuntime()
	driver.fastletPodUID = "pod-b"
	driver.ownerAnchorRoot = t.TempDir()
	driver.gpuCgroupRoot = emptyGPUCgroup(t)
	journal := t.TempDir()
	old, err := gpu.New(journal, []string{testGPUUUID}, 1, "pod-a", driver.containerdNamespace(), driver.gpuRuntimeEndpoint())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, old.Close()) })
	identity := fastletapi.SandboxIdentity{SandboxUID: "sandbox-a", FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-a", InstanceGeneration: 1, AssignmentAttempt: 1}
	_, err = old.Acquire(identity)
	require.NoError(t, err)
	driver.gpuManager, err = gpu.New(journal, []string{otherGPUUUID}, 1, "pod-b", driver.containerdNamespace(), driver.gpuRuntimeEndpoint())
	require.NoError(t, err)
	driver.client, err = containerd.New("", containerd.WithDefaultRuntime("io.containerd.runc.v2"), containerd.WithServices(
		containerd.WithContainerStore(&missingGPUContainerStore{}), containerd.WithTaskClient(&orphanGPUTaskClient{}),
		containerd.WithSnapshotters(map[string]snapshots.Snapshotter{driver.snapshotter(): &missingGPUSnapshotter{}}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { closeTestGPURuntime(t, driver) })

	replacement := identity
	replacement.FastletPodUID, replacement.RuntimeInstanceID, replacement.InstanceGeneration, replacement.RouteGeneration = "pod-b", "runtime-b", 2, 1
	require.NoError(t, driver.anchorStore().save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseCreating, Identity: replacement,
	}))
	require.ErrorContains(t, driver.DeleteSandbox(t.Context(), replacement), "active Fastlet owner")
	require.ErrorContains(t, driver.reclaimStaleGPULease(t.Context(), replacement), "active Fastlet owner")
	require.NoError(t, old.Close())
	require.NoError(t, driver.DeleteSandbox(t.Context(), replacement))
	anchor, err := driver.anchorStore().load(replacement.SandboxUID)
	require.NoError(t, err)
	require.Nil(t, anchor)
	allocation, err := driver.gpuManager.Acquire(replacement)
	require.NoError(t, err)
	require.Equal(t, []string{gpu.ResourceName + "=" + otherGPUUUID}, allocation.Devices)
}

func TestGPURecoveryReclaimsLeaseSplitAcrossReplacementFastlets(t *testing.T) {
	ids := []string{testGPUUUID, otherGPUUUID}
	journal := t.TempDir()
	old, err := gpu.New(journal, ids, 2, "old-pod", "k8s.io", gpu.DefaultContainerdSocket)
	require.NoError(t, err)
	identity := fastletapi.SandboxIdentity{SandboxUID: "old-sandbox", FastletPodUID: "old-pod", RuntimeInstanceID: "old-instance", InstanceGeneration: 1, AssignmentAttempt: 1}
	_, err = old.Acquire(identity)
	require.NoError(t, err)
	require.NoError(t, old.Close())

	tasks := &orphanGPUTaskClient{tasks: []*tasktypes.Process{{ID: identity.SandboxUID}}}
	var replacements []*BackendRuntime
	for i, id := range ids {
		driver := newTestContainerdRuntime()
		driver.config.Namespace = "k8s.io"
		driver.fastletPodUID = fmt.Sprintf("replacement-%d", i)
		driver.ownerAnchorRoot = t.TempDir()
		driver.gpuCgroupRoot = emptyGPUCgroup(t)
		driver.gpuManager, err = gpu.New(journal, []string{id}, 1, driver.fastletPodUID, driver.containerdNamespace(), driver.gpuRuntimeEndpoint())
		require.NoError(t, err)
		driver.client, err = containerd.New("", containerd.WithDefaultRuntime("io.containerd.runc.v2"), containerd.WithServices(
			containerd.WithContainerStore(&missingGPUContainerStore{}), containerd.WithTaskClient(tasks),
		))
		require.NoError(t, err)
		t.Cleanup(func() { closeTestGPURuntime(t, driver) })
		replacements = append(replacements, driver)
	}
	for _, driver := range replacements {
		require.Error(t, driver.recoverGPUs(t.Context(), nil))
		require.False(t, driver.gpuManager.Available())
	}
	tasks.tasks = nil
	for i, driver := range replacements {
		require.NoError(t, driver.recoverGPUs(t.Context(), nil))
		owner := fastletapi.SandboxIdentity{SandboxUID: driver.fastletPodUID, FastletPodUID: driver.fastletPodUID, RuntimeInstanceID: "new-instance", InstanceGeneration: 1, AssignmentAttempt: 1}
		allocation, err := driver.gpuManager.Acquire(owner)
		require.NoError(t, err)
		require.Equal(t, []string{gpu.ResourceName + "=" + ids[i]}, allocation.Devices)
	}
}

type missingGPUContainerStore struct {
	containers.Store
	onGet func()
}

func (s *missingGPUContainerStore) Get(context.Context, string) (containers.Container, error) {
	if s.onGet != nil {
		s.onGet()
	}
	return containers.Container{}, errdefs.ErrNotFound
}

type missingGPUSnapshotter struct{ snapshots.Snapshotter }

func (*missingGPUSnapshotter) Remove(context.Context, string) error { return errdefs.ErrNotFound }

func (*missingGPUSnapshotter) Stat(context.Context, string) (snapshots.Info, error) {
	return snapshots.Info{}, errdefs.ErrNotFound
}

type orphanGPUTaskClient struct {
	tasksapi.TasksClient
	tasks     []*tasktypes.Process
	err       error
	namespace string
}

func (*orphanGPUTaskClient) Get(context.Context, *tasksapi.GetRequest, ...grpc.CallOption) (*tasksapi.GetResponse, error) {
	return nil, status.Error(codes.NotFound, "container metadata not found")
}

func (c *orphanGPUTaskClient) List(ctx context.Context, _ *tasksapi.ListTasksRequest, _ ...grpc.CallOption) (*tasksapi.ListTasksResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.namespace, _ = namespaces.Namespace(ctx)
	return &tasksapi.ListTasksResponse{Tasks: c.tasks}, c.err
}

func TestGPUCreateTaskCancelRollsBackCleanly(t *testing.T) {
	t.Run("GPU NewTask stays uncanceled, preserves namespace, skips Start, and rolls back task and container", func(t *testing.T) {
		ctx, cancel := context.WithCancel(namespaces.WithNamespace(t.Context(), "k8s.io"))
		defer cancel()

		task := &fakeRollbackTask{pid: 4242}
		container := &fakeRollbackContainer{
			id: "gpu-sandbox-1",
			onNewTask: func(taskCtx context.Context) (containerd.Task, error) {
				cancel()
				// Caller canceled during NewTask, but taskCtx must remain live and retain namespace.
				require.NoError(t, taskCtx.Err())
				ns, ok := namespaces.Namespace(taskCtx)
				require.True(t, ok)
				require.Equal(t, "k8s.io", ns)
				return task, nil
			},
		}
		logCloser := &fakeCloser{}
		driver := newTestContainerdRuntime()

		_, _, _, err := driver.createAndStartContainerTask(
			ctx, klog.Background(), container, cio.NullIO, nil, logCloser, "/tmp/test.log", true,
		)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, task.started, "task.Start must be skipped when caller canceled during NewTask")
		require.True(t, task.deleted, "created task must be deleted during rollback")
		require.NoError(t, task.deleteCtxErr)
		require.Equal(t, "k8s.io", task.deleteNamespace)
		require.True(t, container.deleted, "container must be deleted during rollback")
		require.NoError(t, container.deleteCtxErr)
		require.Equal(t, "k8s.io", container.deleteNamespace)
		require.True(t, logCloser.closed)
	})

	t.Run("already canceled context fails NewTask immediately and still rolls back container", func(t *testing.T) {
		ctx, cancel := context.WithCancel(namespaces.WithNamespace(t.Context(), "k8s.io"))
		cancel()

		container := &fakeRollbackContainer{
			id: "gpu-sandbox-2",
			onNewTask: func(taskCtx context.Context) (containerd.Task, error) {
				return nil, taskCtx.Err()
			},
		}
		logCloser := &fakeCloser{}
		driver := newTestContainerdRuntime()

		_, _, _, err := driver.createAndStartContainerTask(
			ctx, klog.Background(), container, cio.NullIO, nil, logCloser, "/tmp/test.log", true,
		)
		require.ErrorIs(t, err, context.Canceled)
		require.True(t, container.deleted)
		require.NoError(t, container.deleteCtxErr)
		require.Equal(t, "k8s.io", container.deleteNamespace)
		require.True(t, logCloser.closed)
	})

	t.Run("non-GPU NewTask observes caller cancellation and still rolls back container", func(t *testing.T) {
		ctx, cancel := context.WithCancel(namespaces.WithNamespace(t.Context(), "k8s.io"))
		defer cancel()

		container := &fakeRollbackContainer{
			id: "cpu-sandbox-1",
			onNewTask: func(taskCtx context.Context) (containerd.Task, error) {
				cancel()
				return nil, taskCtx.Err()
			},
		}
		logCloser := &fakeCloser{}
		driver := newTestContainerdRuntime()

		_, _, _, err := driver.createAndStartContainerTask(
			ctx, klog.Background(), container, cio.NullIO, nil, logCloser, "/tmp/test.log", false,
		)
		require.ErrorIs(t, err, context.Canceled)
		require.True(t, container.deleted)
		require.NoError(t, container.deleteCtxErr)
		require.Equal(t, "k8s.io", container.deleteNamespace)
		require.True(t, logCloser.closed)
	})

	for _, hasGPU := range []bool{true, false} {
		label := "CPU"
		if hasGPU {
			label = "GPU"
		}
		t.Run(label+" task.Start failure rolls back created task and container with uncanceled namespace ctx", func(t *testing.T) {
			ctx, cancel := context.WithCancel(namespaces.WithNamespace(t.Context(), "k8s.io"))
			defer cancel()

			startErr := fmt.Errorf("simulated start failure")
			task := &fakeRollbackTask{
				pid: 5151,
				onStart: func(context.Context) error {
					cancel()
					return startErr
				},
			}
			container := &fakeRollbackContainer{
				id: "start-fail-" + label,
				onNewTask: func(context.Context) (containerd.Task, error) {
					return task, nil
				},
			}
			logCloser := &fakeCloser{}
			driver := newTestContainerdRuntime()

			_, _, _, err := driver.createAndStartContainerTask(
				ctx, klog.Background(), container, cio.NullIO, nil, logCloser, "/tmp/test.log", hasGPU,
			)
			require.ErrorIs(t, err, startErr)
			require.True(t, task.started)
			require.True(t, task.deleted)
			require.NoError(t, task.deleteCtxErr)
			require.Equal(t, "k8s.io", task.deleteNamespace)
			require.True(t, container.deleted)
			require.NoError(t, container.deleteCtxErr)
			require.Equal(t, "k8s.io", container.deleteNamespace)
			require.True(t, logCloser.closed)
		})
	}
}

func TestGPUNewTaskTimeoutRetainsLeaseUntilCgroupDrains(t *testing.T) {
	cgroupRoot := emptyGPUCgroup(t)
	sandboxCgroup := filepath.Join(cgroupRoot, "k8s.io", "gpu-timeout-sb")
	require.NoError(t, os.MkdirAll(sandboxCgroup, 0o755))
	eventsPath := filepath.Join(sandboxCgroup, "cgroup.events")
	require.NoError(t, os.WriteFile(eventsPath, []byte("populated 1\nfrozen 0\n"), 0o600))

	manager, err := gpu.New(t.TempDir(), []string{testGPUUUID}, 1, "pod-a", "k8s.io", gpu.DefaultContainerdSocket)
	require.NoError(t, err)
	defer manager.Close()

	driver := newTestContainerdRuntime()
	driver.config.Namespace = "k8s.io"
	driver.fastletPodUID = "pod-a"
	driver.ownerAnchorRoot = t.TempDir()
	driver.gpuCgroupRoot = cgroupRoot
	driver.gpuManager = manager
	driver.client, err = containerd.New("", containerd.WithDefaultRuntime("io.containerd.runc.v2"), containerd.WithServices(
		containerd.WithContainerStore(&missingGPUContainerStore{}),
		containerd.WithTaskClient(&orphanGPUTaskClient{}),
		containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": &missingGPUSnapshotter{}}),
	))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, driver.client.Close()) })

	identity := fastletapi.SandboxIdentity{
		SandboxUID: "gpu-timeout-sb", FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-1",
		InstanceGeneration: 1, AssignmentAttempt: 1,
	}
	_, err = manager.Acquire(identity)
	require.NoError(t, err)
	require.False(t, manager.Available())

	// Simulate NewTask hitting its own runtime timeout while a residual process keeps cgroup populated.
	container := &fakeRollbackContainer{
		id: identity.SandboxUID,
		onNewTask: func(context.Context) (containerd.Task, error) {
			return nil, context.DeadlineExceeded
		},
	}
	logCloser := &fakeCloser{}
	ctx := namespaces.WithNamespace(t.Context(), "k8s.io")
	_, _, _, err = driver.createAndStartContainerTask(ctx, klog.Background(), container, cio.NullIO, nil, logCloser, "/tmp/test.log", true)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.True(t, container.deleted)
	require.True(t, logCloser.closed)

	// Cleanup must fail closed and retain the GPU lease while cgroup reports populated 1.
	err = driver.DeleteSandbox(t.Context(), identity)
	require.ErrorContains(t, err, "is populated or its population is unknown")
	require.False(t, manager.Available(), "GPU lease must remain held while residual processes exist")

	// Once the residual process exits (populated 0), retry converges and frees the GPU for reuse.
	require.NoError(t, os.WriteFile(eventsPath, []byte("populated 0\nfrozen 0\n"), 0o600))
	require.NoError(t, driver.DeleteSandbox(t.Context(), identity))
	require.True(t, manager.Available())

	nextIdentity := fastletapi.SandboxIdentity{
		SandboxUID: "gpu-next-sb", FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-2",
		InstanceGeneration: 1, AssignmentAttempt: 1,
	}
	alloc, err := manager.Acquire(nextIdentity)
	require.NoError(t, err)
	require.Equal(t, []string{gpu.ResourceName + "=" + testGPUUUID}, alloc.Devices)
}

func TestGPUSpecOptsIsolationAndSandboxInitOrdering(t *testing.T) {
	dir := t.TempDir()
	doc, err := json.Marshal(map[string]any{"cdiVersion": "0.7.0", "kind": "nvidia.com/gpu", "devices": []any{
		map[string]any{"name": testGPUUUID, "containerEdits": map[string]any{
			"env":            []string{"ASSIGNED_GPU=one"},
			"additionalGids": []uint32{44, 107},
			"deviceNodes":    []any{map[string]any{"path": "/dev/test-gpu", "hostPath": "/dev/null"}},
		}},
	}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "nvidia.json"), doc, 0600))
	require.NoError(t, cdilib.Configure(cdilib.WithSpecDirs(dir), cdilib.WithAutoRefresh(false)))
	t.Cleanup(func() {
		require.NoError(t, cdilib.Configure(cdilib.WithSpecDirs(cdilib.DefaultSpecDirs...), cdilib.WithAutoRefresh(true)))
	})

	imgCfg, err := json.Marshal(ocispec.Image{Config: ocispec.ImageConfig{
		Entrypoint: []string{"/bin/true"},
		Env:        []string{"NVIDIA_VISIBLE_DEVICES=all", "NVIDIA_DRIVER_CAPABILITIES=compute,utility", "IMG_KEEP=yes"},
	}})
	require.NoError(t, err)
	driver := newTestContainerdRuntime()
	cfg := &fastletapi.RuntimeSandboxConfig{Desired: fastletapi.SandboxDesiredSpec{Env: map[string]string{"NVIDIA_VISIBLE_DEVICES": "all", "USER_ENV": "ok"}}}
	opts, _, err := driver.prepareSpecOpts(t.Context(), cfg, fastletapi.RuntimeAllocation{}, &fakeContainerdImage{config: imgCfg})
	require.NoError(t, err)
	applied := &oci.Spec{Linux: &specs.Linux{}, Root: &specs.Root{Path: t.TempDir()}}
	container := &containers.Container{}
	for _, opt := range opts {
		require.NoError(t, opt(t.Context(), nil, container, applied))
	}
	require.Contains(t, applied.Process.Env, "IMG_KEEP=yes")
	require.Contains(t, applied.Process.Env, "USER_ENV=ok")
	require.Contains(t, applied.Process.Env, "NVIDIA_VISIBLE_DEVICES=void")
	require.NotContains(t, applied.Process.Env, "NVIDIA_VISIBLE_DEVICES=all")
	require.NotContains(t, applied.Process.Env, "NVIDIA_DRIVER_CAPABILITIES=compute,utility")

	spec := &oci.Spec{Process: &specs.Process{
		Args: []string{"/usr/bin/python", "app.py"},
		Env:  []string{"NVIDIA_VISIBLE_DEVICES=all", "USER_CONFIG=kept", "NVIDIA_DRIVER_CAPABILITIES=all", "NVIDIA_VISIBLE_DEVICES=0"},
		User: specs.User{UID: 1000, GID: 1001, AdditionalGids: []uint32{20}},
	}}
	for _, opt := range []oci.SpecOpts{
		withNVIDIAEnvBaseline(),
		gpuSpecOpt(&fastletapi.GPUAllocation{Devices: []string{gpu.ResourceName + "=" + testGPUUUID}}),
		withSandboxInit(),
	} {
		require.NoError(t, opt(t.Context(), nil, nil, spec))
	}
	require.Equal(t, uint32(1000), *spec.Linux.Devices[0].UID)
	require.Equal(t, uint32(1001), *spec.Linux.Devices[0].GID)
	require.Equal(t, []string{"/.fast/bin/sandbox-init", "--config", "/.fast/run/infra.json", "--user-uid", "1000", "--user-gid", "1001", "--user-additional-gids", "20,44,107", "--", "/usr/bin/python", "app.py"}, spec.Process.Args)
	require.Zero(t, spec.Process.User.UID)
	require.Zero(t, spec.Process.User.GID)
	require.Equal(t, []string{"USER_CONFIG=kept", "NVIDIA_VISIBLE_DEVICES=void", "ASSIGNED_GPU=one"}, spec.Process.Env)
}

func newForeignGPUTestPair(t *testing.T, store containers.Store, extra ...containerd.ServicesOpt) (*BackendRuntime, *gpu.Manager, fastletapi.SandboxIdentity) {
	t.Helper()
	journal := t.TempDir()
	driverB := newTestContainerdRuntime()
	driverB.fastletPodUID, driverB.ownerAnchorRoot, driverB.gpuCgroupRoot = "pod-b", t.TempDir(), emptyGPUCgroup(t)
	mgrA, err := gpu.New(journal, []string{testGPUUUID}, 1, "pod-a", driverB.containerdNamespace(), driverB.gpuRuntimeEndpoint())
	require.NoError(t, err)
	driverB.gpuManager, err = gpu.New(journal, []string{otherGPUUUID}, 1, "pod-b", driverB.containerdNamespace(), driverB.gpuRuntimeEndpoint())
	require.NoError(t, err)
	opts := append([]containerd.ServicesOpt{
		containerd.WithContainerStore(store), containerd.WithTaskClient(&orphanGPUTaskClient{}),
		containerd.WithSnapshotters(map[string]snapshots.Snapshotter{driverB.snapshotter(): &missingGPUSnapshotter{}}),
	}, extra...)
	driverB.client, err = containerd.New("", containerd.WithDefaultRuntime("io.containerd.runc.v2"), containerd.WithServices(opts...))
	require.NoError(t, err)
	t.Cleanup(func() { closeTestGPURuntime(t, driverB) })
	id := fastletapi.SandboxIdentity{
		SandboxUID: "sandbox-a", Namespace: "default", Name: "sb-a",
		FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-2", InstanceGeneration: 2, AssignmentAttempt: 1, RouteGeneration: 1,
	}
	return driverB, mgrA, id
}

func TestGPUForeignLeaseGenerationFencingAndRecovery(t *testing.T) {
	t.Run("stale delete ignores newer foreign lease and rejects reclaim or same-gen", func(t *testing.T) {
		store := &singleGPUContainerStore{}
		driverB, mgrA, newer := newForeignGPUTestPair(t, store)
		t.Cleanup(func() { require.NoError(t, mgrA.Close()) })
		store.container = containers.Container{ID: newer.SandboxUID, Labels: map[string]string{
			"fast-sandbox.io/managed": "true", "fast-sandbox.io/sandbox-uid": newer.SandboxUID,
			"fast-sandbox.io/sandbox-namespace": newer.Namespace, "fast-sandbox.io/sandbox-name": newer.Name,
			"fast-sandbox.io/fastlet-uid": newer.FastletPodUID, "fast-sandbox.io/runtime-instance-id": newer.RuntimeInstanceID,
			"fast-sandbox.io/instance-generation": "2", "fast-sandbox.io/assignment-attempt": "1",
			"fast-sandbox.io/gpu-devices": `["` + gpu.ResourceName + "=" + testGPUUUID + `"]`,
		}}
		_, err := mgrA.Acquire(newer)
		require.NoError(t, err)
		older := newer
		older.FastletPodUID, older.RuntimeInstanceID, older.InstanceGeneration = "pod-b", "runtime-1", 1
		require.NoError(t, driverB.anchorStore().save(&ownerAnchor{Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive, Identity: older}))
		require.NoError(t, driverB.DeleteSandbox(t.Context(), older))
		anchor, err := driverB.anchorStore().load(older.SandboxUID)
		require.NoError(t, err)
		require.Nil(t, anchor)
		require.NoError(t, driverB.DeleteSandbox(t.Context(), older))
		require.False(t, store.deleted)
		require.ErrorIs(t, driverB.reclaimStaleGPULease(t.Context(), older), ErrIdentityMismatch)
		sameGen := newer
		sameGen.FastletPodUID, sameGen.RuntimeInstanceID = "pod-b", "runtime-other"
		require.ErrorIs(t, driverB.DeleteSandbox(t.Context(), sameGen), ErrIdentityMismatch)
		lease, found, err := mgrA.Lookup(newer.SandboxUID)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, newer, lease.Owner)
	})

	t.Run("disjoint dead foreign lease with creating anchor unblocks after owner exits", func(t *testing.T) {
		driverB, mgrA, replacement := newForeignGPUTestPair(t, &missingGPUContainerStore{})
		older := replacement
		older.FastletPodUID, older.RuntimeInstanceID, older.InstanceGeneration = "pod-a", "runtime-1", 1
		replacement.FastletPodUID = "pod-b"
		_, err := mgrA.Acquire(older)
		require.NoError(t, err)
		require.NoError(t, driverB.anchorStore().save(&ownerAnchor{Version: ownerAnchorVersion, Phase: ownerAnchorPhaseCreating, Identity: replacement}))
		require.ErrorContains(t, driverB.recoverRuntimeResources(t.Context(), nil), "active Fastlet owner")
		anchor, err := driverB.anchorStore().load(replacement.SandboxUID)
		require.NoError(t, err)
		require.NotNil(t, anchor)
		require.NoError(t, mgrA.Close())
		require.NoError(t, driverB.recoverRuntimeResources(t.Context(), nil))
		anchor, err = driverB.anchorStore().load(replacement.SandboxUID)
		require.NoError(t, err)
		require.Nil(t, anchor)
		alloc, err := driverB.gpuManager.Acquire(replacement)
		require.NoError(t, err)
		require.Equal(t, []string{gpu.ResourceName + "=" + otherGPUUUID}, alloc.Devices)
	})

	t.Run("stale local anchor converges over live newer foreign lease and container", func(t *testing.T) {
		store := &singleGPUContainerStore{}
		driverB, mgrA, newer := newForeignGPUTestPair(t, store)
		t.Cleanup(func() { require.NoError(t, mgrA.Close()) })
		store.container = containers.Container{ID: newer.SandboxUID, Labels: map[string]string{
			"fast-sandbox.io/managed": "true", "fast-sandbox.io/sandbox-uid": newer.SandboxUID,
			"fast-sandbox.io/sandbox-namespace": newer.Namespace, "fast-sandbox.io/sandbox-name": newer.Name,
			"fast-sandbox.io/fastlet-uid": newer.FastletPodUID, "fast-sandbox.io/runtime-instance-id": newer.RuntimeInstanceID,
			"fast-sandbox.io/instance-generation": "2", "fast-sandbox.io/assignment-attempt": "1",
			"fast-sandbox.io/gpu-devices": `["` + gpu.ResourceName + "=" + testGPUUUID + `"]`,
		}}
		_, err := mgrA.Acquire(newer)
		require.NoError(t, err)
		older := newer
		older.FastletPodUID, older.RuntimeInstanceID, older.InstanceGeneration = "pod-b", "runtime-1", 1
		require.NoError(t, driverB.anchorStore().save(&ownerAnchor{Version: ownerAnchorVersion, Phase: ownerAnchorPhaseCreating, Identity: older}))
		require.NoError(t, driverB.recoverRuntimeResources(t.Context(), nil))
		anchor, err := driverB.anchorStore().load(older.SandboxUID)
		require.NoError(t, err)
		require.Nil(t, anchor)
		lease, found, err := mgrA.Lookup(newer.SandboxUID)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, newer, lease.Owner)
	})
}

func TestGPUStaleDeletePreservesNewerForeignSnapshot(t *testing.T) {
	setup := func(t *testing.T, store containers.Store, extra ...containerd.ServicesOpt) (*BackendRuntime, *gpu.Manager, *trackingGPUSnapshotter, fastletapi.SandboxIdentity, fastletapi.SandboxIdentity, string, string) {
		t.Helper()
		snap := &trackingGPUSnapshotter{snaps: map[string]bool{}, removed: map[string]bool{}}
		opts := append([]containerd.ServicesOpt{containerd.WithSnapshotters(map[string]snapshots.Snapshotter{"overlayfs": snap})}, extra...)
		driverB, mgrA, newer := newForeignGPUTestPair(t, store, opts...)
		t.Cleanup(func() { require.NoError(t, mgrA.Close()) })
		older := newer
		older.FastletPodUID, older.RuntimeInstanceID, older.InstanceGeneration = "pod-b", "runtime-1", 1
		require.NoError(t, driverB.anchorStore().save(&ownerAnchor{Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive, Identity: older}))
		return driverB, mgrA, snap, newer, older, gpuSnapshotName(older.SandboxUID, &older), gpuSnapshotName(newer.SandboxUID, &newer)
	}
	assertTakeover := func(t *testing.T, driverB *BackendRuntime, mgrA *gpu.Manager, snap *trackingGPUSnapshotter, newer, older fastletapi.SandboxIdentity, olderSnap, newerSnap string) {
		t.Helper()
		require.True(t, snap.state(olderSnap, true))
		require.False(t, snap.state(olderSnap, false))
		require.False(t, snap.state(newerSnap, true))
		require.True(t, snap.state(newerSnap, false))
		anchor, err := driverB.anchorStore().load(older.SandboxUID)
		require.NoError(t, err)
		require.Nil(t, anchor)
		lease, found, err := mgrA.Lookup(newer.SandboxUID)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, newer, lease.Owner)
	}

	t.Run("attempt-scoped snapshot keys", func(t *testing.T) {
		base := fastletapi.SandboxIdentity{SandboxUID: "sandbox-a", FastletPodUID: "pod-a", RuntimeInstanceID: "runtime-1", InstanceGeneration: 1, AssignmentAttempt: 1, RouteGeneration: 1}
		require.Equal(t, "sandbox-a-snapshot", sandboxSnapshotName(base.SandboxUID, &base, false))
		key := sandboxSnapshotName(base.SandboxUID, &base, true)
		require.NotEqual(t, "sandbox-a-snapshot", key)
		sameRoute := base
		sameRoute.RouteGeneration = 2
		require.Equal(t, key, sandboxSnapshotName(base.SandboxUID, &sameRoute, true))
		for _, mutate := range []func(*fastletapi.SandboxIdentity){
			func(id *fastletapi.SandboxIdentity) { id.FastletPodUID = "pod-b" },
			func(id *fastletapi.SandboxIdentity) { id.RuntimeInstanceID = "runtime-2" },
			func(id *fastletapi.SandboxIdentity) { id.InstanceGeneration = 2 },
			func(id *fastletapi.SandboxIdentity) { id.AssignmentAttempt = 2 },
		} {
			other := base
			mutate(&other)
			require.NotEqual(t, key, sandboxSnapshotName(base.SandboxUID, &other, true))
		}
	})

	t.Run("lease persisted before container metadata", func(t *testing.T) {
		driverB, mgrA, snap, newer, older, olderSnap, newerSnap := setup(t, &missingGPUContainerStore{})
		snap.add(olderSnap, newerSnap)
		_, err := mgrA.Acquire(newer)
		require.NoError(t, err)
		require.NoError(t, driverB.DeleteSandbox(t.Context(), older))
		assertTakeover(t, driverB, mgrA, snap, newer, older, olderSnap, newerSnap)
	})

	t.Run("new lease, snapshot, and container created in TOCTOU window", func(t *testing.T) {
		var calls int
		var mgrA *gpu.Manager
		var snap *trackingGPUSnapshotter
		var newer fastletapi.SandboxIdentity
		var newerSnap string
		store := &singleGPUContainerStore{}
		store.onGet = func() {
			calls++
			// Calls 1-2 are lookupOwnedIdentity and prepareSandboxTeardown;
			// call 3 is initial LoadContainer right before RemoveSnapshot.
			if calls == 3 {
				_, err := mgrA.Acquire(newer)
				require.NoError(t, err)
				snap.add(newerSnap)
				store.mu.Lock()
				store.container = containers.Container{ID: newer.SandboxUID, Labels: map[string]string{
					"fast-sandbox.io/managed": "true", "fast-sandbox.io/sandbox-uid": newer.SandboxUID,
					"fast-sandbox.io/sandbox-namespace": newer.Namespace, "fast-sandbox.io/sandbox-name": newer.Name,
					"fast-sandbox.io/fastlet-uid": newer.FastletPodUID, "fast-sandbox.io/runtime-instance-id": newer.RuntimeInstanceID,
					"fast-sandbox.io/instance-generation": "2", "fast-sandbox.io/assignment-attempt": "1",
					"fast-sandbox.io/gpu-devices": `["` + gpu.ResourceName + "=" + testGPUUUID + `"]`,
				}}
				store.mu.Unlock()
			}
		}
		driverB, m, s, n, older, olderSnap, nSnap := setup(t, store)
		mgrA, snap, newer, newerSnap = m, s, n, nSnap
		snap.add(olderSnap)
		require.NoError(t, driverB.DeleteSandbox(t.Context(), older))
		require.Equal(t, 4, calls)
		require.False(t, store.deleted)
		assertTakeover(t, driverB, mgrA, snap, newer, older, olderSnap, newerSnap)
	})

	t.Run("RemoveSnapshot does not block concurrent Acquire on another Fastlet", func(t *testing.T) {
		inRemove, releaseRemove := make(chan struct{}), make(chan struct{})
		driverB, mgrA, snap, newer, older, olderSnap, newerSnap := setup(t, &missingGPUContainerStore{})
		snap.add(olderSnap, newerSnap)
		snap.onRemove = func() { close(inRemove); <-releaseRemove }
		deleteErrCh := make(chan error, 1)
		go func() { deleteErrCh <- driverB.DeleteSandbox(t.Context(), older) }()
		<-inRemove
		acquireErrCh := make(chan error, 1)
		go func() { _, err := mgrA.Acquire(newer); acquireErrCh <- err }()
		select {
		case err := <-acquireErrCh:
			require.NoError(t, err)
		case <-time.After(time.Second):
			close(releaseRemove)
			t.Fatal("Acquire blocked while RemoveSnapshot ran on another Fastlet")
		}
		close(releaseRemove)
		require.NoError(t, <-deleteErrCh)
		assertTakeover(t, driverB, mgrA, snap, newer, older, olderSnap, newerSnap)
	})

	t.Run("legacy GPU container cleans up legacy snapshot key", func(t *testing.T) {
		store := &gpuFailureStore{present: true}
		driverB, _, snap, _, older, _, _ := setup(t, store, containerd.WithTaskClient(&gpuFailureTasks{store: store}))
		alloc, err := driverB.gpuManager.Acquire(older)
		require.NoError(t, err)
		legacySnap := snapShotName(older.SandboxUID)
		snap.add(legacySnap)
		store.container = containers.Container{
			ID: older.SandboxUID, Snapshotter: driverB.snapshotter(), SnapshotKey: legacySnap,
			Labels: driverB.prepareLabels(&fastletapi.RuntimeSandboxConfig{Identity: older}, fastletapi.RuntimeAllocation{GPU: alloc}),
		}
		require.NoError(t, driverB.DeleteSandbox(t.Context(), older))
		require.False(t, store.present)
		require.True(t, snap.state(legacySnap, true))
		require.False(t, snap.state(legacySnap, false))
		_, found, err := driverB.gpuManager.Lookup(older.SandboxUID)
		require.NoError(t, err)
		require.False(t, found)
	})

	t.Run("GPU lease without anchor cleans up attempt-scoped snapshot", func(t *testing.T) {
		driverB, _, snap, _, older, olderSnap, newerSnap := setup(t, &missingGPUContainerStore{})
		require.NoError(t, driverB.anchorStore().remove(older.SandboxUID))
		_, err := driverB.gpuManager.Acquire(older)
		require.NoError(t, err)
		snap.add(olderSnap, newerSnap)
		require.NoError(t, driverB.DeleteSandbox(t.Context(), older))
		require.True(t, snap.state(olderSnap, true))
		require.False(t, snap.state(olderSnap, false))
		require.False(t, snap.state(newerSnap, true))
		require.True(t, snap.state(newerSnap, false))
		_, found, err := driverB.gpuManager.Lookup(older.SandboxUID)
		require.NoError(t, err)
		require.False(t, found)
	})
}

type trackingGPUSnapshotter struct {
	snapshots.Snapshotter
	mu       sync.Mutex
	snaps    map[string]bool
	removed  map[string]bool
	onRemove func()
}

func (s *trackingGPUSnapshotter) add(names ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, name := range names {
		s.snaps[name] = true
	}
}

func (s *trackingGPUSnapshotter) state(name string, removed bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if removed {
		return s.removed[name]
	}
	return s.snaps[name]
}

func (s *trackingGPUSnapshotter) Remove(_ context.Context, name string) error {
	if s.onRemove != nil {
		s.onRemove()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.snaps[name] {
		return errdefs.ErrNotFound
	}
	delete(s.snaps, name)
	s.removed[name] = true
	return nil
}

func (s *trackingGPUSnapshotter) Stat(_ context.Context, name string) (snapshots.Info, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.snaps[name] {
		return snapshots.Info{}, errdefs.ErrNotFound
	}
	return snapshots.Info{Name: name}, nil
}

type singleGPUContainerStore struct {
	containers.Store
	mu        sync.Mutex
	container containers.Container
	deleted   bool
	onGet     func()
}

func (s *singleGPUContainerStore) Get(_ context.Context, id string) (containers.Container, error) {
	s.mu.Lock()
	c, onGet := s.container, s.onGet
	s.mu.Unlock()
	if onGet != nil {
		onGet()
	}
	if id == c.ID {
		return c, nil
	}
	return containers.Container{}, errdefs.ErrNotFound
}

func (s *singleGPUContainerStore) Delete(context.Context, string) error {
	s.deleted = true
	return fmt.Errorf("foreign GPU container must not be deleted")
}

type fakeContainerdImage struct {
	containerd.Image
	config []byte
}

func (f *fakeContainerdImage) Config(context.Context) (ocispec.Descriptor, error) {
	return ocispec.Descriptor{MediaType: images.MediaTypeDockerSchema2Config, Size: int64(len(f.config))}, nil
}
func (f *fakeContainerdImage) ContentStore() content.Store { return fakeContentStore{data: f.config} }

type fakeContentStore struct {
	content.Store
	data []byte
}

func (s fakeContentStore) ReaderAt(context.Context, ocispec.Descriptor) (content.ReaderAt, error) {
	return fakeContentReaderAt{Reader: bytes.NewReader(s.data), size: int64(len(s.data))}, nil
}

type fakeContentReaderAt struct {
	*bytes.Reader
	size int64
}

func (r fakeContentReaderAt) Close() error { return nil }
func (r fakeContentReaderAt) Size() int64  { return r.size }

var _ io.ReaderAt = fakeContentReaderAt{}

type fakeCloser struct{ closed bool }

func (f *fakeCloser) Close() error {
	f.closed = true
	return nil
}

type fakeRollbackContainer struct {
	containerd.Container
	id              string
	onNewTask       func(context.Context) (containerd.Task, error)
	deleted         bool
	deleteCtxErr    error
	deleteNamespace string
}

func (f *fakeRollbackContainer) ID() string { return f.id }

func (f *fakeRollbackContainer) NewTask(ctx context.Context, _ cio.Creator, _ ...containerd.NewTaskOpts) (containerd.Task, error) {
	return f.onNewTask(ctx)
}

func (f *fakeRollbackContainer) Delete(ctx context.Context, _ ...containerd.DeleteOpts) error {
	f.deleted = true
	f.deleteCtxErr = ctx.Err()
	f.deleteNamespace, _ = namespaces.Namespace(ctx)
	return nil
}

type fakeRollbackTask struct {
	containerd.Task
	pid             uint32
	onStart         func(context.Context) error
	started         bool
	deleted         bool
	deleteCtxErr    error
	deleteNamespace string
}

func (f *fakeRollbackTask) Pid() uint32 { return f.pid }

func (f *fakeRollbackTask) Start(ctx context.Context) error {
	f.started = true
	if f.onStart != nil {
		return f.onStart(ctx)
	}
	return nil
}

func (f *fakeRollbackTask) Delete(ctx context.Context, _ ...containerd.ProcessDeleteOpts) (*containerd.ExitStatus, error) {
	f.deleted = true
	f.deleteCtxErr = ctx.Err()
	f.deleteNamespace, _ = namespaces.Namespace(ctx)
	return nil, nil
}

//go:build linux

package containerd

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	containersapi "github.com/containerd/containerd/api/services/containers/v1"
	containerd "github.com/containerd/containerd/v2/client"
	cdimages "github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/pkg/cio"
	"github.com/containerd/containerd/v2/pkg/oci"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/contract"
)

func TestLiveEnsureSandboxAdoptsLostStartReply(t *testing.T) {
	archive := os.Getenv("FSB_TEST_CONTAINERD_IMAGE_ARCHIVE")
	if archive == "" {
		t.Skip("requires a local containerd and an Alpine image archive")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ns := fmt.Sprintf("fsb-start-e2e-%d", time.Now().UnixNano())
	var dropped atomic.Bool
	drop := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, conn, options...)
		if err == nil && strings.HasSuffix(method, "/Start") && dropped.CompareAndSwap(false, true) {
			return status.Error(codes.Unavailable, "lost successful Start reply")
		}
		return err
	}
	client, err := containerd.New("/run/containerd/containerd.sock", containerd.WithDefaultNamespace(ns),
		containerd.WithExtraDialOpts([]grpc.DialOption{grpc.WithChainUnaryInterceptor(drop)}))
	require.NoError(t, err)
	defer client.Close()
	defer func() { require.NoError(t, client.NamespaceService().Delete(context.Background(), ns)) }()
	file, err := os.Open(archive)
	require.NoError(t, err)
	defer file.Close()
	images, err := client.Import(ctx, file)
	require.NoError(t, err)
	require.NotEmpty(t, images)
	for _, image := range images {
		defer func() {
			require.NoError(t, client.ImageService().Delete(context.Background(), image.Name, cdimages.SynchronousDelete()))
		}()
	}
	driver := newTestContainerdRuntime()
	driver.client = client
	driver.config.Namespace = ns
	driver.ownerDir = t.TempDir()
	driver.fastletPodUID = "start-test-pod"
	driver.fastletNamespace = "tenant-a"
	id := fastletapi.SandboxIdentity{SandboxUID: ns, Name: "start", Namespace: "tenant-a", FastletPodUID: driver.fastletPodUID,
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "start-instance", RouteGeneration: 1}
	input := &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{Identity: id,
		Desired: fastletapi.SandboxDesiredSpec{Image: images[0].Name, Command: []string{"/bin/sleep", "120"}},
		Limits:  fastletapi.SandboxRuntimeLimits{CPU: "1", Memory: "64Mi", PIDs: 64}}}
	runtime := driver.Backend().Runtime
	t.Cleanup(func() {
		if err := os.Remove(filepath.Join("/var/log/fast-sandbox", ns+".log")); err != nil && !os.IsNotExist(err) {
			t.Error(err)
		}
	})
	defer func() { require.NoError(t, runtime.DeleteSandbox(context.Background(), id.InstanceRef())) }()
	first, err := runtime.EnsureSandbox(ctx, contract.SpecFromInput(input))
	require.NoError(t, err)
	require.True(t, dropped.Load())
	require.Positive(t, first.PID)
	observed, err := runtime.InspectSandbox(ctx, id.InstanceRef())
	require.NoError(t, err)
	require.Equal(t, contract.RuntimeRunning, observed.Observation)
	require.Equal(t, first.PID, observed.PID)
	again, err := runtime.EnsureSandbox(ctx, contract.SpecFromInput(input))
	require.NoError(t, err)
	require.Equal(t, first.PID, again.PID)
	owner, err := driver.readOwner(id.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, owner)
	require.Equal(t, id, owner.Identity)
	t.Logf("Ensure, Inspect and retry retained owner %s, task PID %d after a lost real Start RPC reply", id.RuntimeInstanceID, first.PID)
}

func TestLiveInventoryHoldsBoundSlotWhenContainerdGetFails(t *testing.T) {
	rootfs := os.Getenv("FSB_TEST_CONTAINERD_ROOTFS")
	if rootfs == "" {
		t.Skip("requires a rootfs with /bin/sleep and a local containerd daemon")
	}
	namespace := fmt.Sprintf("fsb-inventory-e2e-%d", time.Now().UnixNano())
	const socket = "/run/containerd/containerd.sock"
	base, err := containerd.New(socket, containerd.WithDefaultNamespace(namespace))
	require.NoError(t, err)
	defer base.Close()
	defer func() { require.NoError(t, base.NamespaceService().Delete(context.Background(), namespace)) }()

	var dropStart atomic.Bool
	var inject atomic.Bool
	var observed atomic.Int64
	fault := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, call grpc.UnaryInvoker, options ...grpc.CallOption) error {
		if input, ok := req.(*containersapi.GetContainerRequest); ok && inject.Load() && input.ID == recoverTestSandboxUID {
			observed.Add(1)
			return status.Error(codes.Unavailable, "isolated test metadata read interruption")
		}
		err := call(ctx, method, req, reply, conn, options...)
		if err == nil && strings.HasSuffix(method, "/Start") && dropStart.CompareAndSwap(true, false) {
			return status.Error(codes.Unavailable, "lost reply after real task start")
		}
		return err
	}
	client, err := containerd.New(socket, containerd.WithDefaultNamespace(namespace),
		containerd.WithExtraDialOpts([]grpc.DialOption{grpc.WithChainUnaryInterceptor(fault)}))
	require.NoError(t, err)
	defer client.Close()

	manager := newRecoverNetworkManager(t)
	slot, err := manager.Acquire(t.Context(), fastletnetwork.Owner{
		SandboxUID: recoverTestSandboxUID, SandboxName: recoverTestSandboxUID, SandboxNamespace: "tenant-a",
		InstanceGeneration: 1, RuntimeInstanceID: "runtime-2", AssignmentAttempt: 2,
	})
	require.NoError(t, err)
	driver := newTestContainerdRuntime()
	driver.client = client
	driver.config.Namespace = namespace
	driver.fastletPodUID = slot.OwnerPodUID
	driver.fastletNamespace = slot.Owner.SandboxNamespace
	driver.ownerDir = filepath.Join(t.TempDir(), "owners")
	driver.SetNetworkManager(manager)
	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Minute)
	defer cancel()

	metadata := recoverMetadataFor(slot)
	labels := driver.prepareLabels(&metadata.Config, metadata.Allocation)
	c, err := base.NewContainer(ctx, recoverTestSandboxUID,
		containerd.WithContainerLabels(labels), containerd.WithRuntime("io.containerd.runc.v2", nil),
		containerd.WithNewSpec(oci.WithRootFSPath(rootfs), oci.WithProcessArgs("/bin/sleep", "120")))
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Delete(context.Background())) }()
	task, err := c.NewTask(ctx, cio.NullIO)
	require.NoError(t, err)
	defer func() {
		_, err := task.Delete(context.Background(), containerd.WithProcessKill)
		require.NoError(t, err)
	}()
	dropStart.Store(true)
	faultContainer, err := client.LoadContainer(ctx, recoverTestSandboxUID)
	require.NoError(t, err)
	faultTask, err := faultContainer.Task(ctx, nil)
	require.NoError(t, err)
	started, err := startTask(ctx, faultTask)
	require.NoError(t, err)
	require.False(t, dropStart.Load(), "real shim reply was intercepted")
	require.Equal(t, contract.RuntimeRunning, started)
	t.Logf("lost real Start reply, adopted task PID %d with slot %s", task.Pid(), slot.ID)

	adapter := driver.Backend().Runtime
	inventory, err := adapter.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, inventory.Sandboxes, 1)
	require.Equal(t, contract.RuntimeRunning, inventory.Sandboxes[0].Observation)
	require.Equal(t, 1, manager.Snapshot().Bound)

	inject.Store(true)
	inventory, err = adapter.Recover(ctx, nil)
	require.ErrorContains(t, err, "containerd inventory is incomplete")
	require.False(t, inventory.Complete)
	require.Positive(t, observed.Load())
	slotAfter, ok := manager.Lookup(recoverTestSandboxUID)
	require.True(t, ok)
	require.Equal(t, slot.ID, slotAfter.ID)
	require.True(t, slot.Owner.Equal(slotAfter.Owner))
	details, err := task.Status(ctx)
	require.NoError(t, err)
	require.Equal(t, containerd.Running, details.Status)
	inject.Store(false)

	inventory, err = adapter.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, inventory.Sandboxes, 1)
	require.Equal(t, int(task.Pid()), inventory.Sandboxes[0].PID)
	stale := inventory.Sandboxes[0].Config.Identity
	stale.AssignmentAttempt--
	require.ErrorIs(t, adapter.DeleteSandbox(ctx, stale.InstanceRef()), contract.ErrSandboxIdentityMismatch)
	taskAfter, err := c.Task(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, task.Pid(), taskAfter.Pid())
	details, err = taskAfter.Status(ctx)
	require.NoError(t, err)
	require.Equal(t, containerd.Running, details.Status)
	t.Logf("stale delete leaves real task PID %d running", taskAfter.Pid())

	t.Logf("live containerd Get Unavailable, task PID %d remains running, same bound slot %s, complete recovery succeeds on retry", task.Pid(), slot.ID)
}

//go:build linux

package containerd

import (
	"context"
	"fmt"
	"hash/maphash"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	containersapi "github.com/containerd/containerd/api/services/containers/v1"
	containerd "github.com/containerd/containerd/v2/client"
	cdimages "github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/pkg/cio"
	"github.com/containerd/containerd/v2/pkg/oci"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/contract"
)

func TestLiveEnsureSandboxConvergesStart(t *testing.T) {
	for _, mode := range []string{"lost-reply", "retry-created", "created-fails", "unknown-then-created", "unknown-then-created-fails"} {
		t.Run(mode, func(t *testing.T) { checkLiveEnsureSandboxStart(t, mode) })
	}
}

func checkLiveEnsureSandboxStart(t *testing.T, mode string) {
	t.Helper()
	archive := os.Getenv("FSB_TEST_CONTAINERD_IMAGE_ARCHIVE")
	if archive == "" {
		t.Skip("requires a local containerd and an Alpine image archive")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ns := fmt.Sprintf("fsb-start-e2e-%d", time.Now().UnixNano())
	var starts atomic.Int64
	var dropStatus atomic.Bool
	recoverCreated := strings.HasPrefix(mode, "unknown-then-created")
	dropStatus.Store(recoverCreated)
	drop := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
		switch {
		case strings.HasSuffix(method, ".Tasks/Get") && dropStatus.Load():
			return status.Error(codes.Unavailable, "cannot confirm task state")
		case strings.HasSuffix(method, ".Tasks/Start"):
			attempt := starts.Add(1)
			if strings.HasSuffix(mode, "created-fails") || (mode != "lost-reply" && attempt == 1) {
				return status.Error(codes.Unavailable, "Start not sent to shim")
			}
			err := invoke(ctx, method, req, reply, conn, options...)
			if err == nil && mode == "lost-reply" {
				return status.Error(codes.Unavailable, "lost successful Start reply")
			}
			return err
		default:
			return invoke(ctx, method, req, reply, conn, options...)
		}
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
	if mode == "created-fails" {
		require.Error(t, err)
		require.EqualValues(t, 2, starts.Load())
		_, err := driver.InspectSandbox(ctx, id.InstanceRef())
		require.ErrorIs(t, err, contract.ErrSandboxNotFound)
		owner, err := driver.readOwner(id.SandboxUID)
		require.NoError(t, err)
		require.Nil(t, owner)
		return
	}
	require.NoError(t, err)
	if recoverCreated {
		require.Equal(t, contract.RuntimeUnknown, first.Observation)
		require.True(t, first.RecoveryRequired)
		require.True(t, first.UserProcessStartedAt.IsZero())
		require.Error(t, driver.ReconcileSandbox(ctx, id), "an unreadable status must keep the task on hold")
		require.Error(t, driver.ReconcileSandbox(ctx, id), "repeated uncertainty must keep the same owner")
		owner, err := driver.readOwner(id.SandboxUID)
		require.NoError(t, err)
		require.NotNil(t, owner)
		require.Equal(t, id, owner.Identity)
		require.EqualValues(t, 1, starts.Load())
		dropStatus.Store(false)
		created, err := runtime.InspectSandbox(ctx, id.InstanceRef())
		require.NoError(t, err)
		require.Equal(t, contract.RuntimeStarting, created.Observation)
		require.Equal(t, first.PID, created.PID)
		require.NoError(t, driver.ReconcileSandbox(ctx, id))
		if strings.HasSuffix(mode, "created-fails") {
			exited, err := runtime.InspectSandbox(ctx, id.InstanceRef())
			require.NoError(t, err)
			require.Equal(t, contract.RuntimeExited, exited.Observation)
			owner, err := driver.readOwner(id.SandboxUID)
			require.NoError(t, err)
			require.NotNil(t, owner, "Fastlet still owns retirement and resource release")
			require.NoError(t, runtime.DeleteSandbox(ctx, id.InstanceRef()))
			owner, err = driver.readOwner(id.SandboxUID)
			require.NoError(t, err)
			require.Nil(t, owner)
			require.EqualValues(t, 2, starts.Load())
			return
		}
	}
	if mode == "lost-reply" {
		require.EqualValues(t, 1, starts.Load())
	} else {
		require.EqualValues(t, 2, starts.Load())
	}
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
	t.Logf("Ensure, Inspect and retry retained owner %s, task PID %d through %s", id.RuntimeInstanceID, first.PID, mode)
}

func TestLiveInventoryAndAccessDuringContainerdFailures(t *testing.T) {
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

	const foreignID = "foreign-task"
	slowID := collidingSandboxID(recoverTestSandboxUID)
	slowEntering, allowCreate := make(chan struct{}), make(chan struct{})
	releaseCreate := sync.OnceFunc(func() { close(allowCreate) })
	defer releaseCreate()

	var dropStart, inject, vanish atomic.Bool
	var observed, foreignReads atomic.Int64
	fault := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, call grpc.UnaryInvoker, options ...grpc.CallOption) error {
		if input, ok := req.(*containersapi.GetContainerRequest); ok {
			// The first metadata refresh is after ListStream has completed.
			if vanish.CompareAndSwap(true, false) {
				if err := base.ContainerService().Delete(ctx, foreignID); err != nil {
					return err
				}
			}
			switch {
			case input.ID == slowID:
				close(slowEntering)
				<-allowCreate
				return status.Error(codes.Unavailable, "end blocked test create")
			case input.ID == recoverTestSandboxUID && inject.Load():
				observed.Add(1)
				return status.Error(codes.Unavailable, "isolated test metadata read interruption")
			case input.ID == foreignID:
				foreignReads.Add(1)
			}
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

	_, err = base.NewContainer(ctx, foreignID,
		containerd.WithContainerLabels(map[string]string{managedContainerLabel: managedContainerValue, fastletOwnerLabel: "different-pod", sandboxNamespaceLabel: driver.fastletNamespace}),
		containerd.WithRuntime("io.containerd.runc.v2", nil), containerd.WithNewSpec(oci.WithRootFSPath(rootfs)))
	require.NoError(t, err)
	defer func() {
		if err := base.ContainerService().Delete(context.Background(), foreignID); !errdefs.IsNotFound(err) {
			require.NoError(t, err)
		}
	}()
	vanish.Store(true)
	inventory, err = adapter.Recover(ctx, nil)
	require.NoError(t, err)
	require.True(t, inventory.Complete)
	require.Len(t, inventory.Sandboxes, 1)
	require.False(t, vanish.Load(), "the other Pod's object disappeared after List")
	require.Zero(t, foreignReads.Load(), "unrelated metadata must stay outside the strict inventory")
	t.Log("unrelated container disappeared after List without interrupting inventory")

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

	identity := inventory.Sandboxes[0].Config.Identity
	publisher := &recordedRoutes{}
	fastlet, err := fastletsandbox.NewSandboxManagerWithConfig(driver, fastletsandbox.SandboxManagerConfig{
		FastletPodUID: identity.FastletPodUID, Capacity: 1, RecoverOnStart: true, RoutePublisher: publisher,
	})
	require.NoError(t, err)
	require.NoError(t, fastlet.Recover(ctx))

	pending := make(chan error, 1)
	slow := identity
	slow.SandboxUID, slow.Name = slowID, slowID
	go func() {
		_, err := driver.EnsureSandbox(ctx, contract.SandboxSpec{Instance: slow.InstanceRef()})
		pending <- err
	}()
	select {
	case <-slowEntering:
	case <-ctx.Done():
		t.Fatal("slow Ensure did not enter containerd inspection")
	}
	reconciled := make(chan error, 1)
	go func() { reconciled <- fastlet.ReconcileProxyRoutes(ctx) }()
	select {
	case err := <-reconciled:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("reconciling a healthy route waited for the unrelated create")
	}
	require.Len(t, publisher.latest, 1)
	require.Equal(t, identity.SandboxUID, publisher.latest[0].SandboxUID)
	require.Equal(t, slot.Access, publisher.latest[0].Access)
	_, err = driver.GetAccessDescriptor(ctx, stale.InstanceRef())
	require.ErrorIs(t, err, contract.ErrSandboxIdentityMismatch)
	releaseCreate()
	require.Error(t, <-pending)
	t.Log("Fastlet published the healthy route before a create in the same mutation shard resumed")

	t.Logf("live containerd Get Unavailable, task PID %d remains running, same bound slot %s, complete recovery succeeds on retry", task.Pid(), slot.ID)
}

type recordedRoutes struct {
	dataplane.RoutePublisher
	latest []dataplane.RoutePublication
}

func (r *recordedRoutes) ReconcileRoutes(_ context.Context, routes []dataplane.RoutePublication) error {
	r.latest = routes
	return nil
}

func collidingSandboxID(id string) string {
	const shards = uint64(len(Driver{}.mutations))
	target := maphash.String(mutationHashSeed, id) % shards
	for i := 0; ; i++ {
		other := fmt.Sprintf("slow-create-%d", i)
		if maphash.String(mutationHashSeed, other)%shards == target {
			return other
		}
	}
}

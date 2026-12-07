//go:build linux

package containerd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	tasksapi "github.com/containerd/containerd/api/services/tasks/v1"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/pkg/cio"
	"github.com/containerd/containerd/v2/pkg/oci"
	"github.com/containerd/errdefs"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"fast-sandbox/internal/fastlet/podcgroup"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/contract"
)

func TestLiveMissingContainerAfterStartHold(t *testing.T) {
	rootfs := os.Getenv("FSB_TEST_CONTAINERD_ROOTFS")
	if rootfs == "" {
		t.Skip("requires a local containerd, cgroup v2, and a rootfs with /bin/sleep")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ns := fmt.Sprintf("fsb-missing-owner-%d", time.Now().UnixNano())
	layout := podcgroup.Layout{Version: podcgroup.VersionV2, PodPath: "/" + ns}
	podDir := filepath.Join(podcgroup.HostPath, ns)
	require.NoError(t, os.Mkdir(podDir, 0755))
	defer func() {
		require.NoError(t, layout.RemoveSandboxGroups(podcgroup.HostPath, recoverTestSandboxUID))
		if err := os.Remove(filepath.Join(podDir, "fast-sandbox")); !os.IsNotExist(err) {
			require.NoError(t, err)
		}
		require.NoError(t, os.Remove(podDir))
	}()
	const socket = "/run/containerd/containerd.sock"
	base, err := containerd.New(socket, containerd.WithDefaultNamespace(ns))
	require.NoError(t, err)
	defer base.Close()
	defer func() { require.NoError(t, base.NamespaceService().Delete(context.Background(), ns)) }()

	var omitTask, loseStart atomic.Bool
	fault := func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, call grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		switch {
		case loseStart.Load() && (strings.HasSuffix(method, ".Tasks/Start") || strings.HasSuffix(method, ".Tasks/Get")):
			return status.Error(codes.Unavailable, "Start outcome intentionally unknown")
		case strings.HasSuffix(method, ".Tasks/List") && omitTask.Load():
			// containerd's List omits shims whose State call fails.
			reply.(*tasksapi.ListTasksResponse).Tasks = nil
			return nil
		default:
			return call(ctx, method, req, reply, conn, opts...)
		}
	}
	client, err := containerd.New(socket, containerd.WithDefaultNamespace(ns),
		containerd.WithExtraDialOpts([]grpc.DialOption{grpc.WithChainUnaryInterceptor(fault)}))
	require.NoError(t, err)
	defer client.Close()
	network := newRecoverNetworkManager(t)
	slot := acquireRecoverSlot(t, network)
	meta := recoverMetadataFor(slot)
	identity := meta.Config.Identity
	identity.FastletPodUID = slot.OwnerPodUID
	identity.RouteGeneration = 7
	meta.Config.Identity = identity
	meta.Config.Desired.Image = "test/rootfs"
	meta.Config.Limits = fastletapi.SandboxRuntimeLimits{CPU: "1", Memory: "64Mi", PIDs: 64}

	driver := newTestContainerdRuntime()
	driver.client = client
	driver.config.Namespace = ns
	driver.fastletPodUID, driver.fastletNamespace = identity.FastletPodUID, identity.Namespace
	driver.ownerDir = t.TempDir()
	driver.podCgroup, driver.cgroupRoot = &layout, podcgroup.HostPath
	driver.SetNetworkManager(network)
	runtime := driver.Backend().Runtime
	id := identity.SandboxUID
	cgroup, err := layout.SandboxPath(id)
	require.NoError(t, err)
	c, err := base.NewContainer(ctx, id,
		containerd.WithContainerLabels(driver.prepareLabels(&meta.Config, meta.Allocation)),
		containerd.WithRuntime("io.containerd.runc.v2", nil),
		containerd.WithNewSpec(oci.WithRootFSPath(rootfs), oci.WithProcessArgs("/bin/sleep", "120"), oci.WithCgroup(cgroup)))
	require.NoError(t, err)
	saved, err := c.Info(ctx)
	require.NoError(t, err)
	task, err := c.NewTask(ctx, cio.NullIO)
	require.NoError(t, err)
	alive := true
	defer func() {
		if alive {
			if _, err := base.ContainerService().Get(context.Background(), id); errdefs.IsNotFound(err) {
				_, err = base.ContainerService().Create(context.Background(), saved)
				require.NoError(t, err)
			}
			_, err := task.Delete(context.Background(), containerd.WithProcessKill)
			require.NoError(t, err)
		}
		if err := c.Delete(context.Background()); !errdefs.IsNotFound(err) {
			require.NoError(t, err)
		}
	}()
	require.NoError(t, driver.writeOwner(ownerRecord{Identity: identity}))
	require.NoError(t, driver.recordLaunch(&meta.Config, task.Pid(), time.Now()))
	anchor, err := driver.readOwner(id)
	require.NoError(t, err)
	require.Equal(t, layout.PodPath, anchor.Launch.PodCgroup)
	require.Equal(t, task.Pid(), anchor.Launch.PID)
	testContainer, err := client.LoadContainer(ctx, id)
	require.NoError(t, err)
	testTask, err := testContainer.Task(ctx, nil)
	require.NoError(t, err)
	loseStart.Store(true)
	observed, err := startTask(ctx, testTask)
	loseStart.Store(false)
	require.NoError(t, err)
	require.Equal(t, contract.RuntimeUnknown, observed)

	// Delete the metadata through containerd's store API while the shim's
	// original task remains Created in its real kernel cgroup.
	require.NoError(t, base.ContainerService().Delete(ctx, id))
	_, err = base.ContainerService().Get(ctx, id)
	require.True(t, errdefs.IsNotFound(err), "%v", err)
	held, err := runtime.InspectSandbox(ctx, identity.InstanceRef())
	require.NoError(t, err)
	require.Equal(t, contract.RuntimeUnknown, held.Observation)
	require.True(t, held.RecoveryRequired)
	require.Equal(t, slot.ID, held.Allocation.Network.SlotID)
	require.Equal(t, identity, held.Config.Identity)
	require.ErrorIs(t, runtime.DeleteSandbox(ctx, identity.InstanceRef()), errMissingOwnerExitUnconfirmed)

	omitTask.Store(true)
	retireUnconfirmed := func(context.Context, contract.RecoveredSandbox) error {
		return errors.New("must not retire Actions while the owner is unconfirmed")
	}
	inventory, err := runtime.Recover(ctx, retireUnconfirmed)
	require.NoError(t, err)
	require.True(t, inventory.Complete)
	require.Len(t, inventory.Sandboxes, 1)
	require.True(t, inventory.Sandboxes[0].RecoveryRequired)
	require.Equal(t, 1, network.Snapshot().Bound)
	replay, err := runtime.EnsureSandbox(ctx, contract.SpecFromInput(&fastletapi.EnsureSandboxInput{Sandbox: meta.Config}))
	require.NoError(t, err)
	require.True(t, replay.RecoveryRequired)

	fastlet, err := fastletsandbox.NewSandboxManagerWithConfig(driver, fastletsandbox.SandboxManagerConfig{
		FastletPodUID: identity.FastletPodUID, Capacity: 1, RecoverOnStart: true,
	})
	require.NoError(t, err)
	require.NoError(t, fastlet.Recover(ctx))
	for range 3 {
		current, err := fastlet.InspectSandboxContext(ctx, &fastletapi.InspectSandboxRequest{Identity: identity})
		require.NoError(t, err)
		require.Equal(t, fastletapi.RuntimeStateUnavailable, current.Sandbox.Runtime.State)
		statuses := fastlet.GetSandboxStatuses(ctx)
		require.Len(t, statuses, 1)
		require.Equal(t, fastletapi.RuntimeStateUnavailable, statuses[0].Runtime.State)
		admission, _, _ := fastlet.State()
		require.EqualValues(t, 1, admission.Used)
	}
	t.Logf("metadata absent, task list omitted the original task, populated cgroup %s retained slot %s and Used=1", cgroup, slot.ID)

	_, err = base.ContainerService().Create(ctx, saved)
	require.NoError(t, err)
	_, err = task.Delete(ctx, containerd.WithProcessKill)
	require.NoError(t, err)
	alive = false
	require.NoError(t, base.ContainerService().Delete(ctx, id))
	omitTask.Store(false)
	unobserved := *anchor
	launch := *anchor.Launch
	launch.PodCgroup = ""
	unobserved.Launch = &launch
	require.False(t, driver.confirmMissingOwnerExit(ctx, &unobserved), "an empty task list and a missing leaf need prior cgroup evidence")
	held, err = runtime.InspectSandbox(ctx, identity.InstanceRef())
	require.NoError(t, err)
	require.Equal(t, contract.RuntimeExited, held.Observation)
	require.False(t, held.RecoveryRequired)
	// A retirement failure must leave the exact owner's slot and anchor.
	retireErr := errors.New("strict Action owner retirement failed")
	_, err = runtime.Recover(ctx, func(_ context.Context, sandbox contract.RecoveredSandbox) error {
		require.Equal(t, identity, sandbox.Config.Identity)
		require.Equal(t, slot.ID, sandbox.Allocation.Network.SlotID)
		return retireErr
	})
	require.ErrorIs(t, err, retireErr)
	require.Equal(t, 1, network.Snapshot().Bound)

	current, err := fastlet.InspectSandboxContext(ctx, &fastletapi.InspectSandboxRequest{Identity: identity})
	require.NoError(t, err)
	require.Equal(t, fastletapi.RuntimeStateFailed, current.Sandbox.Runtime.State)
	_, err = fastlet.DeleteSandboxContext(ctx, &fastletapi.DeleteSandboxRequest{Identity: identity})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		admission, _, _ := fastlet.State()
		return admission.Used == 0 && network.Snapshot().Bound == 0
	}, 5*time.Second, 20*time.Millisecond)
	anchor, err = driver.readOwner(id)
	require.NoError(t, err)
	require.Nil(t, anchor)
	t.Logf("after confirmed cgroup exit, Inspect reported Failed, Delete released slot %s and Used=0", slot.ID)
}

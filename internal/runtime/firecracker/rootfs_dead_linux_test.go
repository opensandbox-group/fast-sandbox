//go:build linux

package firecracker

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/directvm"
)

// Requires a disposable cgroup v2 Pod subtree and a real Firecracker binary.
func TestPIDLessOverrideLauncherCrash(t *testing.T) {
	pod := os.Getenv("FSB_TEST_OVERRIDE_CRASH_POD_UID")
	if pod == "" {
		t.Skip("requires a disposable Pod cgroup")
	}
	if leaf := os.Getenv("FSB_TEST_OVERRIDE_CRASH_LEAF"); leaf != "" {
		if os.Getenv("FSB_TEST_OVERRIDE_CRASH_AFTER_LAUNCH") == "true" {
			_, err := (ExecProcessRunner{}).StartInCgroup(t.Context(), leaf, "", os.Getenv("FC_BINARY"), []string{"--api-sock", os.Getenv("FSB_TEST_OVERRIDE_CRASH_SOCKET")}, "")
			require.NoError(t, err)
		}
		require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGKILL))
		return
	}
	cg, err := podcgroup.NewRuntimeManager("/sys/fs/cgroup", pod, podcgroup.RuntimeBudget{CPU: resource.MustParse("2"), Memory: resource.MustParse("1Gi")})
	require.NoError(t, err)
	require.NoError(t, cg.Prepare())
	for _, point := range []string{"before-launch", "after-launch"} {
		t.Run(point, func(t *testing.T) {
			stateRoot := t.TempDir()
			cfg := firecrackerConfigForTest(t, stateRoot)
			netCfg := fastletnetwork.DefaultConfig(4, pod)
			netCfg.StateRoot = filepath.Join(stateRoot, "network")
			netCfg.NetNSRoot = filepath.Join(stateRoot, "netns")
			netCfg.HostNetNSRoot = filepath.Join(stateRoot, "host-netns")
			manager, err := fastletnetwork.NewManager(netCfg, &fakeNetworkDriver{}, newMemoryStateStore())
			require.NoError(t, err)
			require.NoError(t, manager.Initialize(t.Context()))
			t.Cleanup(func() { require.NoError(t, manager.Close(context.Background())) })
			assembled, err := OpenBackend(t.Context(), BackendConfig{
				Profile: runtimecatalog.RuntimeProfile{
					Name: apiv1alpha2.RuntimeFirecracker, Firecracker: &cfg,
					Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
				},
				FastletPodUID:  pod,
				NetworkManager: manager,
				RuntimeCgroups: cg,
				CheckStorage:   func(context.Context, string) error { return nil },
				KillProcess:    killPID,
			})
			require.NoError(t, err)
			defer func() { _ = assembled.Close() }()

			spec := fastletapi.RuntimeSandboxConfig{
				Identity: fastletapi.SandboxIdentity{
					SandboxUID: "sandbox-1", Namespace: "tenant-a", Name: "sandbox-1",
					FastletPodUID: pod, InstanceGeneration: 1, RuntimeInstanceID: "rt-1", AssignmentAttempt: 1,
				},
				Desired: fastletapi.SandboxDesiredSpec{Image: "example.com/app:v1", RootfsBootDigest: "pinned"},
			}
			id := spec.Identity
			alloc, err := manager.Acquire(t.Context(), fastletnetwork.Owner{
				SandboxUID: id.SandboxUID, SandboxName: id.Name, SandboxNamespace: id.Namespace,
				InstanceGeneration: id.InstanceGeneration, RuntimeInstanceID: id.RuntimeInstanceID,
				AssignmentAttempt: id.AssignmentAttempt,
			})
			require.NoError(t, err)
			dir, err := ensureSandboxDir(stateRoot, id.SandboxUID)
			require.NoError(t, err)
			socket := filepath.Join(dir, "api.sock")
			state := &SandboxState{Phase: PhaseStarting, Config: spec, APIAddress: socket}
			state.Allocation.Network = fastletapi.NetworkAllocation{
				SlotID: alloc.ID, NamespacePath: alloc.NetNSPath, IP: alloc.IP,
				Gateway: alloc.Gateway, DNSPath: alloc.DNSPath, PrivateCIDR: alloc.PrivateCIDR, HostVeth: alloc.HostVeth,
			}
			require.NoError(t, saveState(dir, state))
			leaf, err := cg.EnsureSandbox(id.SandboxUID, podcgroup.SandboxLimits{CPU: resource.MustParse("1"), CPURequest: resource.MustParse("1"), PIDs: 128})
			require.NoError(t, err)
			t.Cleanup(func() {
				pids, _, _ := cg.SandboxProcesses(id.SandboxUID)
				for _, pid := range pids {
					_ = killPID(pid)
				}
			})
			child := exec.Command(os.Args[0], "-test.run=^TestPIDLessOverrideLauncherCrash$")
			child.Env = append(os.Environ(), "FSB_TEST_OVERRIDE_CRASH_LEAF="+leaf, "FSB_TEST_OVERRIDE_CRASH_SOCKET="+socket, "FSB_TEST_OVERRIDE_CRASH_AFTER_LAUNCH="+strconv.FormatBool(point == "after-launch"))
			output, err := child.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, string(output))
			require.Equal(t, syscall.SIGKILL, exit.ProcessState.Sys().(syscall.WaitStatus).Signal(), string(output))
			pids, exists, err := cg.SandboxProcesses(id.SandboxUID)
			require.NoError(t, err)
			require.True(t, exists)
			if point == "after-launch" {
				require.NotEmpty(t, pids)
			} else {
				require.Empty(t, pids)
			}
			_, err = assembled.Backend.Runtime.Recover(t.Context(), nil)
			require.NoError(t, err)
			require.NoDirExists(t, leaf)
			require.NoDirExists(t, dir)
			require.Zero(t, manager.Snapshot().Bound)
		})
	}
}

func TestRootfsDeadCaptureAbortsWithoutGuestOrDevice(t *testing.T) {
	for _, phase := range []capturePhase{captureFreezing, captureQuarantined} {
		t.Run(string(phase), func(t *testing.T) {
			root := t.TempDir()
			engine := NewVMMEngine(VMMEngineConfig{
				Config: firecrackerConfigForTest(t, root),
				PodUID: "pod",
			})
			owner := fastletapi.SandboxIdentity{SandboxUID: "source", FastletPodUID: "pod", Namespace: "test"}
			directory := filepath.Join(root, sandboxStateDir, "source")
			require.NoError(t, os.MkdirAll(directory, 0o700))
			command := exec.Command("true")
			require.NoError(t, command.Run())
			state := &SandboxState{PID: command.Process.Pid, Phase: PhaseRunning, Config: fastletapi.RuntimeSandboxConfig{Identity: owner}}
			require.NoError(t, saveState(directory, state))
			fixture := &captureFixture{}
			request := fixture.transaction().Request
			staging := snapshotStagingPath(root, "pod", request.OperationID, true)
			require.NoError(t, os.MkdirAll(staging, 0o700))
			journal, err := newCaptureJournal(filepath.Join(directory, "rootfs-capture"), captureRecord{Owner: &owner, Incarnation: "dead", Device: "/nonexistent/device", Staging: staging, Request: request})
			require.NoError(t, err)
			journal.record.Phase = phase
			require.NoError(t, journal.persist())
			vm := directvm.VMRef{Identity: owner, Dir: directory}
			require.NoError(t, engine.RecoverCapture(t.Context(), vm))
			require.NoDirExists(t, staging)
			saved, err := loadCaptureJournal(journal.directory)
			require.NoError(t, err)
			require.Equal(t, captureAborted, saved.record.Phase)
			require.Error(t, saved.Record(captureRecovering))
			require.NoError(t, engine.RecoverCapture(t.Context(), vm))
		})
	}
}

func TestRootfsLiveCaptureIsNotDeclaredDead(t *testing.T) {
	absent, err := capturePIDAbsent(os.Getpid())
	require.NoError(t, err)
	require.False(t, absent)
	_, err = capturePIDAbsent(0)
	require.Error(t, err)
}

func TestRootfsProcessIdentityFencesSocketReuse(t *testing.T) {
	socket := startFakeFirecracker(t, func(http.ResponseWriter, *http.Request) {})
	first, err := captureProcessIdentity(t.Context(), socket, os.Getpid())
	require.NoError(t, err)
	second, err := captureProcessIdentity(t.Context(), socket, os.Getpid())
	require.NoError(t, err)
	require.Equal(t, first, second)
	_, err = captureProcessIdentity(t.Context(), socket, os.Getpid()+1)
	require.ErrorContains(t, err, "recorded VMM PID")
}

func TestRootfsRuntimeRecoveryAbortsExitedQuarantine(t *testing.T) {
	root := t.TempDir()
	cfg := firecrackerConfigForTest(t, root)
	owner := fastletapi.SandboxIdentity{
		SandboxUID: "exited", FastletPodUID: "pod", Namespace: "test", Name: "exited",
		InstanceGeneration: 1, RuntimeInstanceID: "rt-1", AssignmentAttempt: 1,
	}
	assembled, err := OpenBackend(t.Context(), BackendConfig{
		Profile: runtimecatalog.RuntimeProfile{
			Name: apiv1alpha2.RuntimeFirecracker, Firecracker: &cfg,
			Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
		},
		FastletPodUID: "pod",
		CheckStorage:  func(context.Context, string) error { return nil },
	})
	require.NoError(t, err)
	defer func() { _ = assembled.Close() }()

	dir, err := ensureSandboxDir(root, owner.SandboxUID)
	require.NoError(t, err)
	process := exec.Command("true")
	require.NoError(t, process.Run())
	state := &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{Identity: owner},
		PID:    process.Process.Pid, APIAddress: "/absent/socket", Phase: PhaseRunning,
		Direct: &directInstanceEnvelope{
			Attempt:          directvm.VMRef{Identity: owner, Dir: dir, ControlEndpoint: "/absent/socket"},
			Phase:            directvm.InstancePhaseRunning,
			RecoveryRequired: true,
			CaptureFenced:    true,
		},
	}
	require.NoError(t, saveState(dir, state))
	fixture := &captureFixture{}
	req := fixture.transaction().Request
	staging := snapshotStagingPath(root, "pod", req.OperationID, true)
	require.NoError(t, os.MkdirAll(staging, 0o700))
	j, err := newCaptureJournal(filepath.Join(dir, "rootfs-capture"), captureRecord{Owner: &owner, Incarnation: "dead", Device: "/absent/device", Staging: staging, Request: req})
	require.NoError(t, err)
	require.NoError(t, j.Quarantine(errors.New("resume lost")))

	// No startup recovery, API client, or live device is available.
	require.NoError(t, assembled.Backend.Capabilities.LiveRecovery.ReconcileSandbox(t.Context(), owner))
	observed, err := assembled.Backend.Runtime.InspectSandbox(t.Context(), owner)
	require.NoError(t, err)
	require.False(t, observed.RecoveryRequired)
	require.NoDirExists(t, staging)
	require.NoError(t, assembled.Backend.Capabilities.LiveRecovery.ReconcileSandbox(t.Context(), owner))
	j, err = loadCaptureJournal(j.directory)
	require.NoError(t, err)
	require.Equal(t, captureAborted, j.record.Phase)
}

func TestRootfsDeleteReconcilesCaptureBeforeCleanup(t *testing.T) {
	root := t.TempDir()
	cfg := firecrackerConfigForTest(t, root)
	owner := fastletapi.SandboxIdentity{
		SandboxUID: "sandbox-1", FastletPodUID: "pod-1", Namespace: "tenant-a", Name: "sandbox-1",
		InstanceGeneration: 1, RuntimeInstanceID: "rt-1", AssignmentAttempt: 1,
	}
	var killed []int
	assembled, err := OpenBackend(t.Context(), BackendConfig{
		Profile: runtimecatalog.RuntimeProfile{
			Name: apiv1alpha2.RuntimeFirecracker, Firecracker: &cfg,
			Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
		},
		FastletPodUID: owner.FastletPodUID,
		CheckStorage:  func(context.Context, string) error { return nil },
		KillProcess:   func(pid int) error { killed = append(killed, pid); return nil },
	})
	require.NoError(t, err)
	defer func() { _ = assembled.Close() }()

	directory, err := ensureSandboxDir(root, owner.SandboxUID)
	require.NoError(t, err)
	process := exec.Command("sleep", "60")
	require.NoError(t, process.Start())
	t.Cleanup(func() { _ = process.Process.Kill(); _ = process.Wait() })
	state := &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{Identity: owner},
		PID:    process.Process.Pid, APIAddress: "/absent/socket", Phase: PhaseRunning,
		Direct: &directInstanceEnvelope{
			Attempt:          directvm.VMRef{Identity: owner, Dir: directory, ControlEndpoint: "/absent/socket"},
			Phase:            directvm.InstancePhaseRunning,
			RecoveryRequired: true,
			CaptureFenced:    true,
		},
	}
	require.NoError(t, saveState(directory, state))
	f := &captureFixture{}
	req := f.transaction().Request
	staging := snapshotStagingPath(root, owner.FastletPodUID, req.OperationID, true)
	require.NoError(t, os.MkdirAll(staging, 0o700))
	j, err := newCaptureJournal(filepath.Join(directory, "rootfs-capture"), captureRecord{Owner: &owner, Incarnation: "source", Device: "/absent/device", Staging: staging, Request: req})
	require.NoError(t, err)
	require.NoError(t, j.Quarantine(errors.New("resume response lost")))

	// A failed transport probe is not evidence of death. Retain every resource.
	require.Error(t, assembled.Backend.Runtime.DeleteSandbox(t.Context(), owner))
	require.DirExists(t, staging)
	require.Empty(t, killed)
	require.NoError(t, process.Process.Kill())
	_ = process.Wait()
	// A retry after independently proven exit must abort the capture and delete,
	// without depending on a Guest channel or a Fastlet restart.
	require.NoError(t, assembled.Backend.Runtime.DeleteSandbox(t.Context(), owner))
	require.NoDirExists(t, staging)
	require.NoDirExists(t, directory)
}

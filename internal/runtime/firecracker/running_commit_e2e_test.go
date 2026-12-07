//go:build linux && firecracker

package firecracker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

// Kill a separate process running the real DirectVM backend. A file barrier
// lets the parent select the exact snapshot load or Running commit boundary.
func TestFirecrackerRunningCommitRecoveryE2E(t *testing.T) {
	template := os.Getenv("FC_OCI_TEMPLATE_REF")
	root := os.Getenv("FSB_TEST_RUNNING_RECOVERY_DIR")
	if template == "" || root == "" {
		t.Skip("requires an OCI Full template and disposable Linux/KVM state")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	if child := os.Getenv("FSB_TEST_RUNNING_RECOVERY_CHILD"); child != "" {
		runFirecrackerRecoveryChild(t, ctx, root, template, child)
		return
	}

	for _, boundary := range []string{"before-load", "before", "after", "capture-intent", "capture-paused", "capture-terminal"} {
		t.Run(boundary, func(t *testing.T) {
			stateDir, err := os.MkdirTemp(root, boundary+"-")
			require.NoError(t, err)
			marker := filepath.Join(stateDir, "kill-now")
			output, err := os.Create(filepath.Join(stateDir, "create.log"))
			require.NoError(t, err)
			defer output.Close()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.v", "-test.run", "^TestFirecrackerRunningCommitRecoveryE2E$")
			cmd.Env = append(os.Environ(), "FSB_TEST_RUNNING_RECOVERY_CHILD="+boundary, "FSB_TEST_RUNNING_RECOVERY_DIR="+stateDir)
			cmd.Stdout, cmd.Stderr = output, output
			require.NoError(t, cmd.Start())
			t.Cleanup(func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			})
			require.Eventually(t, func() bool {
				_, err := os.Stat(marker)
				return err == nil
			}, 45*time.Second, 25*time.Millisecond, "child must reach the %s boundary; logs at %s", boundary, output.Name())

			spec := firecrackerRecoverySpec(stateDir, template)
			sandboxID := spec.Identity.SandboxUID
			runtimeDir := filepath.Join(stateDir, sandboxStateDir, sandboxID)
			original, err := loadState(runtimeDir)
			require.NoError(t, err)
			if boundary == "before" || boundary == "before-load" {
				require.Equal(t, PhaseStarting, original.Phase)
			} else {
				require.Equal(t, PhaseRunning, original.Phase)
			}
			require.Positive(t, original.PID)
			live := NewClient(original.APIAddress)
			defer live.Close()
			phase, err := live.VMState(ctx)
			require.NoError(t, err)
			switch boundary {
			case "before-load":
				require.Contains(t, []string{"Not started", "NotStarted"}, phase)
			case "capture-paused":
				require.Equal(t, vmPaused, phase)
			default:
				require.Equal(t, vmRunning, phase)
			}

			require.NoError(t, cmd.Process.Kill())
			var killed *exec.ExitError
			require.ErrorAs(t, cmd.Wait(), &killed)
			require.Equal(t, syscall.SIGKILL, killed.Sys().(syscall.WaitStatus).Signal())

			driver, network := newFirecrackerRecoveryDriver(t, ctx, stateDir, spec.Identity.FastletPodUID)
			defer network.Close(context.Background())
			defer driver.Close()
			backend := driver.Backend()
			defer backend.Runtime.DeleteSandbox(context.Background(), spec.Identity.InstanceRef())
			layout := ociSandboxLayout(driver.ociRoot(), sandboxID)
			attachedBefore, err := layout.ReadState()
			require.NoError(t, err)
			require.NotEmpty(t, attachedBefore.Rootfs.Path)
			diskBefore, err := os.Stat(attachedBefore.Rootfs.Path)
			require.NoError(t, err)

			if original.CaptureFence != nil {
				observed, err := backend.Runtime.InspectSandbox(ctx, spec.Identity.InstanceRef())
				require.NoError(t, err)
				require.True(t, observed.RecoveryRequired)
				_, err = backend.Runtime.GetAccessDescriptor(ctx, spec.Identity.InstanceRef())
				require.ErrorIs(t, err, runtimecontract.ErrNetworkUnavailable)
				stale := spec.Identity
				stale.AssignmentAttempt--
				require.ErrorIs(t, backend.Runtime.DeleteSandbox(ctx, stale.InstanceRef()), runtimecontract.ErrSandboxIdentityMismatch)
			}
			inventory, err := backend.Runtime.Recover(ctx, nil)
			require.NoError(t, err)
			if boundary == "before-load" {
				require.Empty(t, inventory.Sandboxes)
				require.True(t, driver.recordedVMMExited(original))
				require.NoDirExists(t, runtimeDir)
				require.NoDirExists(t, layout.Home)
				_, stillBound := network.Lookup(sandboxID)
				require.False(t, stillBound)
				t.Logf("before snapshot load: confirmed PID %d exited, then released slot %s and attachment %s",
					original.PID, original.Allocation.Network.SlotID, attachedBefore.Rootfs.Path)
				return
			}
			require.Len(t, inventory.Sandboxes, 1)
			recovered := inventory.Sandboxes[0]
			require.Equal(t, spec.Identity, recovered.Config.Identity)
			require.Equal(t, original.PID, recovered.PID)
			if original.CaptureFence != nil {
				onDisk, err := loadState(runtimeDir)
				require.NoError(t, err)
				require.Nil(t, onDisk.CaptureFence)
				require.False(t, recovered.RecoveryRequired)
				phase, err := live.VMState(ctx)
				require.NoError(t, err)
				require.Equal(t, vmRunning, phase)
				t.Logf("recovered operation %s on VM PID %d; access gated until fence cleared", original.CaptureFence.OperationID, original.PID)
			}
			slot, ok := network.Lookup(sandboxID)
			require.True(t, ok)
			require.Equal(t, original.Allocation.Network.SlotID, slot.ID)
			require.Equal(t, spec.Identity.RuntimeInstanceID, slot.Owner.RuntimeInstanceID)
			attachedAfter, err := layout.ReadState()
			require.NoError(t, err)
			diskAfter, err := os.Stat(attachedAfter.Rootfs.Path)
			require.NoError(t, err)
			require.True(t, os.SameFile(diskBefore, diskAfter))

			if boundary == "before" {
				assertHeldRestore(t, ctx, backend, spec, recovered, original.PID)
				onDisk, err := loadState(runtimeDir)
				require.NoError(t, err)
				require.Equal(t, PhaseStarting, onDisk.Phase)
				require.NotEmpty(t, onDisk.BootRecoveryError)
				phase, err := live.VMState(ctx)
				require.NoError(t, err)
				require.Equal(t, vmRunning, phase)
				t.Logf("before Running commit: Recover, Reconcile and Ensure held PID %d, slot %s and device %s with access fenced",
					original.PID, slot.ID, attachedAfter.Rootfs.Path)
			} else {
				require.Equal(t, runtimecontract.RuntimeRunning, recovered.Observation)
				if boundary == "after" && attachedAfter.SharedSnapfiles != "" {
					t.Run("missing-snapfiles-lease", func(t *testing.T) {
						path := filepath.Join(layout.Home, "state.json")
						original, err := os.ReadFile(path)
						require.NoError(t, err)
						var ownership map[string]json.RawMessage
						require.NoError(t, json.Unmarshal(original, &ownership))
						delete(ownership, "shared_snapfiles")
						damaged, err := json.Marshal(ownership)
						require.NoError(t, err)
						t.Cleanup(func() { require.NoError(t, os.WriteFile(path, original, 0600)) })
						require.NoError(t, os.WriteFile(path, damaged, 0600))
						_, err = backend.Runtime.Recover(ctx, nil)
						require.ErrorContains(t, err, "missing snapfiles lease")
						require.FileExists(t, attachedAfter.Rootfs.Path)
						t.Logf("missing shared lease rejected with original rootfs %s and PID %d", attachedAfter.Rootfs.Path, recovered.PID)
					})
					_, err = backend.Runtime.Recover(ctx, nil)
					require.NoError(t, err)
				}
				replayed, err := backend.Runtime.EnsureSandbox(ctx, runtimecontract.SpecFromInput(ensureInput(spec)))
				require.NoError(t, err)
				require.Equal(t, original.PID, replayed.PID)
				_, err = backend.Runtime.GetAccessDescriptor(ctx, spec.Identity.InstanceRef())
				require.NoError(t, err)
			}
			t.Logf("SIGKILL %s durable Running: child=%d VM=%d phase=%s slot=%s disk=%s owner=%s", boundary,
				cmd.Process.Pid, recovered.PID, recovered.Observation, slot.ID, attachedAfter.Rootfs.Path, slot.Owner.RuntimeInstanceID)
			require.NoError(t, backend.Runtime.DeleteSandbox(ctx, spec.Identity.InstanceRef()))
			_, found := network.Lookup(sandboxID)
			require.False(t, found)
			require.NoDirExists(t, layout.Home)
			require.NoDirExists(t, runtimeDir)
		})
	}
}

func firecrackerRecoverySpec(root, image string) *fastletapi.RuntimeSandboxConfig {
	spec := ociChainSpec("running-recovery-" + filepath.Base(root))
	spec.Identity.SandboxUID = "boot-commit-" + filepath.Base(root)
	spec.Identity.Name = spec.Identity.SandboxUID
	spec.Desired.Image = image
	return spec
}

func assertHeldRestore(t *testing.T, ctx context.Context, backend runtimecontract.Backend, spec *fastletapi.RuntimeSandboxConfig, recovered *runtimecontract.Sandbox, pid int) {
	t.Helper()
	require.Equal(t, runtimecontract.RuntimeUnknown, recovered.Observation)
	require.True(t, recovered.BootRecoveryPending)
	require.ErrorContains(t, backend.Capabilities.LiveRecovery.ReconcileSandbox(ctx, spec.Identity), "boot could not be verified")
	again, err := backend.Runtime.EnsureSandbox(ctx, runtimecontract.SpecFromInput(ensureInput(spec)))
	require.NoError(t, err)
	require.Equal(t, spec.Identity, again.Config.Identity)
	require.Equal(t, pid, again.PID)
	require.Equal(t, runtimecontract.RuntimeUnknown, again.Observation)
	require.True(t, again.RecoveryRequired)
	_, err = backend.Runtime.GetAccessDescriptor(ctx, spec.Identity.InstanceRef())
	require.ErrorIs(t, err, runtimecontract.ErrNetworkUnavailable)
}

func newFirecrackerRecoveryDriver(t *testing.T, ctx context.Context, root, pod string) (*Driver, *fastletnetwork.Manager) {
	t.Helper()
	profile := runtimecatalog.RuntimeProfile{
		Name: apiv1alpha2.RuntimeFirecracker, ProfileHash: "e2e-profile",
		Firecracker: &runtimecatalog.FirecrackerConfig{
			BinaryPath: os.Getenv("FC_BINARY"), KernelPath: os.Getenv("FC_KERNEL"), StateRoot: root,
			RootfsPath: "/unused-oci-rootfs", DefaultVCPUs: 1, DefaultMemory: "512Mi", BootTimeoutSeconds: 30,
		},
		Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
	}
	driver, err := New(profile)
	require.NoError(t, err)
	networkRoot := filepath.Join(root, "network")
	var counter atomic.Int64
	network, err := fastletnetwork.NewManager(fastletnetwork.Config{
		Capacity: 1, PodUID: pod, StateRoot: networkRoot, NetNSRoot: "/run/netns", HostNetNSRoot: "/run/fast-sandbox/netns",
		IDGenerator: func() (string, error) { return fmt.Sprintf("crash-%d-%d", os.Getpid(), counter.Add(1)), nil },
		Now:         time.Now, ReplenishTimeout: time.Minute,
	}, fastletnetwork.NewGuestVMNetNSDriver(fastletnetwork.LinuxDriverConfig{}), fastletnetwork.NewFileStateStore(networkRoot))
	require.NoError(t, err)
	require.NoError(t, network.Initialize(ctx))
	driver.SetFastletPodUID(pod)
	driver.SetNetworkManager(network)
	require.NoError(t, driver.Initialize(ctx, ""))
	return driver, network
}

func runFirecrackerRecoveryChild(t *testing.T, ctx context.Context, root, image, boundary string) {
	t.Helper()
	spec := firecrackerRecoverySpec(root, image)
	driver, _ := newFirecrackerRecoveryDriver(t, ctx, root, spec.Identity.FastletPodUID)
	marker := filepath.Join(root, "kill-now")
	hold := func() error {
		if err := os.WriteFile(marker, nil, 0600); err != nil {
			return err
		}
		<-ctx.Done()
		return errors.New("parent did not kill the owner process")
	}
	if boundary == "before" || boundary == "before-load" {
		driver.newClient = func(socket string) *Client {
			c := NewClient(socket)
			c.httpClient.Transport = runningBoundaryTransport{next: c.httpClient.Transport, hold: hold, beforeLoad: boundary == "before-load"}
			return c
		}
	}
	_, err := driver.Backend().Runtime.EnsureSandbox(ctx, runtimecontract.SpecFromInput(ensureInput(spec)))
	require.NoError(t, err)
	if boundary == "after" {
		require.NoError(t, hold())
		return
	}
	input := &runtimecontract.SnapshotInput{
		Identity: &spec.Identity, SandboxID: spec.Identity.SandboxUID,
		SnapshotID: boundary, Mode: fastletapi.SnapshotModeFull,
	}
	if boundary == "capture-terminal" {
		input.Mode = fastletapi.SnapshotModeRootfsOnly
	}
	require.NoError(t, driver.coordinator().RunCapture(ctx, input, nil, func(ctx context.Context, _ *runtimecontract.SnapshotInput, window directvm.CaptureWindow) error {
		require.NoError(t, window.Enter(ctx))
		directory := filepath.Join(root, sandboxStateDir, input.SandboxID)
		state, err := loadState(directory)
		require.NoError(t, err)
		require.Equal(t, input.SnapshotID, state.CaptureFence.OperationID)
		switch boundary {
		case "capture-paused":
			client := NewClient(state.APIAddress)
			defer client.Close()
			require.NoError(t, client.Pause(ctx))
			require.NoDirExists(t, filepath.Join(directory, "rootfs-capture"))
		case "capture-terminal":
			fixture := &captureFixture{}
			request := fixture.transaction().Request
			request.OperationID = input.SnapshotID
			incarnation, err := captureProcessIdentity(ctx, state.APIAddress, state.PID)
			require.NoError(t, err)
			journal, err := newCaptureJournal(filepath.Join(directory, "rootfs-capture"), captureRecord{
				Owner: &spec.Identity, Incarnation: incarnation,
				Device: "/dev/null", Staging: snapshotStagingPath(root, spec.Identity.FastletPodUID, request.OperationID, true), Request: request,
			})
			require.NoError(t, err)
			require.NoError(t, journal.Record(captureRecovering))
			require.NoError(t, journal.Record(captureRecovered))
		}
		return hold()
	}))
}

type runningBoundaryTransport struct {
	next       http.RoundTripper
	hold       func() error
	beforeLoad bool
}

func (r runningBoundaryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if r.beforeLoad {
		if req.Method == http.MethodPut && req.URL.Path == "/snapshot/load" {
			return nil, r.hold()
		}
		return r.next.RoundTrip(req)
	}
	resp, err := r.next.RoundTrip(req)
	if err != nil || req.Method != http.MethodGet || req.URL.Path != "/" || resp.StatusCode != http.StatusOK {
		return resp, err
	}
	raw, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(raw))
	var state instanceInfoResponse
	if err := json.Unmarshal(raw, &state); err == nil && state.State == vmRunning {
		return nil, r.hold()
	}
	return resp, nil
}

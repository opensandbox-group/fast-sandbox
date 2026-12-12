package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/guestcontrol"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

type backendPublishAgent struct {
	fakeAgentClient
	mu         sync.Mutex
	onPublish  func(dir string)
	publishErr error
	published  []struct {
		kind string
		key  string
	}
}

func (a *backendPublishAgent) Health(context.Context) error { return nil }

func (a *backendPublishAgent) PublishImage(_ context.Context, _, kind, key, dir string) (PublishOutcome, error) {
	a.mu.Lock()
	onPub := a.onPublish
	pubErr := a.publishErr
	a.mu.Unlock()
	if onPub != nil {
		onPub(dir)
	}
	if pubErr != nil {
		return PublishOutcome{}, pubErr
	}
	raw, err := os.ReadFile(filepath.Join(dir, snapshotManifestName))
	if err != nil {
		return PublishOutcome{}, err
	}
	digest := artifacts.SHA256Of(raw)
	a.mu.Lock()
	a.published = append(a.published, struct {
		kind string
		key  string
	}{kind: kind, key: key})
	a.mu.Unlock()
	return PublishOutcome{
		ManifestRef:    fmt.Sprintf("s3://bucket/publish/%s/manifest.json", digest),
		ArtifactDigest: digest,
	}, nil
}

type recordingCmdRunner struct {
	mu       sync.Mutex
	commands [][]string
}

func (r *recordingCmdRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.commands = append(r.commands, append([]string{name}, args...))
	return nil, nil
}

func testFirecrackerProfile(stateRoot, vmmDir string) runtimecatalog.RuntimeProfile {
	return runtimecatalog.RuntimeProfile{
		Name:            apiv1alpha2.RuntimeFirecracker,
		ProfileHash:     "fc-profile-hash-test",
		Driver:          runtimecatalog.DriverKindFirecracker,
		ResidualProcess: runtimecatalog.ResidualProcessFirecracker,
		Capabilities:    runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
		Firecracker: &runtimecatalog.FirecrackerConfig{
			BinaryPath:         "/usr/local/bin/firecracker",
			VMMDir:             vmmDir,
			RootfsPath:         filepath.Join(stateRoot, "base-rootfs.img"),
			StateRoot:          stateRoot,
			DefaultVCPUs:       2,
			DefaultMemory:      "512Mi",
			BootTimeoutSeconds: 5,
		},
	}
}

func newTestMultiSlotNetworkManager(t *testing.T, capacity int) *fastletnetwork.Manager {
	t.Helper()
	root := t.TempDir()
	var seq atomic.Int64
	manager, err := fastletnetwork.NewManager(fastletnetwork.Config{
		Capacity:      capacity,
		PodUID:        "pod-1",
		PrivateCIDR:   "172.30.0.0/24",
		StateRoot:     root,
		NetNSRoot:     filepath.Join(root, "netns"),
		HostNetNSRoot: filepath.Join(root, "host-netns"),
		IDGenerator: func() (string, error) {
			return fmt.Sprintf("slot-%d", seq.Add(1)), nil
		},
		Now: func() time.Time { return time.Unix(1720000000, 0) },
	}, fakeNetworkDriver{}, newMemoryStateStore())
	require.NoError(t, err)
	require.NoError(t, manager.Initialize(context.Background()))
	t.Cleanup(func() { require.NoError(t, manager.Stop(context.Background())) })
	return manager
}

func TestOpenBackendCapabilitiesAndWiring(t *testing.T) {
	stateRoot := t.TempDir()
	vmmDir := filepath.Join(stateRoot, "vmm")
	require.NoError(t, os.MkdirAll(vmmDir, 0o750))

	prevVMMDir, prevStateRoot := standardVMMDir, standardFirecrackerStateRoot
	t.Cleanup(func() {
		standardVMMDir = prevVMMDir
		standardFirecrackerStateRoot = prevStateRoot
	})

	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	standardVMMDir = vmmDir
	standardFirecrackerStateRoot = stateRoot

	netMgr := newTestMultiSlotNetworkManager(t, 2)
	assembled, err := OpenBackend(context.Background(), BackendConfig{
		Profile:           testFirecrackerProfile(stateRoot, vmmDir),
		FastletPodUID:     "pod-1",
		FastletNamespace:  "default",
		NetworkManager:    netMgr,
		BoundedRootfsBoot: true,
		CheckStorage:      func(context.Context, string) error { return nil },
		Stat:              func(string) (os.FileInfo, error) { return nil, nil },
		ImageGCInterval:   time.Hour,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, assembled.Close()) })

	// Verify NodeCapabilities reflect topology, BoundedRootfsBoot, and OCI flag.
	caps := assembled.Backend.Capabilities
	assert.True(t, caps.Node.RootfsOnlySnapshots)
	assert.True(t, caps.Node.NativeRootfsOnlySnapshots)
	assert.True(t, caps.Node.RootfsBootCreate)
	assert.True(t, caps.Node.PublishingLocalConsume)

	// Verify all expected Backend.Capabilities fields are wired non-nil.
	assert.NotNil(t, assembled.Backend.Runtime)
	assert.NotNil(t, caps.Snapshots)
	assert.NotNil(t, caps.Access)
	assert.NotNil(t, caps.LiveRecovery)
	assert.NotNil(t, caps.TerminalFailure)
	assert.NotNil(t, caps.Cache)
	assert.NotNil(t, caps.ImageDelivery)
	assert.NotNil(t, caps.CheckpointDelivery)
	assert.NotNil(t, caps.ResourceAdmission)
	assert.NotNil(t, caps.SnapshotPublishRecovery)
	assert.NotNil(t, caps.SnapshotPins)
	assert.NotNil(t, assembled.Probe)
	assert.NotNil(t, assembled.Close)

	assert.True(t, caps.ResourceAdmission.RuntimeResourceAvailable())

	// Relocated topology disables NativeRootfsOnlySnapshots, and BoundedRootfsBoot=false disables RootfsBootCreate.
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
	relocatedRoot := t.TempDir()
	relocated, err := OpenBackend(context.Background(), BackendConfig{
		Profile:           testFirecrackerProfile(relocatedRoot, ""),
		FastletPodUID:     "pod-1",
		FastletNamespace:  "default",
		BoundedRootfsBoot: false,
		CheckStorage:      func(context.Context, string) error { return nil },
		Stat:              func(string) (os.FileInfo, error) { return nil, nil },
		ImageGCInterval:   time.Hour,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, relocated.Close()) })

	assert.True(t, relocated.Backend.Capabilities.Node.RootfsOnlySnapshots)
	assert.False(t, relocated.Backend.Capabilities.Node.NativeRootfsOnlySnapshots)
	assert.False(t, relocated.Backend.Capabilities.Node.RootfsBootCreate)
	assert.False(t, relocated.Backend.Capabilities.Node.PublishingLocalConsume)
	assert.True(t, relocated.Probe(context.Background()).Ready())

	// A native (OCI-disabled) node advertises PublishingLocalConsume when a
	// runtime-agent is configured: the prepare protocol plus the pre-publish
	// image-cache commit pin artifacts locally before the upload.
	native, err := OpenBackend(context.Background(), BackendConfig{
		Profile:           testFirecrackerProfile(relocatedRoot, ""),
		FastletPodUID:     "pod-1",
		FastletNamespace:  "default",
		AgentSocket:       filepath.Join(relocatedRoot, "agent.sock"),
		BoundedRootfsBoot: false,
		CheckStorage:      func(context.Context, string) error { return nil },
		Stat:              func(string) (os.FileInfo, error) { return nil, nil },
		ImageGCInterval:   time.Hour,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, native.Close()) })
	assert.True(t, native.Backend.Capabilities.Node.PublishingLocalConsume)
}

func TestOpenBackendCloseAndFailureNoLeak(t *testing.T) {
	t.Run("close_is_idempotent_kills_tracked_processes_and_stops_gc", func(t *testing.T) {
		stateRoot := t.TempDir()
		server := newVMMFakeServer(t)
		launcher := &vmmFakeLauncher{}
		netMgr := newTestMultiSlotNetworkManager(t, 2)
		kernel := filepath.Join(stateRoot, "vmlinux")
		require.NoError(t, os.WriteFile(kernel, []byte("kernel-bytes"), 0o644))
		seedNativeCacheEntry(t, stateRoot, "app:close", testBootManifestDoc(t, true, nil), true, true)

		t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
		baseGoroutines := runtime.NumGoroutine()

		assembled, err := OpenBackend(context.Background(), BackendConfig{
			Profile:                 testFirecrackerProfile(stateRoot, ""),
			FastletPodUID:           "pod-1",
			FastletNamespace:        "tenant-a",
			NetworkManager:          netMgr,
			CheckStorage:            func(context.Context, string) error { return nil },
			ProcessRunner:           launcher,
			NewClient:               func(string) *Client { return NewClient(server.socket) },
			WaitSocket:              func(context.Context, string, time.Duration) error { return nil },
			VerifyBinaryVersion:     func(context.Context, string) (string, error) { return managedRootfsCaptureVersion, nil },
			FixedFirecrackerVersion: func() string { return managedRootfsCaptureVersion },
			ResolveRootfsKernel:     func(artifacts.VMManifest) (string, error) { return kernel, nil },
			ImageGCInterval:         20 * time.Millisecond,
		})
		require.NoError(t, err)

		id := testIdentity("sb-close-1")
		_, err = assembled.Backend.Runtime.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{
			Sandbox: fastletapi.RuntimeSandboxConfig{
				Identity: id,
				Desired:  fastletapi.SandboxDesiredSpec{Image: "app:close"},
				Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi", PIDs: 256},
			},
		})
		require.NoError(t, err)
		require.Len(t, launcher.procs, 1)
		assert.False(t, launcher.procs[0].killed.Load())

		require.NoError(t, assembled.Close())
		assert.True(t, launcher.procs[0].killed.Load(), "Close must kill tracked microVM processes")
		// Second Close must be a safe, idempotent no-op.
		require.NoError(t, assembled.Close())

		// Allow goroutine scheduler to wind down and confirm GC worker exited.
		require.Eventually(t, func() bool {
			return runtime.NumGoroutine() <= baseGoroutines+2
		}, time.Second, 10*time.Millisecond)
	})

	t.Run("construction_failure_does_not_leak_gc_goroutine", func(t *testing.T) {
		t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
		baseGoroutines := runtime.NumGoroutine()

		_, err := OpenBackend(context.Background(), BackendConfig{
			Profile:      testFirecrackerProfile(t.TempDir(), ""),
			CheckStorage: func(context.Context, string) error { return errors.New("reflink unsupported") },
		})
		require.Error(t, err)

		require.Eventually(t, func() bool {
			return runtime.NumGoroutine() <= baseGoroutines+1
		}, 500*time.Millisecond, 10*time.Millisecond)
	})
}

func TestFirecrackerBackendAdapters(t *testing.T) {
	t.Run("local_storage_adapter_round_trip", func(t *testing.T) {
		root := t.TempDir()
		src := filepath.Join(root, "cached-rootfs.img")
		require.NoError(t, os.WriteFile(src, []byte("cached-image-data"), 0o640))

		adapter := &localStorageAdapter{storage: NewLocalFileStorage(), stateRoot: root}
		diskRef := directvm.DiskRef{Identity: testIdentity("sb-disk-1")}

		attached, err := adapter.Prepare(context.Background(), diskRef, directvm.ArtifactRef{Ref: src})
		require.NoError(t, err)
		assert.FileExists(t, attached.Path)
		assert.NotNil(t, attached.Cutter)

		recovered, err := adapter.Recover(context.Background(), attached.Ref)
		require.NoError(t, err)
		assert.Equal(t, attached.Path, recovered.Path)

		staging := filepath.Join(root, "staging")
		cut, err := adapter.CutRootFS(context.Background(), attached.Ref, staging)
		require.NoError(t, err)
		assert.FileExists(t, cut.Ref)
		assert.Equal(t, ArtifactProviderNative, cut.Provider)
		assert.Empty(t, cut.Digest, "SHA-256 hashing is deferred outside the VM pause window")
		assert.Equal(t, int64(len("cached-image-data")), cut.SizeBytes)

		require.NoError(t, adapter.Release(context.Background(), attached.Ref))
		assert.NoFileExists(t, attached.Path)
	})

	t.Run("guest_infra_adapter_delivers_offline_and_preserves_restore_guest_copy", func(t *testing.T) {
		runner := &recordingCmdRunner{}
		deliverer := NewGuestInfraDeliverer(runner)
		deliverer.ensureLoopDevices = func() error { return nil }
		deliverer.mkTempDir = func() (string, error) { return t.TempDir(), nil }
		adapter := &guestInfraAdapter{deliverer: deliverer}

		prepared := fastletinfra.PreparedInstance{
			Mounts: []fastletinfra.Mount{{GuestSource: "/opt/infra/bin", Destination: "/usr/local/bin/infra"}},
		}
		fileDisk := directvm.DiskAttachment{
			Ref:  directvm.DiskRef{Provider: ArtifactProviderNative},
			Path: "/var/lib/fc/rootfs.img",
		}
		ociDisk := directvm.DiskAttachment{
			Ref:  directvm.DiskRef{Provider: ArtifactProviderOCI},
			Path: "/dev/ublkb0",
		}

		require.NoError(t, adapter.DeliverOffline(context.Background(), directvm.VMRef{}, fileDisk, prepared))
		require.NoError(t, adapter.QualifyRestore(context.Background(), directvm.VMRef{}, directvm.BootParameters{Kind: directvm.BootKindFull}, ociDisk, prepared))

		// First mount uses loop (-o loop) for file disk; restore mount mounts block device directly.
		require.GreaterOrEqual(t, len(runner.commands), 8)
		assert.Equal(t, "mount", runner.commands[0][0])
		assert.Contains(t, runner.commands[0], "-o")
		var sawBlockMount bool
		for _, cmd := range runner.commands {
			if cmd[0] == "mount" && len(cmd) == 3 && cmd[1] == "/dev/ublkb0" {
				sawBlockMount = true
			}
		}
		assert.True(t, sawBlockMount, "QualifyRestore must execute GuestCopy on Full/Checkpoint restore")
	})
}

func TestFirecrackerBackendDirectVMEndToEnd(t *testing.T) {
	stateRoot := t.TempDir()
	vmmDir := filepath.Join(stateRoot, "vmm")
	require.NoError(t, os.MkdirAll(vmmDir, 0o750))

	prevVMMDir, prevStateRoot := standardVMMDir, standardFirecrackerStateRoot
	t.Cleanup(func() {
		standardVMMDir = prevVMMDir
		standardFirecrackerStateRoot = prevStateRoot
	})
	standardVMMDir = vmmDir
	standardFirecrackerStateRoot = stateRoot
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")

	kernel := filepath.Join(stateRoot, "vmlinux")
	require.NoError(t, os.WriteFile(kernel, []byte("vmlinux-e2e"), 0o644))

	// Seed a native RootfsOnly image into local cache.
	baseImage := "e2e-app:rootfs"
	rootfsManifest := testBootManifestDoc(t, true, nil)
	rootfsManifest["machine"].(map[string]any)["pciEnabled"] = true
	rootfsManifest["guestControl"] = map[string]any{
		"protocol":      guestcontrol.Protocol,
		"transport":     "vsock",
		"port":          1234,
		"helperVersion": "v1",
	}
	seedNativeCacheEntry(t, stateRoot, baseImage, rootfsManifest, true, true)

	// Per-endpoint fake Firecracker servers so multiple VMs (and restarts) stay isolated.
	var serversMu sync.Mutex
	servers := make(map[string]*vmmFakeServer)
	serverForEndpoint := func(endpoint string) *vmmFakeServer {
		serversMu.Lock()
		defer serversMu.Unlock()
		if srv, ok := servers[endpoint]; ok {
			return srv
		}
		srv := newVMMFakeServer(t)
		servers[endpoint] = srv
		return srv
	}

	guest := &fakeRootfsGuest{epoch: "e2e-epoch", generation: 1}
	agent := &backendPublishAgent{}
	netMgr := newTestMultiSlotNetworkManager(t, 4)

	openTestBackend := func(t *testing.T, launcher *vmmFakeLauncher, probeFn func(int) error) AssembledBackend {
		t.Helper()
		assembled, err := OpenBackend(context.Background(), BackendConfig{
			Profile:           testFirecrackerProfile(stateRoot, vmmDir),
			FastletPodUID:     "pod-1",
			FastletNamespace:  "tenant-a",
			NetworkManager:    netMgr,
			AgentClient:       agent,
			BoundedRootfsBoot: true,
			CheckStorage:      func(context.Context, string) error { return nil },
			ProcessRunner:     launcher,
			NewClient: func(socketPath string) *Client {
				return NewClient(serverForEndpoint(socketPath).socket)
			},
			WaitSocket: func(context.Context, string, time.Duration) error { return nil },
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return managedRootfsCaptureVersion, nil
			},
			SelectVMM: func(context.Context, string) (*firecrackervmm.Selection, error) {
				return &firecrackervmm.Selection{
					Version:    managedRootfsCaptureVersion,
					BinaryPath: filepath.Join(vmmDir, "versions", managedRootfsCaptureVersion, "firecracker"),
				}, nil
			},
			FixedFirecrackerVersion: func() string { return managedRootfsCaptureVersion },
			ResolveRootfsKernel:     func(artifacts.VMManifest) (string, error) { return kernel, nil },
			HostCPUIdentity: func() artifacts.CPUIdentity {
				return artifacts.CPUIdentity{Vendor: "GenuineIntel", Family: 6, Model: 85, Stepping: 7}
			},
			ProbeProcess: probeFn,
			KillProcess:  func(int) error { return nil },
			SnapshotFree: func(string) int64 { return 20 << 30 },
			SyncGuestClock: func(context.Context, string, int, *artifacts.VMGuestControl, *Client) error {
				return nil
			},
			RootfsCaptureHooks: &rootfsCaptureHooks{
				qualifySource: func(context.Context, *SandboxState, artifacts.VMManifest, *Client) (string, error) {
					return "boot-e2e/4201/1", nil
				},
				openGuest: func(context.Context, *SandboxState, artifacts.VMManifest, *Client) (rootfsCaptureGuest, guestcontrol.Response, error) {
					return guest, guestcontrol.Response{
						Protocol:       guestcontrol.Protocol,
						Epoch:          guest.epoch,
						Generation:     guest.generation,
						HelperVersion:  "v1",
						ProtectedMount: "/",
						Filesystem:     rootfsFilesystem,
						MaxLeaseMillis: 30000,
					}, nil
				},
				buildLease: func(_ *SandboxState, client *Client, _ *os.File, _ captureRecord, j *captureJournal) (rootfsCaptureLease, captureRecoveryTarget) {
					l := &fakeRootfsLease{client: client, journal: j}
					return l, l
				},
				preFlush: func(context.Context, *os.File, bool, string, string) error { return nil },
				flush:    func(*os.File, bool) error { return nil },
				nativeID: func(*os.File) (uint64, uint64, error) { return 1, 777, nil },
			},
			ImageGCInterval: time.Hour,
		})
		require.NoError(t, err)
		return assembled
	}

	launcher1 := &vmmFakeLauncher{}
	assembled := openTestBackend(t, launcher1, func(int) error { return nil })

	ctx := context.Background()
	rt := assembled.Backend.Runtime
	caps := assembled.Backend.Capabilities

	// 1. Cold / RootfsOnly create via DirectVM Coordinator.
	id1 := testIdentity("sb-e2e-1")
	created, err := rt.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: id1,
			Desired:  fastletapi.SandboxDesiredSpec{Image: baseImage},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi", PIDs: 256},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, runtimecontract.ObservationRunningVerified, created.Observation.State)
	assert.Greater(t, created.PID, 0)
	require.Contains(t, launcher1.lastArgs, "--enable-pci")
	booted, err := loadState(filepath.Join(stateRoot, sandboxStateDir, id1.SandboxUID))
	require.NoError(t, err)
	require.True(t, booted.BootPCIEnabled)
	require.NotNil(t, booted.BootMachine)
	require.Equal(t, booted.BootPCIEnabled, booted.BootMachine.PCIEnabled)

	// 2. InspectSandbox confirms verified running.
	inspected, err := rt.InspectSandbox(ctx, id1)
	require.NoError(t, err)
	assert.Equal(t, runtimecontract.ObservationRunningVerified, inspected.Observation.State)

	// 3. GetAccessDescriptor verifies exact identity and bound slot.
	desc, err := caps.Access.GetAccessDescriptor(ctx, id1)
	require.NoError(t, err)
	assert.NotEmpty(t, desc.Address)

	// 4. RootfsOnly template capture -> CutRootFS + agent publish.
	rootfsSnap, err := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id1.SandboxUID,
		Identity:     &id1,
		SnapshotID:   "snap-e2e-rootfs",
		Mode:         fastletapi.SnapshotModeRootfsOnly,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "e2e-tmpl-rootfs",
	})
	require.NoError(t, err)
	assert.Equal(t, fastletapi.SnapshotModeRootfsOnly, rootfsSnap.Mode)
	assert.NotEmpty(t, rootfsSnap.ArtifactDigest)

	// 5. Full template capture -> pause/dump/resume + agent publish.
	fullSnap, err := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id1.SandboxUID,
		Identity:     &id1,
		SnapshotID:   "snap-e2e-full",
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "e2e-tmpl-full",
	})
	require.NoError(t, err)
	assert.Equal(t, fastletapi.SnapshotModeFull, fullSnap.Mode)
	assert.NotEmpty(t, fullSnap.ArtifactDigest)

	// 6. Private Checkpoint capture -> Delete old attempt -> Resume new attempt from Checkpoint.
	ckptSnap, err := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:  id1.SandboxUID,
		Identity:   &id1,
		SnapshotID: "snap-e2e-ckpt",
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
	})
	require.NoError(t, err)
	assert.Equal(t, fastletapi.SnapshotModeFull, ckptSnap.Mode)
	assert.NotEmpty(t, ckptSnap.ManifestRef)
	assert.NotEmpty(t, ckptSnap.ArtifactDigest)

	require.NoError(t, rt.DeleteSandbox(ctx, id1))
	_, err = rt.InspectSandbox(ctx, id1)
	assert.ErrorIs(t, err, runtimecontract.ErrSandboxNotFound)

	// Resume the same Sandbox UID on attempt 2 from the private checkpoint.
	id2 := id1
	id2.AssignmentAttempt = 2
	id2.RuntimeInstanceID = "rt-sb-e2e-1-a2"
	resumed, err := rt.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: id2,
			Desired: fastletapi.SandboxDesiredSpec{
				Image: baseImage,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    ckptSnap.ManifestRef,
					ArtifactDigest: ckptSnap.ArtifactDigest,
				},
			},
			Limits: fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi", PIDs: 256},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, runtimecontract.ObservationRunningVerified, resumed.Observation.State)
	require.Contains(t, launcher1.lastArgs, "--enable-pci")

	// 7. Seed a legacy meta.json (no Direct envelope) for a second running VM,
	// then simulate a same-Pod Fastlet restart and run Recover.
	legacyID := testIdentity("sb-legacy-1")
	legacySlot, err := netMgr.Acquire(ctx, fastletnetwork.Owner{
		SandboxUID:         legacyID.SandboxUID,
		SandboxName:        legacyID.Name,
		SandboxNamespace:   legacyID.Namespace,
		InstanceGeneration: legacyID.InstanceGeneration,
		RuntimeInstanceID:  legacyID.RuntimeInstanceID,
		AssignmentAttempt:  legacyID.AssignmentAttempt,
		ResidualProcess:    runtimecatalog.ResidualProcessFirecracker,
	})
	require.NoError(t, err)
	legacyDir := filepath.Join(stateRoot, sandboxStateDir, legacyID.SandboxUID)
	require.NoError(t, os.MkdirAll(legacyDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(legacyDir, instanceRootfsName), []byte("legacy-rootfs"), 0o640))
	legacySock := filepath.Join(legacyDir, "api.sock")
	legacySrv := serverForEndpoint(legacySock)
	legacySrv.state = vmRunning
	require.NoError(t, saveState(legacyDir, &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: legacyID,
			Desired:  fastletapi.SandboxDesiredSpec{Image: baseImage},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi", PIDs: 256},
		},
		Allocation: fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{
			SlotID: legacySlot.ID, IP: legacySlot.IP, Gateway: legacySlot.Gateway, PrivateCIDR: legacySlot.PrivateCIDR,
		}},
		Phase:      PhaseRunning,
		PID:        5100,
		APIAddress: legacySock,
		CreatedAt:  time.Now().Unix(),
	}))

	// Close the first backend's GC without killing the resumed server's fake socket
	// (simulating surviving VMMs across same-Pod restart).
	require.NoError(t, assembled.Close())

	launcher2 := &vmmFakeLauncher{}
	restarted := openTestBackend(t, launcher2, func(int) error { return syscall.ESRCH })
	t.Cleanup(func() { require.NoError(t, restarted.Close()) })

	recovered, err := restarted.Backend.Runtime.Recover(ctx, func(context.Context, *runtimecontract.Sandbox) error {
		return nil
	})
	require.NoError(t, err)
	require.Len(t, recovered, 2)

	recoveredByUID := make(map[string]*runtimecontract.Sandbox, len(recovered))
	for _, sb := range recovered {
		assert.True(t, sb.Recovered)
		recoveredByUID[sb.Config.Identity.SandboxUID] = sb
	}
	require.Contains(t, recoveredByUID, id2.SandboxUID)
	require.Contains(t, recoveredByUID, legacyID.SandboxUID)
	assert.Equal(t, runtimecontract.ObservationRunningVerified, recoveredByUID[id2.SandboxUID].Observation.State)
	assert.Equal(t, runtimecontract.ObservationRunningVerified, recoveredByUID[legacyID.SandboxUID].Observation.State)

	// 8. Expired DeleteSandbox (stale attempt id1) must NOT damage live attempt id2.
	err = restarted.Backend.Runtime.DeleteSandbox(ctx, id1)
	require.Error(t, err)
	assert.ErrorIs(t, err, directvm.ErrIdentityMismatch)

	stillLive, err := restarted.Backend.Runtime.InspectSandbox(ctx, id2)
	require.NoError(t, err)
	assert.Equal(t, runtimecontract.ObservationRunningVerified, stillLive.Observation.State)

	// 9. Current DeleteSandbox releases all resources cleanly.
	require.NoError(t, restarted.Backend.Runtime.DeleteSandbox(ctx, id2))
	require.NoError(t, restarted.Backend.Runtime.DeleteSandbox(ctx, legacyID))

	_, err = restarted.Backend.Runtime.InspectSandbox(ctx, id2)
	assert.ErrorIs(t, err, runtimecontract.ErrSandboxNotFound)
	_, err = restarted.Backend.Runtime.InspectSandbox(ctx, legacyID)
	assert.ErrorIs(t, err, runtimecontract.ErrSandboxNotFound)
	assert.NoDirExists(t, filepath.Join(stateRoot, sandboxStateDir, id2.SandboxUID))
	assert.NoDirExists(t, filepath.Join(stateRoot, sandboxStateDir, legacyID.SandboxUID))
}

func TestFirecrackerBackendRootfsOnlyProvenanceAndPostResumeDigest(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")

	stateRoot := t.TempDir()
	vmmDir := filepath.Join(stateRoot, "vmm")
	require.NoError(t, os.MkdirAll(filepath.Join(vmmDir, "versions", managedRootfsCaptureVersion), 0o750))
	prevVMMDir, prevStateRoot := standardVMMDir, standardFirecrackerStateRoot
	t.Cleanup(func() {
		standardVMMDir = prevVMMDir
		standardFirecrackerStateRoot = prevStateRoot
	})
	standardVMMDir = vmmDir
	standardFirecrackerStateRoot = stateRoot
	kernel := filepath.Join(t.TempDir(), "vmlinux-6.1")
	require.NoError(t, os.WriteFile(kernel, []byte("fake-kernel"), 0o644))

	// Template built on CPU A (GenuineIntel); booted on host CPU B (AuthenticAMD).
	tmplDoc := testBootManifestDoc(t, true, nil)
	tmplDoc["guestControl"] = map[string]any{
		"protocol":      guestcontrol.Protocol,
		"transport":     "vsock",
		"port":          1234,
		"helperVersion": "v1",
	}
	tmplDoc["compatibility"] = map[string]any{
		"cpuArch":            artifacts.HostCPUArch(),
		"vendor":             "GenuineIntel",
		"cpuFamily":          6,
		"cpuModel":           85,
		"cpuStepping":        7,
		"cpuModelName":       "Intel Builder CPU A",
		"cpuTemplate":        "None",
		"firecrackerVersion": managedRootfsCaptureVersion,
		"hostKernel":         "5.15.0-builder",
	}
	seedNativeCacheEntry(t, stateRoot, "rootfs-cpu-a:v1", tmplDoc, true, true)

	hostCPUB := artifacts.CPUIdentity{
		Vendor:    "AuthenticAMD",
		Family:    25,
		Model:     17,
		Stepping:  1,
		ModelName: "AMD Runtime Host B",
	}

	server := newVMMFakeServer(t)
	launcher := &vmmFakeLauncher{}
	guest := &fakeRootfsGuest{epoch: "epoch-prov", generation: 1}
	netMgr := newTestMultiSlotNetworkManager(t, 2)
	var publishedManifestRaw []byte
	agent := &backendPublishAgent{}

	profile := testFirecrackerProfile(stateRoot, vmmDir)
	assembled, err := OpenBackend(context.Background(), BackendConfig{
		Profile:           profile,
		FastletPodUID:     "pod-prov",
		FastletNamespace:  "tenant-a",
		NetworkManager:    netMgr,
		AgentClient:       agent,
		BoundedRootfsBoot: true,
		ProcessRunner:     launcher,
		NewClient:         func(string) *Client { return NewClient(server.socket) },
		WaitSocket:        func(context.Context, string, time.Duration) error { return nil },
		CheckStorage:      func(context.Context, string) error { return nil },
		VerifyBinaryVersion: func(context.Context, string) (string, error) {
			return managedRootfsCaptureVersion, nil
		},
		HostCPUIdentity: func() artifacts.CPUIdentity { return hostCPUB },
		SelectVMM: func(_ context.Context, version string) (*firecrackervmm.Selection, error) {
			if version == "" {
				version = managedRootfsCaptureVersion
			}
			return &firecrackervmm.Selection{
				Version:    version,
				BinaryPath: filepath.Join(vmmDir, "versions", managedRootfsCaptureVersion, "firecracker"),
			}, nil
		},
		FixedFirecrackerVersion: func() string { return managedRootfsCaptureVersion },
		ResolveRootfsKernel:     func(artifacts.VMManifest) (string, error) { return kernel, nil },
		SnapshotFree:            func(string) int64 { return 20 << 30 },
		RootfsCaptureHooks: &rootfsCaptureHooks{
			qualifySource: func(context.Context, *SandboxState, artifacts.VMManifest, *Client) (string, error) {
				return "boot-prov/4201/1", nil
			},
			openGuest: func(context.Context, *SandboxState, artifacts.VMManifest, *Client) (rootfsCaptureGuest, guestcontrol.Response, error) {
				return guest, guestcontrol.Response{
					Protocol:       guestcontrol.Protocol,
					Epoch:          guest.epoch,
					Generation:     guest.generation,
					HelperVersion:  "v1",
					ProtectedMount: "/",
					Filesystem:     rootfsFilesystem,
					MaxLeaseMillis: 30000,
				}, nil
			},
			buildLease: func(_ *SandboxState, client *Client, _ *os.File, _ captureRecord, journal *captureJournal) (rootfsCaptureLease, captureRecoveryTarget) {
				l := &fakeRootfsLease{client: client, journal: journal}
				return l, l
			},
			preFlush: func(context.Context, *os.File, bool, string, string) error { return nil },
			flush:    func(*os.File, bool) error { return nil },
			nativeID: func(*os.File) (uint64, uint64, error) { return 1, 777, nil },
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, assembled.Close()) })

	ctx := context.Background()
	id := testIdentity("sb-prov")
	id.FastletPodUID = "pod-prov"
	_, err = assembled.Backend.Runtime.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: "rootfs-cpu-a:v1"},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi", PIDs: 256},
		},
	})
	require.NoError(t, err)

	// Persisted meta.json must carry Host B's BootCompatibility.
	persisted, err := loadState(filepath.Join(stateRoot, sandboxStateDir, id.SandboxUID))
	require.NoError(t, err)
	assert.NotContains(t, launcher.lastArgs, "--enable-pci")
	assert.False(t, persisted.BootPCIEnabled)
	require.NotNil(t, persisted.BootCompatibility)
	assert.Equal(t, "AuthenticAMD", persisted.BootCompatibility.Vendor)
	assert.Equal(t, "AMD Runtime Host B", persisted.BootCompatibility.CPUModelName)

	// Capturing a Full template from this RootfsOnly-booted VM must stamp Host B's
	// compatibility (not builder CPU A) in the staged/published manifest.json.
	fullStaging := filepath.Join(stateRoot, snapshotStagingDir, "pod-prov", "snap-full-host-b")
	agent.onPublish = func(stagingDir string) {
		if stagingDir == fullStaging {
			publishedManifestRaw, _ = os.ReadFile(filepath.Join(stagingDir, snapshotManifestName))
		}
	}
	fullRes, err := assembled.Backend.Capabilities.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		SnapshotID:   "snap-full-host-b",
		Kind:         fastletapi.SnapshotKindTemplate,
		Mode:         fastletapi.SnapshotModeFull,
		TemplateName: "full-from-host-b:v1",
	})
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotModeFull, fullRes.Mode)
	require.NotEmpty(t, publishedManifestRaw)
	pubManifest, err := artifacts.DecodeVMManifest(publishedManifestRaw)
	require.NoError(t, err)
	require.NotNil(t, pubManifest.Compatibility)
	assert.Equal(t, "AuthenticAMD", pubManifest.Compatibility.Vendor)
	assert.Equal(t, "AMD Runtime Host B", pubManifest.Compatibility.CPUModelName)

	// Capturing a RootfsOnly template defers SHA-256 hashing outside the pause window
	// and populates the final verified digest in the published result/manifest.
	rootfsRes, err := assembled.Backend.Capabilities.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID:    id.SandboxUID,
		SnapshotID:   "snap-rootfs-posthash",
		Kind:         fastletapi.SnapshotKindTemplate,
		Mode:         fastletapi.SnapshotModeRootfsOnly,
		TemplateName: "rootfs-posthash:v1",
	})
	require.NoError(t, err)
	assert.Equal(t, fastletapi.SnapshotModeRootfsOnly, rootfsRes.Mode)
	assert.NotEmpty(t, rootfsRes.ArtifactDigest)

	// Start failure rollback through DirectVM Coordinator without RuntimeCgroups
	// or NodeCleanup must release all resources cleanly without ErrExitUnconfirmed.
	server.mu.Lock()
	server.failPath["PUT /drives/rootfs"] = http.StatusInternalServerError
	server.mu.Unlock()
	failID := testIdentity("sb-start-rb")
	failID.FastletPodUID = "pod-prov"
	_, err = assembled.Backend.Runtime.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{
		Sandbox: fastletapi.RuntimeSandboxConfig{
			Identity: failID,
			Desired:  fastletapi.SandboxDesiredSpec{Image: "rootfs-cpu-a:v1"},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi", PIDs: 256},
		},
	})
	require.Error(t, err)
	assert.NotErrorIs(t, err, directvm.ErrExitUnconfirmed)
	assert.NoFileExists(t, metaPath(filepath.Join(stateRoot, sandboxStateDir, failID.SandboxUID)))
	assert.NoFileExists(t, filepath.Join(stateRoot, sandboxStateDir, failID.SandboxUID, instanceRootfsName))
}

type probeCgroupRunner struct {
	startErr   error
	waitErr    error
	calls      int
	lastCgroup string
	lastName   string
}

func (r *probeCgroupRunner) Start(context.Context, string, []string, string) (Process, error) {
	return nil, errors.New("unexpected Start without cgroup")
}

func (r *probeCgroupRunner) StartInCgroup(_ context.Context, cgroupPath, _, name string, _ []string, _ string) (Process, error) {
	r.calls++
	r.lastCgroup = cgroupPath
	r.lastName = name
	if r.startErr != nil {
		return nil, r.startErr
	}
	return probeExitProcess{waitErr: r.waitErr}, nil
}

type probeExitProcess struct {
	waitErr error
}

func (probeExitProcess) PID() int      { return 42 }
func (probeExitProcess) Kill() error   { return nil }
func (p probeExitProcess) Wait() error { return p.waitErr }

func TestOpenBackendProbesAtomicCgroupLaunch(t *testing.T) {
	t.Run("probe failure fails OpenBackend closed before starting GC", func(t *testing.T) {
		stateRoot := t.TempDir()
		profile := testFirecrackerProfile(stateRoot, "")
		identity := testIdentity("sb-cg-probe-fail")
		cgMgr, _ := interruptedStartCgroup(t, identity)
		require.NoError(t, os.MkdirAll(cgMgr.AggregateFilesystemPath(), 0o750))

		probeErr := errors.New("clone3 blocked by seccomp")
		runner := &probeCgroupRunner{startErr: probeErr}

		_, err := OpenBackend(context.Background(), BackendConfig{
			Profile:        profile,
			FastletPodUID:  identity.FastletPodUID,
			RuntimeCgroups: cgMgr,
			ProcessRunner:  runner,
			CheckStorage:   func(context.Context, string) error { return nil },
		})
		require.ErrorIs(t, err, probeErr)
		require.ErrorContains(t, err, "atomic runtime placement probe")
		assert.Equal(t, 1, runner.calls)
		assert.Equal(t, "/bin/true", runner.lastName)
		assert.Equal(t, cgMgr.PodFilesystemPath(), filepath.Dir(runner.lastCgroup),
			"probe must run as a sibling of fast-sandbox so saturated sandbox PIDs cannot block restart recovery")
		entries, readErr := os.ReadDir(cgMgr.PodFilesystemPath())
		require.NoError(t, readErr)
		for _, entry := range entries {
			assert.False(t, strings.HasPrefix(entry.Name(), ".launch-probe-"), "failed probe must clean up temporary leaf cgroup")
		}
	})

	t.Run("probe success verifies StartInCgroup /bin/true and cleans up temp cgroup", func(t *testing.T) {
		stateRoot := t.TempDir()
		profile := testFirecrackerProfile(stateRoot, "")
		identity := testIdentity("sb-cg-probe-ok")
		cgMgr, _ := interruptedStartCgroup(t, identity)
		require.NoError(t, os.MkdirAll(cgMgr.AggregateFilesystemPath(), 0o750))

		runner := &probeCgroupRunner{}
		assembled, err := OpenBackend(context.Background(), BackendConfig{
			Profile:        profile,
			FastletPodUID:  identity.FastletPodUID,
			RuntimeCgroups: cgMgr,
			ProcessRunner:  runner,
			CheckStorage:   func(context.Context, string) error { return nil },
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = assembled.Close() })

		assert.Equal(t, 1, runner.calls)
		assert.Equal(t, "/bin/true", runner.lastName)
		assert.Equal(t, cgMgr.PodFilesystemPath(), filepath.Dir(runner.lastCgroup))
		assert.True(t, strings.HasPrefix(filepath.Base(runner.lastCgroup), ".launch-probe-"))
		entries, readErr := os.ReadDir(cgMgr.PodFilesystemPath())
		require.NoError(t, readErr)
		for _, entry := range entries {
			assert.False(t, strings.HasPrefix(entry.Name(), ".launch-probe-"), "probe must remove temporary leaf cgroup")
		}
	})
}

func TestWrapFirecrackerStateMoverProvenanceAndOCISharedHandoff(t *testing.T) {
	ctx := context.Background()
	stateRoot := t.TempDir()
	ociRoot := ociRootForPod(stateRoot, "pod-1")
	sandboxUID := "sb-vault-oci"
	sharedSandboxDir, err := ensureSandboxDir(stateRoot, sandboxUID)
	require.NoError(t, err)

	// Nil inner stays untyped nil; plain StateMover does not gain TemplateStateMover.
	assert.Nil(t, wrapFirecrackerStateMover(nil, stateRoot, ociRoot))
	plainWrapped := wrapFirecrackerStateMover(&fakeStateMover{}, stateRoot, ociRoot)
	_, hasTmpl := plainWrapped.(directvm.TemplateStateMover)
	assert.False(t, hasTmpl)
	emptyWrapped := wrapFirecrackerStateMover(&fakeStateMover{}, "", "").(*firecrackerStateMover)
	assert.Empty(t, emptyWrapped.stateRoot)
	assert.Empty(t, emptyWrapped.ociRoot)
	assert.Empty(t, emptyWrapped.sharedImportDir(sandboxUID, "relative/vault.json"))

	vaultBytes := []byte(`{"encrypted":"opaque-vault-record"}`)
	policyBytes := []byte(`{"v":1,"policy":{"defaultAction":"deny"}}`)

	writeBundle := func(t *testing.T, dir string, stateFiles map[string]artifacts.ManifestFile, files map[string][]byte) {
		t.Helper()
		require.NoError(t, os.MkdirAll(dir, 0o750))
		manifest := testBootManifestDoc(t, false, nil)
		manifest["platform"] = map[string]any{
			"stateFiles": stateFiles,
		}
		raw, mErr := json.Marshal(manifest)
		require.NoError(t, mErr)
		require.NoError(t, os.WriteFile(filepath.Join(dir, snapshotManifestName), raw, 0o600))
		for name, content := range files {
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), content, 0o600))
		}
	}

	validMarkers := map[string]artifacts.ManifestFile{
		vaultBundleName:  {SHA256: artifacts.SHA256Of(vaultBytes), SizeBytes: int64(len(vaultBytes))},
		policyBundleName: {SHA256: artifacts.SHA256Of(policyBytes), SizeBytes: int64(len(policyBytes))},
	}

	t.Run("oci-mount-staged-into-shared-sandbox-dir-and-cleaned", func(t *testing.T) {
		ociMnt := filepath.Join(ociRoot, "sandboxes", sandboxUID, "mnt")
		writeBundle(t, ociMnt, validMarkers, map[string][]byte{
			vaultBundleName:  vaultBytes,
			policyBundleName: policyBytes,
		})

		var observedPaths []string
		inner := &ociStateReader{
			fakeTemplateCapableMover: &fakeTemplateCapableMover{fakeStateMover: &fakeStateMover{}},
			read: func(kind runtimecontract.StateKind, path string) {
				observedPaths = append(observedPaths, path)
				assert.True(t, strings.HasPrefix(path, sharedSandboxDir+string(os.PathSeparator)+"state-import-"),
					"OCI state import must hand off via shared sandbox dir, got %s", path)
				data, rErr := os.ReadFile(path)
				require.NoError(t, rErr)
				info, sErr := os.Stat(path)
				require.NoError(t, sErr)
				assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
				if kind == runtimecontract.StateKindVault {
					assert.Equal(t, vaultBytes, data)
				} else {
					assert.Equal(t, policyBytes, data)
				}
			},
		}

		wrapped := wrapFirecrackerStateMover(inner, stateRoot, ociRoot)
		tmplWrapped, ok := wrapped.(directvm.TemplateStateMover)
		require.True(t, ok)

		require.NoError(t, wrapped.ImportState(ctx, sandboxUID, runtimecontract.StateKindVault, filepath.Join(ociMnt, vaultBundleName)))
		require.NoError(t, tmplWrapped.ImportTemplateState(ctx, sandboxUID, runtimecontract.StateKindPolicy, filepath.Join(ociMnt, policyBundleName)))
		require.Len(t, observedPaths, 2)
		for _, p := range observedPaths {
			assert.NoDirExists(t, filepath.Dir(p), "temporary state-import staging dir must be removed after handoff")
		}
	})

	t.Run("native-cache-delivered-in-place-without-staging-copy", func(t *testing.T) {
		nativeDir := filepath.Join(stateRoot, imageCacheDir, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
		writeBundle(t, nativeDir, validMarkers, map[string][]byte{vaultBundleName: vaultBytes})

		var gotPath string
		inner := &ociStateReader{
			fakeTemplateCapableMover: &fakeTemplateCapableMover{fakeStateMover: &fakeStateMover{}},
			read: func(_ runtimecontract.StateKind, path string) {
				gotPath = path
			},
		}
		wrapped := wrapFirecrackerStateMover(inner, stateRoot, ociRoot)
		wantPath := filepath.Join(nativeDir, vaultBundleName)
		require.NoError(t, wrapped.ImportState(ctx, sandboxUID, runtimecontract.StateKindVault, wantPath))
		assert.Equal(t, wantPath, gotPath)
	})

	t.Run("rejects-corrupt-unlisted-and-missing-bundles", func(t *testing.T) {
		inner := &fakeTemplateCapableMover{fakeStateMover: &fakeStateMover{}}
		wrapped := wrapFirecrackerStateMover(inner, stateRoot, ociRoot)

		corruptDir := filepath.Join(ociRoot, "sandboxes", "sb-corrupt", "mnt")
		writeBundle(t, corruptDir, validMarkers, map[string][]byte{
			vaultBundleName: []byte(`{"tampered":true}`),
		})
		err := wrapped.ImportState(ctx, sandboxUID, runtimecontract.StateKindVault, filepath.Join(corruptDir, vaultBundleName))
		require.ErrorIs(t, err, errVaultBundleMismatch)

		unlistedDir := filepath.Join(ociRoot, "sandboxes", "sb-unlisted", "mnt")
		writeBundle(t, unlistedDir, map[string]artifacts.ManifestFile{}, map[string][]byte{
			policyBundleName: policyBytes,
		})
		err = wrapped.ImportState(ctx, sandboxUID, runtimecontract.StateKindPolicy, filepath.Join(unlistedDir, policyBundleName))
		require.ErrorIs(t, err, errPolicyBundleUnlisted)

		missingDir := filepath.Join(ociRoot, "sandboxes", "sb-missing", "mnt")
		writeBundle(t, missingDir, validMarkers, nil)
		discovered, err := discoverPlatformStateFiles(missingDir)
		require.NoError(t, err)
		require.Contains(t, discovered, runtimecontract.StateKindVault)
		err = wrapped.ImportState(ctx, sandboxUID, runtimecontract.StateKindVault, discovered[runtimecontract.StateKindVault])
		require.ErrorIs(t, err, errVaultBundleMissing)

		_, imports := inner.snapshot()
		assert.Empty(t, imports, "unverified state bundles must never reach the underlying StateMover")
	})
}

func TestRootfsRecoveryRequiredOverridesLiveAPI(t *testing.T) {
	for _, failure := range []string{"resume-not-delivered", "thaw-failed"} {
		t.Run(failure, func(t *testing.T) {
			stateRoot := t.TempDir()
			cfg := firecrackerConfigForTest(t, stateRoot)
			var killed []int
			assembled, err := OpenBackend(t.Context(), BackendConfig{
				Profile: runtimecatalog.RuntimeProfile{
					Name: apiv1alpha2.RuntimeFirecracker, Firecracker: &cfg,
					Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
				},
				CheckStorage: func(context.Context, string) error { return nil },
				KillProcess:  func(pid int) error { killed = append(killed, pid); return nil },
				ProbeProcess: func(int) error { return nil },
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = assembled.Close() })

			identity := fastletapi.SandboxIdentity{
				SandboxUID:         "sandbox-1",
				Namespace:          "default",
				Name:               "sandbox-1",
				InstanceGeneration: 1,
				RuntimeInstanceID:  "rt-1",
			}
			directory, err := ensureSandboxDir(stateRoot, identity.SandboxUID)
			require.NoError(t, err)
			state := &SandboxState{
				Config: fastletapi.RuntimeSandboxConfig{
					Identity: identity,
					Desired:  fastletapi.SandboxDesiredSpec{Image: "example.com/rootfs:test"},
				},
				Phase:      PhaseRunning,
				PID:        777,
				APIAddress: "/unused/api.sock",
				Direct: &directInstanceEnvelope{
					Attempt:          directvm.VMRef{Identity: identity, ControlEndpoint: "/unused/api.sock"},
					Phase:            directvm.InstancePhaseRunning,
					RecoveryRequired: true,
				},
			}
			require.NoError(t, saveState(directory, state))
			f := &captureFixture{}
			j, err := newCaptureJournal(filepath.Join(directory, "rootfs-capture"), captureRecord{
				Owner: &state.Config.Identity, Incarnation: "boot", Device: "/dev/test", Staging: "/tmp/cut", Request: f.transaction().Request,
			})
			require.NoError(t, err)
			require.NoError(t, j.Quarantine(errors.New(failure)))

			sandbox, err := assembled.Backend.Runtime.InspectSandbox(t.Context(), identity)
			require.NoError(t, err)
			require.True(t, sandbox.RecoveryRequired)
			require.Equal(t, runtimecontract.ObservationUnknown, sandbox.Observation.State)
			_, err = assembled.Backend.Capabilities.Access.GetAccessDescriptor(t.Context(), identity)
			require.ErrorIs(t, err, directvm.ErrRecoveryRequired)
			saved, err := loadState(directory)
			require.NoError(t, err)
			require.Equal(t, PhaseRunning, saved.Phase, "readiness must not declare the fenced runtime dead")
			require.Empty(t, killed)
		})
	}
}

func TestBackendKeepPausedCheckpointLifecycleAndRollback(t *testing.T) {
	stateRoot := t.TempDir()
	vmmDir := filepath.Join(stateRoot, "vmm")
	require.NoError(t, os.MkdirAll(vmmDir, 0o750))

	prevVMMDir, prevStateRoot := standardVMMDir, standardFirecrackerStateRoot
	t.Cleanup(func() {
		standardVMMDir = prevVMMDir
		standardFirecrackerStateRoot = prevStateRoot
	})
	standardVMMDir = vmmDir
	standardFirecrackerStateRoot = stateRoot
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")

	kernel := filepath.Join(stateRoot, "vmlinux")
	require.NoError(t, os.WriteFile(kernel, []byte("vmlinux-kp"), 0o644))
	baseImage := "kp-app:rootfs"
	rootfsManifest := testBootManifestDoc(t, true, nil)
	seedNativeCacheEntry(t, stateRoot, baseImage, rootfsManifest, true, true)

	var serversMu sync.Mutex
	servers := make(map[string]*vmmFakeServer)
	serverForEndpoint := func(endpoint string) *vmmFakeServer {
		serversMu.Lock()
		defer serversMu.Unlock()
		if srv, ok := servers[endpoint]; ok {
			return srv
		}
		srv := newVMMFakeServer(t)
		servers[endpoint] = srv
		return srv
	}
	serverForSandbox := func(uid string) *vmmFakeServer {
		t.Helper()
		st, stErr := loadState(filepath.Join(stateRoot, sandboxStateDir, uid))
		require.NoError(t, stErr)
		require.NotEmpty(t, st.APIAddress)
		return serverForEndpoint(st.APIAddress)
	}

	agent := &backendPublishAgent{}
	netMgr := newTestMultiSlotNetworkManager(t, 4)
	launcher := &vmmFakeLauncher{}

	assembled, err := OpenBackend(context.Background(), BackendConfig{
		Profile:           testFirecrackerProfile(stateRoot, vmmDir),
		FastletPodUID:     "pod-kp",
		FastletNamespace:  "tenant-a",
		NetworkManager:    netMgr,
		AgentClient:       agent,
		BoundedRootfsBoot: true,
		CheckStorage:      func(context.Context, string) error { return nil },
		ProcessRunner:     launcher,
		NewClient: func(socketPath string) *Client {
			return NewClient(serverForEndpoint(socketPath).socket)
		},
		WaitSocket: func(context.Context, string, time.Duration) error { return nil },
		VerifyBinaryVersion: func(context.Context, string) (string, error) {
			return managedRootfsCaptureVersion, nil
		},
		SelectVMM: func(context.Context, string) (*firecrackervmm.Selection, error) {
			return &firecrackervmm.Selection{
				Version:    managedRootfsCaptureVersion,
				BinaryPath: filepath.Join(vmmDir, "versions", managedRootfsCaptureVersion, "firecracker"),
			}, nil
		},
		FixedFirecrackerVersion: func() string { return managedRootfsCaptureVersion },
		ResolveRootfsKernel:     func(artifacts.VMManifest) (string, error) { return kernel, nil },
		HostCPUIdentity: func() artifacts.CPUIdentity {
			return artifacts.CPUIdentity{Vendor: "GenuineIntel", Family: 6, Model: 85, Stepping: 7}
		},
		ProbeProcess: func(int) error { return nil },
		KillProcess:  func(int) error { return nil },
		SnapshotFree: func(string) int64 { return 20 << 30 },
		SyncGuestClock: func(context.Context, string, int, *artifacts.VMGuestControl, *Client) error {
			return nil
		},
		ImageGCInterval: time.Hour,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = assembled.Close() })

	ctx := context.Background()
	rt := assembled.Backend.Runtime
	caps := assembled.Backend.Capabilities

	bootSandbox := func(uid string) fastletapi.SandboxIdentity {
		t.Helper()
		id := testIdentity(uid)
		id.FastletPodUID = "pod-kp"
		sb, bootErr := rt.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{
			Sandbox: fastletapi.RuntimeSandboxConfig{
				Identity: id,
				Desired:  fastletapi.SandboxDesiredSpec{Image: baseImage},
				Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi", PIDs: 256},
			},
		})
		require.NoError(t, bootErr)
		require.Equal(t, runtimecontract.ObservationRunningVerified, sb.Observation.State)
		return id
	}

	t.Run("keep_paused_stays_paused_through_publish_and_does_not_block_sibling", func(t *testing.T) {
		idA := bootSandbox("sb-kp-a")
		idB := bootSandbox("sb-kp-b")
		srvA := serverForSandbox(idA.SandboxUID)
		srvB := serverForSandbox(idB.SandboxUID)

		inPublish := make(chan struct{})
		releasePublish := make(chan struct{})
		var stateAInPublish string
		agent.mu.Lock()
		agent.publishErr = nil
		agent.onPublish = func(dir string) {
			if strings.Contains(dir, "snap-kp-a") {
				stateAInPublish = srvA.currentState()
				close(inPublish)
				<-releasePublish
			}
		}
		agent.mu.Unlock()

		doneA := make(chan error, 1)
		go func() {
			_, snapErr := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
				SandboxID:  idA.SandboxUID,
				Identity:   &idA,
				SnapshotID: "snap-kp-a",
				Mode:       fastletapi.SnapshotModeFull,
				Kind:       fastletapi.SnapshotKindCheckpoint,
				KeepPaused: true,
			})
			doneA <- snapErr
		}()

		<-inPublish
		assert.Equal(t, vmPaused, stateAInPublish, "source VM A must stay paused during publish")

		// Concurrent template snapshot on sandbox B must complete without blocking on A's publish window.
		_, errB := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
			SandboxID:    idB.SandboxUID,
			Identity:     &idB,
			SnapshotID:   "snap-live-b",
			Mode:         fastletapi.SnapshotModeFull,
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: "tmpl-live-b",
			KeepPaused:   false,
		})
		require.NoError(t, errB)
		assert.Equal(t, vmRunning, srvB.currentState(), "live template snapshot must resume VM B immediately")

		close(releasePublish)
		require.NoError(t, <-doneA)
		assert.Equal(t, vmPaused, srvA.currentState(), "source VM A must remain paused after checkpoint succeeds")

		// Teardown cleanly deletes the paused VM.
		require.NoError(t, rt.DeleteSandbox(ctx, idA))
		require.NoError(t, rt.DeleteSandbox(ctx, idB))
	})

	t.Run("sync_publish_failure_resumes_keep_paused_vm", func(t *testing.T) {
		id := bootSandbox("sb-kp-rollback")
		srv := serverForSandbox(id.SandboxUID)

		var stateDuringPublish string
		agent.mu.Lock()
		agent.onPublish = func(string) {
			stateDuringPublish = srv.currentState()
		}
		agent.publishErr = errors.New("injected publish failure")
		agent.mu.Unlock()

		_, snapErr := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
			SandboxID:  id.SandboxUID,
			Identity:   &id,
			SnapshotID: "snap-kp-fail",
			Mode:       fastletapi.SnapshotModeFull,
			Kind:       fastletapi.SnapshotKindCheckpoint,
			KeepPaused: true,
		})
		require.ErrorContains(t, snapErr, "injected publish failure")
		assert.Equal(t, vmPaused, stateDuringPublish, "VM must be paused while publish runs")
		assert.Equal(t, vmRunning, srv.currentState(), "rollback must resume paused VM on publish failure")

		inspected, inspectErr := rt.InspectSandbox(ctx, id)
		require.NoError(t, inspectErr)
		assert.Equal(t, runtimecontract.ObservationRunningVerified, inspected.Observation.State)
		assert.False(t, inspected.RecoveryRequired)

		desc, accessErr := caps.Access.GetAccessDescriptor(ctx, id)
		require.NoError(t, accessErr)
		assert.NoError(t, desc.Validate())

		require.NoError(t, rt.DeleteSandbox(ctx, id))
	})
}

func TestBackendOCIKeepPausedPackPrepareAndRollback(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "false")
	t.Setenv(ociSnapshotRepositoryEnv, "")

	stateRoot := t.TempDir()
	podUID := "pod-oci-kp"
	ociRoot := ociRootForPod(stateRoot, podUID)
	vmmDir := filepath.Join(stateRoot, "vmm")
	require.NoError(t, os.MkdirAll(vmmDir, 0o750))
	kernel := filepath.Join(stateRoot, "vmlinux")
	require.NoError(t, os.WriteFile(kernel, []byte("vmlinux-oci-kp"), 0o644))

	creds, err := registryconfig.NewCompiled([]registryconfig.Credential{
		{
			Host:          "r.example",
			Username:      "reader",
			Password:      "secret",
			WriteUsername: "writer",
			WritePassword: "write-secret",
		},
	})
	require.NoError(t, err)

	fsb := newFakeFSBVMBackend(ociRoot)
	fsb.onCreate = func(_ context.Context, sandboxID string, _ []string) ([]byte, error) {
		home := filepath.Join(ociRoot, "sandboxes", sandboxID)
		devPath := filepath.Join(home, "ublk0")
		if mkErr := os.MkdirAll(home, 0o750); mkErr != nil {
			return nil, mkErr
		}
		if wrErr := os.WriteFile(devPath, []byte("oci-rootfs"), 0o640); wrErr != nil {
			return nil, wrErr
		}
		seedOCISandboxHome(t, ociRoot, vmmDir, sandboxID, devPath, testBootManifestDoc(t, false, nil), false, nil)
		return nil, nil
	}
	ociPub := &fakeOCIPublisher{localConsumable: true}

	var serversMu sync.Mutex
	servers := make(map[string]*vmmFakeServer)
	serverForEndpoint := func(endpoint string) *vmmFakeServer {
		serversMu.Lock()
		defer serversMu.Unlock()
		if srv, ok := servers[endpoint]; ok {
			return srv
		}
		srv := newVMMFakeServer(t)
		servers[endpoint] = srv
		return srv
	}
	serverForSandbox := func(uid string) *vmmFakeServer {
		t.Helper()
		st, stErr := loadState(filepath.Join(stateRoot, sandboxStateDir, uid))
		require.NoError(t, stErr)
		require.NotEmpty(t, st.APIAddress)
		return serverForEndpoint(st.APIAddress)
	}

	netMgr := newTestMultiSlotNetworkManager(t, 4)
	launcher := &vmmFakeLauncher{}
	assembled, err := OpenBackend(context.Background(), BackendConfig{
		Profile:          testFirecrackerProfile(stateRoot, vmmDir),
		FastletPodUID:    podUID,
		FastletNamespace: "tenant-a",
		NetworkManager:   netMgr,
		RegistryProvider: staticRegistryProvider{compiled: creds},
		RunFSBVM:         fsb.run,
		OCIPublisher:     ociPub,
		CheckStorage:     func(context.Context, string) error { return nil },
		ProcessRunner:    launcher,
		NewClient: func(socketPath string) *Client {
			return NewClient(serverForEndpoint(socketPath).socket)
		},
		WaitSocket: func(context.Context, string, time.Duration) error { return nil },
		VerifyBinaryVersion: func(context.Context, string) (string, error) {
			return managedRootfsCaptureVersion, nil
		},
		SelectVMM: func(context.Context, string) (*firecrackervmm.Selection, error) {
			return managedVMMSelection(vmmDir, managedRootfsCaptureVersion), nil
		},
		FixedFirecrackerVersion: func() string { return managedRootfsCaptureVersion },
		ResolveRootfsKernel:     func(artifacts.VMManifest) (string, error) { return kernel, nil },
		HostCPUIdentity: func() artifacts.CPUIdentity {
			return testArtifactCPUIdentity
		},
		ProbeProcess: func(int) error { return nil },
		KillProcess:  func(int) error { return nil },
		SnapshotFree: func(string) int64 { return 20 << 30 },
		SyncGuestClock: func(context.Context, string, int, *artifacts.VMGuestControl, *Client) error {
			return nil
		},
		ImageGCInterval: time.Hour,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = assembled.Close() })

	ctx := context.Background()
	rt := assembled.Backend.Runtime
	caps := assembled.Backend.Capabilities

	bootOCI := func(uid string) fastletapi.SandboxIdentity {
		t.Helper()
		id := testIdentity(uid)
		id.FastletPodUID = podUID
		sb, bootErr := rt.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{
			Sandbox: fastletapi.RuntimeSandboxConfig{
				Identity: id,
				Desired:  fastletapi.SandboxDesiredSpec{Image: testOCIFullRef},
				Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi", PIDs: 256},
			},
		})
		require.NoError(t, bootErr)
		require.Equal(t, runtimecontract.ObservationRunningVerified, sb.Observation.State)
		return id
	}

	t.Run("oci_pack_and_prepare_keep_vm_paused_while_sibling_captures_concurrently", func(t *testing.T) {
		idA := bootOCI("sb-oci-kp-a")
		idB := bootOCI("sb-oci-kp-b")
		srvA := serverForSandbox(idA.SandboxUID)
		srvB := serverForSandbox(idB.SandboxUID)

		inPack := make(chan struct{})
		releasePack := make(chan struct{})
		var stateAInPack string
		fsb.mu.Lock()
		fsb.packErr = nil
		fsb.onPack = func(bundleDir string, _ []string) error {
			if strings.Contains(bundleDir, "snap-oci-kp-a") {
				stateAInPack = srvA.currentState()
				close(inPack)
				<-releasePack
			}
			return nil
		}
		fsb.mu.Unlock()
		ociPub.mu.Lock()
		ociPub.prepareErr = nil
		ociPub.pushErr = nil
		ociPub.mu.Unlock()

		var (
			stateAOnPub      string
			localConsumableA bool
		)
		doneA := make(chan error, 1)
		go func() {
			_, snapErr := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
				SandboxID:  idA.SandboxUID,
				Identity:   &idA,
				SnapshotID: "snap-oci-kp-a",
				SnapshotIdentity: &fastletapi.SnapshotIdentity{
					SnapshotUID: "ckpt-oci-kp-a",
					Namespace:   idA.Namespace,
					Name:        "ckpt-oci-kp-a",
					Sandbox:     idA,
				},
				Mode:       fastletapi.SnapshotModeFull,
				Kind:       fastletapi.SnapshotKindCheckpoint,
				KeepPaused: true,
				OnPublishing: func(info runtimecontract.SnapshotPublishingInfo) {
					stateAOnPub = srvA.currentState()
					localConsumableA = info.LocalConsumable
				},
			})
			doneA <- snapErr
		}()

		<-inPack
		assert.Equal(t, vmPaused, stateAInPack, "source VM A must stay paused during fsb-vm pack")
		stInPack, stInPackErr := loadState(filepath.Join(stateRoot, sandboxStateDir, idA.SandboxUID))
		require.NoError(t, stInPackErr)
		require.NotNil(t, stInPack.Direct)
		assert.Equal(t, "ckpt-oci-kp-a", stInPack.Direct.PausedForCheckpoint, "PausedForCheckpoint must be durable before RecordPublishing writes .publish-task.json")

		// Concurrent live template snapshot on sandbox B must not block behind A's pack window.
		_, errB := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
			SandboxID:    idB.SandboxUID,
			Identity:     &idB,
			SnapshotID:   "snap-oci-live-b",
			Mode:         fastletapi.SnapshotModeFull,
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: ocitemplate.Prefix + "r.example/templates/out:v1",
			KeepPaused:   false,
		})
		require.NoError(t, errB)
		assert.Equal(t, vmRunning, srvB.currentState(), "live template snapshot must resume VM B immediately")

		close(releasePack)
		require.NoError(t, <-doneA)
		assert.True(t, localConsumableA)
		assert.Equal(t, vmPaused, stateAOnPub, "source VM A must stay paused through OnPublishing")
		assert.Equal(t, vmPaused, srvA.currentState(), "source VM A must remain paused until teardown")

		// Verify PausedForCheckpoint persists through FileInstanceStore and
		// same-Pod restart recovery keeps source VM A paused while its recovery
		// handle (.publish-task.json) is present.
		stA, stErr := loadState(filepath.Join(stateRoot, sandboxStateDir, idA.SandboxUID))
		require.NoError(t, stErr)
		require.NotNil(t, stA.Direct)
		assert.Equal(t, "ckpt-oci-kp-a", stA.Direct.PausedForCheckpoint)
		_, recErr := rt.Recover(ctx, nil)
		require.NoError(t, recErr)
		assert.Equal(t, vmPaused, srvA.currentState(), "same-Pod startup recovery must preserve intentional checkpoint pause")

		// If the recovery handle was never written before restart (e.g. crash
		// between captureAndStage commit and RecordPublishing persistence),
		// Recover must resume the source VM and clear the stale marker.
		require.NoError(t, caps.Snapshots.DeleteSnapshot(ctx, "snap-oci-kp-a"))
		_, recErr = rt.Recover(ctx, nil)
		require.NoError(t, recErr)
		assert.Equal(t, vmRunning, srvA.currentState(), "restart without a checkpoint recovery handle must resume the paused source VM")
		stA, stErr = loadState(filepath.Join(stateRoot, sandboxStateDir, idA.SandboxUID))
		require.NoError(t, stErr)
		require.NotNil(t, stA.Direct)
		assert.Empty(t, stA.Direct.PausedForCheckpoint)

		require.NoError(t, rt.DeleteSandbox(ctx, idA))
		require.NoError(t, rt.DeleteSandbox(ctx, idB))
	})

	t.Run("oci_pack_failure_resumes_paused_vm", func(t *testing.T) {
		t.Setenv(ociProvisionalCheckpointEnv, "false")
		id := bootOCI("sb-oci-pack-fail")
		srv := serverForSandbox(id.SandboxUID)

		fsb.mu.Lock()
		fsb.onPack = nil
		fsb.packErr = errors.New("overlaybd-commit failed")
		fsb.mu.Unlock()
		ociPub.mu.Lock()
		ociPub.prepareErr = nil
		ociPub.mu.Unlock()

		_, snapErr := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
			SandboxID:  id.SandboxUID,
			Identity:   &id,
			SnapshotID: "snap-oci-pack-fail",
			SnapshotIdentity: &fastletapi.SnapshotIdentity{
				SnapshotUID: "ckpt-oci-pack-fail",
				Namespace:   id.Namespace,
				Name:        "ckpt-oci-pack-fail",
				Sandbox:     id,
			},
			Mode:       fastletapi.SnapshotModeFull,
			Kind:       fastletapi.SnapshotKindCheckpoint,
			KeepPaused: true,
		})
		require.ErrorContains(t, snapErr, "overlaybd-commit failed")
		assert.Equal(t, vmRunning, srv.currentState(), "pack failure must resume KeepPaused VM")

		inspected, inspectErr := rt.InspectSandbox(ctx, id)
		require.NoError(t, inspectErr)
		assert.Equal(t, runtimecontract.ObservationRunningVerified, inspected.Observation.State)
		desc, accessErr := caps.Access.GetAccessDescriptor(ctx, id)
		require.NoError(t, accessErr)
		assert.NoError(t, desc.Validate())

		require.NoError(t, rt.DeleteSandbox(ctx, id))
	})

	t.Run("oci_prepare_publish_failure_resumes_paused_vm", func(t *testing.T) {
		t.Setenv(ociProvisionalCheckpointEnv, "false")
		id := bootOCI("sb-oci-prep-fail")
		srv := serverForSandbox(id.SandboxUID)

		fsb.mu.Lock()
		fsb.onPack = nil
		fsb.packErr = nil
		fsb.mu.Unlock()
		ociPub.mu.Lock()
		ociPub.prepareErr = errors.New("prepare publish failed")
		ociPub.mu.Unlock()

		_, snapErr := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
			SandboxID:  id.SandboxUID,
			Identity:   &id,
			SnapshotID: "snap-oci-prep-fail",
			SnapshotIdentity: &fastletapi.SnapshotIdentity{
				SnapshotUID: "ckpt-oci-prep-fail",
				Namespace:   id.Namespace,
				Name:        "ckpt-oci-prep-fail",
				Sandbox:     id,
			},
			Mode:       fastletapi.SnapshotModeFull,
			Kind:       fastletapi.SnapshotKindCheckpoint,
			KeepPaused: true,
		})
		require.ErrorContains(t, snapErr, "prepare publish failed")
		assert.Equal(t, vmRunning, srv.currentState(), "preparePublish failure must resume KeepPaused VM")

		inspected, inspectErr := rt.InspectSandbox(ctx, id)
		require.NoError(t, inspectErr)
		assert.Equal(t, runtimecontract.ObservationRunningVerified, inspected.Observation.State)
		desc, accessErr := caps.Access.GetAccessDescriptor(ctx, id)
		require.NoError(t, accessErr)
		assert.NoError(t, desc.Validate())

		require.NoError(t, rt.DeleteSandbox(ctx, id))
	})

	t.Run("oci_provisional_pack_failure_keeps_paused_vm_fenced_and_retains_handle", func(t *testing.T) {
		id := bootOCI("sb-oci-prov-pack-fail")
		srv := serverForSandbox(id.SandboxUID)

		fsb.mu.Lock()
		fsb.onPack = nil
		fsb.packErr = errors.New("overlaybd-commit failed in background")
		fsb.mu.Unlock()
		ociPub.mu.Lock()
		ociPub.prepareErr = nil
		ociPub.mu.Unlock()

		var sawProvisionalOnPub bool
		_, snapErr := caps.Snapshots.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
			SandboxID:  id.SandboxUID,
			Identity:   &id,
			SnapshotID: "snap-oci-prov-pack-fail",
			SnapshotIdentity: &fastletapi.SnapshotIdentity{
				SnapshotUID: "ckpt-oci-prov-pack-fail",
				Namespace:   id.Namespace,
				Name:        "ckpt-oci-prov-pack-fail",
				Sandbox:     id,
			},
			Mode:       fastletapi.SnapshotModeFull,
			Kind:       fastletapi.SnapshotKindCheckpoint,
			KeepPaused: true,
			OnPublishing: func(info runtimecontract.SnapshotPublishingInfo) {
				sawProvisionalOnPub = info.LocalConsumable && isProvisionalOCICheckpointRef(info.ManifestRef)
			},
		})
		require.ErrorContains(t, snapErr, "overlaybd-commit failed in background")
		assert.True(t, sawProvisionalOnPub, "provisional checkpoint must fire OnPublishing before background pack")
		assert.Equal(t, vmPaused, srv.currentState(), "source VM must stay paused after OnPublishing to prevent split-brain")

		// Same-Pod recovery must keep the source VM paused while the failed handle exists.
		_, recErr := rt.Recover(ctx, nil)
		require.NoError(t, recErr)
		assert.Equal(t, vmPaused, srv.currentState(), "same-Pod restart must keep paused source VM fenced while failed handle exists")

		require.NoError(t, caps.Snapshots.DeleteSnapshot(ctx, "snap-oci-prov-pack-fail"))
		require.NoError(t, rt.DeleteSandbox(ctx, id))
	})
}

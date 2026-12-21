package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/guestcontrol"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/directvm"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivertest"
)

type volumeRecordingFCServer struct {
	mu           sync.Mutex
	socket       string
	state        string
	events       []string
	bootSources  []BootSourceRequest
	drives       []DriveRequest
	driveRawJSON []map[string]any
	vsocks       []VSockRequest
	patchStates  []string
	failDriveIDs map[string]int
}

func newVolumeRecordingFCServer(t *testing.T) *volumeRecordingFCServer {
	t.Helper()
	s := &volumeRecordingFCServer{
		state:        "Not started",
		failDriveIDs: make(map[string]int),
	}
	s.socket = startFakeFirecracker(t, s.handle)
	return s
}

func (s *volumeRecordingFCServer) addEvent(ev string) {
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
}

func (s *volumeRecordingFCServer) snapshotEvents() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.events...)
}

func (s *volumeRecordingFCServer) handle(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	call := r.Method + " " + r.URL.Path
	s.events = append(s.events, call)

	switch call {
	case "GET /version":
		_ = json.NewEncoder(w).Encode(map[string]string{"firecracker_version": managedRootfsCaptureVersion})
	case "GET /":
		_ = json.NewEncoder(w).Encode(map[string]string{"state": s.state})
	case "GET /machine-config":
		_ = json.NewEncoder(w).Encode(MachineConfigRequest{VCPUs: 2, MemSizeMiB: 512})
	case "PUT /machine-config", "PUT /entropy", "PUT /balloon":
		w.WriteHeader(http.StatusNoContent)
	case "PUT /boot-source":
		var req BootSourceRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.bootSources = append(s.bootSources, req)
		w.WriteHeader(http.StatusNoContent)
	case "PUT /vsock":
		var req VSockRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.vsocks = append(s.vsocks, req)
		w.WriteHeader(http.StatusNoContent)
	case "PUT /actions":
		s.state = vmRunning
		w.WriteHeader(http.StatusNoContent)
	case "PUT /snapshot/load":
		s.state = vmPaused
		w.WriteHeader(http.StatusNoContent)
	case "PATCH /vm":
		var req map[string]string
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.patchStates = append(s.patchStates, req["state"])
		if req["state"] == "Resumed" {
			s.state = vmRunning
		} else if req["state"] == vmPaused {
			s.state = vmPaused
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		if r.Method == http.MethodPut && filepath.Dir(r.URL.Path) == "/drives" {
			rawBytes, _ := io.ReadAll(r.Body)
			var req DriveRequest
			_ = json.Unmarshal(rawBytes, &req)
			var rawMap map[string]any
			_ = json.Unmarshal(rawBytes, &rawMap)
			if code, fail := s.failDriveIDs[req.DriveID]; fail {
				http.Error(w, "injected drive failure", code)
				return
			}
			s.drives = append(s.drives, req)
			s.driveRawJSON = append(s.driveRawJSON, rawMap)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == http.MethodPut && filepath.Dir(r.URL.Path) == "/network-interfaces" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}
}

func TestVMMEngineGoldenRestoreVolumeOrderingAndFakeBlockDriver(t *testing.T) {
	stateRoot := t.TempDir()
	srv := newVolumeRecordingFCServer(t)
	launcher := &vmmFakeLauncher{}

	// Prepare a FakeBlockDriver (AttachmentBlockDevice, IOEngine=Async) to prove
	// VMMEngine makes zero filesystem-specific assumptions.
	blockDriver := drivertest.NewFakeBlockDriver(drivertest.NewFakeBlockStore())
	id := fastletapi.SandboxIdentity{
		SandboxUID:         "sb-golden-vol",
		Namespace:          "default",
		Name:               "sb-golden-vol",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-1",
		FastletPodUID:      "pod-1",
	}
	preparedVol, err := blockDriver.Prepare(context.Background(), id, volumecontract.VolumeRequest{
		ClaimName:         "ws-block",
		DefaultFSUUID:     "11111111-2222-3333-4444-555555555555",
		SizeBytes:         1 << 30,
		ReadOnly:          false,
		CreateIfNotExists: true,
		CacheType:         volumecontract.CacheTypeUnsafe,
	})
	require.NoError(t, err)
	preparedVol.NeedsRecovery = true

	var mountedSpecs []guestcontrol.VolumeSpec
	var mountedExpectRestart bool

	engine := NewVMMEngine(VMMEngineConfig{
		Config: runtimecatalog.FirecrackerConfig{
			BinaryPath:    "/usr/bin/firecracker",
			StateRoot:     stateRoot,
			DefaultVCPUs:  2,
			DefaultMemory: "512Mi",
		},
		Launcher: launcher,
		NewClient: func(string) *Client {
			return NewClient(srv.socket)
		},
		WaitSocket: func(context.Context, string, time.Duration) error { return nil },
		SyncGuestClock: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client) error {
			srv.addEvent("SyncGuestClock")
			return nil
		},
		MountGuestVolumes: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, vols []guestcontrol.VolumeSpec, expectRestart bool) error {
			srv.addEvent("MountGuestVolumes")
			mountedSpecs = append([]guestcontrol.VolumeSpec(nil), vols...)
			mountedExpectRestart = expectRestart
			return nil
		},
	})

	vmDir := filepath.Join(stateRoot, sandboxStateDir, id.SandboxUID)
	require.NoError(t, os.MkdirAll(vmDir, 0o750))
	diskPath := filepath.Join(vmDir, instanceRootfsName)
	vmstatePath := filepath.Join(stateRoot, "vmstate.bin")
	memPath := filepath.Join(stateRoot, "memory.bin")
	for _, p := range []string{diskPath, vmstatePath, memPath} {
		require.NoError(t, os.WriteFile(p, []byte("stub"), 0o600))
	}

	spec := directvm.VMStartSpec{
		VM: directvm.VMRef{Identity: id, Dir: vmDir},
		Boot: directvm.BootParameters{
			Kind:           directvm.BootKindFull,
			VCPUCount:      2,
			MemoryMiB:      512,
			EngineMetadata: map[string]string{EngineMetadataPCIEnabled: engineMetaBoolTrue},
		},
		Disk: directvm.DiskAttachment{Path: diskPath},
		Slot: fastletnetwork.Slot{ID: "slot-0", GuestTap: "tap0"},
		Volumes: []directvm.VolumeAttachment{{
			Prepared: preparedVol,
			Mounts:   []fastletapi.SandboxVolumeMountSpec{{MountPath: "/mnt/workspace", SubPath: "repo"}},
		}},
		ExpectEntrypointRestart: true,
	}

	require.NoError(t, engine.Restore(context.Background(), spec, directvm.VMStateFiles{
		StatePath:  vmstatePath,
		MemoryPath: memPath,
	}))

	// Verify strict ordering: snapshot/load -> PATCH /vm -> SyncGuestClock -> PUT /drives/vol_0 -> MountGuestVolumes.
	events := srv.snapshotEvents()
	idxLoad := findEvent(events, "PUT /snapshot/load")
	idxResume := findEvent(events, "PATCH /vm")
	idxClock := findEvent(events, "SyncGuestClock")
	idxDrive := findEvent(events, "PUT /drives/vol_0")
	idxMount := findEvent(events, "MountGuestVolumes")
	require.True(t, idxLoad >= 0 && idxLoad < idxResume && idxResume < idxClock && idxClock < idxDrive && idxDrive < idxMount,
		"strict Golden Restore ordering violated: %v", events)

	assert.Contains(t, launcher.lastArgs, "--enable-pci")

	// Verify PUT /drives/vol_0 payload matches FakeBlockDriver's PreparedVolume
	// and explicitly serializes "is_read_only": false on the JSON wire.
	srv.mu.Lock()
	require.Len(t, srv.drives, 1)
	gotDrive := srv.drives[0]
	require.Len(t, srv.driveRawJSON, 1)
	rawDrive := srv.driveRawJSON[0]
	srv.mu.Unlock()
	assert.Equal(t, "vol_0", gotDrive.DriveID)
	assert.Equal(t, preparedVol.HostSource, gotDrive.PathOnHost)
	assert.False(t, gotDrive.IsRootDevice)
	assert.False(t, gotDrive.IsReadOnly)
	rawRO, hasROKey := rawDrive["is_read_only"]
	require.True(t, hasROKey, "PUT /drives must explicitly serialize Firecracker's required is_read_only field even when false")
	assert.Equal(t, false, rawRO)
	assert.Equal(t, volumecontract.IOEngineAsync, gotDrive.IOEngine)
	assert.Equal(t, volumecontract.CacheTypeUnsafe, gotDrive.CacheType)

	// Verify MountGuestVolumes parameters.
	require.Len(t, mountedSpecs, 1)
	assert.Equal(t, preparedVol.FSUUID, mountedSpecs[0].FSUUID)
	assert.True(t, mountedSpecs[0].NeedsRecovery)
	assert.True(t, mountedExpectRestart)
	require.Len(t, mountedSpecs[0].Mounts, 1)
	assert.Equal(t, "/mnt/workspace", mountedSpecs[0].Mounts[0].MountPath)
	assert.Equal(t, "repo", mountedSpecs[0].Mounts[0].SubPath)
}

func TestVMMEngineRootfsOnlyColdBootVolumesAndVolInitFlag(t *testing.T) {
	runColdBoot := func(t *testing.T, withVolumes bool) (*volumeRecordingFCServer, *vmmFakeLauncher, bool) {
		t.Helper()
		stateRoot := t.TempDir()
		srv := newVolumeRecordingFCServer(t)
		launcher := &vmmFakeLauncher{}
		mountCalled := false

		engine := NewVMMEngine(VMMEngineConfig{
			Config: runtimecatalog.FirecrackerConfig{
				BinaryPath:    "/usr/bin/firecracker",
				StateRoot:     stateRoot,
				DefaultVCPUs:  2,
				DefaultMemory: "512Mi",
			},
			Launcher:   launcher,
			NewClient:  func(string) *Client { return NewClient(srv.socket) },
			WaitSocket: func(context.Context, string, time.Duration) error { return nil },
			MountGuestVolumes: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, _ []guestcontrol.VolumeSpec, _ bool) error {
				mountCalled = true
				srv.addEvent("MountGuestVolumes")
				return nil
			},
		})

		uid := "sb-cold-novol"
		if withVolumes {
			uid = "sb-cold-vol"
		}
		vmDir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(vmDir, 0o750))
		diskPath := filepath.Join(vmDir, instanceRootfsName)
		kernelPath := filepath.Join(stateRoot, "vmlinux")
		require.NoError(t, os.WriteFile(diskPath, []byte("rootfs"), 0o600))
		require.NoError(t, os.WriteFile(kernelPath, []byte("kernel"), 0o600))

		spec := directvm.VMStartSpec{
			VM: directvm.VMRef{
				Identity: fastletapi.SandboxIdentity{SandboxUID: uid, Namespace: "default", Name: uid, InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-1"},
				Dir:      vmDir,
			},
			Boot: directvm.BootParameters{
				Kind:           directvm.BootKindRootfsOnly,
				VCPUCount:      2,
				MemoryMiB:      512,
				KernelPath:     kernelPath,
				KernelCmdline:  "console=ttyS0 root=/dev/vda rw",
				EngineMetadata: map[string]string{EngineMetadataPCIEnabled: engineMetaBoolTrue},
			},
			Disk: directvm.DiskAttachment{Path: diskPath},
			Slot: fastletnetwork.Slot{ID: "slot-0", GuestTap: "tap0"},
		}
		if withVolumes {
			spec.Volumes = []directvm.VolumeAttachment{{
				Prepared: volumecontract.PreparedVolume{
					ClaimName:  "ws-cold",
					HostSource: "/var/lib/fast-sandbox/volumes/claims/default/ws-cold/disk.ext4",
					Kind:       volumecontract.AttachmentFileBind,
					FSUUID:     "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
					ReadOnly:   true,
					IOEngine:   volumecontract.IOEngineSync,
					CacheType:  volumecontract.CacheTypeWriteback,
				},
				Mounts: []fastletapi.SandboxVolumeMountSpec{{MountPath: "/mnt/data", ReadOnly: true}},
			}}
		}
		require.NoError(t, engine.Start(context.Background(), spec))
		return srv, launcher, mountCalled
	}

	// Without volumes: fsb.vol_init=1 must NOT be appended and MountGuestVolumes must not run.
	srvNoVol, _, mountNoVol := runColdBoot(t, false)
	assert.False(t, mountNoVol)
	require.Len(t, srvNoVol.bootSources, 1)
	assert.NotContains(t, srvNoVol.bootSources[0].BootArgs, volInitKernelBootArg)

	// With volumes: fsb.vol_init=1 appended, PUT /vsock and PUT /drives/vol_0 sent before InstanceStart,
	// --enable-pci passed, and MountGuestVolumes invoked after boot.
	srvVol, launcherVol, mountVol := runColdBoot(t, true)
	assert.True(t, mountVol)
	assert.Contains(t, launcherVol.lastArgs, "--enable-pci")
	require.Len(t, srvVol.bootSources, 1)
	assert.Contains(t, srvVol.bootSources[0].BootArgs, volInitKernelBootArg)
	require.Len(t, srvVol.vsocks, 1)
	assert.Equal(t, uint32(3), srvVol.vsocks[0].GuestCID)
	assert.Equal(t, "guest-control.sock", srvVol.vsocks[0].UDSPath)

	events := srvVol.snapshotEvents()
	idxVsock := findEvent(events, "PUT /vsock")
	idxDrive := findEvent(events, "PUT /drives/vol_0")
	idxStart := findEvent(events, "PUT /actions")
	idxMount := findEvent(events, "MountGuestVolumes")
	require.True(t, idxVsock >= 0 && idxVsock < idxStart && idxDrive >= 0 && idxDrive < idxStart && idxStart < idxMount,
		"unexpected cold boot volume ordering: %v", events)
}

func TestVMMEngineVolumeCapabilityGuards(t *testing.T) {
	engine := NewVMMEngine(VMMEngineConfig{})
	vols := []fastletapi.SandboxVolumeSpec{{Name: "w", ClaimName: "c"}}

	// Legacy MMIO template (!PCIEnabled) rejected.
	err := engine.ValidateVolumeBoot(directvm.BootParameters{
		Kind:           directvm.BootKindFull,
		EngineMetadata: map[string]string{},
	}, vols)
	require.ErrorIs(t, err, ErrIncompatibleArtifact)

	// Full SandboxSnapshot restore rejected even when PCIEnabled is true.
	err = engine.ValidateVolumeBoot(directvm.BootParameters{
		Kind: directvm.BootKindFull,
		EngineMetadata: map[string]string{
			EngineMetadataPCIEnabled:     engineMetaBoolTrue,
			EngineMetadataMemorySnapshot: artifacts.MemorySnapshotTypeFull,
		},
	}, vols)
	require.ErrorIs(t, err, ErrIncompatibleArtifact)

	// Checkpoint restore rejected in WP-8a.
	err = engine.ValidateVolumeBoot(directvm.BootParameters{
		Kind: directvm.BootKindCheckpoint,
		EngineMetadata: map[string]string{
			EngineMetadataPCIEnabled: engineMetaBoolTrue,
		},
	}, vols)
	require.ErrorIs(t, err, ErrIncompatibleArtifact)

	// PCI Golden Template restore and PCI RootfsOnly cold boot are accepted.
	require.NoError(t, engine.ValidateVolumeBoot(directvm.BootParameters{
		Kind:           directvm.BootKindFull,
		EngineMetadata: map[string]string{EngineMetadataPCIEnabled: engineMetaBoolTrue},
	}, vols))
	require.NoError(t, engine.ValidateVolumeBoot(directvm.BootParameters{
		Kind:           directvm.BootKindRootfsOnly,
		EngineMetadata: map[string]string{EngineMetadataPCIEnabled: engineMetaBoolTrue},
	}, vols))
}

func TestStageJailVolumeAndRemoveJailRootDirDetachOrder(t *testing.T) {
	stateRoot := t.TempDir()
	sandboxID := "sb-jail-vol"
	binaryPath := "/usr/bin/firecracker"
	jailerPath := "/usr/bin/jailer"
	jailRoot := jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), filepath.Base(binaryPath), truncatedSandboxID(sandboxID))

	origRW := volumeBindMount
	origRO := volumeBindMountReadOnly
	origDetach := detachVolumeMount
	t.Cleanup(func() {
		volumeBindMount = origRW
		volumeBindMountReadOnly = origRO
		detachVolumeMount = origDetach
	})

	var rwCalls, roCalls, detachCalls []string
	volumeBindMount = func(src, dst string) error {
		rwCalls = append(rwCalls, src+"->"+dst)
		return nil
	}
	volumeBindMountReadOnly = func(src, dst string) error {
		roCalls = append(roCalls, src+"->"+dst)
		return nil
	}
	detachVolumeMount = func(target string) error {
		// Target file must still exist when MNT_DETACH runs (strictly before os.RemoveAll).
		_, statErr := os.Stat(target)
		assert.NoError(t, statErr, "volume mount target must exist when MNT_DETACH runs")
		detachCalls = append(detachCalls, target)
		return nil
	}

	p0, err := stageJailVolume(jailRoot, 0, volumecontract.PreparedVolume{
		ClaimName:  "ws-rw",
		HostSource: "/volumes/claims/ns/ws-rw/disk.ext4",
		Kind:       volumecontract.AttachmentFileBind,
		ReadOnly:   false,
	})
	require.NoError(t, err)
	assert.Equal(t, "/volumes/vol-0.img", p0)

	p1, err := stageJailVolume(jailRoot, 1, volumecontract.PreparedVolume{
		ClaimName:  "ws-ro",
		HostSource: "/dev/fake-blk-1",
		Kind:       volumecontract.AttachmentBlockDevice,
		ReadOnly:   true,
	})
	require.NoError(t, err)
	assert.Equal(t, "/volumes/vol-1.img", p1)

	require.Len(t, rwCalls, 1)
	require.Len(t, roCalls, 1)

	require.NoError(t, removeJailRootDir(stateRoot, binaryPath, jailerPath, sandboxID))
	assert.ElementsMatch(t, []string{
		filepath.Join(jailRoot, jailerVolumesDir, "vol-0.img"),
		filepath.Join(jailRoot, jailerVolumesDir, "vol-1.img"),
	}, detachCalls)
	_, err = os.Stat(filepath.Dir(jailRoot))
	assert.True(t, os.IsNotExist(err), "jail directory must be removed after detaching volume mounts")
}

func TestVMMEnginePartialMountFailureKillsVMMAndDetachesJail(t *testing.T) {
	stateRoot := t.TempDir()
	srv := newVolumeRecordingFCServer(t)
	launcher := &vmmFakeLauncher{}

	origDetach := detachVolumeMount
	t.Cleanup(func() { detachVolumeMount = origDetach })
	var detached []string
	detachVolumeMount = func(target string) error {
		detached = append(detached, target)
		return nil
	}

	vmDir := filepath.Join(stateRoot, sandboxStateDir, "sb-partial-mount")
	require.NoError(t, os.MkdirAll(vmDir, 0o750))
	diskPath := filepath.Join(vmDir, instanceRootfsName)
	vmstatePath := filepath.Join(stateRoot, "vmstate.bin")
	memPath := filepath.Join(stateRoot, "memory.bin")
	for _, p := range []string{diskPath, vmstatePath, memPath} {
		require.NoError(t, os.WriteFile(p, []byte("stub"), 0o600))
	}

	engine := NewVMMEngine(VMMEngineConfig{
		Config: runtimecatalog.FirecrackerConfig{
			BinaryPath:    "/usr/bin/firecracker",
			JailerPath:    "/usr/bin/jailer",
			StateRoot:     stateRoot,
			DefaultVCPUs:  2,
			DefaultMemory: "512Mi",
		},
		Launcher:     launcher,
		NewClient:    func(string) *Client { return NewClient(srv.socket) },
		WaitSocket:   func(context.Context, string, time.Duration) error { return nil },
		AlignJailKVM: func(string, string) error { return nil },
		SyncGuestClock: func(context.Context, string, int, *artifacts.VMGuestControl, *Client) error {
			return nil
		},
		StageJailVolume: func(jailRoot string, index int, _ volumecontract.PreparedVolume) (string, error) {
			volDir := filepath.Join(jailRoot, jailerVolumesDir)
			if err := os.MkdirAll(volDir, 0o750); err != nil {
				return "", err
			}
			stub := filepath.Join(volDir, volumeJailFilename(index))
			if err := os.WriteFile(stub, nil, 0o640); err != nil {
				return "", err
			}
			return volumeChrootDrivePath(index), nil
		},
		MountGuestVolumes: func(context.Context, string, int, *artifacts.VMGuestControl, *Client, []guestcontrol.VolumeSpec, bool) error {
			return errors.New("guest mount failed on second volume")
		},
	})

	spec := directvm.VMStartSpec{
		VM: directvm.VMRef{
			Identity: fastletapi.SandboxIdentity{SandboxUID: "sb-partial-mount", Namespace: "default", Name: "sb-partial-mount", InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-1"},
			Dir:      vmDir,
		},
		Boot: directvm.BootParameters{
			Kind:           directvm.BootKindFull,
			EngineMetadata: map[string]string{EngineMetadataPCIEnabled: engineMetaBoolTrue},
		},
		Disk: directvm.DiskAttachment{Path: diskPath},
		Slot: fastletnetwork.Slot{ID: "slot-0", GuestTap: "tap0", NetNSPath: "/var/run/netns/slot-0"},
		Volumes: []directvm.VolumeAttachment{{
			Prepared: volumecontract.PreparedVolume{
				ClaimName:  "ws-1",
				HostSource: "/dev/fake-blk-0",
				Kind:       volumecontract.AttachmentBlockDevice,
				FSUUID:     "11111111-2222-3333-4444-555555555555",
				IOEngine:   volumecontract.IOEngineAsync,
				CacheType:  volumecontract.CacheTypeUnsafe,
			},
			Mounts: []fastletapi.SandboxVolumeMountSpec{{MountPath: "/mnt/workspace"}},
		}},
	}

	err := engine.Restore(context.Background(), spec, directvm.VMStateFiles{StatePath: vmstatePath, MemoryPath: memPath})
	require.Error(t, err)
	require.Len(t, launcher.procs, 1)
	assert.True(t, launcher.procs[0].killed.Load(), "VMM process must be killed when MountGuestVolumes fails")
	require.Len(t, detached, 1)
	assert.Equal(t, "vol-0.img", filepath.Base(detached[0]))
}

func TestVMMEngineQuiesceVolumesForStop(t *testing.T) {
	stateRoot := t.TempDir()
	srv := newVolumeRecordingFCServer(t)

	var gotAction guestcontrol.VolumeQuiesceAction
	var gotLease time.Duration
	var hasDeadline bool
	quiesceCalls := 0

	engine := NewVMMEngine(VMMEngineConfig{
		Config: runtimecatalog.FirecrackerConfig{
			BinaryPath: "/usr/bin/firecracker",
			StateRoot:  stateRoot,
		},
		NewClient: func(string) *Client { return NewClient(srv.socket) },
		QuiesceGuestVolumes: func(ctx context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, action guestcontrol.VolumeQuiesceAction, lease time.Duration) error {
			quiesceCalls++
			gotAction = action
			gotLease = lease
			_, hasDeadline = ctx.Deadline()
			return nil
		},
	})

	id := fastletapi.SandboxIdentity{SandboxUID: "sb-quiesce", Namespace: "default", Name: "sb-quiesce", InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-1"}
	vm := directvm.VMRef{Identity: id, ControlEndpoint: srv.socket}
	engine.trackVM(id.SandboxUID, &trackedVM{pid: 5555, apiAddress: srv.socket})

	// ROX-only volumes must skip guest quiesce.
	require.NoError(t, engine.QuiesceVolumesForStop(context.Background(), vm, directvm.BootParameters{}, []volumecontract.PersistedVolumeAttachment{
		{ClaimName: "ws-ro", ReadOnly: true},
	}))
	assert.Zero(t, quiesceCalls)

	// RWO volume invokes QuiesceGuestVolumes(unmount, lease=0) with a bounded deadline.
	require.NoError(t, engine.QuiesceVolumesForStop(context.Background(), vm, directvm.BootParameters{}, []volumecontract.PersistedVolumeAttachment{
		{ClaimName: "ws-rw", ReadOnly: false},
	}))
	assert.Equal(t, 1, quiesceCalls)
	assert.Equal(t, guestcontrol.VolumeQuiesceUnmount, gotAction)
	assert.Zero(t, gotLease)
	assert.True(t, hasDeadline)
}

func TestFileInstanceStorePersistsVolumeAttachments(t *testing.T) {
	store, err := NewFileInstanceStore(FileInstanceStoreConfig{
		StateRoot: t.TempDir(),
		PodUID:    "pod-vol",
		Namespace: "default",
	})
	require.NoError(t, err)

	id := fastletapi.SandboxIdentity{
		SandboxUID:         "sb-persist-vol",
		Namespace:          "default",
		Name:               "sb-persist-vol",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-1",
		FastletPodUID:      "pod-vol",
	}
	wantVolumes := []volumecontract.PersistedVolumeAttachment{
		{
			ClaimName:   "ws-1",
			HostSource:  "/dev/fake-blk-0",
			Kind:        volumecontract.AttachmentBlockDevice,
			FSUUID:      "11111111-2222-3333-4444-555555555555",
			ReadOnly:    false,
			CacheType:   volumecontract.CacheTypeUnsafe,
			VolumeEpoch: 3,
		},
	}
	record := directvm.InstanceRecord{
		Attempt: directvm.VMRef{Identity: id},
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: "tpl:pci"},
		},
		Phase:     directvm.InstancePhaseRunning,
		CreatedAt: time.Now().Unix(),
		Volumes:   wantVolumes,
	}
	require.NoError(t, store.Commit(context.Background(), record))

	loaded, err := store.Current(context.Background(), id.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, loaded)
	assert.Equal(t, wantVolumes, loaded.Volumes)
}

func findEvent(events []string, target string) int {
	for i, e := range events {
		if e == target {
			return i
		}
	}
	return -1
}

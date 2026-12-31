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
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivertest"
)

type volumeRecordingFCServer struct {
	mu               sync.Mutex
	socket           string
	state            string
	events           []string
	bootSources      []BootSourceRequest
	drives           []DriveRequest
	driveRawJSON     []map[string]any
	vsocks           []VSockRequest
	patchStates      []string
	failDriveIDs     map[string]int
	failSnapshotLoad int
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
		if s.failSnapshotLoad != 0 {
			http.Error(w, "injected snapshot load failure", s.failSnapshotLoad)
			return
		}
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

	// PCI Checkpoint restore is supported in WP-8b; non-PCI checkpoint restore is rejected.
	require.NoError(t, engine.ValidateVolumeBoot(directvm.BootParameters{
		Kind: directvm.BootKindCheckpoint,
		EngineMetadata: map[string]string{
			EngineMetadataPCIEnabled: engineMetaBoolTrue,
		},
	}, vols))
	err = engine.ValidateVolumeBoot(directvm.BootParameters{
		Kind:           directvm.BootKindCheckpoint,
		EngineMetadata: map[string]string{},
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
	var nextResult guestcontrol.VolumeQuiesceResult
	quiesceCalls := 0

	engine := NewVMMEngine(VMMEngineConfig{
		Config: runtimecatalog.FirecrackerConfig{
			BinaryPath: "/usr/bin/firecracker",
			StateRoot:  stateRoot,
		},
		NewClient: func(string) *Client { return NewClient(srv.socket) },
		QuiesceGuestVolumes: func(ctx context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, action guestcontrol.VolumeQuiesceAction, lease time.Duration) (guestcontrol.VolumeQuiesceResult, error) {
			quiesceCalls++
			gotAction = action
			gotLease = lease
			_, hasDeadline = ctx.Deadline()
			return nextResult, nil
		},
	})

	id := fastletapi.SandboxIdentity{SandboxUID: "sb-quiesce", Namespace: "default", Name: "sb-quiesce", InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-1"}
	vm := directvm.VMRef{Identity: id, ControlEndpoint: srv.socket}
	engine.trackVM(id.SandboxUID, &trackedVM{pid: 5555, apiAddress: srv.socket})

	// ROX-only volumes must skip guest quiesce.
	res, err := engine.QuiesceVolumesForStop(context.Background(), vm, directvm.BootParameters{}, []volumecontract.PersistedVolumeAttachment{
		{ClaimName: "ws-ro", ReadOnly: true},
	})
	require.NoError(t, err)
	assert.Empty(t, res.NeedsRecoveryFSUUIDs)
	assert.False(t, res.AllRWONeedRecovery)
	assert.Zero(t, quiesceCalls)

	// RWO volume invokes QuiesceGuestVolumes(unmount, lease=0) with a bounded deadline and propagates structured recovery signals.
	nextResult = guestcontrol.VolumeQuiesceResult{
		NeedsRecoveryVolumes:   []string{"76cd4c8d-e059-57bd-b87a-57a81705bdbc"},
		VolumeRecoveryRequired: true,
	}
	res, err = engine.QuiesceVolumesForStop(context.Background(), vm, directvm.BootParameters{}, []volumecontract.PersistedVolumeAttachment{
		{ClaimName: "ws-rw", FSUUID: "76cd4c8d-e059-57bd-b87a-57a81705bdbc", ReadOnly: false},
	})
	require.NoError(t, err)
	assert.Equal(t, 1, quiesceCalls)
	assert.Equal(t, guestcontrol.VolumeQuiesceUnmount, gotAction)
	assert.Zero(t, gotLease)
	assert.True(t, hasDeadline)
	assert.Equal(t, []string{"76cd4c8d-e059-57bd-b87a-57a81705bdbc"}, res.NeedsRecoveryFSUUIDs)
	assert.True(t, res.AllRWONeedRecovery)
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
		PausedVolumes: []volumecontract.PausedVolumeHandle{
			{
				ClaimName:   "ws-1",
				FSUUID:      "11111111-2222-3333-4444-555555555555",
				ReadOnly:    false,
				CacheType:   volumecontract.CacheTypeUnsafe,
				VolumeEpoch: 3,
			},
		},
	}
	require.NoError(t, store.Commit(context.Background(), record))

	loaded, err := store.Current(context.Background(), id.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, loaded)
	assert.Equal(t, wantVolumes, loaded.Volumes)
	assert.Equal(t, record.PausedVolumes, loaded.PausedVolumes)
}

func seedVolumeFullCaptureFixture(t *testing.T, uid string) (string, *vmmFakeServer, directvm.CaptureSpec) {
	t.Helper()
	stateRoot := t.TempDir()
	imageRef := "app:v1"
	seedNativeCacheEntry(t, stateRoot, imageRef, testBootManifestDoc(t, false, nil), false, true)

	dir := filepath.Join(stateRoot, sandboxStateDir, uid)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	disk := filepath.Join(dir, instanceRootfsName)
	require.NoError(t, os.WriteFile(disk, []byte("live-rootfs-data"), 0o640))

	server := newVMMFakeServer(t)
	server.state = vmRunning

	id := testIdentity(uid)
	require.NoError(t, saveState(dir, &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: imageRef},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "512Mi", PIDs: 256},
		},
		Phase:      PhaseRunning,
		PID:        4201,
		APIAddress: server.socket,
	}))

	spec := directvm.CaptureSpec{
		VM:           directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: server.socket},
		SnapshotID:   "snap-vol-1",
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tmpl-v2",
		Disk:         directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: id, Path: disk, Provider: ArtifactProviderNative}, Path: disk},
		StagingDir:   filepath.Join(stateRoot, snapshotStagingDir, "snap-vol-1"),
	}
	return stateRoot, server, spec
}

func TestVMMEngineCheckpointPauseFreezeOrderingAndFailureRollback(t *testing.T) {
	t.Run("freeze_before_pause_excludes_volume_disk_and_keeps_paused", func(t *testing.T) {
		stateRoot, server, spec := seedVolumeFullCaptureFixture(t, "sb-vol-pause-ok")
		spec.Kind = fastletapi.SnapshotKindCheckpoint
		spec.TemplateName = ""
		spec.KeepPaused = true
		spec.Volumes = []volumecontract.PersistedVolumeAttachment{
			{ClaimName: "ws-rw", HostSource: "/volumes/claims/default/ws-rw/disk.ext4", Kind: volumecontract.AttachmentFileBind, FSUUID: "1111-2222", ReadOnly: false, VolumeEpoch: 1},
		}

		var events []string
		var mu sync.Mutex
		recordEvent := func(ev string) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}
		var freezeLease time.Duration

		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
			QuiesceGuestVolumes: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, action guestcontrol.VolumeQuiesceAction, lease time.Duration) (guestcontrol.VolumeQuiesceResult, error) {
				recordEvent("quiesce:" + string(action))
				if action == guestcontrol.VolumeQuiesceFreeze {
					freezeLease = lease
					// Assert VMM has not been paused yet when freeze runs.
					assert.Equal(t, vmRunning, server.currentState(), "freeze must run before PATCH /vm (Paused)")
				}
				return guestcontrol.VolumeQuiesceResult{}, nil
			},
		})

		artifact, err := engine.Capture(context.Background(), spec)
		require.NoError(t, err)
		assert.Equal(t, 15*time.Second, freezeLease)
		assert.Equal(t, []string{"quiesce:freeze"}, events)
		assert.Equal(t, vmPaused, server.currentState(), "KeepPaused checkpoint must leave VM paused")
		assert.NoFileExists(t, filepath.Join(artifact.StagingDir, "disk.ext4"))
		assert.NoDirExists(t, filepath.Join(artifact.StagingDir, jailerVolumesDir))

		// RecoverCapture on a paused volume-attached VM resumes and best-effort thaws.
		require.NoError(t, engine.RecoverCapture(context.Background(), spec.VM))
		assert.Equal(t, vmRunning, server.currentState())
		// Populate volumes on state to verify RecoverCapture calls thaw when RW volumes exist.
		st, loadErr := loadState(spec.VM.Dir)
		require.NoError(t, loadErr)
		st.Volumes = spec.Volumes
		require.NoError(t, saveState(spec.VM.Dir, st))
		require.NoError(t, NewClient(server.socket).Pause(context.Background()))
		require.NoError(t, engine.RecoverCapture(context.Background(), spec.VM))
		assert.Equal(t, []string{"quiesce:freeze", "quiesce:thaw"}, events)
	})

	t.Run("freeze_failure_triggers_best_effort_thaw_and_aborts_before_pause", func(t *testing.T) {
		stateRoot, server, spec := seedVolumeFullCaptureFixture(t, "sb-vol-freeze-fail")
		spec.Kind = fastletapi.SnapshotKindCheckpoint
		spec.TemplateName = ""
		spec.KeepPaused = true
		spec.Volumes = []volumecontract.PersistedVolumeAttachment{
			{ClaimName: "ws-rw", HostSource: "/volumes/claims/default/ws-rw/disk.ext4", Kind: volumecontract.AttachmentFileBind, FSUUID: "1111-2222", ReadOnly: false, VolumeEpoch: 1},
		}

		var actions []guestcontrol.VolumeQuiesceAction
		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
			QuiesceGuestVolumes: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, action guestcontrol.VolumeQuiesceAction, _ time.Duration) (guestcontrol.VolumeQuiesceResult, error) {
				actions = append(actions, action)
				if action == guestcontrol.VolumeQuiesceFreeze {
					return guestcontrol.VolumeQuiesceResult{}, errors.New("FIFREEZE EBUSY")
				}
				return guestcontrol.VolumeQuiesceResult{}, nil
			},
		})

		_, err := engine.Capture(context.Background(), spec)
		require.Error(t, err)
		assert.Equal(t, []guestcontrol.VolumeQuiesceAction{guestcontrol.VolumeQuiesceFreeze, guestcontrol.VolumeQuiesceThaw}, actions)
		assert.Equal(t, vmRunning, server.currentState(), "freeze failure must abort before PATCH /vm (Paused)")
		assert.Empty(t, server.recordedCalls(), "VMM API must not be called when freeze fails")
	})

	t.Run("dump_failure_after_freeze_resumes_and_thaws", func(t *testing.T) {
		stateRoot, server, spec := seedVolumeFullCaptureFixture(t, "sb-vol-dump-fail")
		spec.Kind = fastletapi.SnapshotKindCheckpoint
		spec.TemplateName = ""
		spec.KeepPaused = true
		spec.Volumes = []volumecontract.PersistedVolumeAttachment{
			{ClaimName: "ws-rw", HostSource: "/volumes/claims/default/ws-rw/disk.ext4", Kind: volumecontract.AttachmentFileBind, FSUUID: "1111-2222", ReadOnly: false, VolumeEpoch: 1},
		}
		server.failPath["PUT /snapshot/create"] = http.StatusInternalServerError

		var actions []guestcontrol.VolumeQuiesceAction
		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
			QuiesceGuestVolumes: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, action guestcontrol.VolumeQuiesceAction, _ time.Duration) (guestcontrol.VolumeQuiesceResult, error) {
				actions = append(actions, action)
				return guestcontrol.VolumeQuiesceResult{}, nil
			},
		})

		_, err := engine.Capture(context.Background(), spec)
		require.Error(t, err)
		assert.Equal(t, vmRunning, server.currentState())
		assert.Equal(t, []guestcontrol.VolumeQuiesceAction{guestcontrol.VolumeQuiesceFreeze, guestcontrol.VolumeQuiesceThaw}, actions)
	})

	t.Run("freeze_lease_expired_before_pause_ack_rolls_back_and_aborts", func(t *testing.T) {
		origLease := volumeQuiesceFreezeLease
		volumeQuiesceFreezeLease = 25 * time.Millisecond
		t.Cleanup(func() { volumeQuiesceFreezeLease = origLease })

		stateRoot, server, spec := seedVolumeFullCaptureFixture(t, "sb-vol-lease-exp")
		spec.Kind = fastletapi.SnapshotKindCheckpoint
		spec.TemplateName = ""
		spec.KeepPaused = true
		spec.Volumes = []volumecontract.PersistedVolumeAttachment{
			{ClaimName: "ws-rw", HostSource: "/volumes/claims/default/ws-rw/disk.ext4", Kind: volumecontract.AttachmentFileBind, FSUUID: "1111-2222", ReadOnly: false, VolumeEpoch: 1},
		}

		var actions []guestcontrol.VolumeQuiesceAction
		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
			QuiesceGuestVolumes: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, action guestcontrol.VolumeQuiesceAction, _ time.Duration) (guestcontrol.VolumeQuiesceResult, error) {
				actions = append(actions, action)
				if action == guestcontrol.VolumeQuiesceFreeze {
					// Spend longer than volumeQuiesceFreezeLease so the lease has
					// already expired before PATCH /vm (Paused) can complete.
					time.Sleep(40 * time.Millisecond)
				}
				return guestcontrol.VolumeQuiesceResult{}, nil
			},
		})

		_, err := engine.Capture(context.Background(), spec)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "freeze lease expired")
		assert.Equal(t, vmRunning, server.currentState(), "expired freeze lease must not leave VM paused")
		assert.Equal(t, []guestcontrol.VolumeQuiesceAction{guestcontrol.VolumeQuiesceFreeze, guestcontrol.VolumeQuiesceThaw}, actions)
		assert.Empty(t, server.recordedCalls(), "VMM pause must not be sent after freeze lease already expired")
	})

	t.Run("pause_stalled_past_freeze_lease_rolls_back_paused_vm_and_thaws_once", func(t *testing.T) {
		origLease := volumeQuiesceFreezeLease
		volumeQuiesceFreezeLease = 35 * time.Millisecond
		t.Cleanup(func() { volumeQuiesceFreezeLease = origLease })

		stateRoot, server, spec := seedVolumeFullCaptureFixture(t, "sb-vol-pause-stall")
		spec.Kind = fastletapi.SnapshotKindCheckpoint
		spec.TemplateName = ""
		spec.KeepPaused = true
		spec.Volumes = []volumecontract.PersistedVolumeAttachment{
			{ClaimName: "ws-rw", HostSource: "/volumes/claims/default/ws-rw/disk.ext4", Kind: volumecontract.AttachmentFileBind, FSUUID: "1111-2222", ReadOnly: false, VolumeEpoch: 1},
		}
		server.onPatchVM = func(state string) {
			if state == vmPaused {
				// Simulate Firecracker pausing the VM but acknowledging PATCH /vm
				// after the freeze lease deadline has elapsed.
				time.Sleep(60 * time.Millisecond)
			}
		}

		var actions []guestcontrol.VolumeQuiesceAction
		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
			QuiesceGuestVolumes: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, action guestcontrol.VolumeQuiesceAction, _ time.Duration) (guestcontrol.VolumeQuiesceResult, error) {
				actions = append(actions, action)
				return guestcontrol.VolumeQuiesceResult{}, nil
			},
		})

		_, err := engine.Capture(context.Background(), spec)
		require.Error(t, err)
		assert.Equal(t, vmRunning, server.currentState(), "late pause after freeze lease expiry must roll back and resume VM")
		assert.Equal(t, []guestcontrol.VolumeQuiesceAction{guestcontrol.VolumeQuiesceFreeze, guestcontrol.VolumeQuiesceThaw}, actions)
		assert.NotContains(t, server.recordedCalls(), "PUT /snapshot/create", "must abort before creating snapshot")
	})
}

func TestVMMEngineCheckpointResumeOrderingAndThawRollback(t *testing.T) {
	runCheckpointRestore := func(t *testing.T, thawErr error) (*volumeRecordingFCServer, *vmmFakeLauncher, []string, error) {
		t.Helper()
		stateRoot := t.TempDir()
		srv := newVolumeRecordingFCServer(t)
		launcher := &vmmFakeLauncher{}

		var stagedPaths []string
		var mountCalled bool

		engine := NewVMMEngine(VMMEngineConfig{
			Config: runtimecatalog.FirecrackerConfig{
				BinaryPath:    "/usr/bin/firecracker",
				StateRoot:     stateRoot,
				DefaultVCPUs:  2,
				DefaultMemory: "512Mi",
			},
			Launcher:     launcher,
			NewClient:    func(string) *Client { return NewClient(srv.socket) },
			WaitSocket:   func(context.Context, string, time.Duration) error { return nil },
			AlignJailKVM: func(string, string) error { return nil },
			StageJailVolume: func(jailRoot string, index int, vol volumecontract.PreparedVolume) (string, error) {
				target := volumeChrootDrivePath(index)
				stagedPaths = append(stagedPaths, target+"="+vol.HostSource)
				srv.addEvent("StageJailVolume:" + target)
				return target, nil
			},
			SyncGuestClock: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client) error {
				srv.addEvent("SyncGuestClock")
				return nil
			},
			MountGuestVolumes: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, _ []guestcontrol.VolumeSpec, _ bool) error {
				mountCalled = true
				srv.addEvent("MountGuestVolumes")
				return nil
			},
			QuiesceGuestVolumes: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, action guestcontrol.VolumeQuiesceAction, lease time.Duration) (guestcontrol.VolumeQuiesceResult, error) {
				srv.addEvent("QuiesceGuestVolumes:" + string(action))
				assert.Equal(t, guestcontrol.VolumeQuiesceThaw, action)
				assert.Zero(t, lease)
				return guestcontrol.VolumeQuiesceResult{}, thawErr
			},
		})

		uid := "sb-ckpt-vol-resume"
		vmDir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(vmDir, 0o750))
		diskPath := filepath.Join(vmDir, instanceRootfsName)
		vmstatePath := filepath.Join(stateRoot, "vmstate.bin")
		memPath := filepath.Join(stateRoot, "memory.bin")
		for _, p := range []string{diskPath, vmstatePath, memPath} {
			require.NoError(t, os.WriteFile(p, []byte("stub"), 0o600))
		}

		spec := directvm.VMStartSpec{
			VM: directvm.VMRef{
				Identity: fastletapi.SandboxIdentity{SandboxUID: uid, Namespace: "default", Name: uid, InstanceGeneration: 2, AssignmentAttempt: 1, RuntimeInstanceID: "rt-2"},
				Dir:      vmDir,
			},
			Boot: directvm.BootParameters{
				Kind:           directvm.BootKindCheckpoint,
				VCPUCount:      2,
				MemoryMiB:      512,
				EngineMetadata: map[string]string{EngineMetadataPCIEnabled: engineMetaBoolTrue},
			},
			Disk: directvm.DiskAttachment{Path: diskPath},
			Slot: fastletnetwork.Slot{ID: "slot-0", GuestTap: "tap0"},
			Volumes: []directvm.VolumeAttachment{
				{
					Prepared: volumecontract.PreparedVolume{
						ClaimName:   "ws-rw",
						HostSource:  "/var/lib/fast-sandbox/volumes/claims/default/ws-rw/disk.ext4",
						Kind:        volumecontract.AttachmentFileBind,
						FSUUID:      "11111111-2222-3333-4444-555555555555",
						ReadOnly:    false,
						IOEngine:    volumecontract.IOEngineSync,
						CacheType:   volumecontract.CacheTypeUnsafe,
						VolumeEpoch: 1,
					},
					Mounts: []fastletapi.SandboxVolumeMountSpec{{MountPath: "/mnt/workspace"}},
				},
			},
		}
		err := engine.Restore(context.Background(), spec, directvm.VMStateFiles{
			StatePath:  vmstatePath,
			MemoryPath: memPath,
		})
		assert.False(t, mountCalled, "checkpoint restore must never invoke MountGuestVolumes")
		return srv, launcher, stagedPaths, err
	}

	t.Run("success_skips_drives_and_mount_and_runs_clock_then_thaw", func(t *testing.T) {
		srv, _, _, err := runCheckpointRestore(t, nil)
		require.NoError(t, err)

		events := srv.snapshotEvents()
		idxLoad := findEvent(events, "PUT /snapshot/load")
		idxResume := findEvent(events, "PATCH /vm")
		idxClock := findEvent(events, "SyncGuestClock")
		idxThaw := findEvent(events, "QuiesceGuestVolumes:thaw")
		require.True(t, idxLoad >= 0 && idxLoad < idxResume && idxResume < idxClock && idxClock < idxThaw,
			"strict checkpoint restore ordering violated: %v", events)

		srv.mu.Lock()
		assert.Empty(t, srv.drives, "checkpoint restore must never send PUT /drives/vol_<i>")
		srv.mu.Unlock()
	})

	t.Run("thaw_failure_kills_restored_vmm_and_is_not_before_vm_resume", func(t *testing.T) {
		_, launcher, _, err := runCheckpointRestore(t, errors.New("FITHAW failed"))
		require.Error(t, err)
		assert.NotErrorIs(t, err, directvm.ErrRestoreBeforeVMResume, "post-resume thaw failure must NOT be classified as before-VM-resume")
		require.NotEmpty(t, launcher.procs)
		assert.True(t, launcher.procs[len(launcher.procs)-1].killed.Load(), "thaw failure must kill restored VMM process")
	})

	t.Run("snapshot_load_failure_wraps_err_restore_before_vm_resume", func(t *testing.T) {
		stateRoot := t.TempDir()
		srv := newVolumeRecordingFCServer(t)
		srv.failSnapshotLoad = http.StatusInternalServerError
		launcher := &vmmFakeLauncher{}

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
		})

		uid := "sb-ckpt-load-fail"
		vmDir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(vmDir, 0o750))
		diskPath := filepath.Join(vmDir, instanceRootfsName)
		vmstatePath := filepath.Join(stateRoot, "vmstate.bin")
		memPath := filepath.Join(stateRoot, "memory.bin")
		for _, p := range []string{diskPath, vmstatePath, memPath} {
			require.NoError(t, os.WriteFile(p, []byte("stub"), 0o600))
		}

		err := engine.Restore(context.Background(), directvm.VMStartSpec{
			VM: directvm.VMRef{
				Identity: fastletapi.SandboxIdentity{SandboxUID: uid, Namespace: "default", Name: uid, InstanceGeneration: 2, AssignmentAttempt: 1, RuntimeInstanceID: "rt-2"},
				Dir:      vmDir,
			},
			Boot: directvm.BootParameters{
				Kind:           directvm.BootKindCheckpoint,
				VCPUCount:      2,
				MemoryMiB:      512,
				EngineMetadata: map[string]string{EngineMetadataPCIEnabled: engineMetaBoolTrue},
			},
			Disk: directvm.DiskAttachment{Path: diskPath},
			Slot: fastletnetwork.Slot{ID: "slot-0", GuestTap: "tap0"},
			Volumes: []directvm.VolumeAttachment{{
				Prepared: volumecontract.PreparedVolume{
					ClaimName:   "ws-rw",
					HostSource:  "/var/lib/fast-sandbox/volumes/claims/default/ws-rw/disk.ext4",
					Kind:        volumecontract.AttachmentFileBind,
					FSUUID:      "11111111-2222-3333-4444-555555555555",
					ReadOnly:    false,
					VolumeEpoch: 1,
				},
			}},
		}, directvm.VMStateFiles{StatePath: vmstatePath, MemoryPath: memPath})
		require.ErrorIs(t, err, directvm.ErrRestoreBeforeVMResume)
	})

	t.Run("jailed_checkpoint_restore_stages_same_volume_path_before_snapshot_load", func(t *testing.T) {
		stateRoot := t.TempDir()
		srv := newVolumeRecordingFCServer(t)
		launcher := &vmmFakeLauncher{}

		origDetach := detachVolumeMount
		t.Cleanup(func() { detachVolumeMount = origDetach })
		detachVolumeMount = func(string) error { return nil }

		var stagedIndices []int
		var stagedTargets []string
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
			StageJailVolume: func(jailRoot string, index int, vol volumecontract.PreparedVolume) (string, error) {
				stagedIndices = append(stagedIndices, index)
				target := filepath.Join(jailRoot, jailerVolumesDir, volumeJailFilename(index))
				stagedTargets = append(stagedTargets, target)
				srv.addEvent("StageJailVolume:" + volumeChrootDrivePath(index))
				return volumeChrootDrivePath(index), nil
			},
			SyncGuestClock: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client) error {
				srv.addEvent("SyncGuestClock")
				return nil
			},
			QuiesceGuestVolumes: func(_ context.Context, _ string, _ int, _ *artifacts.VMGuestControl, _ *Client, action guestcontrol.VolumeQuiesceAction, lease time.Duration) (guestcontrol.VolumeQuiesceResult, error) {
				srv.addEvent("QuiesceGuestVolumes:" + string(action))
				assert.Equal(t, guestcontrol.VolumeQuiesceThaw, action)
				assert.Zero(t, lease)
				return guestcontrol.VolumeQuiesceResult{}, nil
			},
		})

		uid := "sb-ckpt-jail-vol"
		vmDir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(vmDir, 0o750))
		diskPath := filepath.Join(vmDir, instanceRootfsName)
		vmstatePath := filepath.Join(stateRoot, "vmstate.bin")
		memPath := filepath.Join(stateRoot, "memory.bin")
		for _, p := range []string{diskPath, vmstatePath, memPath} {
			require.NoError(t, os.WriteFile(p, []byte("stub"), 0o600))
		}

		spec := directvm.VMStartSpec{
			VM: directvm.VMRef{
				Identity: fastletapi.SandboxIdentity{SandboxUID: uid, Namespace: "default", Name: uid, InstanceGeneration: 2, AssignmentAttempt: 1, RuntimeInstanceID: "rt-2"},
				Dir:      vmDir,
			},
			Boot: directvm.BootParameters{
				Kind:           directvm.BootKindCheckpoint,
				VCPUCount:      2,
				MemoryMiB:      512,
				EngineMetadata: map[string]string{EngineMetadataPCIEnabled: engineMetaBoolTrue},
			},
			Disk: directvm.DiskAttachment{Path: diskPath},
			Slot: fastletnetwork.Slot{ID: "slot-0", GuestTap: "tap0", NetNSPath: "/var/run/netns/slot-0"},
			Volumes: []directvm.VolumeAttachment{
				{
					Prepared: volumecontract.PreparedVolume{
						ClaimName:   "ws-0",
						HostSource:  "/var/lib/fast-sandbox/volumes/claims/default/ws-0/disk.ext4",
						Kind:        volumecontract.AttachmentFileBind,
						FSUUID:      "11111111-2222-3333-4444-555555555555",
						ReadOnly:    false,
						VolumeEpoch: 1,
					},
				},
				{
					Prepared: volumecontract.PreparedVolume{
						ClaimName:   "ws-1",
						HostSource:  "/var/lib/fast-sandbox/volumes/claims/default/ws-1/disk.ext4",
						Kind:        volumecontract.AttachmentFileBind,
						FSUUID:      "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
						ReadOnly:    true,
						VolumeEpoch: 2,
					},
				},
			},
		}
		require.NoError(t, engine.Restore(context.Background(), spec, directvm.VMStateFiles{
			StatePath:  vmstatePath,
			MemoryPath: memPath,
		}))

		assert.Equal(t, []int{0, 1}, stagedIndices)
		require.Len(t, stagedTargets, 2)
		assert.True(t, filepath.Base(stagedTargets[0]) == "vol-0.img" && filepath.Base(filepath.Dir(stagedTargets[0])) == jailerVolumesDir)
		assert.True(t, filepath.Base(stagedTargets[1]) == "vol-1.img" && filepath.Base(filepath.Dir(stagedTargets[1])) == jailerVolumesDir)

		events := srv.snapshotEvents()
		idxStage0 := findEvent(events, "StageJailVolume:/volumes/vol-0.img")
		idxStage1 := findEvent(events, "StageJailVolume:/volumes/vol-1.img")
		idxLoad := findEvent(events, "PUT /snapshot/load")
		idxClock := findEvent(events, "SyncGuestClock")
		idxThaw := findEvent(events, "QuiesceGuestVolumes:thaw")
		require.True(t, idxStage0 >= 0 && idxStage0 < idxStage1 && idxStage1 < idxLoad && idxLoad < idxClock && idxClock < idxThaw,
			"jailed checkpoint restore ordering violated: %v", events)
		srv.mu.Lock()
		assert.Empty(t, srv.drives, "jailed checkpoint restore must not send PUT /drives")
		srv.mu.Unlock()
	})
}

func TestVMMEngineFullSnapshotFailsClosedOnVolumeAttachedSandbox(t *testing.T) {
	stateRoot, server, spec := seedVolumeFullCaptureFixture(t, "sb-vol-full-reject")
	spec.Kind = fastletapi.SnapshotKindTemplate
	spec.Mode = fastletapi.SnapshotModeFull
	spec.Volumes = []volumecontract.PersistedVolumeAttachment{
		{ClaimName: "ws-rw", HostSource: "/volumes/claims/default/ws-rw/disk.ext4", Kind: volumecontract.AttachmentFileBind, FSUUID: "1111-2222", VolumeEpoch: 1},
	}

	engine := NewVMMEngine(VMMEngineConfig{
		Config:       testVMMConfig(stateRoot),
		SnapshotFree: func(string) int64 { return 10 << 30 },
	})

	// Direct CheckSnapshot preflight rejects Full template snapshots on volume-attached sandboxes.
	err := engine.CheckSnapshot(context.Background(), directvm.InstanceRecord{
		Volumes: spec.Volumes,
	}, &runtimecontract.SnapshotInput{
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-full",
	})
	require.ErrorIs(t, err, runtimecontract.ErrSnapshotUnsupported)

	// Direct Capture rejects Full template snapshots fail-closed before touching VMM.
	_, err = engine.Capture(context.Background(), spec)
	require.ErrorIs(t, err, runtimecontract.ErrSnapshotUnsupported)
	assert.Empty(t, server.recordedCalls(), "Full snapshot preflight must fail closed without pausing VMM")

	// Checkpoint snapshots on volume-attached sandboxes without KeepPaused=true also fail closed.
	err = engine.CheckSnapshot(context.Background(), directvm.InstanceRecord{
		Volumes: spec.Volumes,
	}, &runtimecontract.SnapshotInput{
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		KeepPaused: false,
	})
	require.ErrorIs(t, err, runtimecontract.ErrSnapshotUnsupported)
	spec.Kind = fastletapi.SnapshotKindCheckpoint
	spec.TemplateName = ""
	spec.KeepPaused = false
	_, err = engine.Capture(context.Background(), spec)
	require.ErrorIs(t, err, runtimecontract.ErrSnapshotUnsupported)
	assert.Empty(t, server.recordedCalls(), "unpaused checkpoint preflight must fail closed without touching VMM")
}

func TestEnsurePausedVolumesInManifest(t *testing.T) {
	stagingDir := t.TempDir()
	doc := artifacts.NewVMManifest(
		artifacts.VMMachine{VCPUCount: 2, MemoryMiB: 512, RootfsSizeMiB: 1024, RootfsDriveID: "rootfs", RootfsDrivePath: artifacts.VMRootfsDrivePath, PCIEnabled: true},
		"6.1",
		"",
		artifacts.CPUTemplateT2,
	)
	doc.Compatibility.FirecrackerVersion = managedRootfsCaptureVersion
	doc.Platform = &artifacts.VMPlatform{
		Checkpoint: &artifacts.CheckpointOwner{SandboxUID: "sb-1", Namespace: "default"},
	}
	raw, err := artifacts.MarshalVMManifest(doc)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(stagingDir, snapshotManifestName), raw, 0o600))

	want := []volumecontract.PausedVolumeHandle{
		{ClaimName: "ws-rw", FSUUID: "1111-2222", ReadOnly: false, CacheType: volumecontract.CacheTypeUnsafe, VolumeEpoch: 2},
	}

	// First call stamps pausedVolumes and reports modified=true.
	_, decoded, modified, err := ensurePausedVolumesInManifest(stagingDir, want)
	require.NoError(t, err)
	assert.True(t, modified)
	assert.Equal(t, want, pausedVolumeHandlesFromManifest(decoded))

	// Idempotent call with identical handles reports modified=false.
	_, decoded2, modified, err := ensurePausedVolumesInManifest(stagingDir, want)
	require.NoError(t, err)
	assert.False(t, modified)
	assert.Equal(t, want, pausedVolumeHandlesFromManifest(decoded2))

	// Restart-recovered call with empty handles preserves stamped handles.
	_, decoded3, modified, err := ensurePausedVolumesInManifest(stagingDir, nil)
	require.NoError(t, err)
	assert.False(t, modified)
	assert.Equal(t, want, pausedVolumeHandlesFromManifest(decoded3))

	// Conflicting handles fail closed.
	_, _, _, err = ensurePausedVolumesInManifest(stagingDir, []volumecontract.PausedVolumeHandle{
		{ClaimName: "ws-rw", FSUUID: "1111-2222", VolumeEpoch: 99},
	})
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func findEvent(events []string, target string) int {
	for i, e := range events {
		if e == target {
			return i
		}
	}
	return -1
}

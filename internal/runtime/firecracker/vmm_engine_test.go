package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/guestcontrol"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

// vmmFakeServer is a lean fake Firecracker REST API over a Unix socket.
type vmmFakeServer struct {
	mu              sync.Mutex
	socket          string
	version         string
	state           string
	vcpus           int
	memMiB          int
	calls           []string
	snapshotLoads   []SnapshotLoadRequest
	snapshotCreates []SnapshotCreateRequest
	failPath        map[string]int
	failResume      bool
}

func newVMMFakeServer(t *testing.T) *vmmFakeServer {
	t.Helper()
	s := &vmmFakeServer{
		version:  managedRootfsCaptureVersion,
		state:    "Not started",
		vcpus:    2,
		memMiB:   512,
		failPath: make(map[string]int),
	}
	s.socket = startFakeFirecracker(t, s.handle)
	return s
}

func (s *vmmFakeServer) handle(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	call := r.Method + " " + r.URL.Path
	s.calls = append(s.calls, call)

	if code, fail := s.failPath[call]; fail {
		http.Error(w, "injected failure", code)
		return
	}

	switch call {
	case "GET /version":
		_ = json.NewEncoder(w).Encode(map[string]string{"firecracker_version": s.version})
	case "GET /":
		_ = json.NewEncoder(w).Encode(map[string]string{"state": s.state})
	case "GET /machine-config":
		_ = json.NewEncoder(w).Encode(MachineConfigRequest{VCPUs: s.vcpus, MemSizeMiB: s.memMiB})
	case "PUT /machine-config":
		var req MachineConfigRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
			s.vcpus = req.VCPUs
			s.memMiB = req.MemSizeMiB
		}
		w.WriteHeader(http.StatusNoContent)
	case "PUT /boot-source", "PUT /vsock", "PUT /entropy", "PUT /balloon":
		w.WriteHeader(http.StatusNoContent)
	case "PUT /actions":
		s.state = vmRunning
		w.WriteHeader(http.StatusNoContent)
	case "PUT /snapshot/load":
		var req SnapshotLoadRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.snapshotLoads = append(s.snapshotLoads, req)
		s.state = vmPaused
		w.WriteHeader(http.StatusNoContent)
	case "PUT /snapshot/create":
		var req SnapshotCreateRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.snapshotCreates = append(s.snapshotCreates, req)
		if req.SnapshotPath != "" {
			_ = os.WriteFile(req.SnapshotPath, []byte("vmstate-bytes"), 0o600)
		}
		if req.MemFilePath != "" {
			_ = os.WriteFile(req.MemFilePath, []byte("memory-bytes"), 0o600)
		}
		w.WriteHeader(http.StatusNoContent)
	case "PATCH /vm":
		var req map[string]string
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req["state"] {
		case vmPaused:
			s.state = vmPaused
		case "Resumed":
			if s.failResume {
				http.Error(w, "resume failed", http.StatusInternalServerError)
				return
			}
			s.state = vmRunning
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		if r.Method == http.MethodPut && (filepath.Dir(r.URL.Path) == "/drives" || filepath.Dir(r.URL.Path) == "/network-interfaces") {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}
}

func (s *vmmFakeServer) recordedCalls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.calls...)
}

func (s *vmmFakeServer) currentState() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// vmmFakeProcess implements Process with observable Kill/Wait behavior.
type vmmFakeProcess struct {
	pid     int
	killed  atomic.Bool
	block   chan struct{} // when non-nil, Wait blocks until closed
	waitErr error
}

func (p *vmmFakeProcess) PID() int { return p.pid }
func (p *vmmFakeProcess) Kill() error {
	p.killed.Store(true)
	return nil
}
func (p *vmmFakeProcess) Wait() error {
	if p.block != nil {
		<-p.block
	}
	return p.waitErr
}

type vmmFakeLauncher struct {
	mu       sync.Mutex
	launches int
	lastArgs []string
	nextPID  int
	procs    []*vmmFakeProcess
	startErr error
	onStart  func(args []string)
	block    chan struct{}
}

func (l *vmmFakeLauncher) Start(_ context.Context, _ string, args []string, _ string) (Process, error) {
	return l.start(args)
}

func (l *vmmFakeLauncher) StartInDir(_ context.Context, _, _ string, args []string, _ string) (Process, error) {
	return l.start(args)
}

func (l *vmmFakeLauncher) StartInCgroup(_ context.Context, _, _, _ string, args []string, _ string) (Process, error) {
	return l.start(args)
}

func (l *vmmFakeLauncher) start(args []string) (Process, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.launches++
	l.lastArgs = append([]string(nil), args...)
	if l.startErr != nil {
		return nil, l.startErr
	}
	if l.onStart != nil {
		l.onStart(args)
	}
	if l.nextPID == 0 {
		l.nextPID = 4200
	}
	l.nextPID++
	p := &vmmFakeProcess{pid: l.nextPID, block: l.block}
	l.procs = append(l.procs, p)
	return p, nil
}

type fakeNodeCleanup struct {
	mu    sync.Mutex
	calls []string
	err   error
}

func (f *fakeNodeCleanup) EnsureRuntimeProcessesAbsent(_ context.Context, _ runtimecatalog.ResidualProcessKind, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, id)
	return f.err
}

type fakeRootfsGuest struct {
	mu           sync.Mutex
	epoch        string
	generation   uint64
	freezeCalled int
	thawCalled   int
	freezeErr    error
	thawErr      error
}

func (g *fakeRootfsGuest) FreezeAndWait(_ context.Context, req guestcontrol.Request) (guestcontrol.Response, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.freezeCalled++
	if g.freezeErr != nil {
		return guestcontrol.Response{}, g.freezeErr
	}
	return guestcontrol.Response{
		Protocol:       req.Protocol,
		Epoch:          req.Epoch,
		Generation:     req.Generation,
		State:          guestcontrol.Held,
		MaxLeaseMillis: 30000,
	}, nil
}

func (g *fakeRootfsGuest) ThawAndWait(_ context.Context, req guestcontrol.Request) (guestcontrol.Response, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.thawCalled++
	if g.thawErr != nil {
		return guestcontrol.Response{}, g.thawErr
	}
	return guestcontrol.Response{
		Protocol:   req.Protocol,
		Epoch:      req.Epoch,
		Generation: req.Generation,
		State:      guestcontrol.Released,
	}, nil
}

type fakeRootfsLease struct {
	client    *Client
	journal   *captureJournal
	verifyErr error
}

func (l *fakeRootfsLease) Verify(context.Context) (rootfsCaptureBoundary, error) {
	if l.verifyErr != nil {
		return rootfsCaptureBoundary{}, l.verifyErr
	}
	return rootfsCaptureBoundary{IOEngine: "Sync", Filesystem: rootfsFilesystem, FilesystemExclusive: true}, nil
}
func (l *fakeRootfsLease) VerifyIdentity(context.Context, captureRecord) error { return l.verifyErr }
func (l *fakeRootfsLease) VMState(ctx context.Context) (string, error)         { return l.client.VMState(ctx) }
func (l *fakeRootfsLease) Resume(ctx context.Context) error                    { return l.client.Resume(ctx) }
func (l *fakeRootfsLease) Quarantine(err error) error                          { return l.journal.Quarantine(err) }
func (l *fakeRootfsLease) Release() error                                      { return nil }

func testVMMConfig(stateRoot string) runtimecatalog.FirecrackerConfig {
	return runtimecatalog.FirecrackerConfig{
		BinaryPath:         "/usr/local/bin/firecracker",
		RootfsPath:         filepath.Join(stateRoot, "base-rootfs.img"),
		StateRoot:          stateRoot,
		DefaultVCPUs:       2,
		DefaultMemory:      "512Mi",
		BootTimeoutSeconds: 5,
	}
}

func testStartSpec(t *testing.T, stateRoot, uid string) directvm.VMStartSpec {
	t.Helper()
	dir := filepath.Join(stateRoot, sandboxStateDir, uid)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	kernel := filepath.Join(stateRoot, "vmlinux")
	require.NoError(t, os.WriteFile(kernel, []byte("fake-kernel"), 0o644))
	disk := filepath.Join(dir, instanceRootfsName)
	require.NoError(t, os.WriteFile(disk, []byte("fake-rootfs-disk"), 0o640))

	id := testIdentity(uid)
	return directvm.VMStartSpec{
		VM: directvm.VMRef{
			Identity:        id,
			Dir:             dir,
			ContainerID:     id.RuntimeInstanceID,
			ControlEndpoint: filepath.Join(dir, "vmm.sock"),
		},
		Boot: directvm.BootParameters{
			Kind:            directvm.BootKindRootfsOnly,
			VCPUCount:       2,
			MemoryMiB:       512,
			RootfsDriveID:   "rootfs",
			RootfsDrivePath: instanceRootfsName,
			KernelPath:      kernel,
			KernelCmdline:   "console=ttyS0 reboot=k panic=1",
			GuestNetwork: &directvm.GuestNetworkSpec{
				Iface:   "eth0",
				MAC:     "02:fc:00:00:00:01",
				IP:      "172.30.0.2",
				Gateway: "172.30.0.1",
				Netmask: "255.255.255.0",
				MTU:     1500,
			},
			EngineMetadata: map[string]string{
				EngineMetadataVMMVersion:    managedRootfsCaptureVersion,
				EngineMetadataHelperVersion: "v1",
			},
		},
		Disk: directvm.DiskAttachment{
			Ref:  directvm.DiskRef{Identity: id, Path: disk, Provider: ArtifactProviderNative},
			Path: disk,
		},
		Slot: fastletnetwork.Slot{
			ID:       "slot-1",
			GuestTap: "tap-slot-1",
		},
	}
}

func TestVMMEngineStart(t *testing.T) {
	t.Run("cold_boot_configures_api_and_reaches_running", func(t *testing.T) {
		stateRoot := t.TempDir()
		server := newVMMFakeServer(t)
		launcher := &vmmFakeLauncher{}
		engine := NewVMMEngine(VMMEngineConfig{
			Config:   testVMMConfig(stateRoot),
			Launcher: launcher,
			NewClient: func(string) *Client {
				return NewClient(server.socket)
			},
			WaitSocket: func(context.Context, string, time.Duration) error { return nil },
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return managedRootfsCaptureVersion, nil
			},
		})
		defer func() { require.NoError(t, engine.Close()) }()

		spec := testStartSpec(t, stateRoot, "sb-start-ok")
		require.NoError(t, engine.Start(context.Background(), spec))

		assert.Equal(t, 1, launcher.launches)
		assert.Equal(t, vmRunning, server.currentState())
		calls := server.recordedCalls()
		assert.Contains(t, calls, "GET /version")
		assert.Contains(t, calls, "PUT /boot-source")
		assert.Contains(t, calls, "PUT /machine-config")
		assert.Contains(t, calls, "PUT /drives/rootfs")
		assert.Contains(t, calls, "PUT /network-interfaces/eth0")
		assert.Contains(t, calls, "PUT /vsock")
		assert.Contains(t, calls, "PUT /entropy")
		assert.Contains(t, calls, "PUT /actions")
		assert.False(t, launcher.procs[0].killed.Load())
	})

	t.Run("rejects_binary_version_mismatch_before_launch", func(t *testing.T) {
		stateRoot := t.TempDir()
		launcher := &vmmFakeLauncher{}
		engine := NewVMMEngine(VMMEngineConfig{
			Config:   testVMMConfig(stateRoot),
			Launcher: launcher,
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return "1.15.0", nil
			},
		})

		spec := testStartSpec(t, stateRoot, "sb-start-badver")
		err := engine.Start(context.Background(), spec)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrIncompatibleArtifact)
		assert.Equal(t, 0, launcher.launches, "mismatched binary must fail before launching process")
	})

	t.Run("kills_process_on_api_failure_no_zombie", func(t *testing.T) {
		stateRoot := t.TempDir()
		server := newVMMFakeServer(t)
		server.failPath["PUT /drives/rootfs"] = http.StatusInternalServerError
		launcher := &vmmFakeLauncher{}
		engine := NewVMMEngine(VMMEngineConfig{
			Config:   testVMMConfig(stateRoot),
			Launcher: launcher,
			NewClient: func(string) *Client {
				return NewClient(server.socket)
			},
			WaitSocket: func(context.Context, string, time.Duration) error { return nil },
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return managedRootfsCaptureVersion, nil
			},
		})

		spec := testStartSpec(t, stateRoot, "sb-start-fail")
		err := engine.Start(context.Background(), spec)
		require.Error(t, err)
		require.Len(t, launcher.procs, 1)
		assert.True(t, launcher.procs[0].killed.Load(), "failed start must kill launched process")
		_, tracked := engine.getTracked("sb-start-fail")
		assert.False(t, tracked)
	})
}

func TestVMMEngineRestore(t *testing.T) {
	t.Run("restores_snapshot_and_tolerates_clock_sync_failure", func(t *testing.T) {
		stateRoot := t.TempDir()
		server := newVMMFakeServer(t)
		launcher := &vmmFakeLauncher{}
		clockSyncCalled := false
		engine := NewVMMEngine(VMMEngineConfig{
			Config:   testVMMConfig(stateRoot),
			Launcher: launcher,
			NewClient: func(string) *Client {
				return NewClient(server.socket)
			},
			WaitSocket: func(context.Context, string, time.Duration) error { return nil },
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return managedRootfsCaptureVersion, nil
			},
			SyncGuestClock: func(context.Context, string, int, *artifacts.VMGuestControl, *Client) error {
				clockSyncCalled = true
				return errors.New("vsock helper unavailable")
			},
		})
		defer func() { require.NoError(t, engine.Close()) }()

		spec := testStartSpec(t, stateRoot, "sb-restore-ok")
		spec.Boot.Kind = directvm.BootKindFull
		spec.Boot.EngineMetadata[EngineMetadataDirtyPagesTracked] = engineMetaBoolTrue
		vmstatePath := filepath.Join(stateRoot, vmstateSnapshotName)
		memPath := filepath.Join(stateRoot, memorySnapshotName)
		require.NoError(t, os.WriteFile(vmstatePath, []byte("vmstate"), 0o600))
		require.NoError(t, os.WriteFile(memPath, []byte("memory"), 0o600))

		require.NoError(t, engine.Restore(context.Background(), spec, directvm.VMStateFiles{
			StatePath:  vmstatePath,
			MemoryPath: memPath,
		}))

		assert.True(t, clockSyncCalled)
		assert.Equal(t, vmRunning, server.currentState())
		require.Len(t, server.snapshotLoads, 1)
		assert.True(t, server.snapshotLoads[0].TrackDirtyPages)
		assert.Equal(t, vmstatePath, server.snapshotLoads[0].SnapshotPath)
		assert.Equal(t, memPath, server.snapshotLoads[0].MemBackend.BackendPath)
		require.Len(t, server.snapshotLoads[0].NetworkOverrides, 1)
		assert.Equal(t, "tap-slot-1", server.snapshotLoads[0].NetworkOverrides[0].HostDevName)
	})

	t.Run("kills_process_on_snapshot_load_failure", func(t *testing.T) {
		stateRoot := t.TempDir()
		server := newVMMFakeServer(t)
		server.failPath["PUT /snapshot/load"] = http.StatusBadRequest
		launcher := &vmmFakeLauncher{}
		engine := NewVMMEngine(VMMEngineConfig{
			Config:   testVMMConfig(stateRoot),
			Launcher: launcher,
			NewClient: func(string) *Client {
				return NewClient(server.socket)
			},
			WaitSocket: func(context.Context, string, time.Duration) error { return nil },
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return managedRootfsCaptureVersion, nil
			},
		})

		spec := testStartSpec(t, stateRoot, "sb-restore-fail")
		spec.Boot.Kind = directvm.BootKindCheckpoint
		err := engine.Restore(context.Background(), spec, directvm.VMStateFiles{
			StatePath:  filepath.Join(stateRoot, "vmstate.snap"),
			MemoryPath: filepath.Join(stateRoot, "memory.snap"),
		})
		require.Error(t, err)
		require.Len(t, launcher.procs, 1)
		assert.True(t, launcher.procs[0].killed.Load())
	})
}

func TestVMMEngineInspect(t *testing.T) {
	tests := []struct {
		name            string
		apiReachable    bool
		apiState        string
		vcpus           int
		memMiB          int
		expectedBoot    directvm.BootParameters
		pid             int
		probeErr        error
		withCgroup      bool
		cgroupHasPID    bool
		captureJournal  bool
		wantState       directvm.VMProcessState
		wantVerified    bool
		wantCaptureFlag bool
	}{
		{
			name:         "running_and_boot_verified",
			apiReachable: true,
			apiState:     vmRunning,
			vcpus:        2,
			memMiB:       512,
			expectedBoot: directvm.BootParameters{
				Kind:      directvm.BootKindRootfsOnly,
				VCPUCount: 2,
				MemoryMiB: 512,
				EngineMetadata: map[string]string{
					EngineMetadataVMMVersion: managedRootfsCaptureVersion,
				},
			},
			pid:          4321,
			wantState:    directvm.VMProcessRunning,
			wantVerified: true,
		},
		{
			name:         "running_but_machine_shape_mismatch_unverified",
			apiReachable: true,
			apiState:     vmRunning,
			vcpus:        1,
			memMiB:       256,
			expectedBoot: directvm.BootParameters{
				Kind:      directvm.BootKindRootfsOnly,
				VCPUCount: 2,
				MemoryMiB: 512,
			},
			pid:          4321,
			wantState:    directvm.VMProcessRunning,
			wantVerified: false,
		},
		{
			name:            "active_capture_journal_sets_capture_in_flight",
			apiReachable:    true,
			apiState:        vmRunning,
			vcpus:           2,
			memMiB:          512,
			expectedBoot:    directvm.BootParameters{Kind: directvm.BootKindFull},
			pid:             4321,
			captureJournal:  true,
			wantState:       directvm.VMProcessRunning,
			wantVerified:    true,
			wantCaptureFlag: true,
		},
		{
			name:         "ambiguous_api_state_is_unknown",
			apiReachable: true,
			apiState:     "WeirdTransientState",
			pid:          4321,
			wantState:    directvm.VMProcessUnknown,
		},
		{
			name:         "unreachable_api_with_alive_pid_is_unknown",
			apiReachable: false,
			pid:          4321,
			probeErr:     nil,
			wantState:    directvm.VMProcessUnknown,
		},
		{
			name:         "unreachable_api_with_no_pid_and_no_cgroup_is_unknown",
			apiReachable: false,
			pid:          0,
			wantState:    directvm.VMProcessUnknown,
		},
		{
			name:         "unreachable_api_with_confirmed_esrch_is_exited",
			apiReachable: false,
			pid:          4321,
			probeErr:     syscall.ESRCH,
			wantState:    directvm.VMProcessExited,
		},
		{
			name:         "unreachable_api_with_non_empty_cgroup_is_unknown",
			apiReachable: false,
			pid:          4321,
			probeErr:     syscall.ESRCH,
			withCgroup:   true,
			cgroupHasPID: true,
			wantState:    directvm.VMProcessUnknown,
		},
		{
			name:         "unreachable_api_with_empty_cgroup_and_exited_pid_is_exited",
			apiReachable: false,
			pid:          4321,
			probeErr:     syscall.ESRCH,
			withCgroup:   true,
			cgroupHasPID: false,
			wantState:    directvm.VMProcessExited,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stateRoot := t.TempDir()
			uid := "sb-inspect-" + tc.name
			dir := filepath.Join(stateRoot, sandboxStateDir, uid)
			require.NoError(t, os.MkdirAll(dir, 0o750))

			id := testIdentity(uid)
			require.NoError(t, saveState(dir, &SandboxState{
				Config:     fastletapi.RuntimeSandboxConfig{Identity: id},
				Phase:      PhaseRunning,
				PID:        tc.pid,
				APIAddress: filepath.Join(dir, "api.sock"),
			}))

			if tc.captureJournal {
				_, err := newCaptureJournal(filepath.Join(dir, "rootfs-capture"), captureRecord{
					Owner:       &id,
					Incarnation: "boot/4321/10",
					Device:      filepath.Join(dir, instanceRootfsName),
					Staging:     filepath.Join(stateRoot, "snapshots", "snap-1"),
					Request: guestcontrol.Request{
						Protocol:    guestcontrol.Protocol,
						Epoch:       "e1",
						Generation:  1,
						OperationID: "snap-1",
					},
				})
				require.NoError(t, err)
			}

			var cgroups *podcgroup.RuntimeManager
			if tc.withCgroup {
				var leaf string
				cgroups, leaf = interruptedStartCgroup(t, id)
				if tc.cgroupHasPID {
					require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte("4321\n"), 0o600))
					require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 1\n"), 0o600))
				} else {
					require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 0\n"), 0o600))
				}
			}

			socketPath := filepath.Join(dir, "missing.sock")
			if tc.apiReachable {
				server := newVMMFakeServer(t)
				server.state = tc.apiState
				if tc.vcpus > 0 {
					server.vcpus = tc.vcpus
				}
				if tc.memMiB > 0 {
					server.memMiB = tc.memMiB
				}
				socketPath = server.socket
			}

			engine := NewVMMEngine(VMMEngineConfig{
				Config:         testVMMConfig(stateRoot),
				RuntimeCgroups: cgroups,
				ProbeProcess:   func(int) error { return tc.probeErr },
				NewClient: func(string) *Client {
					return NewClient(socketPath)
				},
			})

			vm := directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: socketPath}
			obs, err := engine.Inspect(context.Background(), vm, tc.expectedBoot)
			require.NoError(t, err)
			assert.Equal(t, tc.wantState, obs.State)
			assert.Equal(t, tc.wantVerified, obs.BootVerified)
			assert.Equal(t, tc.wantCaptureFlag, obs.CaptureInFlight)
		})
	}
}

func TestVMMEngineStopAndCleanup(t *testing.T) {
	t.Run("stop_proves_exit_without_removing_private_files_then_cleanup_is_idempotent", func(t *testing.T) {
		stateRoot := t.TempDir()
		server := newVMMFakeServer(t)
		launcher := &vmmFakeLauncher{}
		cleanup := &fakeNodeCleanup{}

		engine := NewVMMEngine(VMMEngineConfig{
			Config:      testVMMConfig(stateRoot),
			Launcher:    launcher,
			NodeCleanup: cleanup,
			NewClient:   func(string) *Client { return NewClient(server.socket) },
			WaitSocket:  func(context.Context, string, time.Duration) error { return nil },
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return managedRootfsCaptureVersion, nil
			},
		})

		spec := testStartSpec(t, stateRoot, "sb-stop-clean")
		require.NoError(t, engine.Start(context.Background(), spec))

		// Seed private files and store-owned files to verify exact cleanup boundary.
		require.NoError(t, os.WriteFile(spec.VM.ControlEndpoint, []byte("sock"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(spec.VM.Dir, processLogName), []byte("log"), 0o640))
		require.NoError(t, saveState(spec.VM.Dir, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{Identity: spec.VM.Identity},
			Phase:  PhaseRunning,
			PID:    launcher.procs[0].PID(),
		}))

		// Stop proves exit but preserves private files/sockets until Cleanup.
		require.NoError(t, engine.Stop(context.Background(), spec.VM))
		assert.True(t, launcher.procs[0].killed.Load())
		assert.Equal(t, []string{truncatedSandboxID("sb-stop-clean")}, cleanup.calls)
		assert.FileExists(t, spec.VM.ControlEndpoint)
		assert.FileExists(t, filepath.Join(spec.VM.Dir, processLogName))

		// Cleanup removes engine-private files while keeping meta.json & rootfs.img.
		require.NoError(t, engine.Cleanup(context.Background(), spec.VM))
		assert.NoFileExists(t, spec.VM.ControlEndpoint)
		assert.NoFileExists(t, filepath.Join(spec.VM.Dir, processLogName))
		assert.FileExists(t, metaPath(spec.VM.Dir), "InstanceStore owns meta.json")
		assert.FileExists(t, spec.Disk.Path, "InstanceStorage owns rootfs.img")

		// Cleanup is idempotent when called again.
		require.NoError(t, engine.Cleanup(context.Background(), spec.VM))
	})

	t.Run("stop_fails_when_exit_cannot_be_confirmed", func(t *testing.T) {
		stateRoot := t.TempDir()
		uid := "sb-stop-stuck"
		dir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(dir, 0o750))
		id := testIdentity(uid)
		require.NoError(t, saveState(dir, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{Identity: id},
			Phase:  PhaseRunning,
			PID:    9999,
		}))

		cgroups, leaf := interruptedStartCgroup(t, id)
		require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte("9999\n"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 1\n"), 0o600))

		engine := NewVMMEngine(VMMEngineConfig{
			Config:         testVMMConfig(stateRoot),
			RuntimeCgroups: cgroups,
			KillProcess:    func(int) error { return nil },
		})

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		err := engine.Stop(ctx, directvm.VMRef{Identity: id, Dir: dir})
		require.Error(t, err)
	})
}

func TestVMMEngineCaptureFull(t *testing.T) {
	seedFullCaptureFixture := func(t *testing.T, uid string) (string, *vmmFakeServer, directvm.CaptureSpec) {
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
			SnapshotID:   "snap-full-1",
			Mode:         fastletapi.SnapshotModeFull,
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: "tmpl-v2",
			Disk:         directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: id, Path: disk, Provider: ArtifactProviderNative}, Path: disk},
			StagingDir:   filepath.Join(stateRoot, snapshotStagingDir, "snap-full-1"),
		}
		return stateRoot, server, spec
	}

	t.Run("full_capture_succeeds_and_resumes_vm", func(t *testing.T) {
		stateRoot, server, spec := seedFullCaptureFixture(t, "sb-cap-ok")
		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
		})

		artifact, err := engine.Capture(context.Background(), spec)
		require.NoError(t, err)
		assert.Equal(t, vmRunning, server.currentState())
		assert.Equal(t, fastletapi.SnapshotModeFull, artifact.Mode)
		assert.Equal(t, ArtifactProviderNative, artifact.Rootfs.Provider)
		require.NotNil(t, artifact.StateFiles)
		assert.FileExists(t, artifact.StateFiles.StatePath)
		assert.FileExists(t, artifact.StateFiles.MemoryPath)
		assert.FileExists(t, filepath.Join(artifact.StagingDir, snapshotManifestName))
		assert.FileExists(t, filepath.Join(artifact.StagingDir, "SHA256SUMS"))
		assert.Greater(t, artifact.SizeBytes, int64(0))
		require.NotNil(t, artifact.ResourceLimits)
		assert.Equal(t, "512Mi", artifact.ResourceLimits.Memory)
	})

	t.Run("full_capture_resumes_source_vm_on_dump_failure", func(t *testing.T) {
		stateRoot, server, spec := seedFullCaptureFixture(t, "sb-cap-fail")
		server.failPath["PUT /snapshot/create"] = http.StatusInternalServerError

		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
		})

		_, err := engine.Capture(context.Background(), spec)
		require.Error(t, err)
		assert.Equal(t, vmRunning, server.currentState(), "source VM must always resume after failed dump")
		assert.NoDirExists(t, spec.StagingDir)
	})

	t.Run("insufficient_storage_rejects_before_pausing_vm", func(t *testing.T) {
		stateRoot, server, spec := seedFullCaptureFixture(t, "sb-cap-nospace")
		engine := NewVMMEngine(VMMEngineConfig{
			Config:               testVMMConfig(stateRoot),
			SnapshotFree:         func(string) int64 { return 1024 },
			SnapshotCapacityWait: 10 * time.Millisecond,
		})

		_, err := engine.Capture(context.Background(), spec)
		require.Error(t, err)
		assert.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
		assert.Empty(t, server.recordedCalls(), "capacity shortage must reject before touching/pausing the VM")
	})
}

func TestVMMEngineCaptureRootfsOnlyAndRecover(t *testing.T) {
	setupRootfsEnv := func(t *testing.T, uid string) (string, *vmmFakeServer, *fakeRootfsGuest, directvm.CaptureSpec) {
		t.Helper()
		stateRoot := t.TempDir()
		imageRef := "rootfs-app:v1"
		doc := testBootManifestDoc(t, true, nil)
		doc["guestControl"] = map[string]any{
			"protocol":      guestcontrol.Protocol,
			"transport":     "vsock",
			"port":          1234,
			"helperVersion": "v1",
		}
		seedNativeCacheEntry(t, stateRoot, imageRef, doc, true, true)

		dir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(dir, 0o750))
		disk := filepath.Join(dir, instanceRootfsName)
		require.NoError(t, os.WriteFile(disk, []byte("rootfs-disk-payload"), 0o640))

		server := newVMMFakeServer(t)
		server.state = vmRunning

		id := testIdentity(uid)
		require.NoError(t, saveState(dir, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: id,
				Desired:  fastletapi.SandboxDesiredSpec{Image: imageRef},
				Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "512Mi", PIDs: 256},
			},
			Phase:            PhaseRunning,
			PID:              4202,
			APIAddress:       server.socket,
			BootKernelSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		}))

		guest := &fakeRootfsGuest{epoch: "epoch-1", generation: 1}
		spec := directvm.CaptureSpec{
			VM:           directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: server.socket},
			SnapshotID:   "snap-rootfs-1",
			Mode:         fastletapi.SnapshotModeRootfsOnly,
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: "rootfs-v2",
			Disk:         directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: id, Path: disk, Provider: ArtifactProviderNative}, Path: disk},
			StagingDir:   filepath.Join(stateRoot, snapshotStagingDir, "snap-rootfs-1"),
		}
		return stateRoot, server, guest, spec
	}

	t.Run("rootfs_only_quiesces_invokes_cut_and_resumes", func(t *testing.T) {
		stateRoot, server, guest, spec := setupRootfsEnv(t, "sb-rcap-ok")
		cutCalled := false
		spec.CutRootFS = func(ctx context.Context, stagingDir string) (directvm.ArtifactRef, error) {
			cutCalled = true
			// Verify VM is paused while CutRootFS runs inside the capture fence.
			assert.Equal(t, vmPaused, server.currentState())
			res, err := NewLocalFileStorage().CutRootFS(ctx, spec.Disk.Path, stagingDir)
			if err != nil {
				return directvm.ArtifactRef{}, err
			}
			return directvm.ArtifactRef{
				Ref:       res.Path,
				Digest:    res.SHA256,
				Provider:  ArtifactProviderNative,
				Mode:      fastletapi.SnapshotModeRootfsOnly,
				SizeBytes: res.SizeBytes,
			}, nil
		}

		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
			RootfsCaptureHooks: &rootfsCaptureHooks{
				qualifySource: func(context.Context, *SandboxState, artifacts.VMManifest, *Client) (string, error) {
					return "boot-1/4202/100", nil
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
				nativeID: func(*os.File) (uint64, uint64, error) { return 1, 1001, nil },
			},
		})

		artifact, err := engine.Capture(context.Background(), spec)
		require.NoError(t, err)
		assert.True(t, cutCalled)
		assert.Equal(t, 1, guest.freezeCalled)
		assert.Equal(t, 1, guest.thawCalled)
		assert.Equal(t, vmRunning, server.currentState())
		assert.Equal(t, fastletapi.SnapshotModeRootfsOnly, artifact.Mode)
		assert.Equal(t, ArtifactProviderNative, artifact.Rootfs.Provider)
		assert.FileExists(t, filepath.Join(artifact.StagingDir, publishedRootfsName))
		assert.FileExists(t, filepath.Join(artifact.StagingDir, snapshotManifestName))

		j, err := loadCaptureJournal(filepath.Join(spec.VM.Dir, "rootfs-capture"))
		require.NoError(t, err)
		assert.Equal(t, captureRecovered, j.record.Phase)
		assert.True(t, j.record.PublicationOwned)
	})

	t.Run("recover_capture_resumes_and_thaws_interrupted_journal", func(t *testing.T) {
		stateRoot, server, guest, spec := setupRootfsEnv(t, "sb-rec-live")
		server.state = vmPaused
		require.NoError(t, os.MkdirAll(spec.StagingDir, 0o700))

		id := spec.VM.Identity
		journal, err := newCaptureJournal(filepath.Join(spec.VM.Dir, "rootfs-capture"), captureRecord{
			Backend:     captureBackendNative,
			FileDevice:  1,
			FileInode:   1001,
			Owner:       &id,
			Incarnation: "boot-1/4202/100",
			Device:      spec.Disk.Path,
			Staging:     spec.StagingDir,
			Request: guestcontrol.Request{
				Protocol:    guestcontrol.Protocol,
				Epoch:       guest.epoch,
				Generation:  2,
				OperationID: spec.SnapshotID,
				LeaseMillis: 10000,
			},
		})
		require.NoError(t, err)
		require.NoError(t, journal.Record(captureFreezing))
		require.NoError(t, journal.Record(capturePausing))

		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			ProbeProcess: func(int) error { return nil },
			RootfsCaptureHooks: &rootfsCaptureHooks{
				recoverGuest: func(context.Context, *SandboxState, artifacts.VMManifest, *Client) (rootfsCaptureGuest, error) {
					return guest, nil
				},
				buildLease: func(_ *SandboxState, client *Client, _ *os.File, _ captureRecord, j *captureJournal) (rootfsCaptureLease, captureRecoveryTarget) {
					l := &fakeRootfsLease{client: client, journal: j}
					return l, l
				},
				pidAbsent: func(int) (bool, error) { return false, nil },
			},
		})

		require.NoError(t, engine.RecoverCapture(context.Background(), spec.VM))
		assert.Equal(t, vmRunning, server.currentState())
		assert.Equal(t, 1, guest.thawCalled)
		assert.NoDirExists(t, spec.StagingDir, "unpublished interrupted staging must be removed after recovery")

		updated, err := loadCaptureJournal(filepath.Join(spec.VM.Dir, "rootfs-capture"))
		require.NoError(t, err)
		assert.Equal(t, captureRecovered, updated.record.Phase)
	})

	t.Run("recover_capture_aborts_journal_when_source_vm_exited", func(t *testing.T) {
		stateRoot, _, guest, spec := setupRootfsEnv(t, "sb-rec-dead")
		require.NoError(t, os.MkdirAll(spec.StagingDir, 0o700))

		id := spec.VM.Identity
		journal, err := newCaptureJournal(filepath.Join(spec.VM.Dir, "rootfs-capture"), captureRecord{
			Backend:     captureBackendNative,
			FileDevice:  1,
			FileInode:   1001,
			Owner:       &id,
			Incarnation: "boot-1/4202/100",
			Device:      spec.Disk.Path,
			Staging:     spec.StagingDir,
			Request: guestcontrol.Request{
				Protocol:    guestcontrol.Protocol,
				Epoch:       guest.epoch,
				Generation:  2,
				OperationID: spec.SnapshotID,
				LeaseMillis: 10000,
			},
		})
		require.NoError(t, err)
		require.NoError(t, journal.Record(captureFreezing))

		engine := NewVMMEngine(VMMEngineConfig{
			Config: testVMMConfig(stateRoot),
			RootfsCaptureHooks: &rootfsCaptureHooks{
				pidAbsent: func(int) (bool, error) { return true, nil },
			},
		})

		require.NoError(t, engine.RecoverCapture(context.Background(), spec.VM))
		assert.Equal(t, 0, guest.thawCalled, "dead source must not receive Resume/Thaw")
		assert.NoDirExists(t, spec.StagingDir)

		updated, err := loadCaptureJournal(filepath.Join(spec.VM.Dir, "rootfs-capture"))
		require.NoError(t, err)
		assert.Equal(t, captureAborted, updated.record.Phase)
	})

	t.Run("recover_capture_without_journal_resumes_paused_vm", func(t *testing.T) {
		stateRoot, server, _, spec := setupRootfsEnv(t, "sb-rec-paused")
		server.state = vmPaused
		engine := NewVMMEngine(VMMEngineConfig{
			Config: testVMMConfig(stateRoot),
			SyncGuestClock: func(context.Context, string, int, *artifacts.VMGuestControl, *Client) error {
				return nil
			},
		})

		require.NoError(t, engine.RecoverCapture(context.Background(), spec.VM))
		assert.Equal(t, vmRunning, server.currentState())
	})
}

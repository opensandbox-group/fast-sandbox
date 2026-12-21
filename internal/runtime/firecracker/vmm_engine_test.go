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
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/guestcontrol"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

// vmmFakeServer is a lean fake Firecracker REST API over a Unix socket.
type vmmFakeServer struct {
	mu               sync.Mutex
	socket           string
	version          string
	state            string
	vcpus            int
	memMiB           int
	calls            []string
	snapshotLoads    []SnapshotLoadRequest
	snapshotCreates  []SnapshotCreateRequest
	writeMemory      func(SnapshotCreateRequest) error
	failPath         map[string]int
	failResume       bool
	onSnapshotCreate func()
	patchStates      []string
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
		if s.writeMemory != nil {
			if err := s.writeMemory(req); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		} else if req.MemFilePath != "" {
			_ = os.WriteFile(req.MemFilePath, []byte("memory-bytes"), 0o600)
		}
		if s.onSnapshotCreate != nil {
			s.onSnapshotCreate()
		}
		w.WriteHeader(http.StatusNoContent)
	case "PATCH /vm":
		var req map[string]string
		_ = json.NewDecoder(r.Body).Decode(&req)
		s.patchStates = append(s.patchStates, req["state"])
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
	pid      int
	killed   atomic.Bool
	block    chan struct{} // when non-nil, Wait blocks until explicitly closed (ignores Kill)
	exitCh   chan struct{} // default lifecycle channel closed on Kill or SimulateExit
	exitOnce sync.Once
	waitErr  error
}

func (p *vmmFakeProcess) PID() int { return p.pid }
func (p *vmmFakeProcess) Kill() error {
	p.killed.Store(true)
	if p.block == nil && p.exitCh != nil {
		p.exitOnce.Do(func() { close(p.exitCh) })
	}
	return nil
}

func (p *vmmFakeProcess) SimulateExit() {
	if p.exitCh != nil {
		p.exitOnce.Do(func() { close(p.exitCh) })
	}
}

func (p *vmmFakeProcess) Wait() error {
	if p.block != nil {
		<-p.block
		return p.waitErr
	}
	if p.exitCh != nil {
		<-p.exitCh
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
	p := &vmmFakeProcess{pid: l.nextPID, block: l.block, exitCh: make(chan struct{})}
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
		tracked, ok := engine.getTracked("sb-start-fail")
		require.True(t, ok, "exited tracked entry stays until Cleanup so DirectVM rollback Stop can confirm exit")
		assert.True(t, tracked.hasExited())
		require.NoError(t, engine.Cleanup(context.Background(), spec.VM))
		_, ok = engine.getTracked("sb-start-fail")
		assert.False(t, ok)
	})
}

func TestVMMEngineRestore(t *testing.T) {
	restore := func(t *testing.T, kind directvm.BootKind, oci, pci bool) {
		t.Helper()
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
		spec.Boot.Kind = kind
		if oci {
			spec.Disk.Ref.Provider = ArtifactProviderOCI
			spec.Boot.RootfsDrivePath = rootfsDeviceName
		}
		if pci {
			spec.Boot.EngineMetadata[EngineMetadataPCIEnabled] = engineMetaBoolTrue
		}
		spec.Boot.EngineMetadata[EngineMetadataDirtyPagesTracked] = engineMetaBoolTrue
		vmstatePath := filepath.Join(stateRoot, vmstateSnapshotName)
		memPath := filepath.Join(stateRoot, memorySnapshotName)
		require.NoError(t, os.WriteFile(vmstatePath, []byte("vmstate"), 0o600))
		require.NoError(t, os.WriteFile(memPath, []byte("memory"), 0o600))

		require.NoError(t, engine.Restore(context.Background(), spec, directvm.VMStateFiles{
			StatePath:  vmstatePath,
			MemoryPath: memPath,
		}))

		if pci {
			require.Contains(t, launcher.lastArgs, "--enable-pci")
		} else {
			require.NotContains(t, launcher.lastArgs, "--enable-pci")
		}
		assert.True(t, clockSyncCalled)
		assert.Equal(t, vmRunning, server.currentState())
		require.Len(t, server.snapshotLoads, 1)
		assert.True(t, server.snapshotLoads[0].TrackDirtyPages)
		assert.Equal(t, vmstatePath, server.snapshotLoads[0].SnapshotPath)
		assert.Equal(t, memPath, server.snapshotLoads[0].MemBackend.BackendPath)
		require.Len(t, server.snapshotLoads[0].NetworkOverrides, 1)
		assert.Equal(t, "tap-slot-1", server.snapshotLoads[0].NetworkOverrides[0].HostDevName)
	}

	t.Run("restores_snapshot_and_tolerates_clock_sync_failure", func(t *testing.T) {
		restore(t, directvm.BootKindFull, false, false)
	})
	t.Run("OCI_legacy_MMIO", func(t *testing.T) { restore(t, directvm.BootKindFull, true, false) })
	t.Run("OCI_PCI_golden", func(t *testing.T) { restore(t, directvm.BootKindFull, true, true) })
	t.Run("OCI_MMIO_resume", func(t *testing.T) { restore(t, directvm.BootKindCheckpoint, true, false) })
	t.Run("OCI_PCI_resume", func(t *testing.T) { restore(t, directvm.BootKindCheckpoint, true, true) })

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
					require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), nil, 0o600))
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
		sharedMemory := filepath.Join(stateRoot, "shared-memory.snap")
		require.NoError(t, os.WriteFile(sharedMemory, []byte("memory"), 0o600))
		require.NoError(t, initializeMemoryDiffBase(spec.VM.Dir, sharedMemory))
		baseline := filepath.Join(spec.VM.Dir, memoryDiffBaseName)
		tracking := filepath.Join(spec.VM.Dir, nativeTrackingName)
		require.NoError(t, os.WriteFile(tracking, []byte(spec.VM.Identity.RuntimeInstanceID), 0o600))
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
		assert.FileExists(t, baseline)
		assert.FileExists(t, tracking)

		// Cleanup removes engine-private files while keeping meta.json & rootfs.img.
		require.NoError(t, engine.Cleanup(context.Background(), spec.VM))
		assert.NoFileExists(t, spec.VM.ControlEndpoint)
		assert.NoFileExists(t, filepath.Join(spec.VM.Dir, processLogName))
		assert.NoFileExists(t, baseline)
		assert.NoFileExists(t, tracking)
		assert.FileExists(t, sharedMemory)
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

	for _, tc := range []struct {
		name   string
		pci    bool
		oci    bool
		legacy bool
		kind   fastletapi.SnapshotKind
	}{
		{name: "MMIO_snapshot_after_tag_moves_to_PCI", kind: fastletapi.SnapshotKindTemplate},
		{name: "PCI_checkpoint_after_tag_moves_to_MMIO", pci: true, kind: fastletapi.SnapshotKindCheckpoint},
		{name: "OCI_MMIO_snapshot_with_stale_PCI_manifest", oci: true, legacy: true, kind: fastletapi.SnapshotKindTemplate},
		{name: "OCI_MMIO_snapshot", oci: true, kind: fastletapi.SnapshotKindTemplate},
		{name: "OCI_PCI_snapshot", oci: true, pci: true, kind: fastletapi.SnapshotKindTemplate},
		{name: "OCI_MMIO_checkpoint", oci: true, kind: fastletapi.SnapshotKindCheckpoint},
		{name: "OCI_PCI_checkpoint", oci: true, pci: true, kind: fastletapi.SnapshotKindCheckpoint},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stateRoot, server, spec := seedFullCaptureFixture(t, "sb-cap-transport")
			spec.Kind = tc.kind
			if tc.kind == fastletapi.SnapshotKindCheckpoint {
				spec.TemplateName = ""
			}
			state, err := loadState(spec.VM.Dir)
			require.NoError(t, err)
			cmdline := "console=ttyS0 pci=off root=/dev/vda rw"
			boot := directvm.BootParameters{Kind: directvm.BootKindFull, RootfsDrivePath: rootfsImageName}
			if tc.pci {
				cmdline = "console=ttyS0 root=/dev/vda rw"
				boot.EngineMetadata = map[string]string{EngineMetadataPCIEnabled: engineMetaBoolTrue}
			}
			boot.KernelCmdline = cmdline

			// A moved native tag or a legacy OCI manifest can disagree with the running VM.
			replacement := testBootManifestDoc(t, false, nil)
			if !tc.pci {
				replacement["machine"].(map[string]any)["pciEnabled"] = true
			}
			engine := NewVMMEngine(VMMEngineConfig{
				Config:       testVMMConfig(stateRoot),
				SnapshotFree: func(string) int64 { return 10 << 30 },
			})
			if tc.oci {
				state.Config.Desired.Image = testOCIFullRef
				spec.Disk.Ref.Provider = ArtifactProviderOCI
				boot.RootfsDrivePath = rootfsDeviceName
				if tc.kind == fastletapi.SnapshotKindTemplate {
					spec.TemplateName = "oci://r.example/templates/out:v1"
				} else {
					spec.KeepPaused = true
				}
				seedOCISandboxHome(t, engine.ociRoot, "", spec.VM.Identity.SandboxUID, spec.Disk.Path, replacement, false, nil)
			} else {
				seedNativeCacheEntry(t, stateRoot, state.Config.Desired.Image, replacement, false, true)
			}
			if tc.legacy {
				cmdline = replacement["kernel"].(map[string]any)["cmdline"].(string)
			} else {
				state, err = recordToSandboxState(directvm.InstanceRecord{
					Config: state.Config, Attempt: spec.VM, PID: state.PID, Phase: directvm.InstancePhaseRunning,
					Prepared: &directvm.PreparedBoot{Boot: boot},
				}, nil)
				require.NoError(t, err)
				require.Equal(t, tc.pci, state.BootPCIEnabled)
				require.Equal(t, tc.pci, state.BootMachine.PCIEnabled)
			}
			require.NoError(t, saveState(spec.VM.Dir, state))

			artifact, err := engine.Capture(t.Context(), spec)
			require.NoError(t, err)
			require.Equal(t, spec.Disk.Ref.Provider, artifact.Rootfs.Provider)
			if spec.KeepPaused {
				require.Equal(t, vmPaused, server.currentState())
			}
			raw, err := os.ReadFile(filepath.Join(artifact.StagingDir, snapshotManifestName))
			require.NoError(t, err)
			var manifest map[string]any
			require.NoError(t, json.Unmarshal(raw, &manifest))
			require.Equal(t, cmdline, manifest["kernel"].(map[string]any)["cmdline"])
			if tc.kind == fastletapi.SnapshotKindCheckpoint {
				require.Contains(t, manifest["platform"], "checkpoint")
			}
			machine := manifest["machine"].(map[string]any)
			if tc.pci {
				require.Equal(t, true, machine["pciEnabled"])
			} else {
				require.NotContains(t, machine, "pciEnabled")
			}
		})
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

	for _, tc := range []struct {
		name              string
		keepPaused        bool
		wantState         string
		spill             bool
		crossDevice       bool
		wantCapacityError bool
	}{
		{name: "native_diff_resumes_for_template", wantState: vmRunning},
		{name: "native_diff_cross_device_spill_with_tight_capacity", wantState: vmRunning, spill: true, crossDevice: true},
		{name: "native_diff_same_device_spill_requires_extra_capacity", spill: true, wantCapacityError: true},
		{name: "native_diff_direct_dump_requires_extra_capacity", wantCapacityError: true},
		{name: "native_diff_keeps_checkpoint_paused", keepPaused: true, wantState: vmPaused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stateRoot, server, spec := seedFullCaptureFixture(t, "sb-native-diff")
			if !artifacts.SupportsMemoryDiffExtents(stateRoot) {
				t.Skip("requires a disk filesystem with reliable sparse extents")
			}
			spec.KeepPaused = tc.keepPaused
			if tc.keepPaused {
				spec.Kind = fastletapi.SnapshotKindCheckpoint
			}
			free := int64(10 << 30)
			spillRoot := ""
			if tc.spill {
				spillRoot = t.TempDir()
				t.Setenv(snapshotSpillDirEnv, spillRoot)
				if tc.crossDevice {
					if root := os.Getenv("FSB_TEST_NATIVE_DIFF_SPILL_ROOT"); root != "" {
						var err error
						spillRoot, err = os.MkdirTemp(root, "fsb-native-diff-")
						require.NoError(t, err)
						t.Cleanup(func() { _ = os.RemoveAll(spillRoot) })
						require.True(t, pathsOnDistinctFilesystems(spillRoot, stateRoot))
						require.True(t, artifacts.SupportsMemoryDiffExtents(spillRoot))
						t.Setenv(snapshotSpillDirEnv, spillRoot)
					} else {
						original := distinctFilesystems
						t.Cleanup(func() { distinctFilesystems = original })
						distinctFilesystems = func(a, b string) bool {
							return filepath.Dir(a) == spillRoot && b == spec.StagingDir
						}
					}
				}
			}
			if tc.spill || tc.wantCapacityError {
				const ram = 512 << 20
				info, err := os.Stat(spec.Disk.Path)
				require.NoError(t, err)
				free = info.Size() + ram + (64 << 20) + ram/8
			}
			dir := spec.VM.Dir
			require.NoError(t, os.WriteFile(filepath.Join(dir, nativeTrackingName), []byte(spec.VM.Identity.RuntimeInstanceID), 0o600))
			const pageSize = 4096
			base := make([]byte, 3*pageSize)
			base[0], base[pageSize], base[2*pageSize] = 1, 2, 3
			require.NoError(t, os.WriteFile(filepath.Join(dir, memoryDiffBaseName), base, 0o600))
			server.writeMemory = func(req SnapshotCreateRequest) error {
				f, err := os.Create(req.MemFilePath)
				if err != nil {
					return err
				}
				defer f.Close()
				if err := f.Truncate(int64(len(base))); err != nil {
					return err
				}
				_, err = f.WriteAt(make([]byte, pageSize), pageSize)
				return err
			}
			engine := NewVMMEngine(VMMEngineConfig{
				Config:               testVMMConfig(stateRoot),
				SnapshotFree:         func(string) int64 { return free },
				SnapshotCapacityWait: time.Millisecond,
				SpillFree:            func(string) int64 { return 10 << 30 },
				SpillTotal:           func(string) int64 { return 10 << 30 },
			})
			artifact, err := engine.Capture(t.Context(), spec)
			if tc.wantCapacityError {
				require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
				require.Empty(t, server.patchStates, "storage rejection must happen before pausing the VM")
				require.Empty(t, server.snapshotCreates)
				return
			}
			require.NoError(t, err)
			if tc.spill {
				require.Len(t, server.snapshotCreates, 1)
				require.Equal(t, spillRoot, filepath.Dir(filepath.Dir(server.snapshotCreates[0].MemFilePath)))
			}
			require.Equal(t, tc.wantState, server.currentState())
			require.Len(t, server.snapshotCreates, 1)
			require.Equal(t, artifacts.MemorySnapshotTypeDiff, server.snapshotCreates[0].SnapshotType)
			got, err := os.ReadFile(artifact.StateFiles.MemoryPath)
			require.NoError(t, err)
			base[pageSize] = 0
			require.Equal(t, base, got)
			next, err := os.ReadFile(filepath.Join(dir, memoryDiffBaseName))
			require.NoError(t, err)
			require.Equal(t, base, next)
			require.NoFileExists(t, filepath.Join(spec.StagingDir, ".memory-diff-parent"))
		})
	}

	t.Run("tracked_native_tmpfs_falls_back_to_sparse_full", func(t *testing.T) {
		spill, err := os.MkdirTemp("/dev/shm", "fsb-native-full-")
		if err != nil {
			t.Skipf("requires writable tmpfs: %v", err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(spill) })
		t.Setenv(snapshotSpillDirEnv, spill)
		stateRoot, server, spec := seedFullCaptureFixture(t, "sb-native-full")
		dir := spec.VM.Dir
		require.NoError(t, os.WriteFile(filepath.Join(dir, nativeTrackingName), []byte(spec.VM.Identity.RuntimeInstanceID), 0o600))
		data := make([]byte, 4<<20)
		data[0] = 5
		require.NoError(t, os.WriteFile(filepath.Join(dir, memoryDiffBaseName), data, 0o600))
		server.writeMemory = func(req SnapshotCreateRequest) error {
			return os.WriteFile(req.MemFilePath, data, 0o600)
		}
		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
			SpillFree:    func(string) int64 { return 10 << 30 },
			SpillTotal:   func(string) int64 { return 10 << 30 },
		})
		artifact, err := engine.Capture(t.Context(), spec)
		require.NoError(t, err)
		require.Len(t, server.snapshotCreates, 1)
		capture := server.snapshotCreates[0]
		require.Equal(t, artifacts.MemorySnapshotTypeFull, capture.SnapshotType)
		require.Equal(t, spill, filepath.Dir(filepath.Dir(capture.MemFilePath)))
		path := artifact.StateFiles.MemoryPath
		logical, allocated, err := artifacts.AllocatedFileBytes(path)
		require.NoError(t, err)
		require.EqualValues(t, len(data), logical)
		require.Less(t, allocated, logical)
		restored, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, data, restored)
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

	t.Run("keep_paused_leaves_vm_paused_releases_snapshotMu_and_recover_resumes", func(t *testing.T) {
		stateRoot, serverA, specA := seedFullCaptureFixture(t, "sb-cap-keep-paused")
		specA.Kind = fastletapi.SnapshotKindCheckpoint
		specA.TemplateName = ""
		specA.KeepPaused = true

		// Seed a second sandbox on the same stateRoot to prove snapshotMu is released post-dump.
		uidB := "sb-cap-sibling"
		dirB := filepath.Join(stateRoot, sandboxStateDir, uidB)
		require.NoError(t, os.MkdirAll(dirB, 0o750))
		diskB := filepath.Join(dirB, instanceRootfsName)
		require.NoError(t, os.WriteFile(diskB, []byte("sibling-rootfs"), 0o640))
		serverB := newVMMFakeServer(t)
		serverB.state = vmRunning
		idB := testIdentity(uidB)
		require.NoError(t, saveState(dirB, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: idB,
				Desired:  fastletapi.SandboxDesiredSpec{Image: "app:v1"},
				Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "512Mi", PIDs: 256},
			},
			Phase:      PhaseRunning,
			PID:        4209,
			APIAddress: serverB.socket,
		}))
		specB := directvm.CaptureSpec{
			VM:           directvm.VMRef{Identity: idB, Dir: dirB, ControlEndpoint: serverB.socket},
			SnapshotID:   "snap-sibling-1",
			Mode:         fastletapi.SnapshotModeFull,
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: "tmpl-sibling",
			Disk:         directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: idB, Path: diskB, Provider: ArtifactProviderNative}, Path: diskB},
			StagingDir:   filepath.Join(stateRoot, snapshotStagingDir, "snap-sibling-1"),
		}

		clockSynced := false
		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
			SyncGuestClock: func(context.Context, string, int, *artifacts.VMGuestControl, *Client) error {
				clockSynced = true
				return nil
			},
		})

		artifactA, err := engine.Capture(context.Background(), specA)
		require.NoError(t, err)
		assert.Equal(t, vmPaused, serverA.currentState(), "KeepPaused capture must leave source VM paused")
		serverA.mu.Lock()
		assert.Equal(t, []string{vmPaused}, serverA.patchStates, "KeepPaused capture must never send Resumed after dump")
		serverA.mu.Unlock()
		assert.FileExists(t, filepath.Join(artifactA.StagingDir, snapshotManifestName))

		// Sibling live capture must proceed immediately (snapshotMu was released) and resume normally.
		_, err = engine.Capture(context.Background(), specB)
		require.NoError(t, err)
		assert.Equal(t, vmRunning, serverB.currentState())
		assert.Equal(t, vmPaused, serverA.currentState())

		// RecoverCapture resumes the paused VM and calibrates its guest clock.
		require.NoError(t, engine.RecoverCapture(context.Background(), specA.VM))
		assert.Equal(t, vmRunning, serverA.currentState())
		assert.True(t, clockSynced)
	})

	t.Run("keep_paused_resumes_vm_on_dump_failure", func(t *testing.T) {
		stateRoot, server, spec := seedFullCaptureFixture(t, "sb-cap-kp-dump-fail")
		spec.Kind = fastletapi.SnapshotKindCheckpoint
		spec.TemplateName = ""
		spec.KeepPaused = true
		server.failPath["PUT /snapshot/create"] = http.StatusInternalServerError

		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
		})

		_, err := engine.Capture(context.Background(), spec)
		require.Error(t, err)
		assert.Equal(t, vmRunning, server.currentState(), "failed dump must resume VM even with KeepPaused=true")
		assert.NoDirExists(t, spec.StagingDir)
	})

	t.Run("keep_paused_resumes_vm_on_post_dump_manifest_assembly_failure", func(t *testing.T) {
		stateRoot, server, spec := seedFullCaptureFixture(t, "sb-cap-kp-assemble-fail")
		spec.Kind = fastletapi.SnapshotKindCheckpoint
		spec.TemplateName = ""
		spec.KeepPaused = true
		// Remove the cached source manifest during dump so assembleSnapshotManifestWithFiles fails post-dump.
		server.onSnapshotCreate = func() {
			_ = os.Remove(cachedManifestPath(stateRoot, "app:v1"))
		}

		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			SnapshotFree: func(string) int64 { return 10 << 30 },
			SyncGuestClock: func(context.Context, string, int, *artifacts.VMGuestControl, *Client) error {
				return nil
			},
		})

		_, err := engine.Capture(context.Background(), spec)
		require.Error(t, err)
		assert.Equal(t, vmRunning, server.currentState(), "post-dump assembly failure must resume KeepPaused VM")
		assert.NoDirExists(t, spec.StagingDir)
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

	capture := func(t *testing.T, oci, pci bool) {
		t.Helper()
		stateRoot, server, guest, spec := setupRootfsEnv(t, "sb-rcap-ok")
		cutCalled := false
		spec.CutRootFS = func(ctx context.Context, stagingDir string) (directvm.ArtifactRef, error) {
			cutCalled = true
			// Verify VM is paused while CutRootFS runs inside the capture fence.
			assert.Equal(t, vmPaused, server.currentState())
			if oci {
				return directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef}, nil
			}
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

		cmdline := "console=ttyS0 pci=off root=/dev/vda rw"
		if oci {
			spec.Disk.Ref.Provider = ArtifactProviderOCI
			spec.TemplateName = "oci://r.example/templates/rootfs:v1"
			state, err := loadState(spec.VM.Dir)
			require.NoError(t, err)
			state.Config.Desired.Image = testOCIFullRef
			state.BootPCIEnabled = pci
			if pci {
				cmdline = "console=ttyS0 root=/dev/vda rw"
			}
			state.Direct = &directInstanceEnvelope{Prepared: &directvm.PreparedBoot{
				Boot: directvm.BootParameters{KernelCmdline: cmdline},
			}}
			require.NoError(t, saveState(spec.VM.Dir, state))
			doc := testBootManifestDoc(t, false, nil)
			doc["machine"].(map[string]any)["pciEnabled"] = !pci
			doc["guestControl"] = &artifacts.VMGuestControl{Protocol: guestcontrol.Protocol, Transport: "vsock", Port: 1234, HelperVersion: "v1"}
			seedOCISandboxHome(t, engine.ociRoot, "", spec.VM.Identity.SandboxUID, spec.Disk.Path, doc, false, nil)
		}

		artifact, err := engine.Capture(context.Background(), spec)
		require.NoError(t, err)
		assert.True(t, cutCalled)
		assert.Equal(t, 1, guest.freezeCalled)
		assert.Equal(t, 1, guest.thawCalled)
		assert.Equal(t, vmRunning, server.currentState())
		assert.Equal(t, fastletapi.SnapshotModeRootfsOnly, artifact.Mode)
		if oci {
			require.Equal(t, ArtifactProviderOCI, artifact.Rootfs.Provider)
			raw, err := os.ReadFile(filepath.Join(artifact.StagingDir, snapshotManifestName))
			require.NoError(t, err)
			manifest, err := artifacts.DecodeVMManifest(raw)
			require.NoError(t, err)
			require.True(t, manifest.IsRootfsOnly())
			require.Equal(t, pci, manifest.Machine.PCIEnabled)
			require.Equal(t, cmdline, manifest.Kernel.Cmdline)
		} else {
			assert.Equal(t, ArtifactProviderNative, artifact.Rootfs.Provider)
			assert.FileExists(t, filepath.Join(artifact.StagingDir, publishedRootfsName))
			assert.FileExists(t, filepath.Join(artifact.StagingDir, snapshotManifestName))
		}

		j, err := loadCaptureJournal(filepath.Join(spec.VM.Dir, "rootfs-capture"))
		require.NoError(t, err)
		assert.Equal(t, captureRecovered, j.record.Phase)
		assert.True(t, j.record.PublicationOwned)
	}
	t.Run("rootfs_only_quiesces_invokes_cut_and_resumes", func(t *testing.T) { capture(t, false, false) })
	t.Run("OCI_MMIO_rootfs_only", func(t *testing.T) { capture(t, true, false) })
	t.Run("OCI_PCI_rootfs_only", func(t *testing.T) { capture(t, true, true) })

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

func TestVMMEngineReviewRegressions(t *testing.T) {
	t.Run("start_and_restore_validate_baked_guest_network", func(t *testing.T) {
		stateRoot := t.TempDir()
		server := newVMMFakeServer(t)
		launcher := &vmmFakeLauncher{}

		engine := NewVMMEngine(VMMEngineConfig{
			Config:     testVMMConfig(stateRoot),
			Launcher:   launcher,
			NewClient:  func(string) *Client { return NewClient(server.socket) },
			WaitSocket: func(context.Context, string, time.Duration) error { return nil },
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return managedRootfsCaptureVersion, nil
			},
		})
		t.Cleanup(func() { require.NoError(t, engine.Close()) })

		// Mismatched baked IP must fail both Start and Restore before launching Firecracker.
		badStart := testStartSpec(t, stateRoot, "sb-bad-net-start")
		badStart.Slot.PrivateCIDR = "10.200.0.0/24"
		badStart.Slot.Gateway = "10.200.0.1"
		badStart.Boot.GuestNetwork = &directvm.GuestNetworkSpec{
			Iface:   "eth0",
			IP:      "10.99.0.3",
			Gateway: "10.99.0.1",
			Netmask: "255.255.255.0",
			MTU:     1400,
		}
		err := engine.Start(context.Background(), badStart)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInvalidConfig)
		assert.Zero(t, launcher.launches)

		badRestore := testStartSpec(t, stateRoot, "sb-bad-net-restore")
		badRestore.Boot.Kind = directvm.BootKindFull
		badRestore.Slot.PrivateCIDR = "10.200.0.0/24"
		badRestore.Slot.Gateway = "10.200.0.1"
		badRestore.Boot.GuestNetwork = &directvm.GuestNetworkSpec{
			Iface:   "eth0",
			IP:      "10.200.0.3",
			Gateway: "10.200.0.99", // mismatched gateway
			Netmask: "255.255.255.0",
		}
		stateDir := t.TempDir()
		vmstate := filepath.Join(stateDir, vmstateSnapshotName)
		memFile := filepath.Join(stateDir, memorySnapshotName)
		require.NoError(t, os.WriteFile(vmstate, []byte("vmstate"), 0o600))
		require.NoError(t, os.WriteFile(memFile, []byte("memory"), 0o600))

		err = engine.Restore(context.Background(), badRestore, directvm.VMStateFiles{StatePath: vmstate, MemoryPath: memFile})
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInvalidConfig)
		assert.Zero(t, launcher.launches)

		// Valid baked network (even with differing MTU) succeeds.
		okStart := testStartSpec(t, stateRoot, "sb-ok-net-start")
		okStart.Slot.PrivateCIDR = "10.200.0.0/24"
		okStart.Slot.Gateway = "10.200.0.1"
		okStart.Slot.MTU = 1500
		okStart.Boot.GuestNetwork = &directvm.GuestNetworkSpec{
			Iface:   "eth0",
			IP:      "10.200.0.3",
			Gateway: "10.200.0.1",
			Netmask: "255.255.255.0",
			MTU:     1400,
		}
		require.NoError(t, engine.Start(context.Background(), okStart))
		assert.Equal(t, 1, launcher.launches)
	})

	t.Run("start_rejects_pinned_kernel_sha256_mismatch", func(t *testing.T) {
		stateRoot := t.TempDir()
		server := newVMMFakeServer(t)
		launcher := &vmmFakeLauncher{}

		engine := NewVMMEngine(VMMEngineConfig{
			Config:     testVMMConfig(stateRoot),
			Launcher:   launcher,
			NewClient:  func(string) *Client { return NewClient(server.socket) },
			WaitSocket: func(context.Context, string, time.Duration) error { return nil },
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return managedRootfsCaptureVersion, nil
			},
		})

		spec := testStartSpec(t, stateRoot, "sb-kernel-toctou")
		spec.Boot.KernelSHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
		err := engine.Start(context.Background(), spec)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInvalidConfig)
		assert.Contains(t, err.Error(), "pinned boot kernel digest")
		assert.Zero(t, launcher.launches)
	})

	t.Run("reaper_observes_independent_process_exit_without_stop", func(t *testing.T) {
		stateRoot := t.TempDir()
		server := newVMMFakeServer(t)
		launcher := &vmmFakeLauncher{}

		// Simulate Linux zombie behavior if unreaped: signal-0 probe still returns nil.
		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			Launcher:     launcher,
			NewClient:    func(string) *Client { return NewClient(server.socket) },
			WaitSocket:   func(context.Context, string, time.Duration) error { return nil },
			ProbeProcess: func(int) error { return nil },
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return managedRootfsCaptureVersion, nil
			},
		})
		t.Cleanup(func() { require.NoError(t, engine.Close()) })

		spec := testStartSpec(t, stateRoot, "sb-self-exit")
		require.NoError(t, engine.Start(context.Background(), spec))
		require.Len(t, launcher.procs, 1)

		// Process exits independently (e.g., guest shutdown or OOM); API becomes unreachable.
		server.failPath["GET /"] = http.StatusServiceUnavailable
		launcher.procs[0].SimulateExit()

		require.Eventually(t, func() bool {
			obs, err := engine.Inspect(context.Background(), spec.VM, spec.Boot)
			return err == nil && obs.State == directvm.VMProcessExited
		}, time.Second, 10*time.Millisecond)
	})

	t.Run("stop_keeps_unattributed_vm_fenced_when_api_unreachable", func(t *testing.T) {
		stateRoot := t.TempDir()
		uid := "sb-unattributed"
		dir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(dir, 0o750))
		id := testIdentity(uid)
		sock := filepath.Join(dir, "vmm.sock")
		require.NoError(t, os.WriteFile(sock, []byte("stale"), 0o600))
		require.NoError(t, saveState(dir, &SandboxState{
			Config:     fastletapi.RuntimeSandboxConfig{Identity: id},
			Phase:      PhaseStarting,
			PID:        0,
			APIAddress: sock,
		}))

		engine := NewVMMEngine(VMMEngineConfig{
			Config: testVMMConfig(stateRoot),
			// Neither RuntimeCgroups nor NodeCleanup is configured.
		})

		err := engine.Stop(context.Background(), directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: sock})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "cannot confirm firecracker process absent")

		// Nonexistent sandbox with nothing on disk stays idempotent.
		ghostID := testIdentity("sb-ghost-stop")
		require.NoError(t, engine.Stop(context.Background(), directvm.VMRef{
			Identity: ghostID,
			Dir:      filepath.Join(stateRoot, sandboxStateDir, ghostID.SandboxUID),
		}))

		// With NodeCleanup confirming absence, Stop succeeds for the unattributed attempt.
		cleanup := &fakeNodeCleanup{}
		engineWithCleanup := NewVMMEngine(VMMEngineConfig{
			Config:      testVMMConfig(stateRoot),
			NodeCleanup: cleanup,
		})
		require.NoError(t, engineWithCleanup.Stop(context.Background(), directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: sock}))
		assert.Equal(t, []string{truncatedSandboxID(uid)}, cleanup.calls)
	})

	t.Run("same_pod_restart_uses_persisted_managed_vmm_jail_root", func(t *testing.T) {
		stateRoot := t.TempDir()
		uid := "sb-managed-jail"
		dir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(dir, 0o750))

		managedBin := "/opt/vmm/1.16.1/firecracker-1.16.1"
		managedJailer := "/opt/vmm/1.16.1/jailer-1.16.1"
		managedRoot := jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), filepath.Base(managedBin), truncatedSandboxID(uid))
		require.NoError(t, os.MkdirAll(managedRoot, 0o750))

		server := newVMMFakeServer(t)
		server.state = vmRunning
		jailedSock := filepath.Join(managedRoot, "api.sock")
		require.NoError(t, os.WriteFile(jailedSock, []byte("placeholder"), 0o600))

		id := testIdentity(uid)
		persisted := &SandboxState{
			VMM: &firecrackervmm.Selection{
				Version:    managedRootfsCaptureVersion,
				BinaryPath: managedBin,
				JailerPath: managedJailer,
			},
			Config:     fastletapi.RuntimeSandboxConfig{Identity: id},
			Phase:      PhaseRunning,
			PID:        5150,
			APIAddress: filepath.Join(dir, "vmm.sock"),
		}
		require.NoError(t, saveState(dir, persisted))

		cfg := testVMMConfig(stateRoot)
		cfg.BinaryPath = "/usr/local/bin/firecracker-default"
		cfg.JailerPath = "/usr/local/bin/jailer-default"

		var dialedEndpoint string
		engine := NewVMMEngine(VMMEngineConfig{
			Config: cfg,
			NewClient: func(ep string) *Client {
				dialedEndpoint = ep
				return NewClient(server.socket)
			},
		})

		// Inspect after restart (empty e.instances) resolves persisted.VMM's jail socket.
		obs, err := engine.Inspect(context.Background(), directvm.VMRef{
			Identity:        id,
			Dir:             dir,
			ControlEndpoint: filepath.Join(dir, "vmm.sock"),
		}, directvm.BootParameters{Kind: directvm.BootKindFull})
		require.NoError(t, err)
		assert.Equal(t, directvm.VMProcessRunning, obs.State)
		assert.Equal(t, jailedSock, dialedEndpoint)

		// buildRootfsLease threads the resolved jailed socket into productionCaptureLease.
		lease, _ := engine.buildRootfsLease(persisted, jailedSock, nil, nil, captureRecord{}, nil)
		prodLease, ok := lease.(*productionCaptureLease)
		require.True(t, ok)
		assert.Equal(t, jailedSock, prodLease.resolvedAPIAddress(persisted))
		prodLease.apiAddress = ""
		assert.Equal(t, persisted.APIAddress, prodLease.resolvedAPIAddress(persisted))

		// Cleanup after restart (empty e.instances) removes the persisted.VMM jail root.
		require.NoError(t, engine.Cleanup(context.Background(), directvm.VMRef{
			Identity:        id,
			Dir:             dir,
			ControlEndpoint: filepath.Join(dir, "vmm.sock"),
		}))
		assert.NoDirExists(t, filepath.Dir(managedRoot))
	})

	t.Run("prepare_restore_jail_preserves_native_rootfs_inode", func(t *testing.T) {
		stateRoot := t.TempDir()
		diskDir := filepath.Join(stateRoot, sandboxStateDir, "sb-restore-inode")
		require.NoError(t, os.MkdirAll(diskDir, 0o750))
		diskPath := filepath.Join(diskDir, instanceRootfsName)
		require.NoError(t, os.WriteFile(diskPath, []byte("native-disk"), 0o640))

		snapDir := filepath.Join(stateRoot, "snap-src")
		require.NoError(t, os.MkdirAll(snapDir, 0o750))
		vmstate := filepath.Join(snapDir, vmstateSnapshotName)
		mem := filepath.Join(snapDir, memorySnapshotName)
		require.NoError(t, os.WriteFile(vmstate, []byte("vmstate"), 0o600))
		require.NoError(t, os.WriteFile(mem, []byte("memory"), 0o600))

		engine := NewVMMEngine(VMMEngineConfig{Config: testVMMConfig(stateRoot)})
		jailRoot, apiAddr, err := engine.prepareRestoreJail("sb-restore-inode", "/usr/bin/firecracker", "/usr/bin/jailer", diskPath, vmstate, mem, rootfsImageName, false)
		require.NoError(t, err)
		assert.Equal(t, filepath.Join(jailRoot, "api.sock"), apiAddr)

		origInfo, err := os.Stat(diskPath)
		require.NoError(t, err)
		jailedInfo, err := os.Stat(filepath.Join(jailRoot, rootfsImageName))
		require.NoError(t, err)
		assert.True(t, os.SameFile(origInfo, jailedInfo), "jailed native rootfs must share the exact same inode as spec.Disk.Path")
	})

	t.Run("recover_capture_journal_enforces_staging_boundary_and_cleanup_pack", func(t *testing.T) {
		stateRoot := t.TempDir()
		podUID := "pod-1"
		stagingRoot := filepath.Join(stateRoot, snapshotStagingDir, podUID)

		// Outside staging root must be rejected (never removed).
		outsideDir := filepath.Join(t.TempDir(), "outside-staging")
		require.NoError(t, os.MkdirAll(outsideDir, 0o700))
		id := testIdentity("sb-boundary")
		vmDir := filepath.Join(stateRoot, sandboxStateDir, id.SandboxUID)
		require.NoError(t, os.MkdirAll(vmDir, 0o750))
		jOutside, err := newCaptureJournal(filepath.Join(vmDir, "rootfs-capture"), captureRecord{
			Backend:     captureBackendNative,
			FileDevice:  1,
			FileInode:   1001,
			Owner:       &id,
			Incarnation: "boot-1/4201/1",
			Device:      "/dev/null",
			Staging:     outsideDir,
			Request: guestcontrol.Request{
				Protocol:    guestcontrol.Protocol,
				Epoch:       "epoch-out",
				Generation:  1,
				OperationID: "snap-out",
				LeaseMillis: 10000,
			},
		})
		require.NoError(t, err)
		require.NoError(t, jOutside.Record(captureAborted))

		var cleanupPackArgs [][]string
		engine := NewVMMEngine(VMMEngineConfig{
			Config:      testVMMConfig(stateRoot),
			PodUID:      podUID,
			StagingRoot: stagingRoot,
			RunFSBVM: func(_ context.Context, args []string, _ []byte) ([]byte, error) {
				cleanupPackArgs = append(cleanupPackArgs, append([]string(nil), args...))
				return nil, nil
			},
		})
		err = engine.RecoverCapture(context.Background(), directvm.VMRef{Identity: id, Dir: vmDir})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "outside staging root")
		assert.DirExists(t, outsideDir, "staging path outside Pod staging root must not be removed")

		// Inside staging root with .pack-resources-active runs fsb-vm cleanup-pack first.
		insideDir := filepath.Join(stagingRoot, "snap-in")
		require.NoError(t, os.MkdirAll(insideDir, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(insideDir, ".pack-resources-active"), []byte("1"), 0o600))
		require.NoError(t, os.RemoveAll(filepath.Join(vmDir, "rootfs-capture")))
		jInside, err := newCaptureJournal(filepath.Join(vmDir, "rootfs-capture"), captureRecord{
			Backend:     captureBackendNative,
			FileDevice:  1,
			FileInode:   1001,
			Owner:       &id,
			Incarnation: "boot-1/4201/1",
			Device:      "/dev/null",
			Staging:     insideDir,
			Request: guestcontrol.Request{
				Protocol:    guestcontrol.Protocol,
				Epoch:       "epoch-in",
				Generation:  1,
				OperationID: "snap-in",
				LeaseMillis: 10000,
			},
		})
		require.NoError(t, err)
		require.NoError(t, jInside.Record(captureAborted))

		require.NoError(t, engine.RecoverCapture(context.Background(), directvm.VMRef{Identity: id, Dir: vmDir}))
		require.Len(t, cleanupPackArgs, 1)
		assert.Contains(t, cleanupPackArgs[0], "cleanup-pack")
		assert.NoDirExists(t, insideDir)
	})

	t.Run("trackVM_instant_process_exit_never_loses_exited_state", func(t *testing.T) {
		stateRoot := t.TempDir()
		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			ProbeProcess: func(int) error { return nil },
		})

		// Repeat across many iterations with a process whose Wait() returns
		// immediately (already closed exitCh) so any lock/goroutine ordering
		// race between trackVM and markTrackedExited would surface under -race.
		for i := range 64 {
			uid := "sb-instant-exit"
			closed := make(chan struct{})
			close(closed)
			proc := &vmmFakeProcess{pid: 7000 + i, exitCh: closed}
			engine.trackVM(uid, &trackedVM{proc: proc, pid: proc.PID()})

			require.Eventually(t, func() bool {
				tracked, ok := engine.getTracked(uid)
				return ok && engine.isTrackedExited(uid) && engine.isExitConfirmed(uid, proc.PID(), nil, true, tracked)
			}, time.Second, time.Millisecond)
		}
	})

	t.Run("start_and_restore_failure_rollback_and_preparing_recovery_succeed_without_cgroups_or_node_cleanup", func(t *testing.T) {
		stateRoot := t.TempDir()
		server := newVMMFakeServer(t)
		server.failPath["PUT /drives/rootfs"] = http.StatusInternalServerError
		launcher := &vmmFakeLauncher{}

		engine := NewVMMEngine(VMMEngineConfig{
			Config:     testVMMConfig(stateRoot),
			Launcher:   launcher,
			NewClient:  func(string) *Client { return NewClient(server.socket) },
			WaitSocket: func(context.Context, string, time.Duration) error { return nil },
			VerifyBinaryVersion: func(context.Context, string) (string, error) {
				return managedRootfsCaptureVersion, nil
			},
		})

		// 1. Post-launch Start failure: meta.json already exists with PhaseStarting & PID 0.
		postSpec := testStartSpec(t, stateRoot, "sb-rb-post")
		require.NoError(t, saveState(postSpec.VM.Dir, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{Identity: postSpec.VM.Identity},
			Phase:  PhaseStarting,
			PID:    0,
		}))
		require.Error(t, engine.Start(context.Background(), postSpec))
		require.NoError(t, engine.Stop(context.Background(), postSpec.VM), "Stop during rollback must confirm exited tracked process")
		require.NoError(t, engine.Cleanup(context.Background(), postSpec.VM))
		_, stillTracked := engine.getTracked(postSpec.VM.Identity.SandboxUID)
		assert.False(t, stillTracked)

		// 2. Pre-launch Start failure (bad kernel digest): no child launched, sentinel allows Stop.
		preSpec := testStartSpec(t, stateRoot, "sb-rb-pre")
		preSpec.Boot.KernelSHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
		require.NoError(t, saveState(preSpec.VM.Dir, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{Identity: preSpec.VM.Identity},
			Phase:  PhaseStarting,
			PID:    0,
		}))
		require.Error(t, engine.Start(context.Background(), preSpec))
		require.NoError(t, engine.Stop(context.Background(), preSpec.VM), "Stop during pre-launch rollback must confirm unlaunched sentinel")
		require.NoError(t, engine.Cleanup(context.Background(), preSpec.VM))
		_, stillTracked = engine.getTracked(preSpec.VM.Identity.SandboxUID)
		assert.False(t, stillTracked)

		// 3. Crash in InstancePhasePreparing (fresh engine, no tracked entry, no socket): Stop succeeds.
		prepID := testIdentity("sb-prep-crash")
		prepDir := filepath.Join(stateRoot, sandboxStateDir, prepID.SandboxUID)
		require.NoError(t, os.MkdirAll(prepDir, 0o750))
		require.NoError(t, saveState(prepDir, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{Identity: prepID},
			Phase:  PhaseStarting,
			PID:    0,
			Direct: &directInstanceEnvelope{Phase: directvm.InstancePhasePreparing},
		}))
		freshEngine := NewVMMEngine(VMMEngineConfig{Config: testVMMConfig(stateRoot)})
		require.NoError(t, freshEngine.Stop(context.Background(), directvm.VMRef{Identity: prepID, Dir: prepDir}))
	})

	t.Run("runtime_cgroups_enabled_still_kills_and_verifies_legacy_non_cgroup_pid_and_residual_cgroup_pids", func(t *testing.T) {
		stateRoot := t.TempDir()
		legacyID := testIdentity("sb-legacy-nocg")
		legacyDir := filepath.Join(stateRoot, sandboxStateDir, legacyID.SandboxUID)
		require.NoError(t, os.MkdirAll(legacyDir, 0o750))
		require.NoError(t, saveState(legacyDir, &SandboxState{
			Config:     fastletapi.RuntimeSandboxConfig{Identity: legacyID},
			Phase:      PhaseRunning,
			PID:        8811,
			APIAddress: filepath.Join(legacyDir, "api.sock"),
		}))

		// RuntimeCgroups points to an empty cgroup root where sb-legacy-nocg has no leaf dir.
		cgroups, _ := interruptedStartCgroup(t, testIdentity("sb-other-cg"))
		var killed []int
		pidGone := atomic.Bool{}
		engine := NewVMMEngine(VMMEngineConfig{
			Config:         testVMMConfig(stateRoot),
			RuntimeCgroups: cgroups,
			KillProcess: func(pid int) error {
				killed = append(killed, pid)
				if pid == 8811 {
					pidGone.Store(true)
				}
				return nil
			},
			ProbeProcess: func(pid int) error {
				if pid == 8811 && pidGone.Load() {
					return syscall.ESRCH
				}
				return nil
			},
		})

		// While PID 8811 is alive and leaf cgroup never existed, Inspect must fail closed (Unknown).
		obs, err := engine.Inspect(context.Background(), directvm.VMRef{
			Identity:        legacyID,
			Dir:             legacyDir,
			ControlEndpoint: filepath.Join(legacyDir, "api.sock"),
		}, directvm.BootParameters{})
		require.NoError(t, err)
		assert.Equal(t, directvm.VMProcessUnknown, obs.State)

		// Stop must kill PID 8811 (even though SandboxProcesses reports exists=false) and verify ESRCH.
		require.NoError(t, engine.Stop(context.Background(), directvm.VMRef{Identity: legacyID, Dir: legacyDir}))
		assert.Equal(t, []int{8811}, killed)

		// After PID 8811 exits, Inspect reports Exited.
		obs, err = engine.Inspect(context.Background(), directvm.VMRef{
			Identity:        legacyID,
			Dir:             legacyDir,
			ControlEndpoint: filepath.Join(legacyDir, "api.sock"),
		}, directvm.BootParameters{})
		require.NoError(t, err)
		assert.Equal(t, directvm.VMProcessExited, obs.State)

		// When a tracked process is killed under RuntimeCgroups, Stop must also kill
		// any additional residual PID still present in the leaf cgroup.
		cgID := testIdentity("sb-cg-residual")
		cgDir := filepath.Join(stateRoot, sandboxStateDir, cgID.SandboxUID)
		require.NoError(t, os.MkdirAll(cgDir, 0o750))
		cgMgr, leaf := interruptedStartCgroup(t, cgID)
		require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte("9101\n"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 1\n"), 0o600))

		proc := &vmmFakeProcess{pid: 9100, exitCh: make(chan struct{})}
		var cgKilled []int
		cgEngine := NewVMMEngine(VMMEngineConfig{
			Config:         testVMMConfig(stateRoot),
			RuntimeCgroups: cgMgr,
			KillProcess: func(pid int) error {
				cgKilled = append(cgKilled, pid)
				if pid == 9101 {
					_ = os.WriteFile(filepath.Join(leaf, "cgroup.procs"), nil, 0o600)
					_ = os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 0\n"), 0o600)
				}
				return nil
			},
		})
		cgEngine.trackVM(cgID.SandboxUID, &trackedVM{proc: proc, pid: proc.PID(), dir: cgDir, cgroupPath: leaf})

		require.NoError(t, cgEngine.Stop(context.Background(), directvm.VMRef{Identity: cgID, Dir: cgDir}))
		assert.True(t, proc.killed.Load())
		assert.Equal(t, []int{9101}, cgKilled)
	})

	t.Run("recover_capture_dead_source_retains_tracked_entry_for_inspect_and_cleanup", func(t *testing.T) {
		stateRoot := t.TempDir()
		uid := "sb-cap-dead-retain"
		id := testIdentity(uid)
		dir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(dir, 0o750))
		disk := filepath.Join(dir, instanceRootfsName)
		require.NoError(t, os.WriteFile(disk, []byte("rootfs"), 0o640))

		managedBin := "/opt/vmm/1.16.1/firecracker-1.16.1"
		managedJailer := "/opt/vmm/1.16.1/jailer-1.16.1"
		managedRoot := jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), filepath.Base(managedBin), truncatedSandboxID(uid))
		require.NoError(t, os.MkdirAll(managedRoot, 0o750))

		require.NoError(t, saveState(dir, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{Identity: id},
			Phase:  PhaseRunning,
			PID:    0,
		}))

		staging := filepath.Join(stateRoot, snapshotStagingDir, "snap-dead-retain")
		require.NoError(t, os.MkdirAll(staging, 0o700))
		j, err := newCaptureJournal(filepath.Join(dir, "rootfs-capture"), captureRecord{
			Backend:     captureBackendNative,
			FileDevice:  1,
			FileInode:   1001,
			Owner:       &id,
			Incarnation: "boot-1/7701/1",
			Device:      disk,
			Staging:     staging,
			Request: guestcontrol.Request{
				Protocol:    guestcontrol.Protocol,
				Epoch:       "epoch-dead",
				Generation:  1,
				OperationID: "snap-dead-retain",
				LeaseMillis: 10000,
			},
		})
		require.NoError(t, err)
		require.NoError(t, j.Record(captureFreezing))

		engine := NewVMMEngine(VMMEngineConfig{
			Config:       testVMMConfig(stateRoot),
			ProbeProcess: func(int) error { return nil },
		})
		closed := make(chan struct{})
		close(closed)
		engine.trackVM(uid, &trackedVM{
			proc:       &vmmFakeProcess{pid: 7701, exitCh: closed},
			pid:        7701,
			exited:     true,
			done:       closed,
			binaryPath: managedBin,
			jailerPath: managedJailer,
			jailRoot:   managedRoot,
			dir:        dir,
		})

		ref := directvm.VMRef{Identity: id, Dir: dir}
		require.NoError(t, engine.RecoverCapture(context.Background(), ref))
		assert.NoDirExists(t, staging)

		// Subsequent Inspect must still see the exited tracked entry (not degrade to Unknown).
		obs, err := engine.Inspect(context.Background(), ref, directvm.BootParameters{})
		require.NoError(t, err)
		assert.Equal(t, directvm.VMProcessExited, obs.State)

		// Subsequent Cleanup must still see tracked binaryPath/jailerPath and remove the jail root.
		require.NoError(t, engine.Cleanup(context.Background(), ref))
		assert.NoDirExists(t, filepath.Dir(managedRoot))
	})

	t.Run("inspect_recovers_pid_before_marking_restarted_vm_verified", func(t *testing.T) {
		stateRoot := t.TempDir()
		uid := "sb-pid-recover"
		id := testIdentity(uid)
		dir := filepath.Join(stateRoot, sandboxStateDir, uid)
		require.NoError(t, os.MkdirAll(dir, 0o750))

		server := newVMMFakeServer(t)
		server.state = vmRunning
		require.NoError(t, saveState(dir, &SandboxState{
			Config:     fastletapi.RuntimeSandboxConfig{Identity: id},
			Phase:      PhaseStarting,
			PID:        0, // crashed before Running commit persisted PID
			APIAddress: server.socket,
		}))
		ref := directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: server.socket}

		// 1. Neither socket peer PID nor cgroup available -> Running but BootVerified=false.
		unattributed := NewVMMEngine(VMMEngineConfig{
			Config:        testVMMConfig(stateRoot),
			NewClient:     func(string) *Client { return NewClient(server.socket) },
			SocketPeerPID: func(context.Context, string) (int, error) { return 0, errors.New("unsupported") },
		})
		obs, err := unattributed.Inspect(context.Background(), ref, directvm.BootParameters{Kind: directvm.BootKindFull})
		require.NoError(t, err)
		assert.Equal(t, directvm.VMProcessRunning, obs.State)
		assert.False(t, obs.BootVerified, "unattributed PID=0 VM must not be marked BootVerified")
		assert.Zero(t, obs.PID)

		// 2. Socket peer PID matches leaf cgroup -> recovered PID returned with BootVerified=true.
		cgroups, leaf := interruptedStartCgroup(t, id)
		require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte("6543\n"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 1\n"), 0o600))
		viaPeer := NewVMMEngine(VMMEngineConfig{
			Config:         testVMMConfig(stateRoot),
			RuntimeCgroups: cgroups,
			NewClient:      func(string) *Client { return NewClient(server.socket) },
			SocketPeerPID:  func(context.Context, string) (int, error) { return 6543, nil },
		})
		obs, err = viaPeer.Inspect(context.Background(), ref, directvm.BootParameters{Kind: directvm.BootKindFull})
		require.NoError(t, err)
		assert.Equal(t, directvm.VMProcessRunning, obs.State)
		assert.True(t, obs.BootVerified)
		assert.Equal(t, 6543, obs.PID)

		// 3. Socket peer PID outside leaf cgroup -> rejected (BootVerified=false).
		mismatchedPeer := NewVMMEngine(VMMEngineConfig{
			Config:         testVMMConfig(stateRoot),
			RuntimeCgroups: cgroups,
			NewClient:      func(string) *Client { return NewClient(server.socket) },
			SocketPeerPID:  func(context.Context, string) (int, error) { return 9999, nil },
		})
		obs, err = mismatchedPeer.Inspect(context.Background(), ref, directvm.BootParameters{Kind: directvm.BootKindFull})
		require.NoError(t, err)
		assert.Equal(t, directvm.VMProcessRunning, obs.State)
		assert.False(t, obs.BootVerified)
		assert.Zero(t, obs.PID)

		// 4. Socket peer lookup unavailable, unambiguous single-PID leaf cgroup -> recovered.
		viaCgroup := NewVMMEngine(VMMEngineConfig{
			Config:         testVMMConfig(stateRoot),
			RuntimeCgroups: cgroups,
			NewClient:      func(string) *Client { return NewClient(server.socket) },
			SocketPeerPID:  func(context.Context, string) (int, error) { return 0, errors.New("unsupported") },
		})
		obs, err = viaCgroup.Inspect(context.Background(), ref, directvm.BootParameters{Kind: directvm.BootKindFull})
		require.NoError(t, err)
		assert.Equal(t, directvm.VMProcessRunning, obs.State)
		assert.True(t, obs.BootVerified)
		assert.Equal(t, 6543, obs.PID)
	})
}

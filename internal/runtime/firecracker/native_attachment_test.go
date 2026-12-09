//go:build linux

package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/directvm"
)

type nativeTestNetworkDriver struct {
	fakeNetworkDriver
	guestIP string
}

func (d nativeTestNetworkDriver) Prepare(ctx context.Context, slot *fastletnetwork.Slot) error {
	if err := d.fakeNetworkDriver.Prepare(ctx, slot); err != nil {
		return err
	}
	slot.GuestIP = d.guestIP
	return nil
}

func TestResolveVMMVsockPath(t *testing.T) {
	stateRoot := "/var/lib/fast-sandbox/firecracker"
	directBase := filepath.Join(stateRoot, sandboxStateDir, "sb-1")
	jailBase := jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), "firecracker", "sb-1")
	for _, tc := range []struct {
		name, baseDir, rawPath, wantHost, wantRel string
		jailed, wantErr                           bool
	}{
		{"direct_relative", directBase, "vsock.sock", filepath.Join(directBase, "vsock.sock"), "vsock.sock", false, false},
		{"direct_abs_inside", directBase, filepath.Join(directBase, "run", "vsock.sock"), filepath.Join(directBase, "run", "vsock.sock"), filepath.Join("run", "vsock.sock"), false, false},
		{"direct_abs_outside", directBase, filepath.Join(stateRoot, sandboxStateDir, "sb-2", "vsock.sock"), "", "", false, true},
		{"direct_traversal", directBase, "../sb-2/vsock.sock", "", "", false, true},
		{"jailer_chroot_abs", jailBase, "/vsock.sock", filepath.Join(jailBase, "vsock.sock"), "vsock.sock", true, false},
		{"jailer_relative", jailBase, "sub/vsock.sock", filepath.Join(jailBase, "sub", "vsock.sock"), filepath.Join("sub", "vsock.sock"), true, false},
		{"jailer_traversal", jailBase, "/../escape.sock", "", "", true, true},
		{"jailer_root", jailBase, "/", "", "", true, true},
		{"empty_path", directBase, "", "", "", false, true},
		{"base_outside_root", "/tmp/outside", "vsock.sock", "", "", false, true},
	} {
		gotHost, gotRel, err := resolveVMMVsockPath(tc.baseDir, stateRoot, tc.rawPath, tc.jailed)
		if tc.wantErr {
			require.Error(t, err, tc.name)
			continue
		}
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.wantHost, gotHost, tc.name)
		require.Equal(t, tc.wantRel, gotRel, tc.name)
	}
}

func serveUnixHTTP(t *testing.T, socketPath string, h http.HandlerFunc) {
	t.Helper()
	ln, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	srv := &http.Server{Handler: h}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
}

func startLocalUnix(t *testing.T, socketPath string, vsock *VSockRequest) {
	t.Helper()
	if vsock != nil {
		serveUnixHTTP(t, socketPath, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"vsock": vsock})
		})
		return
	}
	ln, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for conn, err := ln.Accept(); err == nil; conn, err = ln.Accept() {
			_ = conn.Close()
		}
	}()
}

func TestVerifyVMMAPIAndNetNSRejectionsLinux(t *testing.T) {
	stateRoot := t.TempDir()
	for _, jailed := range []bool{false, true} {
		mode := map[bool]string{false: "direct", true: "jailer"}[jailed]
		sbDir := filepath.Join(stateRoot, sandboxStateDir, "sb-"+mode)
		baseDir, cfgPath := sbDir, "vsock.sock"
		if jailed {
			baseDir, cfgPath = jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), "firecracker", "sb-"+mode), "/vsock.sock"
		}
		require.NoError(t, os.MkdirAll(sbDir, 0o700))
		require.NoError(t, os.MkdirAll(baseDir, 0o700))
		apiSock, vsockSock := filepath.Join(baseDir, "api.sock"), filepath.Join(baseDir, "vsock.sock")
		startLocalUnix(t, apiSock, &VSockRequest{GuestCID: 3, UDSPath: cfgPath})
		startLocalUnix(t, vsockSock, nil)
		var wantSt unix.Stat_t
		require.NoError(t, unix.Stat(vsockSock, &wantSt))
		procID, nat, err := verifyVMMAPIAndVsock(t.Context(), stateRoot, sbDir, baseDir, "api.sock", os.Getpid())
		require.NoError(t, err)
		require.NotEmpty(t, procID)
		require.Equal(t, &actionapi.NativeAttachment{VsockUDSPath: vsockSock, VsockUDSDev: uint64(wantSt.Dev), VsockUDSInode: wantSt.Ino, VsockCID: 3}, nat)
		_, _, err = verifyVMMAPIAndVsock(t.Context(), stateRoot, sbDir, baseDir, "api.sock", os.Getpid()+99999)
		require.ErrorContains(t, err, "peer PID")
	}

	sbDir := filepath.Join(stateRoot, sandboxStateDir, "sb-bad")
	require.NoError(t, os.MkdirAll(sbDir, 0o700))
	outsideSock := filepath.Join(t.TempDir(), "outside.sock")
	startLocalUnix(t, outsideSock, nil)
	require.NoError(t, os.Symlink(outsideSock, filepath.Join(sbDir, "sym.sock")))
	require.NoError(t, os.WriteFile(filepath.Join(sbDir, "reg.sock"), nil, 0o600))
	_, _, err := verifyVMMAPIAndVsock(t.Context(), stateRoot, sbDir, sbDir, "sym.sock", os.Getpid())
	require.ErrorContains(t, err, "not a Unix socket")
	for _, tc := range []struct {
		name, wantErr string
		vsock         *VSockRequest
	}{
		{"symlink", "not a Unix socket", &VSockRequest{GuestCID: 3, UDSPath: "sym.sock"}},
		{"regular", "not a Unix socket", &VSockRequest{GuestCID: 3, UDSPath: "reg.sock"}},
		{"cid_low", "no valid virtio-vsock", &VSockRequest{GuestCID: 2, UDSPath: "reg.sock"}},
		{"cid_any", "no valid virtio-vsock", &VSockRequest{GuestCID: ^uint32(0), UDSPath: "reg.sock"}},
		{"traversal", "invalid Firecracker vsock socket path", &VSockRequest{GuestCID: 3, UDSPath: "../escape.sock"}},
	} {
		apiName := "api-" + tc.name + ".sock"
		startLocalUnix(t, filepath.Join(sbDir, apiName), tc.vsock)
		_, _, err = verifyVMMAPIAndVsock(t.Context(), stateRoot, sbDir, sbDir, apiName, os.Getpid())
		require.ErrorContains(t, err, tc.wantErr)
	}
	nonNS, symNS := filepath.Join(t.TempDir(), "slot-reg"), filepath.Join(t.TempDir(), "slot-sym")
	require.NoError(t, os.WriteFile(nonNS, nil, 0o600))
	require.NoError(t, os.Symlink("/proc/self/ns/net", symNS))
	for _, tc := range []struct{ path, want string }{{nonNS, "not nsfs"}, {symNS, "not a regular nsfs file"}, {"/proc/self/ns/net", "not a regular nsfs file"}} {
		_, err = verifyVMMNetNS(tc.path, os.Getpid())
		require.ErrorContains(t, err, tc.want)
	}
}

func TestResolveNativeAttachmentEndToEndLinux(t *testing.T) {
	if os.Getenv("FSB_TEST_NATIVE_ATTACHMENT_NS") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestResolveNativeAttachmentEndToEndLinux$", "-test.v")
		cmd.Env = append(os.Environ(), "FSB_TEST_NATIVE_ATTACHMENT_NS=1")
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
			UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			if os.IsPermission(err) || len(out) == 0 {
				t.Skipf("unprivileged userns unavailable: %v", err)
			}
			t.Fatalf("userns child failed: %v\n%s", err, string(out))
		}
		return
	}

	for _, cidrCase := range []struct {
		name    string
		cidr    string
		guestIP string
	}{
		{"rfc1918", "172.30.0.0/24", "172.30.0.3"},
		{"link_local", "169.254.24.0/24", "169.254.24.3"},
	} {
		t.Run(cidrCase.name, func(t *testing.T) {
			root := t.TempDir()
			netnsRoot := filepath.Join(root, "netns")
			require.NoError(t, os.MkdirAll(netnsRoot, 0o700))
			nm, err := fastletnetwork.NewManager(fastletnetwork.Config{
				Capacity: 1, PodUID: "pod-a", PrivateCIDR: cidrCase.cidr, StateRoot: root, NetNSRoot: netnsRoot, HostNetNSRoot: netnsRoot,
				IDGenerator: func() (string, error) { return "slot-1", nil }, Now: func() time.Time { return time.Unix(1720000000, 0) },
			}, nativeTestNetworkDriver{guestIP: cidrCase.guestIP}, newMemoryStateStore())
			require.NoError(t, err)
			require.NoError(t, nm.Initialize(t.Context()))
			t.Cleanup(func() { _ = nm.Stop(context.Background()) })

			fcCfg := firecrackerConfigForTest(t, root)
			store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root, PodUID: "pod-a", Namespace: "default"})
			require.NoError(t, err)
			vmmEngine := NewVMMEngine(VMMEngineConfig{Config: fcCfg, PodUID: "pod-a", NewClient: NewClient})
			artifactStore := NewArtifactStore(ArtifactStoreConfig{Config: fcCfg, PodUID: "pod-a"})
			coord, err := directvm.New(directvm.Config{
				PodUID: "pod-a", Namespace: "default", ResidualProcess: runtimecatalog.ResidualProcessFirecracker,
				StateRoot: root, Artifacts: artifactStore, Store: store, VMM: vmmEngine, VMMState: vmmEngine, VMMNative: vmmEngine, Network: nm,
			})
			require.NoError(t, err)

			id := fastletapi.SandboxIdentity{
				SandboxUID: "sb-native", Namespace: "default", Name: "sb-native", FastletPodUID: "pod-a",
				RuntimeInstanceID: "rt-1", InstanceGeneration: 1, AssignmentAttempt: 1, RouteGeneration: 1,
			}
			owner := fastletnetwork.Owner{
				SandboxUID: id.SandboxUID, SandboxName: id.Name, SandboxNamespace: id.Namespace,
				InstanceGeneration: id.InstanceGeneration, RuntimeInstanceID: id.RuntimeInstanceID,
				AssignmentAttempt: id.AssignmentAttempt, ResidualProcess: runtimecatalog.ResidualProcessFirecracker,
			}
			slot, err := nm.Acquire(t.Context(), owner)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(slot.NetNSPath, nil, 0o600))
			require.NoError(t, unix.Mount("/proc/self/ns/net", slot.NetNSPath, "", unix.MS_BIND, ""))
			t.Cleanup(func() { _ = unix.Unmount(slot.NetNSPath, unix.MNT_DETACH) })

			sbDir, err := ensureSandboxDir(root, id.SandboxUID)
			require.NoError(t, err)
			apiSock, vsockSock := filepath.Join(sbDir, "api.sock"), filepath.Join(sbDir, "vsock.sock")
			var stateHits atomic.Int32
			serveUnixHTTP(t, apiSock, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/":
					stateHits.Add(1)
					_, _ = w.Write([]byte(`{"state":"Running"}`))
				case "/vm/config":
					_ = json.NewEncoder(w).Encode(map[string]any{"vsock": &VSockRequest{GuestCID: 3, UDSPath: "vsock.sock"}})
				default:
					http.NotFound(w, r)
				}
			})
			startLocalUnix(t, vsockSock, nil)
			procID, err := captureProcessIdentity(t.Context(), apiSock, os.Getpid())
			require.NoError(t, err)

			rec := directvm.InstanceRecord{
				Attempt:      directvm.VMRef{Identity: id, Dir: sbDir, ContainerID: id.RuntimeInstanceID, ControlEndpoint: apiSock},
				Config:       fastletapi.RuntimeSandboxConfig{Identity: id, ActionsAPIVersion: actionapi.APIVersionV2},
				Phase:        directvm.InstancePhaseRunning,
				Allocation:   fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{SlotID: slot.ID, NamespacePath: slot.NetNSPath}},
				PID:          os.Getpid(),
				VMMProcessID: procID,
				CreatedAt:    time.Now().Unix(),
			}
			require.NoError(t, store.Commit(t.Context(), rec))

			// Confirm FileInstanceStore lossless round-trip of VMMProcessID.
			reloaded, err := store.FindExact(t.Context(), id)
			require.NoError(t, err)
			require.NotNil(t, reloaded)
			require.Equal(t, procID, reloaded.VMMProcessID)

			var procNS, vsockSt unix.Stat_t
			require.NoError(t, unix.Stat("/proc/"+strconv.Itoa(os.Getpid())+"/ns/net", &procNS))
			require.NoError(t, unix.Stat(vsockSock, &vsockSt))
			wantNat := &actionapi.NativeAttachment{
				NetNSPath: slot.NetNSPath, NetNSInode: procNS.Ino, GuestIP: cidrCase.guestIP,
				VsockUDSPath: vsockSock, VsockUDSDev: uint64(vsockSt.Dev), VsockUDSInode: vsockSt.Ino, VsockCID: 3,
			}

			got, err := coord.Backend().Capabilities.NativeAttachment.ResolveNativeAttachment(context.Background(), id)
			require.NoError(t, err)
			require.Equal(t, wantNat, got)
			require.Zero(t, stateHits.Load(), "Running resolution must use single-dial GET /vm/config")

			if cidrCase.name != "rfc1918" {
				return
			}

			// Active capture journal fence in sandbox dir must fail closed.
			captureDir := filepath.Join(sbDir, "rootfs-capture")
			require.NoError(t, os.MkdirAll(captureDir, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(captureDir, "journal.json"), []byte(`{}`), 0o600))
			_, err = coord.ResolveNativeAttachment(t.Context(), id)
			require.Error(t, err)
			require.NoError(t, os.RemoveAll(captureDir))

			// API socket escaping StateRoot must fail closed.
			escaped := rec
			escaped.Attempt.ControlEndpoint = filepath.Join(t.TempDir(), "escape.sock")
			require.NoError(t, store.Commit(t.Context(), escaped))
			_, err = coord.ResolveNativeAttachment(t.Context(), id)
			require.ErrorContains(t, err, "escapes sandbox runtime root")

			for _, tc := range []struct {
				apiVer  string
				phase   directvm.InstancePhase
				vmmID   string
				route   int64
				wantErr string
			}{
				{"", directvm.InstancePhaseRunning, procID, 1, "requires Actions v2"},
				{actionapi.APIVersion, directvm.InstancePhaseRunning, procID, 1, "requires Actions v2"},
				{actionapi.APIVersionV2, directvm.InstancePhaseStarting, procID, 1, "not running"},
				{actionapi.APIVersionV2, directvm.InstancePhaseRunning, "", 1, "recreate Sandbox"},
				{actionapi.APIVersionV2, directvm.InstancePhaseRunning, "other-boot/1/1", 1, "process identity changed"},
				{actionapi.APIVersionV2, directvm.InstancePhaseRunning, procID, 2, "not found"},
			} {
				cur := rec
				cur.Config.ActionsAPIVersion, cur.Phase, cur.VMMProcessID = tc.apiVer, tc.phase, tc.vmmID
				require.NoError(t, store.Commit(t.Context(), cur))
				reqID := id
				reqID.RouteGeneration = tc.route
				_, err = coord.ResolveNativeAttachment(t.Context(), reqID)
				require.ErrorContains(t, err, tc.wantErr)
			}

			// Legacy meta.json (without direct envelope) reads empty VMMProcessID and fails closed.
			require.NoError(t, saveState(sbDir, &SandboxState{
				Config:     rec.Config,
				Allocation: rec.Allocation,
				Phase:      PhaseRunning,
				PID:        os.Getpid(),
				APIAddress: apiSock,
				CreatedAt:  rec.CreatedAt,
			}))
			_, err = coord.ResolveNativeAttachment(t.Context(), id)
			require.ErrorContains(t, err, "recreate Sandbox")
		})
	}
}

func TestCaptureVMMProcessIdentityRetryAndFailClosed(t *testing.T) {
	delayedSock := filepath.Join(t.TempDir(), "delayed.sock")
	go func() {
		time.Sleep(25 * time.Millisecond)
		ln, err := net.Listen("unix", delayedSock)
		if err != nil {
			return
		}
		defer ln.Close()
		if conn, err := ln.Accept(); err == nil {
			_ = conn.Close()
		}
	}()
	procID, err := captureVMMProcessIdentity(t.Context(), delayedSock, os.Getpid(), time.Second)
	require.NoError(t, err)
	require.NotEmpty(t, procID)

	liveSock := filepath.Join(t.TempDir(), "live.sock")
	startLocalUnix(t, liveSock, nil)
	_, err = captureVMMProcessIdentity(t.Context(), liveSock, os.Getpid()+99999, time.Second)
	require.ErrorIs(t, err, errCaptureIdentityMismatch)

	root := t.TempDir()
	realEngine := NewVMMEngine(VMMEngineConfig{Config: firecrackerConfigForTest(t, root), Launcher: ExecProcessRunner{}})
	shortCtx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	_, err = realEngine.CaptureProcessIdentity(shortCtx, directvm.VMRef{
		Identity:        fastletapi.SandboxIdentity{SandboxUID: "sb-missing"},
		ControlEndpoint: filepath.Join(t.TempDir(), "missing.sock"),
	}, os.Getpid())
	require.Error(t, err)

	fakeEngine := NewVMMEngine(VMMEngineConfig{Config: firecrackerConfigForTest(t, root), Launcher: &vmmFakeLauncher{}})
	got, err := fakeEngine.CaptureProcessIdentity(t.Context(), directvm.VMRef{
		Identity:        fastletapi.SandboxIdentity{SandboxUID: "sb-fake"},
		ControlEndpoint: filepath.Join(t.TempDir(), "missing.sock"),
	}, 12345)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestOpenBackendWiresNativeAttachmentAndGatesV2(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
	for _, tc := range []struct {
		name, apiVer string
		wantV2       bool
	}{
		{"v1_default", "", false},
		{"v1_explicit", actionapi.APIVersion, false},
		{"v2_strict", actionapi.APIVersionV2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stateRoot := t.TempDir()
			server := newVMMFakeServer(t)
			launcher := &vmmFakeLauncher{}
			netMgr := newTestMultiSlotNetworkManager(t, 2)
			kernel := filepath.Join(stateRoot, "vmlinux")
			require.NoError(t, os.WriteFile(kernel, []byte("kernel-bytes"), 0o644))
			seedNativeCacheEntry(t, stateRoot, "app:native", testBootManifestDoc(t, true, nil), true, true)

			var calls atomic.Int32
			assembled, err := OpenBackend(t.Context(), BackendConfig{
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
				CaptureProcessIdentity: func(context.Context, string, int) (string, error) {
					calls.Add(1)
					return "", errors.New("boot_id unreadable")
				},
				ImageGCInterval: time.Hour,
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, assembled.Close()) })
			require.NotNil(t, assembled.Backend.Capabilities.NativeAttachment)

			id := testIdentity("sb-gate-" + tc.name)
			_, err = assembled.Backend.Runtime.EnsureSandbox(t.Context(), &fastletapi.EnsureSandboxInput{
				Sandbox: fastletapi.RuntimeSandboxConfig{
					Identity:          id,
					ActionsAPIVersion: tc.apiVer,
					Desired:           fastletapi.SandboxDesiredSpec{Image: "app:native"},
					Limits:            fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi", PIDs: 256},
				},
			})
			if tc.wantV2 {
				require.ErrorContains(t, err, "VMM process identity")
				require.ErrorContains(t, err, "boot_id unreadable")
				require.Equal(t, int32(1), calls.Load())
				return
			}
			require.NoError(t, err)
			require.Zero(t, calls.Load())
			st, loadErr := loadState(filepath.Join(stateRoot, sandboxStateDir, id.SandboxUID))
			require.NoError(t, loadErr)
			require.Equal(t, PhaseRunning, st.Phase)
			require.NotNil(t, st.Direct)
			require.Empty(t, st.Direct.VMMProcessID)
		})
	}
}

func TestVerifyVMMVsockJailerLongPathHandlerDial(t *testing.T) {
	stateRoot := filepath.Join(t.TempDir(), "var", "lib", "fast-sandbox", "firecracker-long-jailer-state-root")
	const sbID = "0123456789abcdef0123456789abcdef"
	sbDir := filepath.Join(stateRoot, sandboxStateDir, sbID)
	baseDir := jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), "firecracker", sbID)
	require.NoError(t, os.MkdirAll(sbDir, 0o700))
	require.NoError(t, os.MkdirAll(baseDir, 0o700))
	vsockPath := filepath.Join(baseDir, "guest-control.sock")
	require.GreaterOrEqual(t, len(vsockPath), 108)

	dirFile, err := os.Open(baseDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = dirFile.Close() })
	apiAlias := fmt.Sprintf("/proc/self/fd/%d/api.sock", dirFile.Fd())
	vsockAlias := fmt.Sprintf("/proc/self/fd/%d/guest-control.sock", dirFile.Fd())
	serveUnixHTTP(t, apiAlias, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"vsock": &VSockRequest{GuestCID: 3, UDSPath: "/guest-control.sock"}})
	})
	vln, err := net.Listen("unix", vsockAlias)
	require.NoError(t, err)
	t.Cleanup(func() { _ = vln.Close() })
	go func() {
		for conn, aErr := vln.Accept(); aErr == nil; conn, aErr = vln.Accept() {
			_, _ = conn.Write([]byte("ok"))
			_ = conn.Close()
		}
	}()

	procID, nat, err := verifyVMMAPIAndVsock(t.Context(), stateRoot, sbDir, baseDir, "api.sock", os.Getpid())
	require.NoError(t, err)
	require.NotEmpty(t, procID)
	require.Equal(t, vsockPath, nat.VsockUDSPath)
	require.GreaterOrEqual(t, len(nat.VsockUDSPath), 108)
	require.Equal(t, uint32(3), nat.VsockCID)

	_, err = (&net.Dialer{}).DialContext(t.Context(), "unix", nat.VsockUDSPath)
	require.Error(t, err, "direct connect(2) on >=108-byte sun_path must fail")

	sockFD, err := unix.Open(nat.VsockUDSPath, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	require.NoError(t, err)
	defer unix.Close(sockFD)
	var st unix.Stat_t
	require.NoError(t, unix.Fstat(sockFD, &st))
	require.Equal(t, uint32(unix.S_IFSOCK), st.Mode&unix.S_IFMT)
	require.Equal(t, nat.VsockUDSDev, uint64(st.Dev))
	require.Equal(t, nat.VsockUDSInode, uint64(st.Ino))
	conn, err := (&net.Dialer{}).DialContext(t.Context(), "unix", fmt.Sprintf("/proc/self/fd/%d", sockFD))
	require.NoError(t, err)
	defer conn.Close()
	reply, err := io.ReadAll(conn)
	require.NoError(t, err)
	require.Equal(t, "ok", string(reply))
}

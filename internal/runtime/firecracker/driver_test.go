package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	infracatalog "fast-sandbox/internal/catalog/infra"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	infracontract "fast-sandbox/internal/infra/contract"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// firecrackerConfigForTest returns the built-in Firecracker configuration with
// the StateRoot redirected to a test directory.
func firecrackerConfigForTest(t *testing.T, root string) runtimecatalog.FirecrackerConfig {
	t.Helper()
	profile, err := runtimecatalog.Builtin().Resolve(apiv1alpha2.RuntimeFirecracker)
	require.NoError(t, err)
	profile.Firecracker.StateRoot = root
	return *profile.Firecracker
}

// fakeNetworkDriver no-ops the host netns preparation steps but assigns the
// guest tap name, which the restore path's network_overrides requires.
type fakeNetworkDriver struct{}

func (fakeNetworkDriver) Prepare(_ context.Context, slot *fastletnetwork.Slot) error {
	slot.GuestTap = "fc-tap"
	return nil
}
func (fakeNetworkDriver) Validate(_ context.Context, slot *fastletnetwork.Slot) error {
	if slot.GuestTap == "" {
		return errors.New("no guest tap")
	}
	return nil
}
func (fakeNetworkDriver) Destroy(context.Context, *fastletnetwork.Slot) error { return nil }

// flakyDestroyDriver fails the first slot destroys so DeleteSandbox must
// surface the release failure and converge on a later retry.
type flakyDestroyDriver struct {
	fakeNetworkDriver
	failuresRemaining int
	destroyCalls      int
}

func (f *flakyDestroyDriver) Destroy(ctx context.Context, slot *fastletnetwork.Slot) error {
	f.destroyCalls++
	if f.failuresRemaining > 0 {
		f.failuresRemaining--
		return errors.New("netns delete failed: EBUSY")
	}
	return nil
}

// memoryStateStore keeps slots in memory for the manager fixture.
type memoryStateStore struct {
	mu    sync.Mutex
	slots map[string]*fastletnetwork.Slot
}

func newMemoryStateStore() *memoryStateStore {
	return &memoryStateStore{slots: make(map[string]*fastletnetwork.Slot)}
}

func (s *memoryStateStore) LoadAll(context.Context) ([]*fastletnetwork.Slot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	slots := make([]*fastletnetwork.Slot, 0, len(s.slots))
	for _, slot := range s.slots {
		slots = append(slots, cloneSlotForTest(slot))
	}
	return slots, nil
}

func (s *memoryStateStore) Save(_ context.Context, slot *fastletnetwork.Slot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.slots[slot.ID] = cloneSlotForTest(slot)
	return nil
}

func (s *memoryStateStore) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.slots, id)
	return nil
}

func cloneSlotForTest(slot *fastletnetwork.Slot) *fastletnetwork.Slot {
	clone := *slot
	return &clone
}

func newNetworkManagerForTest(t *testing.T) *fastletnetwork.Manager {
	return newNetworkManagerWithDriverForTest(t, fakeNetworkDriver{})
}

func newNetworkManagerWithDriverForTest(t *testing.T, driver fastletnetwork.Driver) *fastletnetwork.Manager {
	t.Helper()
	root := t.TempDir()
	manager, err := fastletnetwork.NewManager(fastletnetwork.Config{
		Capacity: 1, PodUID: "pod-1", PrivateCIDR: "172.30.0.0/24",
		StateRoot: root, NetNSRoot: filepath.Join(root, "netns"), HostNetNSRoot: filepath.Join(root, "host-netns"),
		IDGenerator: func() (string, error) { return "slot-1", nil },
		Now:         func() time.Time { return time.Unix(1720000000, 0) },
	}, driver, newMemoryStateStore())
	require.NoError(t, err)
	require.NoError(t, manager.Initialize(context.Background()))
	t.Cleanup(func() {
		require.NoError(t, manager.Stop(context.Background()))
	})
	return manager
}

// statefulFakeServer scripts the Firecracker API and records calls.
type statefulFakeServer struct {
	mu                  sync.Mutex
	calls               []string
	snapshotLoads       []SnapshotLoadRequest
	snapshotDumps       []SnapshotCreateRequest
	failSnapshot        bool
	rejectDirtyTracking bool
	failVersion         bool
	running             bool
	socket              string
}

func newStatefulFakeServer(t *testing.T) *statefulFakeServer {
	server := &statefulFakeServer{}
	server.socket = startFakeFirecracker(t, server.handle)
	return server
}

func (s *statefulFakeServer) handle(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.calls = append(s.calls, r.Method+" "+r.URL.Path)
	var rejectTracking bool
	if r.URL.Path == "/snapshot/load" {
		var request SnapshotLoadRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err == nil {
			s.snapshotLoads = append(s.snapshotLoads, request)
			rejectTracking = s.rejectDirtyTracking && request.TrackDirtyPages
		}
	}
	if r.URL.Path == "/snapshot/create" {
		var request SnapshotCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err == nil {
			s.snapshotDumps = append(s.snapshotDumps, request)
		}
	}
	failSnapshot := s.failSnapshot
	failVersion := s.failVersion
	s.mu.Unlock()
	switch r.URL.Path {
	case "/snapshot/load":
		if rejectTracking {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("{\"fault_message\":\"Error parsing JSON: unknown field `track_dirty_pages`\"}"))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case "/version":
		if failVersion {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"firecracker_version":"1.15.1"}`))
	case "/actions":
		var action actionRequest
		_ = json.NewDecoder(r.Body).Decode(&action)
		s.mu.Lock()
		s.running = action.ActionType == "InstanceStart"
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case "/vm":
		var payload map[string]string
		_ = json.NewDecoder(r.Body).Decode(&payload)
		s.mu.Lock()
		switch payload["state"] {
		case "Paused":
			s.running = false
		case "Resumed":
			s.running = true
		}
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case "/snapshot/create":
		if failSnapshot {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"message":"dump failed"}`))
			return
		}
		s.mu.Lock()
		request := s.snapshotDumps[len(s.snapshotDumps)-1]
		s.mu.Unlock()
		// Emulate the VMM: write the two snapshot files where the request
		// points so the driver's staging assembly finds them.
		_ = os.WriteFile(request.SnapshotPath, []byte("vmstate-dump-data"), 0o640)
		_ = os.WriteFile(request.MemFilePath, []byte("memory-dump-data"), 0o640)
		w.WriteHeader(http.StatusNoContent)
	case "/":
		s.mu.Lock()
		state := "NotStarted"
		if s.running {
			state = "Running"
		}
		s.mu.Unlock()
		_, _ = w.Write([]byte(`{"state":"` + state + `"}`))
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *statefulFakeServer) recordedCalls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.calls...)
}

func (s *statefulFakeServer) recordedSnapshotLoads() []SnapshotLoadRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]SnapshotLoadRequest(nil), s.snapshotLoads...)
}

// driverFixture wires a Driver with fake Firecracker, process, and network
// backends.
type driverFixture struct {
	driver      *Driver
	runner      *infraRunner
	launcher    *fakeProcessRunner
	server      *statefulFakeServer
	killCalls   []int
	alignCalls  []string
	stateRoot   string
	manager     *fastletnetwork.Manager
	sandboxSpec fastletapi.RuntimeSandboxConfig
}

func newDriverFixture(t *testing.T) *driverFixture {
	t.Helper()
	stateRoot := t.TempDir()
	config := firecrackerConfigForTest(t, stateRoot)
	profile := runtimecatalog.RuntimeProfile{
		Name: apiv1alpha2.RuntimeFirecracker, ProfileHash: "hash",
		Firecracker:  &config,
		Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
	}
	server := newStatefulFakeServer(t)
	launcher := &fakeProcessRunner{}
	runner := &infraRunner{}
	fixture := &driverFixture{
		runner: runner, launcher: launcher, server: server, stateRoot: stateRoot,
		manager: newNetworkManagerForTest(t),
	}
	driver := &Driver{
		profile: profile, config: config, fcVersion: "1.16.1",
		runner: runner, launcher: launcher,
		newClient: func(string) *Client { return NewClient(server.socket) },
		stat:      func(string) (os.FileInfo, error) { return fakeFileInfoForTest{}, nil },
		killProcess: func(pid int) error {
			fixture.killCalls = append(fixture.killCalls, pid)
			return nil
		},
		probeProcess: func(int) error { return nil },
		waitSocket:   func(context.Context, string, time.Duration) error { return nil },
		alignJailKVM: func(hostPath, jailPath string) error {
			fixture.alignCalls = append(fixture.alignCalls, hostPath+"->"+jailPath)
			return nil
		},
		checkStorage:           func(context.Context, string) error { return nil },
		writeVMMetadataPayload: writeVMMetadataPayload,
		processes:              make(map[string]Process),
		imageGCInterval:        defaultImageGCInterval,
		imageCacheLimitBytes:   defaultImageCacheLimitBytes,
	}
	driver.SetNetworkManager(fixture.manager)
	fixture.driver = driver
	fixture.sandboxSpec = fastletapi.RuntimeSandboxConfig{
		Desired: fastletapi.SandboxDesiredSpec{
			Image:              "example.com/app:v1",
			RuntimeProfileHash: "hash", ResourceProfileHash: "r-hash",
		},
		Limits: fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
		Identity: fastletapi.SandboxIdentity{SandboxUID: "sandbox-1", Name: "sandbox-1", Namespace: "tenant-a",
			InstanceGeneration: 1, RuntimeInstanceID: "runtime-1", AssignmentAttempt: 1, FastletPodUID: "pod-1"},
	}
	return fixture
}

func ensureInput(config *fastletapi.RuntimeSandboxConfig) *fastletapi.EnsureSandboxInput {
	if config == nil {
		return nil
	}
	return &fastletapi.EnsureSandboxInput{RequestID: "test-request", Sandbox: *config}
}

func (f *driverFixture) prepareCachedImage(t *testing.T, image string) {
	t.Helper()
	dir := filepath.Join(f.stateRoot, imageCacheDir, imageKey(image))
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, rootfsImageName), []byte("rootfs-image-data"), 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(dir, vmstateSnapshotName), []byte("vmstate-snapshot-data"), 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(dir, memorySnapshotName), []byte("memory-snapshot-data"), 0o640))
	manifest, err := json.Marshal(testManifestDocument(t))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), manifest, 0o640))
}

func TestNewRequiresProfileConfig(t *testing.T) {
	profile, err := runtimecatalog.Builtin().Resolve(apiv1alpha2.RuntimeFirecracker)
	require.NoError(t, err)
	require.NotNil(t, profile.Firecracker)

	profile.Firecracker = nil
	_, err = New(profile)
	require.Error(t, err)
}

func TestInitializeValidatesBootConfig(t *testing.T) {
	fixture := newDriverFixture(t)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	broken, err := New(fixture.driver.profile)
	require.NoError(t, err)
	broken.config.BinaryPath = ""
	require.ErrorIs(t, broken.Initialize(context.Background(), ""), ErrInvalidConfig)

	invalid, err := New(fixture.driver.profile)
	require.NoError(t, err)
	invalid.config.BootTimeoutSeconds = 0
	require.ErrorIs(t, invalid.Initialize(context.Background(), ""), ErrInvalidConfig)
}

func TestProbeCapabilitiesFailsClosedWithProfileGate(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.driver.profile.Capabilities.DefaultState = runtimecatalog.CapabilityUnsupported
	fixture.driver.profile.Capabilities.Reason = "FirecrackerDriverUnimplemented"
	report := fixture.driver.ProbeCapabilities(context.Background())
	require.Equal(t, runtimecatalog.CapabilityUnsupported, report.State)
	require.Equal(t, "FirecrackerDriverUnimplemented", report.Reason)
}

func TestProbeCapabilitiesReady(t *testing.T) {
	fixture := newDriverFixture(t)
	report := fixture.driver.ProbeCapabilities(context.Background())
	require.Equal(t, runtimecatalog.CapabilityReady, report.State)
	require.Empty(t, report.Missing)

	fixture.driver.stat = func(path string) (os.FileInfo, error) {
		if path == "/dev/kvm" {
			return nil, os.ErrNotExist
		}
		return fakeFileInfoForTest{}, nil
	}
	report = fixture.driver.ProbeCapabilities(context.Background())
	require.Equal(t, runtimecatalog.CapabilityDegraded, report.State)
	require.Equal(t, "KVMUnavailable", report.Reason)
	require.Contains(t, report.Missing, "/dev/kvm")
}

type fakeFileInfoForTest struct{}

func (fakeFileInfoForTest) Name() string       { return "probe" }
func (fakeFileInfoForTest) Size() int64        { return 0 }
func (fakeFileInfoForTest) Mode() os.FileMode  { return 0 }
func (fakeFileInfoForTest) ModTime() time.Time { return time.Time{} }
func (fakeFileInfoForTest) IsDir() bool        { return false }
func (fakeFileInfoForTest) Sys() any           { return nil }

func TestEnsureSandboxDeliversInfraComponents(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	infraJSON := filepath.Join(t.TempDir(), "infra.json")
	require.NoError(t, os.WriteFile(infraJSON, []byte(`{"version":1}`), 0o400))
	fixture.driver.prepareInfra = func(context.Context, *fastletapi.RuntimeSandboxConfig) (fastletinfra.PreparedInstance, error) {
		return fastletinfra.PreparedInstance{
			ConfigHostPath: infraJSON,
			Mounts: []fastletinfra.Mount{
				{Source: infraJSON, Destination: "/.fast/run/infra.json", Options: []string{"ro"}},
			},
			Services: []infracontract.ServiceEndpoint{
				{Component: "execd", Protocol: "HTTP", Port: 44772},
			},
			Diagnostics: []infracontract.ComponentDiagnostic{{Component: "execd", State: "Starting"}},
		}, nil
	}
	fixture.driver.infraMgr = &fastletinfra.Manager{} // enable the infra path; prepareInfra is faked

	metadata, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	require.Len(t, metadata.InfraServices, 1)
	require.Equal(t, uint32(44772), metadata.InfraServices[0].Port)
	require.Len(t, metadata.InfraDiagnostics, 1)

	joined := strings.Join(fixture.runner.commands, "\n")
	require.Contains(t, joined, "mount -o loop")
	require.Contains(t, joined, "/.fast/run/infra.json")
	require.Contains(t, joined, "umount ")

	// The persisted state carries the services for route publication.
	directory, err := sandboxDir(fixture.stateRoot, "sandbox-1")
	require.NoError(t, err)
	state, err := loadState(directory)
	require.NoError(t, err)
	require.Len(t, state.InfraServices, 1)
}

func TestEnsureSandboxInfraFailureReleasesResources(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	fixture.driver.prepareInfra = func(context.Context, *fastletapi.RuntimeSandboxConfig) (fastletinfra.PreparedInstance, error) {
		return fastletinfra.PreparedInstance{}, errors.New("plan revision mismatch")
	}
	root := t.TempDir()
	store, err := fastletinfra.NewArtifactStore(filepath.Join(root, "pod"), filepath.Join(root, "host"))
	require.NoError(t, err)
	fixture.driver.infraMgr, err = fastletinfra.NewManagerWithConfig(fastletinfra.ManagerConfig{Store: store, Resolver: fakeResolver{}})
	require.NoError(t, err)

	_, err = fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.ErrorIs(t, err, ErrInfraUnavailable)
	require.Empty(t, fixture.launcher.started)
	require.Equal(t, 0, fixture.manager.Snapshot().Bound)

	// A failed Create must not leak the jail / per-sandbox state dirs it
	// prepared before the Infra failure (regression: orphaned jail roots).
	directory, err := sandboxDir(fixture.stateRoot, "sandbox-1")
	require.NoError(t, err)
	require.NoDirExists(t, directory)
}

// fakeResolver is a minimal ArtifactResolver used to construct an Infra
// Manager in tests.
type fakeResolver struct{}

func (fakeResolver) Prepare(context.Context, infracatalog.ArtifactSource, *fastletinfra.ArtifactStore) (fastletinfra.PreparedSource, error) {
	return fastletinfra.PreparedSource{}, nil
}

func TestEnsureSandboxBootsVM(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	metadata, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	require.Equal(t, "sandbox-1", metadata.ContainerID)
	require.Equal(t, 4242, metadata.PID)
	require.Equal(t, string(PhaseRunning), metadata.Phase)
	require.Empty(t, metadata.InfraServices)
	require.Equal(t, "sandbox-1", metadata.Config.Identity.SandboxUID)
	require.Equal(t, "172.30.0.2", metadata.Allocation.Network.IP)
	require.NotEmpty(t, metadata.Allocation.Network.SlotID)

	require.Len(t, fixture.launcher.started, 1)
	require.Equal(t, "nsenter", fixture.launcher.started[0][0])
	require.Contains(t, fixture.launcher.started[0], "--api-sock")
	// Direct mode has no jail and no jailed KVM device to align.
	require.Empty(t, fixture.alignCalls)

	// The guest data plane is applied from the manifest guestNetwork: the
	// bound slot records the baked guest address all slots translate to.
	slot, exists := fixture.manager.Lookup("sandbox-1")
	require.True(t, exists)
	require.Equal(t, "172.30.0.3", slot.GuestIP)
	// Direct mode must also enter the allocated network namespace before executing the actual VMM.
	require.GreaterOrEqual(t, len(fixture.launcher.started[0]), 4)
	require.Equal(t, []string{"nsenter", "--net=" + slot.NetNSPath, "--", "/usr/local/bin/firecracker"}, fixture.launcher.started[0][:4])

	calls := fixture.server.recordedCalls()
	// v1.16 restore: LoadSnapshot is the first (and only pre-boot) API call;
	// machine/drive/network configuration is restored from the vmstate and
	// is rejected by Firecracker before load. The boot source is never set.
	require.Equal(t, []string{"PUT /snapshot/load", "PATCH /vm", "GET /"}, calls)

	directory, err := sandboxDir(fixture.stateRoot, "sandbox-1")
	require.NoError(t, err)
	state, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, PhaseRunning, state.Phase)
	require.Equal(t, metadata.Allocation, state.Allocation, "network allocation must be durable driver state")

	instanceRootfs := filepath.Join(directory, instanceRootfsName)
	content, err := os.ReadFile(instanceRootfs)
	require.NoError(t, err)
	require.Equal(t, "rootfs-image-data", string(content))
}

func TestEnsureSandboxRestoresGoldenSnapshot(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	metadata, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	require.Equal(t, string(PhaseRunning), metadata.Phase)

	// v1.16 restore: LoadSnapshot is the first (and only pre-boot) API call;
	// the kernel boot source is never configured, and the machine/drive/nic
	// configuration comes from the vmstate.
	calls := fixture.server.recordedCalls()
	require.Equal(t, []string{"PUT /snapshot/load", "PATCH /vm", "GET /"}, calls)

	// The snapshot/load payload references the cached golden artifacts, the
	// per-instance NIC tap override, and leaves the VM paused for the
	// explicit PATCH /vm resume.
	loads := fixture.server.recordedSnapshotLoads()
	require.Len(t, loads, 1)
	imageDir := filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(fixture.sandboxSpec.Desired.Image))
	require.Equal(t, filepath.Join(imageDir, vmstateSnapshotName), loads[0].SnapshotPath)
	require.Equal(t, "File", loads[0].MemBackend.BackendType)
	require.Equal(t, filepath.Join(imageDir, memorySnapshotName), loads[0].MemBackend.BackendPath)
	require.False(t, loads[0].ResumeVM)
	require.Len(t, loads[0].NetworkOverrides, 1)
	require.Equal(t, "eth0", loads[0].NetworkOverrides[0].IfaceID)
	require.Equal(t, "fc-tap", loads[0].NetworkOverrides[0].HostDevName)
}

func TestEnsureSandboxNativeDiffTracksExactRestoreBase(t *testing.T) {
	t.Setenv("FAST_SANDBOX_NATIVE_MEMORY_DIFF", "1")
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(t.Context(), ""))

	_, err := fixture.driver.EnsureSandbox(t.Context(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	loads := fixture.server.recordedSnapshotLoads()
	require.Len(t, loads, 1)
	require.True(t, loads[0].TrackDirtyPages)

	dir := filepath.Join(fixture.stateRoot, sandboxStateDir, fixture.sandboxSpec.Identity.SandboxUID)
	state, err := loadState(dir)
	require.NoError(t, err)
	require.True(t, state.TrackDirtyPages)
	base, err := os.Stat(filepath.Join(dir, memoryDiffBaseName))
	require.NoError(t, err)
	loaded, err := os.Stat(loads[0].MemBackend.BackendPath)
	require.NoError(t, err)
	require.True(t, os.SameFile(base, loaded))

	// Reuse the sandbox UID for a new runtime that restores a different image.
	require.NoError(t, fixture.driver.DeleteSandbox(t.Context(), fixture.sandboxSpec.Identity.SandboxUID))
	require.NoFileExists(t, filepath.Join(dir, memoryDiffBaseName))
	require.Eventually(t, func() bool { return fixture.manager.Snapshot().Clean == 1 }, time.Second, time.Millisecond)
	next := fixture.sandboxSpec
	next.Identity.InstanceGeneration++
	next.Identity.RuntimeInstanceID = "replacement"
	next.Desired.Image = "second-golden"
	fixture.prepareCachedImage(t, next.Desired.Image)

	_, err = fixture.driver.EnsureSandbox(t.Context(), ensureInput(&next))
	require.NoError(t, err)
	loads = fixture.server.recordedSnapshotLoads()
	require.Len(t, loads, 2)
	require.True(t, loads[1].TrackDirtyPages)
	replacement, err := os.Stat(filepath.Join(dir, memoryDiffBaseName))
	require.NoError(t, err)
	loaded, err = os.Stat(loads[1].MemBackend.BackendPath)
	require.NoError(t, err)
	require.True(t, os.SameFile(replacement, loaded))
	require.False(t, os.SameFile(replacement, base))
}

func TestEnsureSandboxFallsBackWhenFirecrackerRejectsTrackingField(t *testing.T) {
	t.Setenv("FAST_SANDBOX_NATIVE_MEMORY_DIFF", "1")
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	fixture.server.mu.Lock()
	fixture.server.rejectDirtyTracking = true
	fixture.server.mu.Unlock()
	require.NoError(t, fixture.driver.Initialize(t.Context(), ""))

	_, err := fixture.driver.EnsureSandbox(t.Context(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	loads := fixture.server.recordedSnapshotLoads()
	require.Len(t, loads, 2)
	require.True(t, loads[0].TrackDirtyPages)
	loads[0].TrackDirtyPages = false
	require.Equal(t, loads[0], loads[1])
	dir := filepath.Join(fixture.stateRoot, sandboxStateDir, fixture.sandboxSpec.Identity.SandboxUID)
	state, err := loadState(dir)
	require.NoError(t, err)
	require.False(t, state.TrackDirtyPages)
	require.NoFileExists(t, filepath.Join(dir, memoryDiffBaseName))
}

func TestEnsureSandboxRestoreMachineConfigFromManifest(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	// The fixture manifest records {vcpu: 2, memory: 1Gi}; the fixture spec
	// requests the same so restore succeeds with the manifest machine.
	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)

	// A request memory below the snapshot memory fails restore explicitly.
	require.NoError(t, fixture.driver.DeleteSandbox(context.Background(), fixture.sandboxSpec.Identity.SandboxUID))
	require.Eventually(t, func() bool { return fixture.manager.Snapshot().Clean == 1 }, time.Second, time.Millisecond,
		"network slot replenishment is asynchronous after delete")
	small := fixture.sandboxSpec
	small.Limits.Memory = "256Mi"
	_, err = fixture.driver.EnsureSandbox(context.Background(), ensureInput(&small))
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.Contains(t, err.Error(), "below the template snapshot memory")
}

func TestEnsureSandboxMissingSnapshotFilesReleasesSlot(t *testing.T) {
	fixture := newDriverFixture(t)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	// Only the rootfs exists; the golden snapshot set is incomplete.
	dir := filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(fixture.sandboxSpec.Desired.Image))
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, rootfsImageName), []byte("rootfs-image-data"), 0o640))

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.ErrorIs(t, err, ErrImageNotReady)
	require.Empty(t, fixture.launcher.started)
	require.Equal(t, 0, fixture.manager.Snapshot().Bound)
}

func TestEnsureSandboxIsIdempotent(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	firstInput := ensureInput(&fixture.sandboxSpec)
	firstInput.RequestID = "invocation-1"
	first, err := fixture.driver.EnsureSandbox(context.Background(), firstInput)
	require.NoError(t, err)
	secondInput := ensureInput(&fixture.sandboxSpec)
	secondInput.RequestID = "invocation-2"
	second, err := fixture.driver.EnsureSandbox(context.Background(), secondInput)
	require.NoError(t, err)
	require.Equal(t, first.ContainerID, second.ContainerID)
	require.Len(t, fixture.launcher.started, 1)
}

func TestEnsureSandboxReplacesDifferentRuntimeIdentity(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	first, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)

	replacement := fixture.sandboxSpec
	replacement.Identity.RuntimeInstanceID = "runtime-2"
	replacement.Identity.AssignmentAttempt = 2
	replacement.Identity.RouteGeneration = 2
	second, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&replacement))
	require.NoError(t, err)
	require.Equal(t, replacement.Identity, second.Config.Identity)
	require.Equal(t, first.Allocation.Network.SlotID, second.Allocation.Network.SlotID)
	require.Len(t, fixture.launcher.started, 2)
	require.Equal(t, 1, fixture.manager.Snapshot().Bound)

	directory, err := sandboxDir(fixture.stateRoot, replacement.Identity.SandboxUID)
	require.NoError(t, err)
	persisted, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, replacement.Identity, persisted.Config.Identity)
}

func TestEnsureSandboxValidatesIdentity(t *testing.T) {
	fixture := newDriverFixture(t)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	spec := fixture.sandboxSpec
	spec.Identity.AssignmentAttempt = 0
	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&spec))
	require.ErrorIs(t, err, ErrInvalidConfig)

	_, err = fixture.driver.EnsureSandbox(context.Background(), nil)
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestEnsureSandboxMissingImageReleasesSlot(t *testing.T) {
	fixture := newDriverFixture(t)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.ErrorIs(t, err, ErrImageNotReady)
	require.Empty(t, fixture.launcher.started)
	require.Equal(t, 0, fixture.manager.Snapshot().Bound)
}

func TestEnsureSandboxCleansStaleRecord(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	// Plant a stale record whose process is dead.
	directory, err := ensureSandboxDir(fixture.stateRoot, "sandbox-1")
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{
		Config: fixture.sandboxSpec, Phase: PhaseRunning, PID: 999, APIAddress: filepath.Join(directory, "dead.sock"),
	}))
	fixture.driver.probeProcess = func(pid int) error {
		if pid == 999 {
			return os.ErrNotExist
		}
		return nil
	}

	metadata, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	require.Equal(t, "sandbox-1", metadata.ContainerID)
	require.Len(t, fixture.launcher.started, 1)
	require.Contains(t, fixture.killCalls, 999)
}

func TestInspectSandbox(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)

	metadata, err := fixture.driver.InspectSandbox(context.Background(), "sandbox-1")
	require.NoError(t, err)
	require.Equal(t, string(PhaseRunning), metadata.Phase)

	_, err = fixture.driver.InspectSandbox(context.Background(), "sandbox-missing")
	require.ErrorIs(t, err, ErrSandboxNotFound)
}

func TestDeleteSandboxIsIdempotent(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	require.NoError(t, fixture.driver.DeleteSandbox(context.Background(), "sandbox-1"))
	require.NoError(t, fixture.driver.DeleteSandbox(context.Background(), "sandbox-1"))
	require.NoError(t, fixture.driver.DeleteSandbox(context.Background(), "sandbox-missing"))

	directory, err := sandboxDir(fixture.stateRoot, "sandbox-1")
	require.NoError(t, err)
	_, err = os.Stat(directory)
	require.True(t, os.IsNotExist(err))
}

func TestDeleteSandboxRetriesFailedSlotRelease(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	flaky := &flakyDestroyDriver{failuresRemaining: 1}
	manager := newNetworkManagerWithDriverForTest(t, flaky)
	fixture.driver.SetNetworkManager(manager)

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	require.Equal(t, 1, manager.Snapshot().Bound)

	directory, err := sandboxDir(fixture.stateRoot, "sandbox-1")
	require.NoError(t, err)

	// The slot destroy fails (netns EBUSY): the delete must NOT report
	// success, and the durable state directory must stay so a delete-failed
	// retry can re-release the slot once the dying VMM drains.
	err = fixture.driver.DeleteSandbox(context.Background(), "sandbox-1")
	require.ErrorContains(t, err, "release network slot")
	require.DirExists(t, directory)
	require.Equal(t, 1, flaky.destroyCalls)
	require.Equal(t, 1, manager.Snapshot().Destroying)
	require.Zero(t, manager.Snapshot().Bound)

	// The retry reaches the Destroying leftover and converges.
	require.NoError(t, fixture.driver.DeleteSandbox(context.Background(), "sandbox-1"))
	require.NoDirExists(t, directory)
	require.Equal(t, 2, flaky.destroyCalls)
	// The converged Release spawned a background replenish; the replacement
	// slot is transiently Destroying while it is being prepared.
	manager.Quiesce()
	require.Zero(t, manager.Snapshot().Destroying)
	require.Zero(t, manager.Snapshot().Bound)
}

func TestListManagedSandboxesFiltersNamespace(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	fixture.driver.SetNamespace("tenant-a")
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)

	managed, err := fixture.driver.ListManagedSandboxes(context.Background())
	require.NoError(t, err)
	require.Len(t, managed, 1)
	require.Equal(t, "sandbox-1", managed[0].Config.Identity.SandboxUID)

	fixture.driver.SetNamespace("tenant-b")
	managed, err = fixture.driver.ListManagedSandboxes(context.Background())
	require.NoError(t, err)
	require.Empty(t, managed)
}

func TestRecoverRuntimeResourcesRetainsDeadRunningVMAsTerminalFailure(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.driver.probeProcess = func(int) error { return os.ErrNotExist }
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	directory, err := ensureSandboxDir(fixture.stateRoot, "sandbox-1")
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{
		Config: fixture.sandboxSpec, Phase: PhaseRunning, PID: 777, APIAddress: filepath.Join(directory, "dead.sock"),
	}))

	require.NoError(t, fixture.driver.RecoverRuntimeResources(context.Background(), nil, nil))
	state, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, PhaseFailed, state.Phase)
	require.Equal(t, "runtime exited unexpectedly", state.FailureMessage)
	require.Zero(t, state.PID)
	require.Contains(t, fixture.killCalls, 777)
	require.Equal(t, 0, fixture.manager.Snapshot().Bound)
}

func TestTerminalFailureRecordSurvivesCleanupUntilDeleteAcknowledges(t *testing.T) {
	fixture := newDriverFixture(t)
	owner := fixture.driver.networkOwner(&fixture.sandboxSpec)
	_, err := fixture.manager.Acquire(t.Context(), owner)
	require.NoError(t, err)
	directory, err := ensureSandboxDir(fixture.stateRoot, fixture.sandboxSpec.Identity.SandboxUID)
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{
		Config: fixture.sandboxSpec, Phase: PhaseRunning, PID: 777, APIAddress: filepath.Join(directory, "dead.sock"),
	}))

	require.NoError(t, fixture.driver.RecordTerminalFailure(t.Context(), fixture.sandboxSpec.Identity, "runtime exited"))
	state, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, PhaseFailed, state.Phase)
	require.Equal(t, fixture.sandboxSpec.Identity, state.Config.Identity)
	require.Equal(t, "runtime exited", state.FailureMessage)

	require.NoError(t, fixture.driver.CleanupTerminalFailure(t.Context(), fixture.sandboxSpec.Identity))
	state, err = loadState(directory)
	require.NoError(t, err)
	require.Equal(t, PhaseFailed, state.Phase)
	require.Zero(t, state.PID)
	require.Equal(t, 0, fixture.manager.Snapshot().Bound)
	managed, err := fixture.driver.ListManagedSandboxes(t.Context())
	require.NoError(t, err)
	require.Len(t, managed, 1)
	require.Equal(t, "runtime-failed", managed[0].Phase)

	require.NoError(t, fixture.driver.DeleteSandbox(t.Context(), fixture.sandboxSpec.Identity.SandboxUID))
	require.NoDirExists(t, directory)
}

func TestRecordTerminalFailureCannotFenceReplacementIdentity(t *testing.T) {
	fixture := newDriverFixture(t)
	directory, err := ensureSandboxDir(fixture.stateRoot, fixture.sandboxSpec.Identity.SandboxUID)
	require.NoError(t, err)
	replacement := fixture.sandboxSpec
	replacement.Identity.InstanceGeneration++
	replacement.Identity.AssignmentAttempt++
	replacement.Identity.RuntimeInstanceID = "runtime-g8"
	require.NoError(t, saveState(directory, &SandboxState{Config: replacement, Phase: PhaseRunning, PID: 888}))

	err = fixture.driver.RecordTerminalFailure(t.Context(), fixture.sandboxSpec.Identity, "stale G7 exit")
	require.ErrorContains(t, err, "no longer matches")
	state, loadErr := loadState(directory)
	require.NoError(t, loadErr)
	require.Equal(t, PhaseRunning, state.Phase)
	require.Equal(t, "runtime-g8", state.Config.Identity.RuntimeInstanceID)
}

func TestRecoverInterruptedStartBeforeSocketProbe(t *testing.T) {
	for _, socketAvailable := range []bool{true, false} {
		t.Run(map[bool]string{true: "socket-available", false: "socket-unavailable"}[socketAvailable], func(t *testing.T) {
			fixture := newDriverFixture(t)
			fixture.driver.SetFastletPodUID(fixture.sandboxSpec.Identity.FastletPodUID)
			owner := fixture.driver.networkOwner(&fixture.sandboxSpec)
			_, err := fixture.manager.Acquire(t.Context(), owner)
			require.NoError(t, err)
			directory, err := ensureSandboxDir(fixture.stateRoot, fixture.sandboxSpec.Identity.SandboxUID)
			require.NoError(t, err)
			apiAddress := filepath.Join(directory, "dead.sock")
			if socketAvailable {
				apiAddress = fixture.server.socket
			}
			require.NoError(t, saveState(directory, &SandboxState{
				Config: fixture.sandboxSpec, Phase: PhaseStarting, APIAddress: apiAddress,
			}))

			runtimeCgroups, leaf := interruptedStartCgroup(t, fixture.sandboxSpec.Identity)
			require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte("4321\n"), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 1\n"), 0o600))
			fixture.driver.runtimeCgroups = runtimeCgroups
			clientCalls := 0
			fixture.driver.newClient = func(address string) *Client {
				clientCalls++
				return NewClient(address)
			}
			fixture.driver.killProcess = func(pid int) error {
				if pid == 0 {
					return nil
				}
				require.Equal(t, 1, fixture.manager.Snapshot().Bound, "the network slot must remain bound until the VMM is absent")
				fixture.killCalls = append(fixture.killCalls, pid)
				require.NoError(t, os.Remove(filepath.Join(leaf, "cgroup.procs")))
				require.NoError(t, os.Remove(filepath.Join(leaf, "cgroup.events")))
				return nil
			}

			require.NoError(t, fixture.driver.RecoverRuntimeResources(t.Context(), nil, nil))
			require.Zero(t, clientCalls, "PID-less Starting recovery must run before probing the API socket")
			require.Equal(t, []int{4321}, fixture.killCalls)
			require.Equal(t, 0, fixture.manager.Snapshot().Bound)
			require.NoDirExists(t, directory)
			require.NoDirExists(t, leaf)
			require.NoError(t, fixture.driver.RecoverRuntimeResources(t.Context(), nil, nil), "recovery must be idempotent")
		})
	}
}

func TestRecoverInterruptedStartPreservesUnknownCgroupOwnership(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.driver.SetFastletPodUID(fixture.sandboxSpec.Identity.FastletPodUID)
	_, err := fixture.manager.Acquire(t.Context(), fixture.driver.networkOwner(&fixture.sandboxSpec))
	require.NoError(t, err)
	directory, err := ensureSandboxDir(fixture.stateRoot, fixture.sandboxSpec.Identity.SandboxUID)
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{
		Config: fixture.sandboxSpec, Phase: PhaseStarting, APIAddress: fixture.server.socket,
	}))
	runtimeCgroups, leaf := interruptedStartCgroup(t, fixture.sandboxSpec.Identity)
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 1\n"), 0o600))
	fixture.driver.runtimeCgroups = runtimeCgroups
	clientCalls := 0
	fixture.driver.newClient = func(address string) *Client {
		clientCalls++
		return NewClient(address)
	}

	err = fixture.driver.RecoverRuntimeResources(t.Context(), nil, nil)
	require.ErrorContains(t, err, "read Sandbox cgroup processes")
	require.Zero(t, clientCalls)
	require.Empty(t, fixture.killCalls)
	require.Equal(t, 1, fixture.manager.Snapshot().Bound)
	require.DirExists(t, directory)
}

func TestRecoverRunningOverrideBeforeCreateCommit(t *testing.T) {
	f := newDriverFixture(t)
	f.sandboxSpec.Desired.RootfsBootDigest = "pinned"
	id := f.sandboxSpec.Identity
	dir, err := ensureSandboxDir(f.stateRoot, id.SandboxUID)
	require.NoError(t, err)
	socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			_, _ = w.Write([]byte(`{"state":"Running"}`))
		case "/version":
			_, _ = w.Write([]byte(`{"firecracker_version":"1.17.0"}`))
		case "/machine-config":
			_, _ = w.Write([]byte(`{"vcpu_count":1,"mem_size_mib":384}`))
		default:
			http.NotFound(w, r)
		}
	})
	f.driver.newClient = NewClient
	require.NoError(t, saveState(dir, &SandboxState{Config: f.sandboxSpec, Phase: PhaseStarting, PID: 4321, APIAddress: socket, BootMachine: &artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 384}}))
	require.NoError(t, f.driver.RecoverRuntimeResources(t.Context(), nil, nil))
	f.driver.metadataPublication.Wait()
	state, err := loadState(dir)
	require.NoError(t, err)
	require.Equal(t, PhaseRunning, state.Phase)
	require.Equal(t, 4321, state.PID)
	require.Empty(t, f.killCalls)
}

func TestRootfsOverrideRequiresCgroupBeforeCreate(t *testing.T) {
	f := newDriverFixture(t)
	f.sandboxSpec.Desired.RootfsBootDigest = "pinned"
	_, err := f.driver.EnsureSandbox(t.Context(), ensureInput(&f.sandboxSpec))
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.ErrorContains(t, err, "runtime cgroup manager")
	require.NoDirExists(t, filepath.Join(f.stateRoot, sandboxStateDir, f.sandboxSpec.Identity.SandboxUID))
	require.Zero(t, f.manager.Snapshot().Bound)
	require.Empty(t, f.launcher.started)
}

func TestLegacyPIDLessOverrideRetainsSlot(t *testing.T) {
	f := newDriverFixture(t)
	f.sandboxSpec.Desired.RootfsBootDigest = "pinned"
	id := f.sandboxSpec.Identity
	f.driver.SetFastletPodUID(id.FastletPodUID)
	_, err := f.manager.Acquire(t.Context(), f.driver.networkOwner(&f.sandboxSpec))
	require.NoError(t, err)
	dir, err := ensureSandboxDir(f.stateRoot, id.SandboxUID)
	require.NoError(t, err)
	require.NoError(t, saveState(dir, &SandboxState{Config: f.sandboxSpec, Phase: PhaseStarting}))
	require.NoError(t, f.driver.RecoverRuntimeResources(t.Context(), nil, nil))
	meta, err := f.driver.InspectSandbox(t.Context(), id.SandboxUID)
	require.NoError(t, err)
	require.True(t, meta.BootRecoveryPending)
	require.Contains(t, meta.RuntimeMessage, id.SandboxUID)
	require.Contains(t, meta.RuntimeMessage, id.FastletPodUID)
	require.ErrorContains(t, f.driver.ReconcileSandbox(t.Context(), id), "retain its resources")
	require.ErrorContains(t, f.driver.DeleteSandbox(t.Context(), id.SandboxUID), "retain its resources")
	require.Equal(t, 1, f.manager.Snapshot().Bound)
	require.Empty(t, f.killCalls)
	require.DirExists(t, dir)
}

func TestRecoverQuarantinedRootfsWithoutCgroups(t *testing.T) {
	f := newDriverFixture(t)
	f.sandboxSpec.Desired.RootfsBootDigest = "pinned"
	id := f.sandboxSpec.Identity
	dir, err := ensureSandboxDir(f.stateRoot, id.SandboxUID)
	require.NoError(t, err)
	// An unreachable socket with a live PID does not prove exit.
	require.NoError(t, saveState(dir, &SandboxState{Config: f.sandboxSpec, Phase: PhaseRunning, PID: 4321}))
	f.driver.probeProcess = func(int) error { return nil }
	require.NoError(t, f.driver.RecoverRuntimeResources(t.Context(), nil, nil))
	meta, err := f.driver.InspectSandbox(t.Context(), id.SandboxUID)
	require.NoError(t, err)
	require.True(t, meta.BootRecoveryPending)
	require.Error(t, f.driver.DeleteSandbox(t.Context(), id.SandboxUID))
	require.Empty(t, f.killCalls)

	f.driver.probeProcess = func(int) error { return os.ErrProcessDone }
	require.NoError(t, f.driver.ReconcileSandbox(t.Context(), id))
	meta, err = f.driver.InspectSandbox(t.Context(), id.SandboxUID)
	require.NoError(t, err)
	require.Equal(t, string(PhaseFailed), meta.Phase)
	require.NoError(t, f.driver.DeleteSandbox(t.Context(), id.SandboxUID))
	require.NoDirExists(t, dir)
	require.Empty(t, f.killCalls)
}

func TestRecoverInterruptedRootfsStartWithRecordedPID(t *testing.T) {
	for _, tc := range []struct {
		name, path, response string
		status               int
		phase                VMPhase
		foreignPID           bool
	}{
		{"state-read-failure", "/", "", 503, PhaseStarting, false},
		{"unresponsive-vmm", "/", "", 0, PhaseStarting, false},
		{"unexpected-state", "/", `{"state":"Paused"}`, 200, PhaseStarting, false},
		{"machine-read-failure", "/machine-config", "", 503, PhaseStarting, false},
		{"foreign-pid", "/machine-config", "", 503, PhaseStarting, true},
		{"running-shape-mismatch", "/machine-config", `{"vcpu_count":4,"mem_size_mib":512}`, 200, PhaseRunning, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDriverFixture(t)
			id := f.sandboxSpec.Identity
			f.driver.SetFastletPodUID(id.FastletPodUID)
			_, err := f.manager.Acquire(t.Context(), f.driver.networkOwner(&f.sandboxSpec))
			require.NoError(t, err)
			dir, err := ensureSandboxDir(f.stateRoot, id.SandboxUID)
			require.NoError(t, err)
			f.sandboxSpec.Desired.RootfsBootDigest = "pinned"
			socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case tc.path:
					if tc.status == 0 {
						<-r.Context().Done()
						return
					}
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.response))
				case "/version":
					_, _ = w.Write([]byte(`{"firecracker_version":"1.17.0"}`))
				case "/":
					_, _ = w.Write([]byte(`{"state":"Running"}`))
				default:
					http.NotFound(w, r)
				}
			})
			f.driver.newClient = NewClient
			require.NoError(t, saveState(dir, &SandboxState{Config: f.sandboxSpec, Phase: tc.phase, PID: 4321, APIAddress: socket, BootMachine: &artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 384}}))
			cg, leaf := interruptedStartCgroup(t, id)
			f.driver.runtimeCgroups = cg
			f.driver.probeProcess = func(int) error { return nil }
			procs := "4321\n"
			if tc.foreignPID {
				procs = "9999\n"
			}
			require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte(procs), 0600))
			require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 1\n"), 0600))
			var killed []int
			f.driver.killProcess = func(pid int) error {
				require.Equal(t, 1, f.manager.Snapshot().Bound)
				killed = append(killed, pid)
				require.NoError(t, os.Remove(filepath.Join(leaf, "cgroup.procs")))
				return os.Remove(filepath.Join(leaf, "cgroup.events"))
			}
			// A later runtime in the same inventory must also finish recovery.
			later := f.sandboxSpec
			later.Identity.SandboxUID = "sandbox-2"
			nextDir, err := ensureSandboxDir(f.stateRoot, later.Identity.SandboxUID)
			require.NoError(t, err)
			require.NoError(t, saveState(nextDir, &SandboxState{Config: later, Phase: PhaseStarting}))
			require.NoError(t, f.driver.RecoverRuntimeResources(t.Context(), nil, nil))
			require.NoDirExists(t, nextDir)
			if tc.foreignPID || tc.phase == PhaseRunning {
				require.Empty(t, killed)
				require.Equal(t, 1, f.manager.Snapshot().Bound)
				metadata, err := f.driver.InspectSandbox(t.Context(), id.SandboxUID)
				require.NoError(t, err)
				require.True(t, metadata.RecoveryRequired)
				_, err = f.driver.GetAccessDescriptor(id.SandboxUID)
				require.ErrorContains(t, err, "boot recovery pending")
				if tc.foreignPID {
					require.Error(t, f.driver.DeleteSandbox(t.Context(), id.SandboxUID))
					require.Error(t, f.driver.ReconcileSandbox(t.Context(), id))
					require.Empty(t, killed)
					require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte("4321\n"), 0600))
				} else {
					require.NoError(t, os.Remove(filepath.Join(leaf, "cgroup.procs")))
					require.NoError(t, os.Remove(filepath.Join(leaf, "cgroup.events")))
					require.NoError(t, os.Remove(leaf))
				}
				require.NoError(t, f.driver.ReconcileSandbox(t.Context(), id))
				if tc.foreignPID {
					require.Equal(t, []int{4321}, killed)
				}
				state, err := loadState(dir)
				require.NoError(t, err)
				require.Equal(t, PhaseFailed, state.Phase)
				require.Empty(t, state.BootRecoveryError)
				return
			}
			require.Equal(t, []int{4321}, killed)
			require.Zero(t, f.manager.Snapshot().Bound)
			require.NoDirExists(t, leaf)
			state, err := loadState(dir)
			require.NoError(t, err)
			require.Equal(t, PhaseFailed, state.Phase)
			require.Zero(t, state.PID)
			require.NoError(t, f.driver.RecoverRuntimeResources(t.Context(), nil, nil))
		})
	}
}

func TestRecoverInterruptedStartCleansMissingCgroup(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.driver.SetFastletPodUID(fixture.sandboxSpec.Identity.FastletPodUID)
	_, err := fixture.manager.Acquire(t.Context(), fixture.driver.networkOwner(&fixture.sandboxSpec))
	require.NoError(t, err)
	directory, err := ensureSandboxDir(fixture.stateRoot, fixture.sandboxSpec.Identity.SandboxUID)
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{
		Config: fixture.sandboxSpec, Phase: PhaseStarting, APIAddress: fixture.server.socket,
	}))
	runtimeCgroups, leaf := interruptedStartCgroup(t, fixture.sandboxSpec.Identity)
	require.NoError(t, os.Remove(leaf))
	fixture.driver.runtimeCgroups = runtimeCgroups
	clientCalls := 0
	fixture.driver.newClient = func(address string) *Client {
		clientCalls++
		return NewClient(address)
	}

	require.NoError(t, fixture.driver.RecoverRuntimeResources(t.Context(), nil, nil))
	require.Zero(t, clientCalls)
	require.Empty(t, fixture.killCalls)
	require.Equal(t, 0, fixture.manager.Snapshot().Bound)
	require.NoDirExists(t, directory)
}

func interruptedStartCgroup(t *testing.T, identity fastletapi.SandboxIdentity) (*podcgroup.RuntimeManager, string) {
	t.Helper()
	root := t.TempDir()
	podRelative := filepath.Join("kubepods", "burstable", "pod"+identity.FastletPodUID)
	podPath := filepath.Join(root, podRelative)
	require.NoError(t, os.MkdirAll(podPath, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("cpu memory pids"), 0o600))
	manager, err := podcgroup.NewRuntimeManager(root, identity.FastletPodUID, podcgroup.RuntimeBudget{
		CPU: resource.MustParse("1"), Memory: resource.MustParse("512Mi"),
	})
	require.NoError(t, err)
	layout := podcgroup.Layout{PodPath: "/" + filepath.ToSlash(podRelative)}
	cgroupPath, err := layout.SandboxPath(identity.SandboxUID)
	require.NoError(t, err)
	leaf := filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(cgroupPath, "/")))
	require.NoError(t, os.MkdirAll(leaf, 0o750))
	return manager, leaf
}

func TestRecoverRuntimeResourcesRetiresStrictOwnerBeforeCleanup(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.sandboxSpec.ActionsAPIVersion = actionapi.APIVersionV2
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	managed, err := fixture.driver.ListManagedSandboxes(context.Background())
	require.NoError(t, err)
	require.Len(t, managed, 1)
	identity := managed[0].Config.Identity
	directory, err := sandboxDir(fixture.stateRoot, identity.SandboxUID)
	require.NoError(t, err)
	fixture.driver.probeProcess = func(int) error { return os.ErrNotExist }

	// A standalone strict recovery without the Fastlet's retirement gate must
	// fail before release, process cleanup, or durable-state deletion.
	require.ErrorContains(t, fixture.driver.RecoverRuntimeResources(context.Background(), managed, nil), "requires owner retirement")
	require.DirExists(t, directory)
	require.Equal(t, 1, fixture.manager.Snapshot().Bound)
	require.Empty(t, fixture.killCalls)

	unknown := errors.New("owner read-back unavailable")
	var retirementCalls int
	retireOwner := func(_ context.Context, metadata *SandboxMetadata) error {
		retirementCalls++
		require.Equal(t, identity, metadata.Config.Identity, "the gate receives the complete persisted owner")
		require.Equal(t, actionapi.APIVersionV2, metadata.Config.ActionsAPIVersion)
		return unknown
	}
	require.ErrorIs(t, fixture.driver.RecoverRuntimeResources(context.Background(), managed, retireOwner), unknown)
	require.Equal(t, 1, retirementCalls)
	require.DirExists(t, directory)
	require.Equal(t, 1, fixture.manager.Snapshot().Bound)
	require.Empty(t, fixture.killCalls)

	retireOwner = func(_ context.Context, metadata *SandboxMetadata) error {
		require.Equal(t, identity, metadata.Config.Identity)
		require.Equal(t, actionapi.APIVersionV2, metadata.Config.ActionsAPIVersion)
		return nil
	}
	require.NoError(t, fixture.driver.RecoverRuntimeResources(context.Background(), managed, retireOwner))
	state, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, PhaseFailed, state.Phase)
	require.Equal(t, 0, fixture.manager.Snapshot().Bound)
}

func TestRecoveryRetriesDeadVMLeafRemoval(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.driver.probeProcess = func(int) error { return os.ErrNotExist }
	identity := fixture.sandboxSpec.Identity
	directory, err := ensureSandboxDir(fixture.stateRoot, identity.SandboxUID)
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{
		Config: fixture.sandboxSpec, Phase: PhaseRunning, PID: 777, APIAddress: filepath.Join(directory, "dead.sock"),
	}))

	root := t.TempDir()
	layout := podcgroup.Layout{PodPath: "/kubepods/pod" + identity.FastletPodUID}
	path, err := layout.SandboxPath(identity.SandboxUID)
	require.NoError(t, err)
	leaf := filepath.Join(root, path)
	require.NoError(t, os.MkdirAll(leaf, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("cpu memory pids"), 0o600))
	manager, err := podcgroup.NewRuntimeManager(root, identity.FastletPodUID, podcgroup.RuntimeBudget{
		CPU: resource.MustParse("1"), Memory: resource.MustParse("512Mi"),
	})
	require.NoError(t, err)
	fixture.driver.runtimeCgroups = manager

	// On a regular filesystem this file both reports an empty cgroup and prevents rmdir.
	events := filepath.Join(leaf, "cgroup.events")
	require.NoError(t, os.WriteFile(events, []byte("populated 0\n"), 0o600))
	require.ErrorContains(t, fixture.driver.RecoverRuntimeResources(t.Context(), nil, nil), "remove Sandbox runtime cgroup")
	_, err = loadState(directory)
	require.NoError(t, err)

	require.NoError(t, os.Remove(events))
	require.NoError(t, fixture.driver.RecoverRuntimeResources(t.Context(), nil, nil))
	require.NoDirExists(t, leaf)
	state, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, PhaseFailed, state.Phase)
}

func TestRecoverRuntimeResourcesKeepsAliveVM(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)

	require.NoError(t, fixture.driver.RecoverRuntimeResources(context.Background(), nil, nil))
	managed, err := fixture.driver.ListManagedSandboxes(context.Background())
	require.NoError(t, err)
	require.Len(t, managed, 1)
	require.Equal(t, "172.30.0.2", managed[0].Allocation.Network.IP)
	require.NotEmpty(t, managed[0].Allocation.Network.SlotID)
}

func TestRecoveryRetriesLiveVMWithUnavailableAPI(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.sandboxSpec.CPURequest = "1"
	fixture.sandboxSpec.Limits.PIDs = 64
	_, err := fixture.manager.Acquire(t.Context(), fixture.driver.networkOwner(&fixture.sandboxSpec))
	require.NoError(t, err)
	directory, err := ensureSandboxDir(fixture.stateRoot, fixture.sandboxSpec.Identity.SandboxUID)
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{
		Config: fixture.sandboxSpec, Phase: PhaseRunning, PID: 777, APIAddress: fixture.server.socket,
	}))
	runtimeCgroups, leaf := interruptedStartCgroup(t, fixture.sandboxSpec.Identity)
	for _, path := range []string{filepath.Dir(leaf), filepath.Dir(filepath.Dir(leaf))} {
		require.NoError(t, os.WriteFile(filepath.Join(path, "cgroup.controllers"), []byte("cpu memory pids"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(path, "cgroup.subtree_control"), nil, 0o600))
	}
	require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(leaf), "memory.swap.max"), nil, 0o600))
	require.NoError(t, runtimeCgroups.Prepare())
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte("777\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 1\n"), 0o600))
	fixture.driver.runtimeCgroups = runtimeCgroups
	fixture.server.mu.Lock()
	fixture.server.failVersion = true
	fixture.server.mu.Unlock()

	for range 2 {
		err := fixture.driver.RecoverRuntimeResources(t.Context(), nil, nil)
		require.ErrorContains(t, err, "still contains processes")
		require.ErrorContains(t, err, "sandbox "+fixture.sandboxSpec.Identity.SandboxUID)
		require.ErrorContains(t, err, "PID 777")
		require.ErrorContains(t, err, "Fastlet Pod "+fixture.sandboxSpec.Identity.FastletPodUID)
		require.ErrorContains(t, err, "phase Running")
		state, loadErr := loadState(directory)
		require.NoError(t, loadErr)
		require.Equal(t, PhaseRunning, state.Phase, "temporary API errors must not become a durable terminal failure")
		require.Empty(t, state.FailureMessage)
		require.Equal(t, 777, state.PID)
		require.Equal(t, 1, fixture.manager.Snapshot().Bound)
		require.Empty(t, fixture.killCalls)
	}
	fixture.server.mu.Lock()
	fixture.server.failVersion = false
	fixture.server.mu.Unlock()
	// A healthy API is still insufficient when the expected PID is not in
	// this Sandbox's cgroup; report the blocked identity without killing it.
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte("888\n"), 0o600))
	err = fixture.driver.RecoverRuntimeResources(t.Context(), nil, nil)
	require.ErrorContains(t, err, "adopt Firecracker sandbox "+fixture.sandboxSpec.Identity.SandboxUID)
	require.ErrorContains(t, err, "expected Firecracker PID 777")
	require.ErrorContains(t, err, "Fastlet Pod "+fixture.sandboxSpec.Identity.FastletPodUID)
	require.ErrorContains(t, err, "phase Running")
	require.Equal(t, 1, fixture.manager.Snapshot().Bound)
	require.Empty(t, fixture.killCalls)
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte("777\n"), 0o600))
	require.NoError(t, fixture.driver.RecoverRuntimeResources(t.Context(), nil, nil))
	state, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, PhaseRunning, state.Phase)
	require.Equal(t, 1, fixture.manager.Snapshot().Bound)
	require.Empty(t, fixture.killCalls)
}

func TestStrictRecoveryRetriesFailedSlotRelease(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.sandboxSpec.ActionsAPIVersion = actionapi.APIVersionV2
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
	flaky := &flakyDestroyDriver{failuresRemaining: 1}
	manager := newNetworkManagerWithDriverForTest(t, flaky)
	fixture.driver.SetNetworkManager(manager)
	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	retire := func(context.Context, *SandboxMetadata) error { return nil }
	// A healthy strict VM must not be retired during recovery.
	require.NoError(t, fixture.driver.RecoverRuntimeResources(context.Background(), nil,
		func(context.Context, *SandboxMetadata) error { t.Error("retired a healthy VM"); return nil }))
	fixture.driver.probeProcess = func(int) error { return os.ErrNotExist }
	directory, err := sandboxDir(fixture.stateRoot, fixture.sandboxSpec.Identity.SandboxUID)
	require.NoError(t, err)
	require.ErrorContains(t, fixture.driver.RecoverRuntimeResources(context.Background(), nil, retire), "release retired Sandbox network slot")
	require.DirExists(t, directory)
	require.Equal(t, 1, manager.Snapshot().Destroying)
	require.Empty(t, fixture.killCalls)
	require.NoError(t, fixture.driver.RecoverRuntimeResources(context.Background(), nil, retire))
	state, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, PhaseFailed, state.Phase)
	require.Equal(t, 2, flaky.destroyCalls)
	manager.Quiesce()
	require.Zero(t, manager.Snapshot().Destroying)
}

func TestGetAccessDescriptor(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)

	access, err := fixture.driver.GetAccessDescriptor("sandbox-1")
	require.NoError(t, err)
	require.Equal(t, "172.30.0.2", access.Address)
	require.NoError(t, access.Validate())

	_, err = fixture.driver.GetAccessDescriptor("sandbox-missing")
	require.ErrorIs(t, err, ErrSandboxNotFound)
}

func TestRuntimeResourceAvailable(t *testing.T) {
	fixture := newDriverFixture(t)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
	// A prepared clean slot admits.
	require.True(t, fixture.driver.RuntimeResourceAvailable())

	// No manager: the gate fails closed.
	fixture.driver.mu.Lock()
	fixture.driver.networkManager = nil
	fixture.driver.mu.Unlock()
	require.False(t, fixture.driver.RuntimeResourceAvailable())
}

func TestCloseKillsManagedProcesses(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)

	fixture.driver.mu.Lock()
	process := fixture.driver.processes["sandbox-1"]
	fixture.driver.mu.Unlock()
	require.NotNil(t, process)

	require.NoError(t, fixture.driver.Close())
	fixture.driver.mu.Lock()
	require.Empty(t, fixture.driver.processes)
	fixture.driver.mu.Unlock()
	require.True(t, process.(*fakeProcess).killed)
}

func TestResolveMachineConfig(t *testing.T) {
	config := firecrackerConfigForTest(t, t.TempDir())

	request, err := resolveMachineConfig(fastletapi.SandboxRuntimeLimits{}, config)
	require.NoError(t, err)
	require.Equal(t, int(config.DefaultVCPUs), request.VCPUs)
	require.Equal(t, 512, request.MemSizeMiB)

	request, err = resolveMachineConfig(fastletapi.SandboxRuntimeLimits{CPU: "500m", Memory: "1Gi"}, config)
	require.NoError(t, err)
	require.Equal(t, 1, request.VCPUs)
	require.Equal(t, 1024, request.MemSizeMiB)

	request, err = resolveMachineConfig(fastletapi.SandboxRuntimeLimits{CPU: "2.5", Memory: "256Mi"}, config)
	require.NoError(t, err)
	require.Equal(t, 3, request.VCPUs)
	require.Equal(t, 256, request.MemSizeMiB)

	_, err = resolveMachineConfig(fastletapi.SandboxRuntimeLimits{CPU: "not-a-quantity"}, config)
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestValidateRestoreMachineConfigUsesManifest(t *testing.T) {
	stateRoot := t.TempDir()
	image := "example.com/app:v1"
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(image))
	require.NoError(t, os.MkdirAll(dir, 0o750))
	document := testManifestDocument(t)
	document["machine"].(map[string]any)["memoryMiB"] = 512
	manifest, err := json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), manifest, 0o640))
	config := firecrackerConfigForTest(t, stateRoot)

	// The manifest machine tuple is authoritative: a request profile that
	// differs (more cpu/mem) still validates.
	require.NoError(t, validateRestoreMachineConfig(fastletapi.SandboxRuntimeLimits{CPU: "4", Memory: "1Gi"}, config, stateRoot, image))

	// A request memory below the snapshot memory is rejected.
	err = validateRestoreMachineConfig(fastletapi.SandboxRuntimeLimits{Memory: "256Mi"}, config, stateRoot, image)
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.Contains(t, err.Error(), "below the template snapshot memory")

	// A request CPU limit that cannot contain the immutable snapshot vCPU
	// count is rejected before the VMM starts.
	err = validateRestoreMachineConfig(fastletapi.SandboxRuntimeLimits{CPU: "500m", Memory: "1Gi"}, config, stateRoot, image)
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.Contains(t, err.Error(), "below the template snapshot vCPU count")
}

func TestValidateRestoreMachineConfigFallsBackWithoutManifest(t *testing.T) {
	stateRoot := t.TempDir()
	image := "example.com/app:v1"
	config := firecrackerConfigForTest(t, stateRoot)

	require.NoError(t, validateRestoreMachineConfig(fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"}, config, stateRoot, image))
	require.ErrorIs(t, validateRestoreMachineConfig(fastletapi.SandboxRuntimeLimits{CPU: "not-a-quantity"}, config, stateRoot, image), ErrInvalidConfig)
}

// TestCheckRestoreCompatibility: the driver-side admission reads the cached
// manifest compatibility, admits a legacy manifest with a warning, and
// rejects an incompatible node with ErrIncompatibleArtifact.
func TestCheckRestoreCompatibility(t *testing.T) {
	stateRoot := t.TempDir()
	image := "example.com/app:v1"
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(image))
	require.NoError(t, os.MkdirAll(dir, 0o750))

	// Structured compatibility decodes cleanly.
	document := testManifestDocument(t)
	document["compatibility"] = map[string]any{"cpuArch": artifacts.HostCPUArch(), "vendor": "AuthenticAMD", "cpuFamily": 26, "cpuModel": 17, "cpuTemplate": "none", "firecrackerVersion": "1.16.1"}
	manifest, err := json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), manifest, 0o640))

	payload, err := os.ReadFile(cachedManifestPath(stateRoot, image))
	require.NoError(t, err)
	decoded, err := artifacts.DecodeVMManifest(payload)
	compat := decoded.Compatibility
	require.NoError(t, err)
	require.Equal(t, "none", compat.CPUTemplate)

	// Same identity as the snapshot: admitted.
	local := artifacts.CPUIdentity{Vendor: artifacts.VendorAuthenticAMD, Family: 26, Model: 17}
	require.NoError(t, checkRestoreCompatibility(compat, local, "1.16.1", image))

	// A different identity is rejected before staging.
	err = checkRestoreCompatibility(compat,
		artifacts.CPUIdentity{Vendor: artifacts.VendorGenuineIntel, Family: 6, Model: 85}, "1.16.1", image)
	require.ErrorIs(t, err, ErrIncompatibleArtifact)

	// A pre-structured manifest (string cpuModel) cannot decode into the
	// structured shape and is treated as legacy: admitted with a warning.
	legacy, err := json.Marshal(map[string]any{
		"compatibility": map[string]any{
			"firecrackerVersion": "1.16.1",
			"cpuModel":           "Intel(R) Xeon(R) Platinum 8163 CPU @ 2.50GHz",
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), legacy, 0o640))
	payload, err = os.ReadFile(cachedManifestPath(stateRoot, image))
	require.NoError(t, err)
	_, err = artifacts.DecodeVMManifest(payload)
	require.Error(t, err, "old-shaped metadata is not admitted by the shared decoder")
}

func TestResolveRestoreSnapshotFilesRequiresBothArtifacts(t *testing.T) {
	stateRoot := t.TempDir()
	image := "example.com/app:v1"
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(image))
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, vmstateSnapshotName), []byte("vmstate"), 0o640))

	_, _, err := resolveRestoreSnapshotFiles(stateRoot, image)
	require.ErrorIs(t, err, ErrImageNotReady)

	require.NoError(t, os.WriteFile(filepath.Join(dir, memorySnapshotName), []byte("memory"), 0o640))
	vmstate, memory, err := resolveRestoreSnapshotFiles(stateRoot, image)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(dir, vmstateSnapshotName), vmstate)
	require.Equal(t, filepath.Join(dir, memorySnapshotName), memory)
}

func TestResolveBakedGuestIPFallsBackWithoutManifest(t *testing.T) {
	stateRoot := t.TempDir()
	image := "example.com/app:v1"
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(image))
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, rootfsImageName), []byte("rootfs"), 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(dir, vmstateSnapshotName), []byte("vmstate"), 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(dir, memorySnapshotName), []byte("memory"), 0o640))

	// No manifest: the BakedGuestIP convention (gateway + 2, the baked
	// address of the builder/E2E prep) is the fallback; no MTU is known.
	guestIP, guestMTU, err := resolveBakedGuestIP(stateRoot, image, &fastletnetwork.Slot{Gateway: "172.30.0.1"})
	require.NoError(t, err)
	require.Equal(t, "172.30.0.3", guestIP)
	require.Zero(t, guestMTU)

	// A present manifest must carry the complete static-network contract.
	document := testManifestDocument(t)
	delete(document["guestNetwork"].(map[string]any), "mtu")
	raw, err := json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0640))
	_, _, err = resolveBakedGuestIP(stateRoot, image, &fastletnetwork.Slot{Gateway: "172.30.0.1", PrivateCIDR: "172.30.0.0/24"})
	require.ErrorIs(t, err, ErrInvalidConfig)
	// A manifest with an MTU reports it so callers can validate the slot
	// data plane against the frozen guest value.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), testNetworkManifest(t, `{"guestNetwork":{"ip":"172.30.0.3","mtu":1500}}`), 0o640))
	guestIP, guestMTU, err = resolveBakedGuestIP(stateRoot, image, &fastletnetwork.Slot{Gateway: "172.30.0.1", PrivateCIDR: "172.30.0.0/24"})
	require.NoError(t, err)
	require.Equal(t, "172.30.0.3", guestIP)
	require.Equal(t, 1500, guestMTU)

	// A corrupt manifest fails explicitly instead of silently guessing.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{"), 0o640))
	_, _, err = resolveBakedGuestIP(stateRoot, image, &fastletnetwork.Slot{Gateway: "172.30.0.1"})
	require.Error(t, err)
}

// TestResolveBakedGuestIPRejectsRuntimeMismatch covers the frozen guest
// network (manifest) vs runtime CIDR alignment: the manifest is only
// authoritative when it describes the subnet the slot data plane actually
// implements.
func TestResolveBakedGuestIPRejectsRuntimeMismatch(t *testing.T) {
	stateRoot := t.TempDir()
	image := "example.com/app:v1"
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(image))
	require.NoError(t, os.MkdirAll(dir, 0o750))
	slot := &fastletnetwork.Slot{Gateway: "172.30.0.1", PrivateCIDR: "172.30.0.0/24"}

	writeManifest := func(payload string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), testNetworkManifest(t, payload), 0o640))
	}

	// The aligned case (builder convention) passes.
	writeManifest(`{"guestNetwork":{"ip":"172.30.0.3","gateway":"172.30.0.1","netmask":"255.255.255.0","mtu":1500}}`)
	guestIP, guestMTU, err := resolveBakedGuestIP(stateRoot, image, slot)
	require.NoError(t, err)
	require.Equal(t, "172.30.0.3", guestIP)
	require.Equal(t, 1500, guestMTU)

	// A baked address outside the runtime CIDR.
	writeManifest(`{"guestNetwork":{"ip":"10.5.0.3","gateway":"10.5.0.1","netmask":"255.255.255.0"}}`)
	_, _, err = resolveBakedGuestIP(stateRoot, image, slot)
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.Contains(t, err.Error(), "outside the private CIDR")

	// A baked address inside the CIDR but not the reserved convention
	// address: the IPAM only reserves gateway+2, any other address can be
	// allocated to a sibling slot and shadow the guest.
	writeManifest(`{"guestNetwork":{"ip":"172.30.0.9","gateway":"172.30.0.1"}}`)
	_, _, err = resolveBakedGuestIP(stateRoot, image, slot)
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.Contains(t, err.Error(), "reserved address")

	// A baked gateway differing from the runtime gateway: guest DNS and
	// proxy-ARP termination break.
	writeManifest(`{"guestNetwork":{"ip":"172.30.0.3","gateway":"10.5.0.1"}}`)
	_, _, err = resolveBakedGuestIP(stateRoot, image, slot)
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.Contains(t, err.Error(), "runtime gateway")

	// A baked netmask differing from the runtime prefix length.
	writeManifest(`{"guestNetwork":{"ip":"172.30.0.3","gateway":"172.30.0.1","netmask":"255.255.0.0"}}`)
	_, _, err = resolveBakedGuestIP(stateRoot, image, slot)
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.Contains(t, err.Error(), "netmask")
}

func TestCloseResetsDriver(t *testing.T) {
	fixture := newDriverFixture(t)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
	require.NoError(t, fixture.driver.Close())
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
}

// enableJailer activates the jailer mode on a fixture (the fake launcher
// records the jailer argv; the jail root is prepared on the real StateRoot).
func (f *driverFixture) enableJailer() {
	f.driver.config.JailerPath = "/usr/local/bin/jailer"
}

func TestEnsureSandboxJailerMode(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.enableJailer()
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	metadata, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	require.Equal(t, string(PhaseRunning), metadata.Phase)

	// The jailer launches firecracker inside the slot netns and its chroot.
	require.Len(t, fixture.launcher.started, 1)
	require.Equal(t, "/usr/local/bin/jailer", fixture.launcher.started[0][0])
	started := fixture.launcher.started[0]
	require.Equal(t, "--id", started[argvIndex(started, "--id")])
	require.Equal(t, "--netns", started[argvIndex(started, "--netns")])
	require.Equal(t, "--chroot-base-dir", started[argvIndex(started, "--chroot-base-dir")])
	require.Equal(t, filepath.Join(fixture.stateRoot, jailerChrootBaseDir), started[argvIndex(started, "--chroot-base-dir")+1])
	// The slot netns is the manager's NetNSPath.
	slot, exists := fixture.manager.Lookup("sandbox-1")
	require.True(t, exists)
	require.Equal(t, slot.NetNSPath, started[argvIndex(started, "--netns")+1])
	// The post--- firecracker args use the chroot-relative socket path.
	require.Contains(t, started, jailerChrootAPISock)

	// The jail root holds the instance rootfs copy and the hard-linked
	// snapshot files; the persisted API address points at the jail socket.
	jailRoot := jailerRoot(filepath.Join(fixture.stateRoot, jailerChrootBaseDir), "firecracker", "sandbox-1")
	// The jailed KVM device is aligned with the host device numbers between
	// the jailer launch and the first restore API call.
	require.Equal(t, []string{hostKVMDevicePath + "->" + jailedKVMDevicePath(jailRoot)}, fixture.alignCalls)
	content, err := os.ReadFile(filepath.Join(jailRoot, rootfsImageName))
	require.NoError(t, err)
	require.Equal(t, "rootfs-image-data", string(content))
	for _, name := range []string{vmstateSnapshotName, memorySnapshotName} {
		inJail, statErr := os.Stat(filepath.Join(jailRoot, jailerChrootSnapshotsDir, name))
		require.NoError(t, statErr)
		inCache, statErr := os.Stat(filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(fixture.sandboxSpec.Desired.Image), name))
		require.NoError(t, statErr)
		require.True(t, os.SameFile(inJail, inCache), "%s must be hard-linked into the jail root", name)
	}
	directory, err := sandboxDir(fixture.stateRoot, "sandbox-1")
	require.NoError(t, err)
	state, err := loadState(directory)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(jailRoot, "api.sock"), state.APIAddress)

	// The restore payload addresses the snapshots via the chroot-relative
	// paths and overrides the NIC tap with the in-namespace tap name.
	loads := fixture.server.recordedSnapshotLoads()
	require.Len(t, loads, 1)
	require.Equal(t, "/snapshots/"+vmstateSnapshotName, loads[0].SnapshotPath)
	require.Equal(t, "File", loads[0].MemBackend.BackendType)
	require.Equal(t, "/snapshots/"+memorySnapshotName, loads[0].MemBackend.BackendPath)
	require.Len(t, loads[0].NetworkOverrides, 1)
	require.Equal(t, "eth0", loads[0].NetworkOverrides[0].IfaceID)
	require.Equal(t, slot.GuestTap, loads[0].NetworkOverrides[0].HostDevName)
}

// TestEnsureSandboxJailerKVMAlignFailure fails the jailed KVM device
// alignment: the create fails with the alignment error (not a confusing KVM
// ENODEV inside snapshot/load), the VMM is killed, the slot is released, and
// the partial jail is removed.
func TestEnsureSandboxJailerKVMAlignFailure(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.enableJailer()
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
	fixture.driver.alignJailKVM = func(string, string) error { return errors.New("mknod broke") }

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.ErrorIs(t, err, ErrRuntimeNotInitialized)
	require.Contains(t, err.Error(), "align jailed KVM device")
	require.NotEmpty(t, fixture.launcher.processes)
	require.True(t, fixture.launcher.processes[0].killed, "the half-booted VMM must be killed")
	require.Equal(t, 0, fixture.manager.Snapshot().Bound)
	_, statErr := os.Stat(jailerRoot(filepath.Join(fixture.stateRoot, jailerChrootBaseDir), "firecracker", "sandbox-1"))
	require.True(t, os.IsNotExist(statErr))
}

func TestDeleteSandboxRemovesJailRoot(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.enableJailer()
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
	require.NoError(t, err)
	jailDir := filepath.Dir(jailerRoot(filepath.Join(fixture.stateRoot, jailerChrootBaseDir), "firecracker", "sandbox-1"))
	_, err = os.Stat(jailDir)
	require.NoError(t, err)

	require.NoError(t, fixture.driver.DeleteSandbox(context.Background(), "sandbox-1"))
	_, err = os.Stat(jailDir)
	require.True(t, os.IsNotExist(err))
}

func TestRecoverRuntimeResourcesRemovesJailRoot(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.enableJailer()
	fixture.driver.probeProcess = func(int) error { return os.ErrNotExist }
	require.NoError(t, fixture.driver.Initialize(context.Background(), ""))

	directory, err := ensureSandboxDir(fixture.stateRoot, "sandbox-1")
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{
		Config: fixture.sandboxSpec, Phase: PhaseRunning, PID: 777, APIAddress: filepath.Join(directory, "dead.sock"),
	}))
	jailDir := filepath.Dir(jailerRoot(filepath.Join(fixture.stateRoot, jailerChrootBaseDir), "firecracker", "sandbox-1"))
	require.NoError(t, os.MkdirAll(filepath.Join(jailDir, "root"), 0o750))

	require.NoError(t, fixture.driver.RecoverRuntimeResources(context.Background(), nil, nil))
	_, err = os.Stat(jailDir)
	require.True(t, os.IsNotExist(err))
}

// newTestVMManifest is the VM manifest test caches commit. It takes no
// *testing.T so fake agents can write it as their pull commit point. Its CPU
// identity is the test host's, because boot and restore tests check it
// against this node; metadata-only tests use newMetadataTestVMManifest.
func newTestVMManifest() artifacts.VMManifest {
	doc := artifacts.NewVMManifest(artifacts.VMMachine{VCPUCount: 2, MemoryMiB: 1024, RootfsSizeMiB: 1024, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.img"}, "6.1.177", "/missing/firecracker", artifacts.CPUTemplateNone)
	doc.Compatibility.FirecrackerVersion = "1.16.1"
	doc.GuestNetwork = &artifacts.VMGuestNetwork{Iface: "eth0", MAC: "02:00:00:00:00:01", IP: "172.30.0.3", Gateway: "172.30.0.1", Netmask: "255.255.255.0", MTU: 1500}
	doc.Files = map[string]artifacts.ManifestFile{}
	for _, name := range []string{"rootfs.ext4", "vmstate.snap", "memory.snap"} {
		doc.Files[name] = artifacts.ManifestFile{SHA256: artifacts.SHA256Of([]byte(name)), SizeBytes: 1}
	}
	return doc
}

// newMetadataTestVMManifest is newTestVMManifest with a fixed, valid
// compatibility tuple instead of the test host's CPU identity. Tests that only
// exercise manifest metadata (the commit point, VMM version selection) use it
// so the unmasked manifest validates the same on x86_64, ARM64 and non-Linux
// hosts. It must not reach a restore compatibility check against this node.
func newMetadataTestVMManifest() artifacts.VMManifest {
	doc := newTestVMManifest()
	doc.Compatibility = artifacts.SnapshotCompatibility{
		CPUArch: "x86_64", Vendor: "GenuineIntel", CPUFamily: 6, CPUModel: 106, CPUStepping: 6,
		CPUModelName: "Intel(R) Xeon(R) test fixture", CPUTemplate: artifacts.CPUTemplateNone,
		FirecrackerVersion: "1.16.1", HostKernel: "6.1.0-test",
	}
	return doc
}

func testManifestDocument(t *testing.T) map[string]any {
	t.Helper()
	raw, err := json.Marshal(newTestVMManifest())
	require.NoError(t, err)
	var result map[string]any
	require.NoError(t, json.Unmarshal(raw, &result))
	return result
}

func testNetworkManifest(t *testing.T, raw string) []byte {
	t.Helper()
	document := testManifestDocument(t)
	var fields map[string]map[string]any
	require.NoError(t, json.Unmarshal([]byte(raw), &fields))
	network := map[string]any{"iface": "eth0", "mac": "02:00:00:00:00:01", "gateway": "172.30.0.1", "netmask": "255.255.255.0", "mtu": 1500}
	for key, value := range fields["guestNetwork"] {
		network[key] = value
	}
	document["guestNetwork"] = network
	payload, err := json.Marshal(document)
	require.NoError(t, err)
	return payload
}

func TestRecoveryDoesNotInspectAnotherFastletPodVM(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.driver.SetFastletPodUID("new-pod")
	other := fixture.sandboxSpec
	other.Identity.FastletPodUID = "live-other-pod"
	directory, err := ensureSandboxDir(fixture.stateRoot, other.Identity.SandboxUID)
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{Config: other, Phase: PhaseRunning, PID: 123}))
	fixture.driver.probeProcess = func(int) error { t.Fatal("must not probe another Pod's PID in this PID namespace"); return nil }
	managed, err := fixture.driver.ListManagedSandboxes(context.Background())
	require.NoError(t, err)
	require.Empty(t, managed)
	require.NoError(t, fixture.driver.RecoverRuntimeResources(context.Background(), nil, nil))
	require.FileExists(t, filepath.Join(directory, sandboxMetaName))
}

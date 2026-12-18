package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/firecrackervmm"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
)

func firecrackerConfigForTest(t *testing.T, root string) runtimecatalog.FirecrackerConfig {
	t.Helper()
	profile, err := runtimecatalog.Builtin().Resolve(apiv1alpha2.RuntimeFirecracker)
	require.NoError(t, err)
	profile.Firecracker.StateRoot = root
	return *profile.Firecracker
}

func saveState(directory string, state *SandboxState) error {
	return writeSandboxState(directory, state, true)
}

// fakeNetworkDriver no-ops host netns preparation while assigning the guest
// tap name required by restore network_overrides.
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

// memoryStateStore keeps network slots in memory for unit tests.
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
		clone := *slot
		slots = append(slots, &clone)
	}
	return slots, nil
}

func (s *memoryStateStore) Save(_ context.Context, slot *fastletnetwork.Slot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	clone := *slot
	s.slots[slot.ID] = &clone
	return nil
}

func (s *memoryStateStore) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.slots, id)
	return nil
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

func newTestVMManifest() artifacts.VMManifest {
	doc := artifacts.NewVMManifest(artifacts.VMMachine{VCPUCount: 2, MemoryMiB: 1024, RootfsSizeMiB: 1024, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.img"}, "6.1.177", "/missing/firecracker", artifacts.CPUTemplateNone)
	if doc.Compatibility.Vendor == "" || doc.Compatibility.Vendor == "unknown" || doc.Compatibility.CPUFamily < 1 {
		doc.Compatibility = artifacts.SnapshotCompatibility{
			CPUArch: artifacts.HostCPUArch(), Vendor: "GenuineIntel", CPUFamily: 6, CPUModel: 106, CPUStepping: 6,
			CPUModelName: "Intel(R) Xeon(R) test fixture", CPUTemplate: artifacts.CPUTemplateNone,
			FirecrackerVersion: "1.16.1", HostKernel: "6.1.0-test",
		}
	}
	doc.Compatibility.FirecrackerVersion = "1.16.1"
	doc.GuestNetwork = &artifacts.VMGuestNetwork{Iface: "eth0", MAC: "02:00:00:00:00:01", IP: "172.30.0.3", Gateway: "172.30.0.1", Netmask: "255.255.255.0", MTU: 1500}
	doc.Files = map[string]artifacts.ManifestFile{}
	for _, name := range []string{"rootfs.ext4", "vmstate.snap", "memory.snap"} {
		doc.Files[name] = artifacts.ManifestFile{SHA256: artifacts.SHA256Of([]byte(name)), SizeBytes: 1}
	}
	return doc
}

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

func preparedMetadata(t *testing.T) map[string]any {
	t.Helper()
	document := testManifestDocument(t)
	document["machine"].(map[string]any)["rootfsDrivePath"] = "rootfs.dev"
	delete(document, "files")
	document["oci"] = map[string]string{
		"rootfs":    "r.example/templates/base@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"snapfiles": "r.example/templates/base@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
	}
	return document
}

func managedVMMSelection(vmmDir, version string) *firecrackervmm.Selection {
	return &firecrackervmm.Selection{
		Version:    version,
		BinaryPath: filepath.Join(vmmDir, "versions", version, "firecracker"),
	}
}

// fakeAgentClient is a scriptable AgentClient for backend and artifact tests.
type fakeAgentClient struct {
	mu           sync.Mutex
	pins         []string
	pinReqs      []string
	unpins       []string
	unpinReqs    []string
	releases     []string
	healthErr    error
	hostHealth   agentprotocol.HealthResponse
	nodeCordon   agentprotocol.NodeCordonResponse
	cordonErr    error
	digest       string
	publishes    []string
	publishKinds []string
	publishOut   PublishOutcome
	publishErr   error
}

func (f *fakeAgentClient) PinImage(_ context.Context, requestID, image string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pins = append(f.pins, image)
	f.pinReqs = append(f.pinReqs, requestID)
	if f.digest == "" {
		return "sha256:" + image, nil
	}
	return f.digest, nil
}

func (f *fakeAgentClient) PinCheckpoint(_ context.Context, requestID, reference, _, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pins = append(f.pins, reference)
	f.pinReqs = append(f.pinReqs, requestID)
	if f.digest == "" {
		return "sha256:" + reference, nil
	}
	return f.digest, nil
}

func (f *fakeAgentClient) UnpinImage(_ context.Context, requestID, image string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unpins = append(f.unpins, image)
	f.unpinReqs = append(f.unpinReqs, requestID)
	return nil
}

func (f *fakeAgentClient) PublishImage(_ context.Context, _, kind, key, _ string) (PublishOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.publishes = append(f.publishes, key)
	f.publishKinds = append(f.publishKinds, kind)
	if f.publishErr != nil {
		return PublishOutcome{}, f.publishErr
	}
	return f.publishOut, nil
}

func (f *fakeAgentClient) HostHealth(context.Context) (agentprotocol.HealthResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hostHealth, f.healthErr
}

func (f *fakeAgentClient) NodeCordon(context.Context) (agentprotocol.NodeCordonResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nodeCordon, f.cordonErr
}

func (f *fakeAgentClient) LeaseDevices(context.Context, string, *fastletapi.RuntimeSandboxConfig) (Lease, error) {
	return Lease{}, nil
}

func (f *fakeAgentClient) ReleaseDevices(_ context.Context, _, leaseID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.releases = append(f.releases, leaseID)
	return nil
}

func (f *fakeAgentClient) ListLeases(context.Context) ([]Lease, error) { return nil, nil }
func (f *fakeAgentClient) Compatibility(context.Context) (string, error) {
	return "native-stage-1", nil
}
func (f *fakeAgentClient) Health(context.Context) error { return f.healthErr }

type fakeStateMover struct {
	mu              sync.Mutex
	exportData      map[runtimecontract.StateKind][]byte
	exportErr       error
	exportErrByKind map[runtimecontract.StateKind]error
	exportCalls     []string
	imports         []string
}

type fakeTemplateCapableMover struct {
	*fakeStateMover
	tmu             sync.Mutex
	templateExports []string
	templateImports []string
}

func (f *fakeTemplateCapableMover) ExportTemplateState(_ context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	f.tmu.Lock()
	f.templateExports = append(f.templateExports, sandboxUID+":"+string(kind)+":"+bundlePath)
	f.tmu.Unlock()
	return f.ExportState(context.Background(), sandboxUID, kind, bundlePath)
}

func (f *fakeTemplateCapableMover) ImportTemplateState(_ context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	f.tmu.Lock()
	f.templateImports = append(f.templateImports, sandboxUID+":"+string(kind)+":"+bundlePath)
	f.tmu.Unlock()
	return nil
}

func (f *fakeStateMover) ExportState(_ context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.exportCalls = append(f.exportCalls, sandboxUID+":"+string(kind)+":"+bundlePath)
	if err, ok := f.exportErrByKind[kind]; ok {
		return err
	}
	if f.exportErr != nil {
		return f.exportErr
	}
	if data, ok := f.exportData[kind]; ok {
		return os.WriteFile(bundlePath, data, 0o600)
	}
	return nil
}

func (f *fakeStateMover) ImportState(_ context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.imports = append(f.imports, sandboxUID+":"+string(kind)+":"+bundlePath)
	return nil
}

func (f *fakeStateMover) snapshot() ([]string, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.exportCalls...), append([]string(nil), f.imports...)
}

type ociStateReader struct {
	*fakeTemplateCapableMover
	read func(runtimecontract.StateKind, string)
}

func (m *ociStateReader) ImportState(ctx context.Context, uid string, kind runtimecontract.StateKind, path string) error {
	m.read(kind, path)
	return m.fakeTemplateCapableMover.ImportState(ctx, uid, kind, path)
}

func (m *ociStateReader) ImportTemplateState(ctx context.Context, uid string, kind runtimecontract.StateKind, path string) error {
	m.read(kind, path)
	return m.fakeTemplateCapableMover.ImportTemplateState(ctx, uid, kind, path)
}

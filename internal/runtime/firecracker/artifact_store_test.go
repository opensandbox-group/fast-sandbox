package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/overlaybdtemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

const (
	testOverlayBDFullRef     = "oci://r.example/templates/base:v1"
	testOverlayBDDigestHex   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testOverlayBDDigestRef   = "oci://r.example/templates/base@sha256:" + testOverlayBDDigestHex
	testNativeImageRef = "golden-native:v1"
)

// artifactStoreTestHarness bundles temp roots, fake fsb-vm, fake OverlayBD publisher,
// fake runtime-agent, and deterministic host/VMM hooks for fast table-driven tests.
type artifactStoreTestHarness struct {
	t         *testing.T
	stateRoot string
	overlaybdRoot   string
	podUID    string
	vmmDir    string
	kernel    string

	fsb     *fakeFSBVMBackend
	overlaybdPub  *fakeOverlayBDPublisher
	agent   *artifactStoreTestAgent
	touched []string
	notRdy  []string
	mu      sync.Mutex
}

func newArtifactStoreTestHarness(t *testing.T) *artifactStoreTestHarness {
	t.Helper()
	t.Setenv("FAST_SANDBOX_OVERLAYBD_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OVERLAYBD_PLAIN_HTTP", "false")
	t.Setenv(overlaybdSnapshotRepositoryEnv, "")

	stateRoot := t.TempDir()
	podUID := "pod-1"
	overlaybdRoot := overlaybdRootForPod(stateRoot, podUID)
	vmmDir := filepath.Join(t.TempDir(), "vmm")
	kernel := filepath.Join(t.TempDir(), "vmlinux-6.1")
	require.NoError(t, os.WriteFile(kernel, []byte("fake-kernel-image"), 0o644))

	h := &artifactStoreTestHarness{
		t:         t,
		stateRoot: stateRoot,
		overlaybdRoot:   overlaybdRoot,
		podUID:    podUID,
		vmmDir:    vmmDir,
		kernel:    kernel,
		fsb:       newFakeFSBVMBackend(overlaybdRoot),
		overlaybdPub:    &fakeOverlayBDPublisher{localConsumable: true},
		agent:     newArtifactStoreTestAgent(),
	}
	return h
}

func (h *artifactStoreTestHarness) newStore(mutate ...func(*ArtifactStoreConfig)) *ArtifactStore {
	h.t.Helper()
	creds, err := registryconfig.NewCompiled([]registryconfig.Credential{
		{
			Host:          "r.example",
			Username:      "pool-reader",
			Password:      "pool-secret-val",
			WriteUsername: "pool-writer",
			WritePassword: "write-secret-val",
		},
	})
	require.NoError(h.t, err)

	cfg := ArtifactStoreConfig{
		Config: runtimecatalog.FirecrackerConfig{
			StateRoot:     h.stateRoot,
			VMMDir:        h.vmmDir,
			BinaryPath:    "/usr/local/bin/firecracker",
			DefaultVCPUs:  2,
			DefaultMemory: "1Gi",
		},
		OverlayBDRoot:          h.overlaybdRoot,
		PodUID:           h.podUID,
		RegistryProvider: staticRegistryProvider{compiled: creds},
		AgentClient:      h.agent,
		RunFSBVM:         h.fsb.run,
		OverlayBDPublisher:     h.overlaybdPub,
		HostCPUIdentity: func() artifacts.CPUIdentity {
			return testArtifactCPUIdentity
		},
		SelectVMM: func(_ context.Context, version string) (*firecrackervmm.Selection, error) {
			return managedVMMSelection(h.vmmDir, version), nil
		},
		FixedFirecrackerVersion: func() string { return managedRootfsCaptureVersion },
		ResolveRootfsKernel: func(_ artifacts.VMManifest) (string, error) {
			return h.kernel, nil
		},
		UpperCopyPolicy: &upperCopyPolicy{RequireReflink: false},
		OnTouchImage: func(image string) {
			h.mu.Lock()
			h.touched = append(h.touched, image)
			h.mu.Unlock()
		},
		OnImageNotReady: func(_ context.Context, ref string, _ *fastletapi.RestoreSpec) {
			h.mu.Lock()
			h.notRdy = append(h.notRdy, ref)
			h.mu.Unlock()
		},
		OverlayBDPushRetryInitial: 5 * time.Millisecond,
		OverlayBDPushRetryMax:     20 * time.Millisecond,
		PostPublishPinTTL:   time.Hour,
	}
	for _, fn := range mutate {
		fn(&cfg)
	}
	return NewArtifactStore(cfg)
}

type staticRegistryProvider struct {
	compiled registryconfig.Compiled
}

func (p staticRegistryProvider) Credentials(reference string) (registryconfig.Credential, bool, error) {
	cred, ok := p.compiled.Match(reference)
	return cred, ok, nil
}

func artifactTestIdentity(uid string, gen, attempt int64) fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		SandboxUID:         uid,
		Namespace:          "tenant-a",
		Name:               "sb-" + uid,
		FastletPodUID:      "pod-1",
		InstanceGeneration: gen,
		RuntimeInstanceID:  fmt.Sprintf("%s-g%d-a%d", uid, gen, attempt),
		AssignmentAttempt:  attempt,
		RouteGeneration:    1,
	}
}

func testVMRef(id fastletapi.SandboxIdentity) directvm.VMRef {
	return directvm.VMRef{Identity: id, ContainerID: id.RuntimeInstanceID}
}

var testArtifactCPUIdentity = artifacts.CPUIdentity{
	Vendor:    artifacts.VendorGenuineIntel,
	Family:    6,
	Model:     85,
	Stepping:  7,
	ModelName: "Test Xeon",
}

func testBootManifestDoc(t *testing.T, rootfsOnly bool, checkpointOwner *artifacts.CheckpointOwner) map[string]any {
	t.Helper()
	doc := testManifestDocument(t)
	doc["compatibility"] = map[string]any{
		"cpuArch":            artifacts.HostCPUArch(),
		"vendor":             testArtifactCPUIdentity.Vendor,
		"cpuFamily":          testArtifactCPUIdentity.Family,
		"cpuModel":           testArtifactCPUIdentity.Model,
		"cpuStepping":        testArtifactCPUIdentity.Stepping,
		"cpuModelName":       testArtifactCPUIdentity.ModelName,
		"cpuTemplate":        artifacts.CPUTemplateNone,
		"firecrackerVersion": managedRootfsCaptureVersion,
	}
	doc["kernel"].(map[string]any)["cmdline"] = "root=/dev/vda rw init=/init"
	doc["kernel"].(map[string]any)["sha256"] = strings.Repeat("c", 64)
	if rootfsOnly {
		doc["platform"] = map[string]any{
			"snapshotMode": "rootfsOnly",
			"resourceLimits": map[string]string{
				"cpu":    "2",
				"memory": "1Gi",
			},
		}
		delete(doc, "memorySnapshot")
	} else {
		platform := map[string]any{
			"resourceLimits": map[string]string{
				"cpu":    "2",
				"memory": "1Gi",
			},
		}
		if checkpointOwner != nil {
			platform["checkpoint"] = map[string]string{
				"sandboxUID": checkpointOwner.SandboxUID,
				"namespace":  checkpointOwner.Namespace,
			}
		}
		doc["platform"] = platform
	}
	return doc
}

func seedNativeCacheEntry(
	t *testing.T,
	stateRoot, ref string,
	doc map[string]any,
	rootfsOnly bool,
	writeManifest bool,
) (rootfsPath, manifestDigest string) {
	t.Helper()
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(ref))
	require.NoError(t, os.MkdirAll(dir, 0o750))
	rootfsPath = filepath.Join(dir, rootfsImageName)
	rootfsData := []byte("native-rootfs-content")
	require.NoError(t, os.WriteFile(rootfsPath, rootfsData, 0o640))

	files := map[string]any{
		publishedRootfsName: map[string]any{
			"sha256":    artifacts.SHA256Of(rootfsData),
			"sizeBytes": len(rootfsData),
		},
	}
	if !rootfsOnly {
		vmstateData := []byte("native-vmstate")
		memData := []byte("native-memory")
		require.NoError(t, os.WriteFile(filepath.Join(dir, vmstateSnapshotName), vmstateData, 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(dir, memorySnapshotName), memData, 0o640))
		files[vmstateSnapshotName] = map[string]any{"sha256": artifacts.SHA256Of(vmstateData), "sizeBytes": len(vmstateData)}
		files[memorySnapshotName] = map[string]any{"sha256": artifacts.SHA256Of(memData), "sizeBytes": len(memData)}
	}
	if writeManifest && doc != nil {
		doc["files"] = files
		raw, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, snapshotManifestName), raw, 0o600))
		manifestDigest = artifacts.SHA256Of(raw)
	}
	return rootfsPath, manifestDigest
}

func seedOverlayBDSandboxHome(
	t *testing.T,
	overlaybdRoot, vmmDir, sandboxID, devPath string,
	doc map[string]any,
	rootfsOnly bool,
	extraPlatformFiles map[string][]byte,
) string {
	t.Helper()
	home := filepath.Join(overlaybdRoot, "sandboxes", sandboxID)
	require.NoError(t, os.MkdirAll(filepath.Join(home, "mnt"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(home, "upper"), 0o750))

	if doc != nil {
		doc["machine"].(map[string]any)["rootfsDrivePath"] = rootfsDeviceName
		delete(doc, "files")
		if rootfsOnly {
			doc["oci"] = map[string]any{
				"rootfs": "r.example/templates/base@sha256:" + strings.Repeat("a", 64),
			}
		} else {
			doc["oci"] = map[string]any{
				"rootfs":    "r.example/templates/base@sha256:" + strings.Repeat("a", 64),
				"snapfiles": "r.example/templates/base@sha256:" + strings.Repeat("b", 64),
			}
		}
		rawManifest, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(home, "mnt", snapshotManifestName), rawManifest, 0o600))
		if !rootfsOnly {
			require.NoError(t, os.WriteFile(filepath.Join(home, "mnt", "vmstate.bin"), []byte("oci-vmstate"), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(home, "mnt", "memfile"), []byte("oci-memfile"), 0o600))
		}
		for name, content := range extraPlatformFiles {
			require.NoError(t, os.WriteFile(filepath.Join(home, "mnt", name), content, 0o600))
		}

		// Seed OverlayBD upper files + rootfs.config.v1.json so captureOverlayBDUpper works directly.
		upperData := filepath.Join(home, "upper", "writable_data")
		upperIndex := filepath.Join(home, "upper", "writable_index")
		require.NoError(t, os.WriteFile(upperData, []byte("upper-data-bytes"), 0o600))
		require.NoError(t, os.WriteFile(upperIndex, []byte("upper-index-bytes"), 0o600))
		obdCfg := map[string]any{
			"repoBlobUrl": "https://r.example/v2/templates/base/blobs",
			"lowers": []map[string]any{
				{"digest": "sha256:" + strings.Repeat("1", 64), "size": 4096},
			},
			"upper": map[string]string{
				"data":  upperData,
				"index": upperIndex,
			},
		}
		obdRaw, err := json.Marshal(obdCfg)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(home, "rootfs.config.v1.json"), obdRaw, 0o600))

		stateDoc := map[string]any{
			"format_version":     2,
			"sandbox_id":         sandboxID,
			"phase":              "running",
			"rootfs_ref":         "r.example/templates/base:v1",
			"rootfs_base_layers": 1,
			"rootfs_device": map[string]any{
				"config":   filepath.Join(home, "rootfs.config.v1.json"),
				"dev_id":   42,
				"dev_path": devPath,
			},
		}
		if vmmDir != "" {
			version := managedRootfsCaptureVersion
			if compat, ok := doc["compatibility"].(map[string]any); ok {
				if v, ok := compat["firecrackerVersion"].(string); ok && v != "" {
					version = v
				}
			}
			stateDoc["vmm"] = managedVMMSelection(vmmDir, version)
		}
		if rootfsOnly {
			stateDoc["rootfs_metadata_sha256"] = artifacts.SHA256Of(rawManifest)
		} else {
			envelope := map[string]any{"oci": doc["oci"]}
			if platform, ok := doc["platform"].(map[string]any); ok {
				if owner, hasOwner := platform["checkpoint"]; hasOwner {
					envelope["checkpoint"] = owner
				}
			}
			stateDoc["template_metadata"] = envelope
		}
		stateRaw, err := json.Marshal(stateDoc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), stateRaw, 0o600))
	}
	return home
}

type fakeFSBVMBackend struct {
	mu          sync.Mutex
	overlaybdRoot     string
	calls       [][]string
	onCreate    func(ctx context.Context, sandboxID string, args []string) ([]byte, error)
	onPack      func(bundleDir string, args []string) error
	deleteErr   error
	packErr     error
	cachePinErr error
}

func newFakeFSBVMBackend(overlaybdRoot string) *fakeFSBVMBackend {
	return &fakeFSBVMBackend{overlaybdRoot: overlaybdRoot}
}

func (f *fakeFSBVMBackend) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeFSBVMBackend) subcommands() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.calls))
	for _, args := range f.calls {
		for _, a := range args {
			switch a {
			case "create", "delete", "pack", "cache-checkpoint", "cleanup-pack":
				out = append(out, a)
			}
		}
	}
	return out
}

func (f *fakeFSBVMBackend) run(ctx context.Context, args []string, _ []byte) ([]byte, error) {
	f.mu.Lock()
	f.calls = append(f.calls, append([]string(nil), args...))
	onCreate := f.onCreate
	onPack := f.onPack
	deleteErr := f.deleteErr
	packErr := f.packErr
	cachePinErr := f.cachePinErr
	f.mu.Unlock()

	subcmd := ""
	subIdx := -1
	for i, a := range args {
		switch a {
		case "create", "delete", "pack", "cache-checkpoint", "cleanup-pack":
			subcmd = a
			subIdx = i
		}
		if subcmd != "" {
			break
		}
	}

	switch subcmd {
	case "create":
		inputPath := flagValue(args, "-f")
		raw, err := os.ReadFile(inputPath)
		if err != nil {
			return nil, err
		}
		var doc struct {
			SandboxID string `json:"sandbox_id"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			return nil, err
		}
		if onCreate != nil {
			return onCreate(ctx, doc.SandboxID, args)
		}
		return nil, fmt.Errorf("unexpected fsb-vm create in test")

	case "delete":
		if deleteErr != nil {
			return []byte("delete failed"), deleteErr
		}
		if subIdx+1 < len(args) {
			_ = os.RemoveAll(filepath.Join(f.overlaybdRoot, "sandboxes", args[subIdx+1]))
		}
		return nil, nil

	case "pack":
		if packErr != nil {
			return []byte("pack failed"), packErr
		}
		if onPack != nil {
			if err := onPack(flagValue(args, "--bundle-dir"), args); err != nil {
				return []byte(err.Error()), err
			}
		}
		outDir := flagValue(args, "--build-output-dir")
		outputSpec := flagValue(args, "--output")
		snapName := strings.ReplaceAll(outputSpec, ":", "_")
		artDir := filepath.Join(outDir, snapName)
		if err := os.MkdirAll(filepath.Join(artDir, "manifest"), 0o750); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(filepath.Join(artDir, "blobs", "sha256"), 0o750); err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(artDir, "manifest", "index.json"), []byte(`{"schemaVersion":2}`), 0o600); err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(artDir, "blobs", "sha256", strings.Repeat("f", 64)), []byte("packed-blob"), 0o600); err != nil {
			return nil, err
		}
		return nil, nil

	case "cache-checkpoint":
		if cachePinErr != nil {
			return []byte("cache pin failed"), cachePinErr
		}
		if pinDir := flagValue(args, "--pin-dir"); pinDir != "" {
			if err := os.MkdirAll(pinDir, 0o700); err != nil {
				return nil, err
			}
			if err := os.WriteFile(filepath.Join(pinDir, "pin.blob"), []byte("pinned"), 0o600); err != nil {
				return nil, err
			}
		}
		return nil, nil

	case "cleanup-pack":
		if bundleDir := flagValue(args, "--bundle-dir"); bundleDir != "" {
			_ = os.Remove(filepath.Join(bundleDir, ".pack-resources-active"))
		}
		return nil, nil

	default:
		return nil, fmt.Errorf("unexpected fsb-vm args: %v", args)
	}
}

func flagValue(args []string, flag string) string {
	for i := 0; i < len(args)-1; i++ {
		if args[i] == flag {
			return args[i+1]
		}
	}
	return ""
}

type fakeOverlayBDPublisher struct {
	mu              sync.Mutex
	localConsumable bool
	prepareErr      error
	pushErr         error
	pushFailTimes   int
	prepareCalls    int
	pushCalls       int
	lastManifest    []byte
	lastDestination string
}

func (f *fakeOverlayBDPublisher) PreparePublish(
	_ context.Context,
	_, destination string,
	manifest []byte,
	_ overlaybdtemplate.CredentialFunc,
	_ string,
	_ ...overlaybdtemplate.RepositoryOption,
) (*overlaybdtemplate.PreparedPublish, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prepareCalls++
	f.lastDestination = destination
	f.lastManifest = append([]byte(nil), manifest...)
	if f.prepareErr != nil {
		return nil, f.prepareErr
	}
	sum := artifacts.SHA256Of(manifest)
	repo := destination
	if idx := strings.LastIndex(destination, ":"); idx > strings.LastIndex(destination, "/") {
		repo = destination[:idx]
	}
	ref := overlaybdtemplate.Prefix + repo + "@sha256:" + sum
	return &overlaybdtemplate.PreparedPublish{
		Published: &overlaybdtemplate.PublishedCheckpoint{
			Reference:          ref,
			Metadata:           json.RawMessage(`{"oci":{}}`),
			RequiredLocalBlobs: []string{"sha256:" + strings.Repeat("f", 64)},
		},
		ArtifactDigest:  sum,
		LocalConsumable: f.localConsumable,
	}, nil
}

func (f *fakeOverlayBDPublisher) PushPrepared(
	ctx context.Context,
	_ *overlaybdtemplate.PreparedPublish,
	_ string,
	_ overlaybdtemplate.CredentialFunc,
	_ ...overlaybdtemplate.RepositoryOption,
) error {
	f.mu.Lock()
	f.pushCalls++
	call := f.pushCalls
	failTimes := f.pushFailTimes
	pushErr := f.pushErr
	f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if call <= failTimes {
		return errors.New("transient registry 503")
	}
	return pushErr
}

type artifactStoreTestAgent struct {
	mu           sync.Mutex
	leases       map[string]Lease
	leaseJournal map[string]Lease
	leaseReqs    []string
	leaseCalls   int
	releaseCalls []string
	unpinCalls   []string
	publishCalls []struct {
		kind string
		key  string
		dir  string
	}
	leaseErr   error
	releaseErr error
	publishErr error
	publishOut PublishOutcome
}

func newArtifactStoreTestAgent() *artifactStoreTestAgent {
	return &artifactStoreTestAgent{
		leases:       make(map[string]Lease),
		leaseJournal: make(map[string]Lease),
	}
}

func (a *artifactStoreTestAgent) PinImage(context.Context, string, string) (string, error) {
	return "", nil
}
func (a *artifactStoreTestAgent) PinCheckpoint(context.Context, string, string, string, string) (string, error) {
	return "", nil
}
func (a *artifactStoreTestAgent) UnpinImage(_ context.Context, _, image string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.unpinCalls = append(a.unpinCalls, image)
	return nil
}
func (a *artifactStoreTestAgent) PublishImage(_ context.Context, _, kind, key, dir string) (PublishOutcome, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.publishCalls = append(a.publishCalls, struct {
		kind string
		key  string
		dir  string
	}{kind: kind, key: key, dir: dir})
	if a.publishErr != nil {
		return PublishOutcome{}, a.publishErr
	}
	out := a.publishOut
	if out.ArtifactDigest == "" {
		if raw, err := os.ReadFile(filepath.Join(dir, snapshotManifestName)); err == nil {
			out.ArtifactDigest = artifacts.SHA256Of(raw)
		} else {
			out.ArtifactDigest = strings.Repeat("d", 64)
		}
	}
	if out.ManifestRef == "" {
		out.ManifestRef = "s3://bucket/manifests/" + out.ArtifactDigest
	}
	return out, nil
}
func (a *artifactStoreTestAgent) LeaseDevices(_ context.Context, requestID string, cfg *fastletapi.RuntimeSandboxConfig) (Lease, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.leaseCalls++
	a.leaseReqs = append(a.leaseReqs, requestID)
	if a.leaseErr != nil {
		return Lease{}, a.leaseErr
	}
	// Mirror the real node agent journal: replaying a previously completed
	// requestID returns the recorded lease without re-inserting it into active leases.
	if completed, exists := a.leaseJournal[requestID]; exists {
		return completed, nil
	}
	lease := Lease{
		LeaseID:   fmt.Sprintf("lease-%s-%d", cfg.Identity.SandboxUID, len(a.leaseJournal)+1),
		SandboxID: cfg.Identity.SandboxUID,
		Image:     cfg.Desired.Image,
		PodUID:    cfg.Identity.FastletPodUID,
		Namespace: cfg.Identity.Namespace,
	}
	a.leases[lease.LeaseID] = lease
	a.leaseJournal[requestID] = lease
	return lease, nil
}
func (a *artifactStoreTestAgent) ReleaseDevices(_ context.Context, _, leaseID string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.releaseErr != nil {
		return a.releaseErr
	}
	a.releaseCalls = append(a.releaseCalls, leaseID)
	delete(a.leases, leaseID)
	return nil
}
func (a *artifactStoreTestAgent) ListLeases(context.Context) ([]Lease, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Lease, 0, len(a.leases))
	for _, l := range a.leases {
		out = append(out, l)
	}
	return out, nil
}
func (a *artifactStoreTestAgent) Compatibility(context.Context) (string, error) { return "native", nil }
func (a *artifactStoreTestAgent) Health(context.Context) error                  { return nil }

// ---------------------------------------------------------------------------
// 1. ResolveBoot side-effect-free tests
// ---------------------------------------------------------------------------

func TestArtifactStoreResolveBootSideEffectFree(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	store := h.newStore()

	// Seed valid native Full, RootfsOnly, and Checkpoint cache entries.
	_, nativeFullDigest := seedNativeCacheEntry(t, h.stateRoot, testNativeImageRef, testBootManifestDoc(t, false, nil), false, true)
	nativeRootfsRef := "native-rootfs:v1"
	_, nativeRootfsDigest := seedNativeCacheEntry(t, h.stateRoot, nativeRootfsRef, testBootManifestDoc(t, true, nil), true, true)

	ckptOwner := &artifacts.CheckpointOwner{SandboxUID: "sb-1", Namespace: "tenant-a"}
	ckptDoc := testBootManifestDoc(t, false, ckptOwner)
	// First compute expected checkpoint manifest digest by seeding under a temp key, then re-seed under canonical CheckpointReference.
	ckptRaw, err := json.Marshal(func() map[string]any {
		_, _ = seedNativeCacheEntry(t, t.TempDir(), "tmp", ckptDoc, false, true)
		return ckptDoc
	}())
	require.NoError(t, err)
	ckptDigest := artifacts.SHA256Of(ckptRaw)
	ckptCacheRef := artifacts.CheckpointReference(ckptDigest)
	_, seededCkptDigest := seedNativeCacheEntry(t, h.stateRoot, ckptCacheRef, ckptDoc, false, true)
	require.Equal(t, ckptDigest, seededCkptDigest)

	baseID := artifactTestIdentity("sb-1", 1, 1)

	tests := []struct {
		name           string
		overlaybdEnabled     string
		desired        fastletapi.SandboxDesiredSpec
		wantProvider   string
		wantMode       fastletapi.SnapshotMode
		wantDigest     string
		wantErr        error
		wantErrSubstr  string
		wantNotReadyCb bool
	}{
		{
			name:         "native-full-valid",
			overlaybdEnabled:   "true",
			desired:      fastletapi.SandboxDesiredSpec{Image: testNativeImageRef},
			wantProvider: ArtifactProviderNative,
			wantMode:     fastletapi.SnapshotModeFull,
			wantDigest:   nativeFullDigest,
		},
		{
			name:         "native-rootfs-only-valid",
			overlaybdEnabled:   "true",
			desired:      fastletapi.SandboxDesiredSpec{Image: nativeRootfsRef, RootfsBootDigest: nativeRootfsDigest},
			wantProvider: ArtifactProviderNative,
			wantMode:     fastletapi.SnapshotModeRootfsOnly,
			wantDigest:   nativeRootfsDigest,
		},
		{
			name:       "native-checkpoint-valid",
			overlaybdEnabled: "true",
			desired: fastletapi.SandboxDesiredSpec{
				Image: testNativeImageRef,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    "s3://bucket/checkpoints/ckpt-1/manifest.json",
					ArtifactDigest: ckptDigest,
				},
			},
			wantProvider: ArtifactProviderNative,
			wantMode:     fastletapi.SnapshotModeFull,
			wantDigest:   ckptDigest,
		},
		{
			name:           "native-missing-returns-err-image-not-ready",
			overlaybdEnabled:     "true",
			desired:        fastletapi.SandboxDesiredSpec{Image: "missing-image:v1"},
			wantErr:        ErrImageNotReady,
			wantNotReadyCb: true,
		},
		{
			name:          "native-rootfs-digest-drift-rejected",
			overlaybdEnabled:    "true",
			desired:       fastletapi.SandboxDesiredSpec{Image: nativeRootfsRef, RootfsBootDigest: strings.Repeat("0", 64)},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "digest mismatch",
		},
		{
			name:       "native-checkpoint-digest-drift-rejected",
			overlaybdEnabled: "true",
			desired: fastletapi.SandboxDesiredSpec{
				Image: testNativeImageRef,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    "s3://bucket/checkpoints/ckpt-1/manifest.json",
					ArtifactDigest: strings.Repeat("9", 64),
				},
			},
			wantErr:        ErrImageNotReady,
			wantNotReadyCb: true,
		},
		{
			name:       "native-rootfs-only-cannot-resume-checkpoint",
			overlaybdEnabled: "true",
			desired: fastletapi.SandboxDesiredSpec{
				Image:            nativeRootfsRef,
				RootfsBootDigest: nativeRootfsDigest,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    "s3://bucket/checkpoints/ckpt-1/manifest.json",
					ArtifactDigest: ckptDigest,
				},
			},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "RootfsOnly cannot resume a checkpoint",
		},
		{
			name:         "oci-full-tag-valid",
			overlaybdEnabled:   "true",
			desired:      fastletapi.SandboxDesiredSpec{Image: testOverlayBDFullRef},
			wantProvider: ArtifactProviderOCI,
		},
		{
			name:         "oci-rootfs-only-digest-valid",
			overlaybdEnabled:   "true",
			desired:      fastletapi.SandboxDesiredSpec{Image: testOverlayBDDigestRef, RootfsBootDigest: testOverlayBDDigestHex},
			wantProvider: ArtifactProviderOCI,
			wantMode:     fastletapi.SnapshotModeRootfsOnly,
			wantDigest:   testOverlayBDDigestHex,
		},
		{
			name:       "oci-checkpoint-valid",
			overlaybdEnabled: "true",
			desired: fastletapi.SandboxDesiredSpec{
				Image: testOverlayBDFullRef,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    testOverlayBDDigestRef,
					ArtifactDigest: testOverlayBDDigestHex,
				},
			},
			wantProvider: ArtifactProviderOCI,
			wantMode:     fastletapi.SnapshotModeFull,
			wantDigest:   testOverlayBDDigestHex,
		},
		{
			name:          "oci-disabled-rejected",
			overlaybdEnabled:    "false",
			desired:       fastletapi.SandboxDesiredSpec{Image: testOverlayBDFullRef},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "FAST_SANDBOX_OVERLAYBD_ENABLED=true",
		},
		{
			name:          "oci-invalid-ref-no-tag-rejected",
			overlaybdEnabled:    "true",
			desired:       fastletapi.SandboxDesiredSpec{Image: "oci://r.example/templates/base"},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "tag or digest",
		},
		{
			name:          "oci-rootfs-digest-drift-rejected",
			overlaybdEnabled:    "true",
			desired:       fastletapi.SandboxDesiredSpec{Image: testOverlayBDDigestRef, RootfsBootDigest: strings.Repeat("1", 64)},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "digest mismatch",
		},
		{
			name:       "oci-rootfs-only-and-restore-rejected",
			overlaybdEnabled: "true",
			desired: fastletapi.SandboxDesiredSpec{
				Image:            testOverlayBDDigestRef,
				RootfsBootDigest: testOverlayBDDigestHex,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    testOverlayBDDigestRef,
					ArtifactDigest: testOverlayBDDigestHex,
				},
			},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "RootfsOnly cannot resume a checkpoint",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_OVERLAYBD_ENABLED", tc.overlaybdEnabled)
			h.mu.Lock()
			h.notRdy = nil
			h.mu.Unlock()

			got, err := store.ResolveBoot(context.Background(), fastletapi.RuntimeSandboxConfig{
				Identity: baseID,
				Desired:  tc.desired,
			})
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				if tc.wantErrSubstr != "" {
					require.ErrorContains(t, err, tc.wantErrSubstr)
				}
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.wantProvider, got.Provider)
				assert.Equal(t, tc.wantMode, got.Mode)
				assert.Equal(t, tc.wantDigest, got.Digest)
			}

			h.mu.Lock()
			gotNotReady := len(h.notRdy) > 0
			h.mu.Unlock()
			assert.Equal(t, tc.wantNotReadyCb, gotNotReady)

			// Strictly side-effect-free: no fsb-vm calls, no oci/ or sandboxes/ directories created.
			assert.Zero(t, h.fsb.callCount(), "ResolveBoot must never invoke fsb-vm")
			assert.NoDirExists(t, h.overlaybdRoot, "ResolveBoot must never create overlaybdRoot")
			assert.NoDirExists(t, filepath.Join(h.stateRoot, sandboxStateDir), "ResolveBoot must never create sandbox state dirs")
		})
	}
}

// ---------------------------------------------------------------------------
// 2. PrepareBoot: OverlayBD joint attachment + rollback, Native cache protection
// ---------------------------------------------------------------------------

func TestArtifactStorePrepareBootOverlayBDRollbackOnValidationFailure(t *testing.T) {
	for _, tc := range []struct {
		name          string
		mutateDoc     func(doc map[string]any)
		mutateState   func(home string)
		restore       *fastletapi.RestoreSpec
		wantErrSubstr string
	}{
		{
			name: "missing-manifest",
			mutateState: func(home string) {
				require.NoError(t, os.Remove(filepath.Join(home, "mnt", snapshotManifestName)))
			},
			wantErrSubstr: snapshotManifestName,
		},
		{
			name: "checkpoint-owner-mismatch",
			mutateDoc: func(doc map[string]any) {
				doc["platform"].(map[string]any)["checkpoint"] = map[string]string{
					"sandboxUID": "other-sandbox",
					"namespace":  "tenant-a",
				}
			},
			restore: &fastletapi.RestoreSpec{
				ManifestRef:    testOverlayBDDigestRef,
				ArtifactDigest: testOverlayBDDigestHex,
			},
			wantErrSubstr: "belongs to a different sandbox",
		},
		{
			name: "compatibility-mismatch",
			mutateDoc: func(doc map[string]any) {
				doc["compatibility"] = map[string]any{
					"cpuArch":            artifacts.HostCPUArch(),
					"vendor":             artifacts.VendorAuthenticAMD,
					"cpuFamily":          25,
					"cpuModel":           1,
					"cpuStepping":        1,
					"cpuTemplate":        artifacts.CPUTemplateNone,
					"firecrackerVersion": managedRootfsCaptureVersion,
				}
			},
			wantErrSubstr: "incompatible",
		},
		{
			name: "memory-below-snapshot",
			mutateDoc: func(doc map[string]any) {
				doc["machine"].(map[string]any)["memoryMiB"] = 4096
			},
			wantErrSubstr: "below the template snapshot memory",
		},
		{
			name: "vmm-selection-mismatch",
			mutateState: func(home string) {
				statePath := filepath.Join(home, "state.json")
				raw, err := os.ReadFile(statePath)
				require.NoError(t, err)
				var s map[string]any
				require.NoError(t, json.Unmarshal(raw, &s))
				s["vmm"] = map[string]string{"version": "1.15.0", "binaryPath": "/wrong/fc"}
				updated, err := json.Marshal(s)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(statePath, updated, 0o600))
			},
			wantErrSubstr: "VMM selection disagrees",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newArtifactStoreTestHarness(t)
			store := h.newStore()
			id := artifactTestIdentity("sb-rb", 1, 1)

			h.fsb.onCreate = func(_ context.Context, sandboxID string, _ []string) ([]byte, error) {
				doc := testBootManifestDoc(t, false, nil)
				if tc.mutateDoc != nil {
					tc.mutateDoc(doc)
				}
				home := seedOverlayBDSandboxHome(t, h.overlaybdRoot, h.vmmDir, sandboxID, "/dev/ublkb42", doc, false, nil)
				if tc.mutateState != nil {
					tc.mutateState(home)
				}
				return nil, nil
			}

			cfg := fastletapi.RuntimeSandboxConfig{
				Identity: id,
				Desired:  fastletapi.SandboxDesiredSpec{Image: testOverlayBDFullRef, Restore: tc.restore},
				Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
			}
			source, err := store.ResolveBoot(context.Background(), cfg)
			require.NoError(t, err)

			_, err = store.PrepareBoot(context.Background(), testVMRef(id), source, cfg)
			require.Error(t, err)
			require.ErrorContains(t, err, tc.wantErrSubstr)
			assert.Equal(t, []string{"create", "delete"}, h.fsb.subcommands(), "failed PrepareBoot must roll back via fsb-vm delete")
			assert.NoDirExists(t, filepath.Join(h.overlaybdRoot, "sandboxes", id.SandboxUID))
		})
	}
}

func TestArtifactStorePrepareBootOverlayBDCredentialRedactionAndLocalOnly(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	store := h.newStore()
	id := artifactTestIdentity("sb-localonly", 1, 1)

	h.fsb.onCreate = func(_ context.Context, _ string, args []string) ([]byte, error) {
		assert.Contains(t, args, "--local-manifest-only")
		return []byte("local artifact unavailable: auth failed for pool-reader:pool-secret-val"), errors.New("exit status 1")
	}

	cfg := fastletapi.RuntimeSandboxConfig{
		Identity: id,
		Desired:  fastletapi.SandboxDesiredSpec{Image: testOverlayBDFullRef, LocalOnly: true},
	}
	source, err := store.ResolveBoot(context.Background(), cfg)
	require.NoError(t, err)

	_, err = store.PrepareBoot(context.Background(), testVMRef(id), source, cfg)
	require.ErrorIs(t, err, runtimecontract.ErrLocalArtifactUnavailable)
	assert.NotContains(t, err.Error(), "pool-secret-val", "credentials must be redacted from error output")
}

func TestArtifactStorePrepareBootOverlayBDSuccessAndRootfsOverrides(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rootfsOnly bool
		checkpoint bool
		wantKind   directvm.BootKind
		wantVCPUs  int
		wantMemMiB int64
	}{
		{name: "full-template", wantKind: directvm.BootKindFull, wantVCPUs: 2, wantMemMiB: 1024},
		{name: "checkpoint-resume", checkpoint: true, wantKind: directvm.BootKindCheckpoint, wantVCPUs: 2, wantMemMiB: 1024},
		{name: "rootfs-only-override", rootfsOnly: true, wantKind: directvm.BootKindRootfsOnly, wantVCPUs: 4, wantMemMiB: 2048},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newArtifactStoreTestHarness(t)
			store := h.newStore()
			id := artifactTestIdentity("sb-oci-ok", 1, 1)

			var owner *artifacts.CheckpointOwner
			if tc.checkpoint {
				owner = &artifacts.CheckpointOwner{SandboxUID: id.SandboxUID, Namespace: id.Namespace}
			}
			h.fsb.onCreate = func(_ context.Context, sandboxID string, _ []string) ([]byte, error) {
				doc := testBootManifestDoc(t, tc.rootfsOnly, owner)
				seedOverlayBDSandboxHome(t, h.overlaybdRoot, h.vmmDir, sandboxID, "/dev/ublkb99", doc, tc.rootfsOnly, map[string][]byte{
					vaultBundleName: []byte(`{"vault":"ok"}`),
				})
				return nil, nil
			}

			desired := fastletapi.SandboxDesiredSpec{Image: testOverlayBDFullRef}
			limits := fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"}
			if tc.checkpoint {
				desired.Restore = &fastletapi.RestoreSpec{ManifestRef: testOverlayBDDigestRef, ArtifactDigest: testOverlayBDDigestHex}
			}
			if tc.rootfsOnly {
				desired.Image = testOverlayBDDigestRef
				desired.RootfsBootDigest = testOverlayBDDigestHex
				limits = fastletapi.SandboxRuntimeLimits{CPU: "4", Memory: "2Gi"}
			}
			cfg := fastletapi.RuntimeSandboxConfig{Identity: id, Desired: desired, Limits: limits}
			source, err := store.ResolveBoot(context.Background(), cfg)
			require.NoError(t, err)

			prepared, err := store.PrepareBoot(context.Background(), testVMRef(id), source, cfg)
			require.NoError(t, err)

			require.NotNil(t, prepared.AttachedRootDisk)
			assert.Equal(t, ArtifactProviderOCI, prepared.AttachedRootDisk.Ref.Provider)
			assert.Equal(t, "/dev/ublkb99", prepared.AttachedRootDisk.Path)
			assert.NotNil(t, prepared.AttachedRootDisk.Cutter)
			assert.NotNil(t, prepared.RootfsCutter)
			assert.Empty(t, prepared.RootfsSource.Ref, "OverlayBD joint attachment must not populate separate RootfsSource")

			assert.Equal(t, tc.wantKind, prepared.Boot.Kind)
			assert.Equal(t, tc.wantVCPUs, prepared.Boot.VCPUCount)
			assert.Equal(t, tc.wantMemMiB, prepared.Boot.MemoryMiB)
			assert.Equal(t, &fastletapi.SandboxResourceVector{CPU: limits.CPU, Memory: limits.Memory}, prepared.Boot.ResourceLimits)
			assert.Equal(t, &fastletapi.SandboxResourceVector{CPU: "2", Memory: "1Gi"}, prepared.Source.ResourceLimits)
			assert.Equal(t, rootfsDeviceName, prepared.Boot.RootfsDrivePath)
			require.NotNil(t, prepared.Boot.GuestNetwork)
			assert.Equal(t, "172.30.0.3", prepared.Boot.GuestNetwork.IP)
			assert.Equal(t, managedRootfsCaptureVersion, prepared.Boot.EngineMetadata[EngineMetadataVMMVersion])
			assert.Contains(t, prepared.PlatformState, runtimecontract.StateKindVault)

			if tc.rootfsOnly {
				assert.Nil(t, prepared.StateFiles)
				assert.Equal(t, h.kernel, prepared.Boot.KernelPath)
				assert.NotEmpty(t, prepared.Boot.KernelSHA256)
			} else {
				require.NotNil(t, prepared.StateFiles)
				assert.True(t, strings.HasSuffix(prepared.StateFiles.StatePath, filepath.Join("mnt", "vmstate.bin")))
				assert.True(t, strings.HasSuffix(prepared.StateFiles.MemoryPath, filepath.Join("mnt", "memfile")))
			}
		})
	}
}

func TestArtifactStorePrepareAndReleaseNativeCacheProtection(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	store := h.newStore()
	rootfsPath, _ := seedNativeCacheEntry(t, h.stateRoot, testNativeImageRef, testBootManifestDoc(t, false, nil), false, true)

	id1 := artifactTestIdentity("sb-nat", 1, 1)
	cfg := fastletapi.RuntimeSandboxConfig{
		Identity: id1,
		Desired:  fastletapi.SandboxDesiredSpec{Image: testNativeImageRef},
		Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
	}
	source, err := store.ResolveBoot(context.Background(), cfg)
	require.NoError(t, err)

	prepared, err := store.PrepareBoot(context.Background(), testVMRef(id1), source, cfg)
	require.NoError(t, err)
	assert.Nil(t, prepared.AttachedRootDisk)
	assert.Nil(t, prepared.RootfsCutter)
	assert.Equal(t, rootfsPath, prepared.RootfsSource.Ref)
	assert.Equal(t, directvm.BootKindFull, prepared.Boot.Kind)
	require.NotNil(t, prepared.StateFiles)
	assert.FileExists(t, prepared.StateFiles.StatePath)
	assert.FileExists(t, prepared.StateFiles.MemoryPath)
	assert.Contains(t, h.touched, testNativeImageRef)
	// Default mode matches shipped Driver: avoids LeaseDevices until a NodeJanitor
	// lease-reclamation backend exists, preventing orphaned leases on Pod loss.
	assert.Zero(t, h.agent.leaseCalls)

	// A stale attempt's ReleaseBoot must not drop the live attempt's pin.
	staleID := artifactTestIdentity("sb-nat", 1, 0)
	require.NoError(t, store.ReleaseBoot(context.Background(), testVMRef(staleID)))
	assert.Empty(t, h.agent.unpinCalls)

	// Releasing the exact attempt unpins the image; a second call is idempotent.
	require.NoError(t, store.ReleaseBoot(context.Background(), testVMRef(id1)))
	assert.Equal(t, []string{testNativeImageRef}, h.agent.unpinCalls)

	require.NoError(t, store.ReleaseBoot(context.Background(), testVMRef(id1)))
	assert.Len(t, h.agent.unpinCalls, 1)

	// Opt-in EnableAgentDeviceLeases degrades gracefully when runtime-agent is unreachable.
	leaseStore := h.newStore(func(c *ArtifactStoreConfig) { c.EnableAgentDeviceLeases = true })
	h.agent.leaseErr = fmt.Errorf("%w: dial unix failed", errAgentUnreachable)
	id2 := artifactTestIdentity("sb-nat-2", 1, 1)
	cfg.Identity = id2
	cfg.Limits = fastletapi.SandboxRuntimeLimits{}
	prepared2, err := leaseStore.PrepareBoot(context.Background(), testVMRef(id2), source, cfg)
	require.NoError(t, err)
	assert.Equal(t, rootfsPath, prepared2.RootfsSource.Ref)
	assert.Nil(t, prepared2.Boot.ResourceLimits, "empty admitted limits must not replay parent template quotas")
	assert.Equal(t, &fastletapi.SandboxResourceVector{CPU: "2", Memory: "1Gi"}, prepared2.Source.ResourceLimits)
	assert.Equal(t, 1, h.agent.leaseCalls)
}

func TestArtifactStoreOverlayBDAttemptFenceAfterRestart(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	store1 := h.newStore()

	gen1 := artifactTestIdentity("sb-fenced", 1, 1)
	gen2 := artifactTestIdentity("sb-fenced", 2, 1)
	h.fsb.onCreate = func(_ context.Context, sandboxID string, _ []string) ([]byte, error) {
		seedOverlayBDSandboxHome(t, h.overlaybdRoot, h.vmmDir, sandboxID, "/dev/ublkb71", testBootManifestDoc(t, false, nil), false, nil)
		return nil, nil
	}

	cfg := fastletapi.RuntimeSandboxConfig{
		Identity: gen2,
		Desired:  fastletapi.SandboxDesiredSpec{Image: testOverlayBDFullRef},
		Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
	}
	source, err := store1.ResolveBoot(context.Background(), cfg)
	require.NoError(t, err)
	_, err = store1.PrepareBoot(context.Background(), testVMRef(gen2), source, cfg)
	require.NoError(t, err)

	home := filepath.Join(h.overlaybdRoot, "sandboxes", gen2.SandboxUID)
	fencePath := filepath.Join(h.overlaybdRoot, "attempts", gen2.SandboxUID+".json")
	require.DirExists(t, home)
	require.FileExists(t, fencePath)

	// Simulate same-Pod restart: fresh ArtifactStore has an empty in-memory attachment map.
	store2 := h.newStore()

	// Stale attempt ReleaseBoot must not detach gen2's devices or remove gen2's fence.
	require.NoError(t, store2.ReleaseBoot(context.Background(), testVMRef(gen1)))
	assert.Equal(t, []string{"create"}, h.fsb.subcommands(), "stale attempt must not call fsb-vm delete after restart")
	assert.DirExists(t, home)
	assert.FileExists(t, fencePath)

	// Stale attempt RecoverBoot must fail closed with ErrIdentityMismatch.
	err = store2.RecoverBoot(context.Background(), testVMRef(gen1), source, nil)
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)

	// Exact attempt ReleaseBoot deletes the attachment and cleans the durable fence.
	require.NoError(t, store2.ReleaseBoot(context.Background(), testVMRef(gen2)))
	assert.Equal(t, []string{"create", "delete"}, h.fsb.subcommands())
	assert.NoDirExists(t, home)
	assert.NoFileExists(t, fencePath)

	// Untracked sandbox home without a durable attempt fence fails closed on direct ReleaseBoot.
	unowned := artifactTestIdentity("sb-unowned", 1, 1)
	unownedHome := seedOverlayBDSandboxHome(t, h.overlaybdRoot, h.vmmDir, unowned.SandboxUID, "/dev/ublkb72", testBootManifestDoc(t, false, nil), false, nil)
	err = store2.ReleaseBoot(context.Background(), testVMRef(unowned))
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
	assert.DirExists(t, unownedHome)
}

func TestArtifactStoreNativeAttemptFenceAfterRestartAndFreshLeaseAfterRollback(t *testing.T) {
	t.Run("durable-attempt-fence-blocks-stale-native-release-after-restart", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		seedNativeCacheEntry(t, h.stateRoot, testNativeImageRef, testBootManifestDoc(t, false, nil), false, true)
		withLeases := func(c *ArtifactStoreConfig) { c.EnableAgentDeviceLeases = true }
		store1 := h.newStore(withLeases)

		gen1 := artifactTestIdentity("sb-nat-fenced", 1, 1)
		gen2 := artifactTestIdentity("sb-nat-fenced", 2, 1)
		cfg := fastletapi.RuntimeSandboxConfig{
			Identity: gen2,
			Desired:  fastletapi.SandboxDesiredSpec{Image: testNativeImageRef},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
		}
		source, err := store1.ResolveBoot(context.Background(), cfg)
		require.NoError(t, err)
		_, err = store1.PrepareBoot(context.Background(), testVMRef(gen2), source, cfg)
		require.NoError(t, err)

		fencePath := filepath.Join(h.stateRoot, "native-attempts", h.podUID, gen2.SandboxUID+".json")
		require.FileExists(t, fencePath)
		require.Len(t, h.agent.leases, 1)

		// Simulate same-Pod restart: fresh ArtifactStore has empty in-memory protections.
		store2 := h.newStore(withLeases)

		// Stale gen1 ReleaseBoot must not release gen2's active lease or unpin its image.
		require.NoError(t, store2.ReleaseBoot(context.Background(), testVMRef(gen1)))
		assert.Empty(t, h.agent.releaseCalls)
		assert.Empty(t, h.agent.unpinCalls)
		assert.Len(t, h.agent.leases, 1)
		assert.FileExists(t, fencePath)

		// Stale gen1 RecoverBoot must fail closed.
		err = store2.RecoverBoot(context.Background(), testVMRef(gen1), source, nil)
		require.ErrorIs(t, err, directvm.ErrIdentityMismatch)

		// Exact gen2 ReleaseBoot releases the lease, unpins the image, and removes the fence.
		require.NoError(t, store2.ReleaseBoot(context.Background(), testVMRef(gen2)))
		assert.Len(t, h.agent.releaseCalls, 1)
		assert.Equal(t, []string{testNativeImageRef}, h.agent.unpinCalls)
		assert.Empty(t, h.agent.leases)
		assert.NoFileExists(t, fencePath)

		// Untracked active lease on agent with no durable fence fails closed on direct ReleaseBoot.
		h.agent.leases["lease-stray"] = Lease{
			LeaseID:   "lease-stray",
			SandboxID: "sb-unowned-nat",
			Image:     testNativeImageRef,
			PodUID:    h.podUID,
		}
		err = store2.ReleaseBoot(context.Background(), testVMRef(artifactTestIdentity("sb-unowned-nat", 1, 1)))
		require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
		assert.Contains(t, h.agent.leases, "lease-stray")
	})

	t.Run("retry-after-rollback-uses-fresh-lease-request-id", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		seedNativeCacheEntry(t, h.stateRoot, testNativeImageRef, testBootManifestDoc(t, false, nil), false, true)
		store := h.newStore(func(c *ArtifactStoreConfig) { c.EnableAgentDeviceLeases = true })

		id := artifactTestIdentity("sb-nat-retry", 1, 1)
		cfg := fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: testNativeImageRef},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
		}
		source, err := store.ResolveBoot(context.Background(), cfg)
		require.NoError(t, err)

		// First acquisition succeeds and registers an active lease.
		_, err = store.PrepareBoot(context.Background(), testVMRef(id), source, cfg)
		require.NoError(t, err)
		require.Len(t, h.agent.leases, 1)
		require.Len(t, h.agent.leaseReqs, 1)
		firstReqID := h.agent.leaseReqs[0]

		// Simulate Coordinator.rollbackPreLaunch releasing the lease and ending the lifetime.
		require.NoError(t, store.ReleaseBoot(context.Background(), testVMRef(id)))
		require.Empty(t, h.agent.leases)

		// Retrying the exact same EnsureSandbox attempt must use a fresh LeaseDevices request ID
		// so the agent creates a new active lease instead of replaying the released journal entry.
		_, err = store.PrepareBoot(context.Background(), testVMRef(id), source, cfg)
		require.NoError(t, err)
		require.Len(t, h.agent.leaseReqs, 2)
		secondReqID := h.agent.leaseReqs[1]
		assert.NotEqual(t, firstReqID, secondReqID, "post-rollback retry must not reuse released lease request ID")
		assert.Len(t, h.agent.leases, 1, "post-rollback retry must establish an active lease on the agent")

		// A retry within the same active lifetime (before release) reuses the persisted request ID.
		_, err = store.PrepareBoot(context.Background(), testVMRef(id), source, cfg)
		require.NoError(t, err)
		require.Len(t, h.agent.leaseReqs, 3)
		assert.Equal(t, secondReqID, h.agent.leaseReqs[2])
	})
}

func TestArtifactStoreRefreshesCarriedStateFilesBeforePacking(t *testing.T) {
	t.Run("oci-rootfs-only-template-refreshes-state-files-and-repacks", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()

		snapID := "snap-oci-statefiles"
		staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
		require.NoError(t, os.MkdirAll(staging, 0o700))

		// Seed capture-time manifest with a stale vault digest and no policy entry,
		// plus a stale pre-packed index.json to verify invalidation + repack.
		doc := testBootManifestDoc(t, true, nil)
		delete(doc, "files")
		doc["platform"].(map[string]any)["stateFiles"] = map[string]any{
			vaultBundleName: map[string]any{"sha256": strings.Repeat("0", 64), "sizeBytes": 1},
		}
		raw, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(staging, overlaybdtemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))
		stalePackDir := filepath.Join(staging, "artifacts", "snapshot_"+snapID, "manifest")
		require.NoError(t, os.MkdirAll(stalePackDir, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(stalePackDir, "index.json"), []byte(`{"stale":true}`), 0o600))

		// Export updated vault.json and new policy.json (as DirectVM.exportSnapshotPlatformState does).
		vaultBytes := []byte(`{"vault":"v2-exported"}`)
		policyBytes := []byte(`{"policy":"p1-exported"}`)
		require.NoError(t, os.WriteFile(filepath.Join(staging, vaultBundleName), vaultBytes, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(staging, policyBundleName), policyBytes, 0o600))

		artifact := directvm.BootArtifact{
			SnapshotID: snapID,
			Kind:       fastletapi.SnapshotKindTemplate,
			Mode:       fastletapi.SnapshotModeRootfsOnly,
			StagingDir: staging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOverlayBDFullRef},
			PlatformState: map[runtimecontract.StateKind]string{
				runtimecontract.StateKindVault:  filepath.Join(staging, vaultBundleName),
				runtimecontract.StateKindPolicy: filepath.Join(staging, policyBundleName),
			},
			SizeBytes: 512,
		}

		recorded, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)
		_, err = store.PublishTemplate(context.Background(), "", recorded)
		require.NoError(t, err)

		// Stale packed layout must have been invalidated and repacked via fsb-vm pack.
		assert.Contains(t, h.fsb.subcommands(), "pack")

		decoded, err := artifacts.DecodeVMManifest(h.overlaybdPub.lastManifest)
		require.NoError(t, err)
		require.NotNil(t, decoded.Platform)
		require.Len(t, decoded.Platform.StateFiles, 2)
		assert.Equal(t, artifacts.SHA256Of(vaultBytes), decoded.Platform.StateFiles[vaultBundleName].SHA256)
		assert.Equal(t, int64(len(vaultBytes)), decoded.Platform.StateFiles[vaultBundleName].SizeBytes)
		assert.Equal(t, artifacts.SHA256Of(policyBytes), decoded.Platform.StateFiles[policyBundleName].SHA256)
		assert.Equal(t, int64(len(policyBytes)), decoded.Platform.StateFiles[policyBundleName].SizeBytes)
	})

	t.Run("native-template-refreshes-state-files-and-sha256sums", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()

		snapID := "snap-nat-statefiles"
		staging := filepath.Join(h.stateRoot, snapshotStagingDir, snapID)
		require.NoError(t, os.MkdirAll(staging, 0o700))
		rootfsBytes := []byte("native-rootfs-bytes")
		require.NoError(t, os.WriteFile(filepath.Join(staging, publishedRootfsName), rootfsBytes, 0o640))
		vaultBytes := []byte(`{"vault":"native-exported"}`)
		require.NoError(t, os.WriteFile(filepath.Join(staging, vaultBundleName), vaultBytes, 0o600))

		doc := testBootManifestDoc(t, true, nil)
		doc["files"] = map[string]any{
			publishedRootfsName: map[string]any{"sha256": artifacts.SHA256Of(rootfsBytes), "sizeBytes": len(rootfsBytes)},
		}
		raw, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))

		_, err = store.PublishTemplate(context.Background(), "nat-tpl-state", directvm.BootArtifact{
			SnapshotID: snapID,
			Kind:       fastletapi.SnapshotKindTemplate,
			Mode:       fastletapi.SnapshotModeRootfsOnly,
			StagingDir: staging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:  int64(len(rootfsBytes)),
		})
		require.NoError(t, err)

		cachedRaw, err := os.ReadFile(cachedManifestPath(h.stateRoot, "nat-tpl-state"))
		require.NoError(t, err)
		decoded, err := artifacts.DecodeVMManifest(cachedRaw)
		require.NoError(t, err)
		require.NotNil(t, decoded.Platform)
		require.Contains(t, decoded.Platform.StateFiles, vaultBundleName)
		assert.Equal(t, artifacts.SHA256Of(vaultBytes), decoded.Platform.StateFiles[vaultBundleName].SHA256)
	})
}

func TestArtifactStoreOverlayBDPackOwnerAndCustomStagingCleanup(t *testing.T) {
	t.Run("persists-pack-owner-before-pack-and-cleans-custom-staging-dir", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()

		var sawPackOwner bool
		var recordedOwner fastletapi.SandboxIdentity
		h.fsb.onPack = func(bundleDir string, _ []string) error {
			raw, err := os.ReadFile(filepath.Join(bundleDir, ".pack-owner.json"))
			if err != nil {
				return fmt.Errorf(".pack-owner.json must exist before fsb-vm pack: %w", err)
			}
			if err := json.Unmarshal(raw, &recordedOwner); err != nil {
				return err
			}
			sawPackOwner = true
			return nil
		}

		// Stage under a custom root outside Config.StateRoot to mirror a custom Coordinator.StagingRoot.
		customRoot := t.TempDir()
		snapID := "snap-custom-stage"
		staging := filepath.Join(customRoot, snapID)
		require.NoError(t, os.MkdirAll(staging, 0o700))
		raw, err := json.Marshal(testBootManifestDoc(t, false, nil))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(staging, overlaybdtemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))

		artifact := directvm.BootArtifact{
			SnapshotID: snapID,
			Kind:       fastletapi.SnapshotKindTemplate,
			Mode:       fastletapi.SnapshotModeFull,
			StagingDir: staging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOverlayBDFullRef},
			SizeBytes:  1024,
		}
		recorded, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)
		assert.True(t, sawPackOwner, ".pack-owner.json must be durable before fsb-vm pack runs")
		assert.Equal(t, h.podUID, recordedOwner.FastletPodUID)

		_, err = store.PublishTemplate(context.Background(), "", recorded)
		require.NoError(t, err)
		require.True(t, store.HasRetainedPublishingPin(snapID))
		require.DirExists(t, filepath.Join(staging, ".cache-pins"))

		// DeleteSnapshotStaging must clean the recorded custom staging dir and its .cache-pins.
		require.NoError(t, store.DeleteSnapshotStaging(context.Background(), snapID))
		assert.False(t, store.HasRetainedPublishingPin(snapID))
		assert.NoDirExists(t, staging)
	})

	t.Run("rejects-mismatched-pack-owner-before-packing", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()

		snapID := "snap-wrong-pack-owner"
		staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
		require.NoError(t, os.MkdirAll(staging, 0o700))
		raw, err := json.Marshal(testBootManifestDoc(t, false, nil))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
		require.NoError(t, persistSnapshotOwner(staging, fastletapi.SandboxIdentity{
			SandboxUID:    "sb-other",
			FastletPodUID: "other-pod",
		}))

		_, err = store.RecordPublishing(context.Background(), directvm.BootArtifact{
			SnapshotID: snapID,
			Kind:       fastletapi.SnapshotKindTemplate,
			Mode:       fastletapi.SnapshotModeFull,
			StagingDir: staging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOverlayBDFullRef},
		})
		require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
		assert.Zero(t, h.fsb.callCount(), "fsb-vm pack must not run when .pack-owner.json belongs to another Pod")
	})
}

func TestArtifactStoreOverlayBDRecordPublishingRetryAndOwnerRepack(t *testing.T) {
	t.Run("repeated-record-publishing-releases-previous-budget-without-deadlock", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.MaxPublishingTasks = 2
		})

		snapID := "snap-retry-rec"
		staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
		require.NoError(t, os.MkdirAll(staging, 0o700))
		raw, err := json.Marshal(testBootManifestDoc(t, false, nil))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(staging, overlaybdtemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))

		artifact := directvm.BootArtifact{
			SnapshotID: snapID,
			Kind:       fastletapi.SnapshotKindTemplate,
			Mode:       fastletapi.SnapshotModeFull,
			StagingDir: staging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOverlayBDFullRef},
			SizeBytes:  1024,
		}
		first, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)
		assert.True(t, first.LocalConsumable)

		// Repeating RecordPublishing for the same SnapshotID must not deadlock on publishingMu
		// and must release the replaced budget cleanly.
		second, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)
		assert.True(t, second.LocalConsumable)

		store.overlaybd.publishingMu.Lock()
		tasks := store.overlaybd.publishingTasks
		store.overlaybd.publishingMu.Unlock()
		assert.Equal(t, 1, tasks, "replaced pin budget must be released after unlocking publishingMu")
	})

	t.Run("publish-checkpoint-repacks-snapfiles-when-owner-is-stamped", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()

		snapID := "snap-ownerless-ckpt"
		staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
		require.NoError(t, os.MkdirAll(staging, 0o700))
		raw, err := json.Marshal(testBootManifestDoc(t, false, nil))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(staging, overlaybdtemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))

		// RecordPublishing without SnapshotIdentity packs the ownerless manifest first.
		artifact := directvm.BootArtifact{
			SnapshotID: snapID,
			Kind:       fastletapi.SnapshotKindCheckpoint,
			Mode:       fastletapi.SnapshotModeFull,
			StagingDir: staging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOverlayBDFullRef},
			SizeBytes:  2048,
		}
		recorded, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)

		// PublishCheckpoint stamps platform.checkpoint and must invalidate the stale pack layout
		// so fsb-vm pack rebuilds snapfiles with the owner-bearing manifest.
		owner := artifacts.CheckpointOwner{SandboxUID: "sb-stamped", Namespace: "tenant-a"}
		published, err := store.PublishCheckpoint(context.Background(), owner, recorded)
		require.NoError(t, err)
		assert.NotEqual(t, recorded.ArtifactDigest, published.Digest)

		packCount := 0
		for _, cmd := range h.fsb.subcommands() {
			if cmd == "pack" {
				packCount++
			}
		}
		assert.Equal(t, 2, packCount, "PublishCheckpoint must re-pack snapfiles after stamping checkpoint owner")

		decoded, err := artifacts.DecodeVMManifest(h.overlaybdPub.lastManifest)
		require.NoError(t, err)
		require.NotNil(t, decoded.Platform.Checkpoint)
		assert.Equal(t, owner, *decoded.Platform.Checkpoint)
	})
}

// ---------------------------------------------------------------------------
// 3. RecoverBoot(nil) for lost PrepareBoot result + fail-closed corruption
// ---------------------------------------------------------------------------

func TestArtifactStoreRecoverBootNilPreparedAndFailClosed(t *testing.T) {
	t.Run("oci-recovers-persisted-device-and-releases-idempotently", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()
		id := artifactTestIdentity("sb-lost-prep", 1, 1)
		source := directvm.ArtifactRef{Ref: testOverlayBDFullRef, Digest: testOverlayBDDigestHex, Provider: ArtifactProviderOCI}

		home := seedOverlayBDSandboxHome(t, h.overlaybdRoot, h.vmmDir, id.SandboxUID, "/dev/ublkb77", testBootManifestDoc(t, false, nil), false, nil)
		require.DirExists(t, home)

		require.NoError(t, store.RecoverBoot(context.Background(), testVMRef(id), source, nil))

		// ReleaseBoot invokes fsb-vm delete and removes the home; repeating ReleaseBoot is idempotent.
		require.NoError(t, store.ReleaseBoot(context.Background(), testVMRef(id)))
		assert.Equal(t, []string{"delete"}, h.fsb.subcommands())
		assert.NoDirExists(t, home)

		require.NoError(t, store.ReleaseBoot(context.Background(), testVMRef(id)))
		assert.Equal(t, []string{"delete"}, h.fsb.subcommands(), "second ReleaseBoot must be a no-op")
	})

	t.Run("oci-recovers-add-outcome-unknown-config-only-state", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()
		id := artifactTestIdentity("sb-unknown-add", 1, 1)
		source := directvm.ArtifactRef{Ref: testOverlayBDFullRef, Provider: ArtifactProviderOCI}

		// Mirror fsb-vm persisting rootfs_device.config before Add returned (empty dev_path).
		home := filepath.Join(h.overlaybdRoot, "sandboxes", id.SandboxUID)
		require.NoError(t, os.MkdirAll(home, 0o750))
		raw, err := json.Marshal(map[string]any{
			"format_version": 2,
			"sandbox_id":     id.SandboxUID,
			"phase":          "creating",
			"rootfs_device":  map[string]any{"config": filepath.Join(home, "rootfs.config.v1.json")},
		})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), raw, 0o600))

		require.NoError(t, store.RecoverBoot(context.Background(), testVMRef(id), source, nil))
		require.NoError(t, store.ReleaseBoot(context.Background(), testVMRef(id)))
		assert.Equal(t, []string{"delete"}, h.fsb.subcommands())
		assert.NoDirExists(t, home)
	})

	t.Run("oci-nil-prepared-absent-home-succeeds", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()
		id := artifactTestIdentity("sb-never-attached", 1, 1)
		source := directvm.ArtifactRef{Ref: testOverlayBDFullRef, Provider: ArtifactProviderOCI}
		require.NoError(t, store.RecoverBoot(context.Background(), testVMRef(id), source, nil))
	})

	t.Run("oci-corrupt-or-mismatched-state-fails-closed", func(t *testing.T) {
		cases := []struct {
			name      string
			stateBody string
			omitState bool
		}{
			{name: "corrupt-json", stateBody: "{corrupt"},
			{name: "empty-object", stateBody: "{}"},
			{name: "sandbox-id-mismatch", stateBody: `{"sandbox_id":"other-sb","phase":"creating"}`},
			{name: "missing-state-file", omitState: true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				h := newArtifactStoreTestHarness(t)
				store := h.newStore()
				id := artifactTestIdentity("sb-corrupt", 1, 1)
				home := filepath.Join(h.overlaybdRoot, "sandboxes", id.SandboxUID)
				require.NoError(t, os.MkdirAll(home, 0o750))
				if !tc.omitState {
					require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), []byte(tc.stateBody), 0o600))
				}
				source := directvm.ArtifactRef{Ref: testOverlayBDFullRef, Provider: ArtifactProviderOCI}
				err := store.RecoverBoot(context.Background(), testVMRef(id), source, nil)
				require.Error(t, err, "corrupt durable fsb-vm state must fail closed")
			})
		}
	})

	t.Run("oci-non-nil-prepared-verifies-recorded-device", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()
		id := artifactTestIdentity("sb-verify-prep", 1, 1)
		source := directvm.ArtifactRef{Ref: testOverlayBDFullRef, Provider: ArtifactProviderOCI}
		seedOverlayBDSandboxHome(t, h.overlaybdRoot, h.vmmDir, id.SandboxUID, "/dev/ublkb55", testBootManifestDoc(t, false, nil), false, nil)

		validPrep := &directvm.PreparedBoot{
			Source:           source,
			AttachedRootDisk: &directvm.DiskAttachment{Path: "/dev/ublkb55", Ref: directvm.DiskRef{Provider: ArtifactProviderOCI}},
		}
		require.NoError(t, store.RecoverBoot(context.Background(), testVMRef(id), source, validPrep))

		wrongPrep := &directvm.PreparedBoot{
			Source:           source,
			AttachedRootDisk: &directvm.DiskAttachment{Path: "/dev/ublkb999", Ref: directvm.DiskRef{Provider: ArtifactProviderOCI}},
		}
		require.ErrorContains(t, store.RecoverBoot(context.Background(), testVMRef(id), source, wrongPrep), "disagrees")
	})

	t.Run("native-restores-cache-touch-and-lease", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore(func(c *ArtifactStoreConfig) { c.EnableAgentDeviceLeases = true })
		id := artifactTestIdentity("sb-nat-rec", 1, 1)
		source := directvm.ArtifactRef{Ref: testNativeImageRef, Provider: ArtifactProviderNative}

		require.NoError(t, store.RecoverBoot(context.Background(), testVMRef(id), source, nil))
		assert.Contains(t, h.touched, testNativeImageRef)
		assert.Equal(t, 1, h.agent.leaseCalls)
	})
}

// ---------------------------------------------------------------------------
// 4. End-to-end with real directvm.Coordinator:
//    (a) RecoverBoot(nil) teardown of orphaned OverlayBD attachment
//    (b) OverlayBD Full restore -> same-Pod restart (JSON drops RootfsCutter) ->
//        RootfsOnly capture via RootfsCutterForBoot + RecordPublishing
// ---------------------------------------------------------------------------

func TestArtifactStoreCoordinatorIntegration(t *testing.T) {
	t.Run("recover-lost-prepare-boot-releases-orphaned-oci-device", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		artStore := h.newStore()
		instStore := newJSONRoundTripInstanceStore()
		storage := &spyInstanceStorage{}
		vmm := newStubDirectVMM()

		coord, err := directvm.New(directvm.Config{
			PodUID:    h.podUID,
			Namespace: "tenant-a",
			StateRoot: h.stateRoot,
			Artifacts: artStore,
			Storage:   storage,
			Store:     instStore,
			VMM:       vmm,
			VMMState:  vmm,
		})
		require.NoError(t, err)

		id := artifactTestIdentity("sb-coord-lost", 1, 1)
		source := directvm.ArtifactRef{Ref: testOverlayBDFullRef, Digest: testOverlayBDDigestHex, Provider: ArtifactProviderOCI}
		home := seedOverlayBDSandboxHome(t, h.overlaybdRoot, h.vmmDir, id.SandboxUID, "/dev/ublkb61", testBootManifestDoc(t, false, nil), false, nil)

		require.NoError(t, instStore.Commit(context.Background(), directvm.InstanceRecord{
			Attempt:   testVMRef(id),
			Config:    fastletapi.RuntimeSandboxConfig{Identity: id, Desired: fastletapi.SandboxDesiredSpec{Image: testOverlayBDFullRef}},
			Phase:     directvm.InstancePhasePreparing,
			Source:    source,
			Prepared:  nil, // Lost before persistence!
			CreatedAt: time.Now().Unix(),
		}))

		recovered, err := coord.Recover(context.Background(), nil)
		require.NoError(t, err)
		require.Empty(t, recovered)
		assert.Equal(t, []string{"delete"}, h.fsb.subcommands())
		assert.NoDirExists(t, home)
		assert.Zero(t, storage.prepareCalls)
		rec, err := instStore.Current(context.Background(), id.SandboxUID)
		require.NoError(t, err)
		assert.Nil(t, rec)
	})

	t.Run("oci-full-restore-rootfs-only-cut-after-restart", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		artStore := h.newStore()
		instStore := newJSONRoundTripInstanceStore()
		storage := &spyInstanceStorage{}
		vmm := newStubDirectVMM()

		coord, err := directvm.New(directvm.Config{
			PodUID:           h.podUID,
			Namespace:        "tenant-a",
			StateRoot:        h.stateRoot,
			StagingRoot:      filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID),
			Artifacts:        artStore,
			Storage:          storage,
			Store:            instStore,
			VMM:              vmm,
			VMMState:         vmm,
			SnapshotCleaner:  artStore,
			NodeCapabilities: runtimecontract.NodeCapabilities{RootfsOnlySnapshots: true},
		})
		require.NoError(t, err)

		id := artifactTestIdentity("sb-oci-full", 1, 1)
		h.fsb.onCreate = func(_ context.Context, sandboxID string, _ []string) ([]byte, error) {
			seedOverlayBDSandboxHome(t, h.overlaybdRoot, h.vmmDir, sandboxID, "/dev/ublkb88", testBootManifestDoc(t, false, nil), false, nil)
			return nil, nil
		}

		ctx := context.Background()
		_, err = coord.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{
			Sandbox: fastletapi.RuntimeSandboxConfig{
				Identity: id,
				Desired:  fastletapi.SandboxDesiredSpec{Image: testOverlayBDFullRef},
				Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
			},
		})
		require.NoError(t, err)
		assert.Zero(t, storage.prepareCalls, "OverlayBD joint attachment must not use InstanceStorage.Prepare")

		// Confirm JSON persistence cleared non-serializable RootfsCutter fields (simulating same-Pod restart).
		persisted, err := instStore.Current(ctx, id.SandboxUID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		require.NotNil(t, persisted.Prepared)
		require.NotNil(t, persisted.Prepared.AttachedRootDisk)
		assert.Nil(t, persisted.Prepared.RootfsCutter)
		assert.Nil(t, persisted.Prepared.AttachedRootDisk.Cutter)

		// Also verify RootfsCutterForBoot returns (nil, nil) for native disks.
		nativeCutter, err := artStore.RootfsCutterForBoot(ctx, testVMRef(id), directvm.ArtifactRef{Provider: ArtifactProviderNative}, directvm.DiskAttachment{Ref: directvm.DiskRef{Provider: ArtifactProviderNative}})
		require.NoError(t, err)
		assert.Nil(t, nativeCutter)

		// Capture RootfsOnly from this OverlayBD Full-restored instance; VMMState.Capture invokes spec.CutRootFS.
		vmm.onCapture = func(capCtx context.Context, spec directvm.CaptureSpec) (directvm.BootArtifact, error) {
			require.NotNil(t, spec.CutRootFS)
			cutRef, cutErr := spec.CutRootFS(capCtx, spec.StagingDir)
			require.NoError(t, cutErr)
			require.Equal(t, ArtifactProviderOCI, cutRef.Provider)
			require.FileExists(t, filepath.Join(spec.StagingDir, overlaybdtemplate.RootfsUpperName))
			require.FileExists(t, filepath.Join(spec.StagingDir, overlaybdtemplate.UpperDataName))
			require.FileExists(t, filepath.Join(spec.StagingDir, overlaybdtemplate.UpperIndexName))

			doc := testBootManifestDoc(t, true, nil)
			delete(doc, "files")
			raw, mErr := json.Marshal(doc)
			require.NoError(t, mErr)
			require.NoError(t, os.WriteFile(filepath.Join(spec.StagingDir, snapshotManifestName), raw, 0o600))
			return directvm.BootArtifact{
				SnapshotID: spec.SnapshotID,
				Kind:       spec.Kind,
				Mode:       fastletapi.SnapshotModeRootfsOnly,
				StagingDir: spec.StagingDir,
				Rootfs:     cutRef,
				SizeBytes:  cutRef.SizeBytes,
			}, nil
		}

		var onPubInfo runtimecontract.SnapshotPublishingInfo
		var onPubSawTaskFile bool
		snapID := "snap-oci-rootfs-1"
		stagingDir := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)

		input := &runtimecontract.SnapshotInput{
			SandboxID: id.SandboxUID,
			Identity:  &id,
			SnapshotIdentity: &fastletapi.SnapshotIdentity{
				SnapshotUID: "snap-uid-1",
				Namespace:   id.Namespace,
				Name:        "tpl-snap",
				Sandbox:     id,
			},
			SnapshotID: snapID,
			Mode:       fastletapi.SnapshotModeRootfsOnly,
			Kind:       fastletapi.SnapshotKindTemplate,
			OnPublishing: func(info runtimecontract.SnapshotPublishingInfo) {
				onPubInfo = info
				_, statErr := os.Stat(filepath.Join(stagingDir, publishTaskFileName))
				onPubSawTaskFile = statErr == nil
			},
		}
		require.NoError(t, coord.CheckSnapshot(ctx, input))

		res, err := coord.CreateSnapshot(ctx, input)
		require.NoError(t, err)
		assert.Equal(t, fastletapi.SnapshotModeRootfsOnly, res.Mode)
		assert.True(t, strings.HasPrefix(res.ManifestRef, overlaybdtemplate.Prefix))
		assert.NotEmpty(t, res.ArtifactDigest)
		assert.True(t, onPubSawTaskFile, ".publish-task.json must be durable before OnPublishing fires")
		assert.True(t, onPubInfo.LocalConsumable)
		assert.Equal(t, res.ManifestRef, onPubInfo.ManifestRef)
		assert.Equal(t, res.ArtifactDigest, onPubInfo.ArtifactDigest)
		assert.Zero(t, storage.cutCalls, "InstanceStorage cutter must not be invoked for OverlayBD joint disk")
		assert.True(t, artStore.HasRetainedPublishingPin(snapID))

		require.NoError(t, coord.DeleteSnapshot(ctx, snapID))
		assert.False(t, artStore.HasRetainedPublishingPin(snapID))
		assert.NoDirExists(t, stagingDir)
	})
}

// ---------------------------------------------------------------------------
// 5. PublishTemplate / PublishCheckpoint / RecordPublishing & CheckSnapshot
// ---------------------------------------------------------------------------

func TestArtifactStorePublishAndRecordPublishing(t *testing.T) {
	t.Run("oci-checkpoint-record-publishing-retries-and-preserves-owner", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		h.overlaybdPub.pushFailTimes = 2
		store := h.newStore()

		snapID := "snap-oci-ckpt"
		staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
		require.NoError(t, os.MkdirAll(staging, 0o700))

		owner := artifacts.CheckpointOwner{SandboxUID: "sb-ckpt", Namespace: "tenant-a"}
		doc := testBootManifestDoc(t, false, nil) // omit checkpoint initially to test owner stamping
		raw, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(staging, overlaybdtemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))

		snapIdentity := &fastletapi.SnapshotIdentity{
			SnapshotUID: "ckpt-uid-1",
			Namespace:   owner.Namespace,
			Name:        "ckpt-1",
			Sandbox:     artifactTestIdentity(owner.SandboxUID, 1, 1),
		}
		artifact := directvm.BootArtifact{
			SnapshotID:       snapID,
			SnapshotIdentity: snapIdentity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			Mode:             fastletapi.SnapshotModeFull,
			StagingDir:       staging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOverlayBDFullRef},
			SizeBytes:        4096,
		}

		recorded, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)
		assert.True(t, recorded.LocalConsumable)
		assert.NotEmpty(t, recorded.ManifestRef)
		assert.NotEmpty(t, recorded.ArtifactDigest)
		assert.FileExists(t, filepath.Join(staging, publishTaskFileName))
		assert.DirExists(t, filepath.Join(staging, ".cache-pins"))

		// Verify owner was stamped onto manifest.json before publish.
		manifestBytes, err := os.ReadFile(filepath.Join(staging, snapshotManifestName))
		require.NoError(t, err)
		decoded, err := artifacts.DecodeVMManifest(manifestBytes)
		require.NoError(t, err)
		require.NotNil(t, decoded.Platform.Checkpoint)
		assert.Equal(t, owner, *decoded.Platform.Checkpoint)

		published, err := store.PublishCheckpoint(context.Background(), owner, recorded)
		require.NoError(t, err)
		assert.Equal(t, ArtifactProviderOCI, published.Provider)
		assert.Equal(t, recorded.ManifestRef, published.Ref)
		assert.Equal(t, recorded.ArtifactDigest, published.Digest)
		assert.True(t, published.LocalConsumable)
		assert.Equal(t, 3, h.overlaybdPub.pushCalls, "transient push errors on locally pinned checkpoint must retry")
		assert.True(t, store.HasRetainedPublishingPin(snapID))

		// Verify PublishedRemotely=true persisted in .publish-task.json.
		taskRaw, err := os.ReadFile(filepath.Join(staging, publishTaskFileName))
		require.NoError(t, err)
		var task persistedPublishTask
		require.NoError(t, json.Unmarshal(taskRaw, &task))
		assert.True(t, task.PublishedRemotely)

		// Reject wrong checkpoint owner and non-empty templateName.
		_, err = store.PublishCheckpoint(context.Background(), artifacts.CheckpointOwner{SandboxUID: "other", Namespace: "tenant-a"}, directvm.BootArtifact{
			SnapshotID: "snap-bad-owner", StagingDir: staging, Rootfs: directvm.ArtifactRef{Provider: ArtifactProviderOCI},
		})
		require.Error(t, err)
		_, err = store.PublishCheckpoint(context.Background(), owner, directvm.BootArtifact{
			SnapshotID: "snap-bad-tpl", TemplateName: "forbidden", StagingDir: staging, Rootfs: directvm.ArtifactRef{Provider: ArtifactProviderOCI},
		})
		require.ErrorIs(t, err, ErrInvalidConfig)

		// Verify graceful shutdown preserves staging, .cache-pins, and .publish-task.json.
		shutSnapID := "snap-oci-shutdown"
		shutStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, shutSnapID)
		require.NoError(t, os.MkdirAll(shutStaging, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(shutStaging, snapshotManifestName), manifestBytes, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(shutStaging, overlaybdtemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))
		shutArt := directvm.BootArtifact{
			SnapshotID:       shutSnapID,
			SnapshotIdentity: snapIdentity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			Mode:             fastletapi.SnapshotModeFull,
			StagingDir:       shutStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOverlayBDFullRef},
			SizeBytes:        4096,
		}
		shutRecorded, err := store.RecordPublishing(context.Background(), shutArt)
		require.NoError(t, err)
		shutCtx, cancelShut := context.WithCancelCause(context.Background())
		cancelShut(runtimecontract.ErrFastletShutdown)
		_, err = store.PublishCheckpoint(shutCtx, owner, shutRecorded)
		require.Error(t, err)
		assert.FileExists(t, filepath.Join(shutStaging, publishTaskFileName), "shutdown must preserve .publish-task.json for restart recovery")
		assert.DirExists(t, filepath.Join(shutStaging, ".cache-pins"), "shutdown must preserve .cache-pins for restart recovery")
	})

	t.Run("native-record-publishing-passthrough-and-template-checkpoint-publish", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()

		makeStagedNative := func(snapID string, rootfsOnly bool) string {
			dir := filepath.Join(h.stateRoot, snapshotStagingDir, snapID)
			require.NoError(t, os.MkdirAll(dir, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, publishedRootfsName), []byte("staged-rootfs"), 0o640))
			if !rootfsOnly {
				require.NoError(t, os.WriteFile(filepath.Join(dir, vmstateSnapshotName), []byte("staged-vmstate"), 0o640))
				require.NoError(t, os.WriteFile(filepath.Join(dir, memorySnapshotName), []byte("staged-memory"), 0o640))
			}
			doc := testBootManifestDoc(t, rootfsOnly, nil)
			doc["files"] = map[string]any{
				publishedRootfsName: map[string]any{"sha256": strings.Repeat("a", 64), "sizeBytes": 13},
			}
			raw, err := json.Marshal(doc)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, snapshotManifestName), raw, 0o600))
			return dir
		}

		// RecordPublishing passes native artifacts through unchanged without writing .publish-task.json.
		tplStaging := makeStagedNative("snap-nat-tpl", false)
		tplArtifact := directvm.BootArtifact{
			SnapshotID:   "snap-nat-tpl",
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: "app-v2",
			StagingDir:   tplStaging,
			Rootfs:       directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:    2048,
		}
		recorded, err := store.RecordPublishing(context.Background(), tplArtifact)
		require.NoError(t, err)
		assert.Equal(t, tplArtifact, recorded)
		assert.NoFileExists(t, filepath.Join(tplStaging, publishTaskFileName))

		pubTpl, err := store.PublishTemplate(context.Background(), "app-v2", recorded)
		require.NoError(t, err)
		assert.Equal(t, ArtifactProviderNative, pubTpl.Provider)
		assert.Equal(t, fastletapi.SnapshotModeFull, pubTpl.Mode)
		assert.Equal(t, int64(2048), pubTpl.SizeBytes)
		assert.False(t, pubTpl.LocalConsumable)
		assert.NoDirExists(t, tplStaging)
		assert.FileExists(t, filepath.Join(h.stateRoot, imageCacheDir, imageKey("app-v2"), rootfsImageName))

		// Checkpoint stamps owner and passes empty key (never writes a template index).
		ckptStaging := makeStagedNative("snap-nat-ckpt", false)
		owner := artifacts.CheckpointOwner{SandboxUID: "sb-nat-1", Namespace: "tenant-a"}
		pubCkpt, err := store.PublishCheckpoint(context.Background(), owner, directvm.BootArtifact{
			SnapshotID: "snap-nat-ckpt",
			Kind:       fastletapi.SnapshotKindCheckpoint,
			StagingDir: ckptStaging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:  1024,
		})
		require.NoError(t, err)
		assert.Equal(t, ArtifactProviderNative, pubCkpt.Provider)
		require.Len(t, h.agent.publishCalls, 2)
		assert.Equal(t, "template", h.agent.publishCalls[0].kind)
		assert.Equal(t, "app-v2", h.agent.publishCalls[0].key)
		assert.Equal(t, "checkpoint", h.agent.publishCalls[1].kind)
		assert.Empty(t, h.agent.publishCalls[1].key, "checkpoint publication must never write a template index")

		// Committed local checkpoint cache must carry the stamped owner.
		ckptCacheManifest := cachedManifestPath(h.stateRoot, artifacts.CheckpointReference(pubCkpt.Digest))
		raw, err := os.ReadFile(ckptCacheManifest)
		require.NoError(t, err)
		decoded, err := artifacts.DecodeVMManifest(raw)
		require.NoError(t, err)
		require.NotNil(t, decoded.Platform.Checkpoint)
		assert.Equal(t, owner, *decoded.Platform.Checkpoint)
	})
}

func TestArtifactStoreCheckSnapshot(t *testing.T) {
	baseID := artifactTestIdentity("sb-check", 1, 1)

	makeRecord := func(provider, ref, vmmDir, vmmVersion string) directvm.InstanceRecord {
		meta := map[string]string{}
		if vmmVersion != "" && vmmDir != "" {
			sel := managedVMMSelection(vmmDir, vmmVersion)
			meta[EngineMetadataVMMVersion] = sel.Version
			meta[EngineMetadataVMMBinaryPath] = sel.BinaryPath
		}
		return directvm.InstanceRecord{
			Attempt: testVMRef(baseID),
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: baseID,
				Desired:  fastletapi.SandboxDesiredSpec{Image: ref},
			},
			Phase:  directvm.InstancePhaseRunning,
			Source: directvm.ArtifactRef{Ref: ref, Provider: provider},
			Prepared: &directvm.PreparedBoot{
				Boot: directvm.BootParameters{EngineMetadata: meta},
			},
		}
	}

	tests := []struct {
		name             string
		overlaybdEnabled       string
		standardTopology bool
		vmmDir           string
		provider         string
		sourceRef        string
		vmmVersion       string
		input            *runtimecontract.SnapshotInput
		wantErr          error
		wantErrSubstr    string
	}{
		{
			name:       "oci-full-template-no-template-name-passes",
			overlaybdEnabled: "true",
			vmmDir:     firecrackervmm.DefaultDir,
			provider:   ArtifactProviderOCI,
			sourceRef:  testOverlayBDFullRef,
			vmmVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull,
			},
		},
		{
			name:       "oci-rootfs-only-qualified-vmm-passes",
			overlaybdEnabled: "true",
			vmmDir:     firecrackervmm.DefaultDir,
			provider:   ArtifactProviderOCI,
			sourceRef:  testOverlayBDFullRef,
			vmmVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly,
			},
		},
		{
			name:       "oci-rootfs-only-wrong-vmm-version-rejected",
			overlaybdEnabled: "true",
			vmmDir:     firecrackervmm.DefaultDir,
			provider:   ArtifactProviderOCI,
			sourceRef:  testOverlayBDFullRef,
			vmmVersion: "1.16.1",
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly,
			},
			wantErr:       runtimecontract.ErrSnapshotUnsupported,
			wantErrSubstr: managedRootfsCaptureVersion,
		},
		{
			name:       "oci-disabled-rejected",
			overlaybdEnabled: "false",
			vmmDir:     firecrackervmm.DefaultDir,
			provider:   ArtifactProviderOCI,
			sourceRef:  testOverlayBDFullRef,
			vmmVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull,
			},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "FAST_SANDBOX_OVERLAYBD_ENABLED=true",
		},
		{
			name:       "native-full-missing-template-name-rejected",
			overlaybdEnabled: "true",
			vmmDir:     firecrackervmm.DefaultDir,
			provider:   ArtifactProviderNative,
			sourceRef:  testNativeImageRef,
			vmmVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull,
			},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "templateName is required",
		},
		{
			name:             "native-rootfs-only-qualified-topology-passes",
			overlaybdEnabled:       "true",
			standardTopology: true,
			vmmDir:           firecrackervmm.DefaultDir,
			provider:         ArtifactProviderNative,
			sourceRef:        testNativeImageRef,
			vmmVersion:       managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly, TemplateName: "tpl-nat",
			},
		},
		{
			name:             "native-rootfs-only-unqualified-node-rejected",
			overlaybdEnabled:       "true",
			standardTopology: false,
			vmmDir:           firecrackervmm.DefaultDir,
			provider:         ArtifactProviderNative,
			sourceRef:        testNativeImageRef,
			vmmVersion:       managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly, TemplateName: "tpl-nat",
			},
			wantErr:       runtimecontract.ErrSnapshotUnsupported,
			wantErrSubstr: "not qualified",
		},
		{
			name:             "native-rootfs-only-unmanaged-vmm-rejected",
			overlaybdEnabled:       "true",
			standardTopology: true,
			vmmDir:           firecrackervmm.DefaultDir,
			provider:         ArtifactProviderNative,
			sourceRef:        testNativeImageRef,
			vmmVersion:       "",
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly, TemplateName: "tpl-nat",
			},
			wantErr:       runtimecontract.ErrSnapshotUnsupported,
			wantErrSubstr: "managed VMM",
		},
		{
			name:       "checkpoint-native-passes-without-template-name",
			overlaybdEnabled: "true",
			provider:   ArtifactProviderNative,
			sourceRef:  testNativeImageRef,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeFull,
			},
		},
		{
			name:       "checkpoint-rejects-rootfs-only",
			overlaybdEnabled: "true",
			provider:   ArtifactProviderNative,
			sourceRef:  testNativeImageRef,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeRootfsOnly,
			},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "templates only",
		},
		{
			name:       "checkpoint-rejects-template-name",
			overlaybdEnabled: "true",
			provider:   ArtifactProviderNative,
			sourceRef:  testNativeImageRef,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeFull, TemplateName: "bad",
			},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "templateName must be empty",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_OVERLAYBD_ENABLED", tc.overlaybdEnabled)
			t.Setenv(overlaybdSnapshotRepositoryEnv, "")

			stateRoot := t.TempDir()
			if tc.standardTopology {
				origRoot := standardFirecrackerStateRoot
				standardFirecrackerStateRoot = stateRoot
				t.Cleanup(func() { standardFirecrackerStateRoot = origRoot })
			}

			store := NewArtifactStore(ArtifactStoreConfig{
				Config: runtimecatalog.FirecrackerConfig{
					StateRoot: stateRoot,
					VMMDir:    tc.vmmDir,
				},
			})
			rec := makeRecord(tc.provider, tc.sourceRef, tc.vmmDir, tc.vmmVersion)
			err := store.CheckSnapshot(context.Background(), rec, tc.input)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				if tc.wantErrSubstr != "" {
					require.ErrorContains(t, err, tc.wantErrSubstr)
				}
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Minimal Coordinator integration fakes (JSON-roundtripping InstanceStore,
// spy InstanceStorage, stub VMM/VMMState)
// ---------------------------------------------------------------------------

type jsonRoundTripInstanceStore struct {
	mu      sync.Mutex
	records map[string][]byte
}

func newJSONRoundTripInstanceStore() *jsonRoundTripInstanceStore {
	return &jsonRoundTripInstanceStore{records: make(map[string][]byte)}
}

func (s *jsonRoundTripInstanceStore) List(_ context.Context) ([]directvm.InstanceRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]directvm.InstanceRecord, 0, len(s.records))
	for _, raw := range s.records {
		var rec directvm.InstanceRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func (s *jsonRoundTripInstanceStore) Current(_ context.Context, sandboxUID string) (*directvm.InstanceRecord, error) {
	s.mu.Lock()
	raw, ok := s.records[sandboxUID]
	s.mu.Unlock()
	if !ok {
		return nil, nil
	}
	var rec directvm.InstanceRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, err
	}
	return &rec, nil
}

func (s *jsonRoundTripInstanceStore) FindExact(ctx context.Context, identity fastletapi.SandboxIdentity) (*directvm.InstanceRecord, error) {
	rec, err := s.Current(ctx, identity.SandboxUID)
	if err != nil || rec == nil {
		return nil, err
	}
	if !runtimecontract.SameRuntimeIdentity(rec.Config.Identity, identity) {
		return nil, nil
	}
	return rec, nil
}

func (s *jsonRoundTripInstanceStore) Commit(_ context.Context, record directvm.InstanceRecord) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.records[record.Config.Identity.SandboxUID] = raw
	s.mu.Unlock()
	return nil
}

func (s *jsonRoundTripInstanceStore) Forget(_ context.Context, identity fastletapi.SandboxIdentity) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if raw, ok := s.records[identity.SandboxUID]; ok {
		var rec directvm.InstanceRecord
		if err := json.Unmarshal(raw, &rec); err == nil && runtimecontract.SameRuntimeIdentity(rec.Config.Identity, identity) {
			delete(s.records, identity.SandboxUID)
		}
	}
	return nil
}

type spyInstanceStorage struct {
	prepareCalls int
	recoverCalls int
	releaseCalls int
	cutCalls     int
}

func (s *spyInstanceStorage) Prepare(_ context.Context, disk directvm.DiskRef, _ directvm.ArtifactRef) (directvm.DiskAttachment, error) {
	s.prepareCalls++
	return directvm.DiskAttachment{Ref: disk, Path: disk.Path}, nil
}
func (s *spyInstanceStorage) Recover(_ context.Context, disk directvm.DiskRef) (directvm.DiskAttachment, error) {
	s.recoverCalls++
	return directvm.DiskAttachment{Ref: disk, Path: disk.Path}, nil
}
func (s *spyInstanceStorage) Release(_ context.Context, _ directvm.DiskRef) error {
	s.releaseCalls++
	return nil
}
func (s *spyInstanceStorage) CutRootFS(_ context.Context, _ directvm.DiskRef, _ string) (directvm.ArtifactRef, error) {
	s.cutCalls++
	return directvm.ArtifactRef{}, errors.New("spyInstanceStorage.CutRootFS must not be called for joint disks")
}

type stubDirectVMM struct {
	mu        sync.Mutex
	running   map[string]int
	onCapture func(ctx context.Context, spec directvm.CaptureSpec) (directvm.BootArtifact, error)
}

func newStubDirectVMM() *stubDirectVMM {
	return &stubDirectVMM{running: make(map[string]int)}
}

func (v *stubDirectVMM) Start(_ context.Context, spec directvm.VMStartSpec) error {
	v.mu.Lock()
	v.running[spec.VM.Identity.SandboxUID] = 4100
	v.mu.Unlock()
	return nil
}

func (v *stubDirectVMM) Restore(_ context.Context, spec directvm.VMStartSpec, _ directvm.VMStateFiles) error {
	v.mu.Lock()
	v.running[spec.VM.Identity.SandboxUID] = 4200
	v.mu.Unlock()
	return nil
}

func (v *stubDirectVMM) Inspect(_ context.Context, vm directvm.VMRef, _ directvm.BootParameters) (directvm.VMObservation, error) {
	v.mu.Lock()
	pid, ok := v.running[vm.Identity.SandboxUID]
	v.mu.Unlock()
	if !ok {
		return directvm.VMObservation{State: directvm.VMProcessExited}, nil
	}
	return directvm.VMObservation{State: directvm.VMProcessRunning, BootVerified: true, PID: pid}, nil
}

func (v *stubDirectVMM) Stop(_ context.Context, vm directvm.VMRef) error {
	v.mu.Lock()
	delete(v.running, vm.Identity.SandboxUID)
	v.mu.Unlock()
	return nil
}

func (v *stubDirectVMM) Cleanup(_ context.Context, _ directvm.VMRef) error        { return nil }
func (v *stubDirectVMM) RecoverCapture(_ context.Context, _ directvm.VMRef) error { return nil }

func (v *stubDirectVMM) Capture(ctx context.Context, spec directvm.CaptureSpec) (directvm.BootArtifact, error) {
	if v.onCapture != nil {
		return v.onCapture(ctx, spec)
	}
	return directvm.BootArtifact{SnapshotID: spec.SnapshotID, StagingDir: spec.StagingDir}, nil
}

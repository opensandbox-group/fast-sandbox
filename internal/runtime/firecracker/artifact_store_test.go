package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/guestcontrol"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

const (
	testOCIFullRef     = "oci://r.example/templates/base:v1"
	testOCIDigestHex   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testOCIDigestRef   = "oci://r.example/templates/base@sha256:" + testOCIDigestHex
	testNativeImageRef = "golden-native:v1"
)

// artifactStoreTestHarness bundles temp roots, fake fsb-vm, fake OCI publisher,
// fake runtime-agent, and deterministic host/VMM hooks for fast table-driven tests.
type artifactStoreTestHarness struct {
	t         *testing.T
	stateRoot string
	ociRoot   string
	podUID    string
	vmmDir    string
	kernel    string

	fsb     *fakeFSBVMBackend
	ociPub  *fakeOCIPublisher
	agent   *artifactStoreTestAgent
	touched []string
	notRdy  []string
	mu      sync.Mutex
}

func newArtifactStoreTestHarness(t *testing.T) *artifactStoreTestHarness {
	t.Helper()
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "false")
	t.Setenv(ociSnapshotRepositoryEnv, "")
	t.Setenv(ociMaxConcurrentUploadsEnv, "")

	stateRoot := t.TempDir()
	podUID := "pod-1"
	ociRoot := ociRootForPod(stateRoot, podUID)
	vmmDir := filepath.Join(t.TempDir(), "vmm")
	kernel := filepath.Join(t.TempDir(), "vmlinux-6.1")
	require.NoError(t, os.WriteFile(kernel, []byte("fake-kernel-image"), 0o644))

	h := &artifactStoreTestHarness{
		t:         t,
		stateRoot: stateRoot,
		ociRoot:   ociRoot,
		podUID:    podUID,
		vmmDir:    vmmDir,
		kernel:    kernel,
		fsb:       newFakeFSBVMBackend(ociRoot),
		ociPub:    &fakeOCIPublisher{localConsumable: true},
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
		OCIRoot:          h.ociRoot,
		PodUID:           h.podUID,
		RegistryProvider: staticRegistryProvider{compiled: creds},
		AgentClient:      h.agent,
		RunFSBVM:         h.fsb.run,
		OCIPublisher:     h.ociPub,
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
		OCIPushRetryInitial: 5 * time.Millisecond,
		OCIPushRetryMax:     20 * time.Millisecond,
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

func seedOCISandboxHome(
	t *testing.T,
	ociRoot, vmmDir, sandboxID, devPath string,
	doc map[string]any,
	rootfsOnly bool,
	extraPlatformFiles map[string][]byte,
) string {
	t.Helper()
	home := filepath.Join(ociRoot, "sandboxes", sandboxID)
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

		// Seed OverlayBD upper files + rootfs.config.v1.json so captureOCIUpper works directly.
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
	mu                sync.Mutex
	ociRoot           string
	calls             [][]string
	onCreate          func(ctx context.Context, sandboxID string, args []string) ([]byte, error)
	onPack            func(bundleDir string, args []string) error
	onCacheCheckpoint func(ctx context.Context, args []string) ([]byte, error)
	deleteErr         error
	packErr           error
	cachePinErr       error
}

func newFakeFSBVMBackend(ociRoot string) *fakeFSBVMBackend {
	return &fakeFSBVMBackend{ociRoot: ociRoot}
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
	onCacheCheckpoint := f.onCacheCheckpoint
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
			_ = os.RemoveAll(filepath.Join(f.ociRoot, "sandboxes", args[subIdx+1]))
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
		if onCacheCheckpoint != nil {
			out, err := onCacheCheckpoint(ctx, args)
			if err != nil {
				return out, err
			}
		}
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

type fakeOCIPublisher struct {
	mu              sync.Mutex
	localConsumable bool
	prepareErr      error
	verifyErr       error
	pushErr         error
	pushFailTimes   int
	onPrepare       func(ctx context.Context, artifactsDir, destination string) error
	onPush          func(ctx context.Context, prepared *ocitemplate.PreparedPublish) error
	prepareCalls    int
	verifyCalls     int
	pushCalls       int
	lastManifest    []byte
	lastDestination string
}

func (f *fakeOCIPublisher) PreparePublish(
	ctx context.Context,
	artifactsDir, destination string,
	manifest []byte,
	_ ocitemplate.CredentialFunc,
	_ string,
	_ ...ocitemplate.RepositoryOption,
) (*ocitemplate.PreparedPublish, error) {
	f.mu.Lock()
	f.prepareCalls++
	f.lastDestination = destination
	f.lastManifest = append([]byte(nil), manifest...)
	onPrepare := f.onPrepare
	prepareErr := f.prepareErr
	localConsumable := f.localConsumable
	f.mu.Unlock()
	if onPrepare != nil {
		if err := onPrepare(ctx, artifactsDir, destination); err != nil {
			return nil, err
		}
	}
	if prepareErr != nil {
		return nil, prepareErr
	}
	sum := artifacts.SHA256Of(manifest)
	repo := destination
	if idx := strings.LastIndex(destination, ":"); idx > strings.LastIndex(destination, "/") {
		repo = destination[:idx]
	}
	ref := ocitemplate.Prefix + repo + "@sha256:" + sum
	return &ocitemplate.PreparedPublish{
		Published: &ocitemplate.PublishedCheckpoint{
			Reference:          ref,
			Metadata:           json.RawMessage(`{"oci":{}}`),
			RequiredLocalBlobs: []string{"sha256:" + strings.Repeat("f", 64)},
		},
		ArtifactDigest:  sum,
		LocalConsumable: localConsumable,
	}, nil
}

func (f *fakeOCIPublisher) PreparePublishVerifyDigest(
	ctx context.Context,
	artifactsDir, destination string,
	manifest []byte,
	creds ocitemplate.CredentialFunc,
	blobCacheDir string,
	opts ...ocitemplate.RepositoryOption,
) (*ocitemplate.PreparedPublish, error) {
	f.mu.Lock()
	f.verifyCalls++
	verifyErr := f.verifyErr
	f.mu.Unlock()
	if verifyErr != nil {
		return nil, verifyErr
	}
	return f.PreparePublish(ctx, artifactsDir, destination, manifest, creds, blobCacheDir, opts...)
}

func (f *fakeOCIPublisher) PushPrepared(
	ctx context.Context,
	prepared *ocitemplate.PreparedPublish,
	_ string,
	_ ocitemplate.CredentialFunc,
	_ ...ocitemplate.RepositoryOption,
) error {
	f.mu.Lock()
	f.pushCalls++
	call := f.pushCalls
	failTimes := f.pushFailTimes
	pushErr := f.pushErr
	onPush := f.onPush
	f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if onPush != nil {
		return onPush(ctx, prepared)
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
	unpinReqs    []string
	publishCalls []struct {
		kind string
		key  string
		dir  string
	}
	prepareCalls int
	leaseErr     error
	releaseErr   error
	publishErr   error
	// publishFailTimes fails the first N publish attempts with a transient
	// agent error, exercising the pinned-upload retry loop.
	publishFailTimes int
	publishOut       PublishOutcome
	prepareErr       error
}

func newArtifactStoreTestAgent() *artifactStoreTestAgent {
	return &artifactStoreTestAgent{
		leases:       make(map[string]Lease),
		leaseJournal: make(map[string]Lease),
	}
}

// nativePublishIdentity derives the deterministic artifact identity from the
// staged manifest, mirroring the runtime-agent's prepare/publish protocol.
func nativePublishIdentity(dir string) (PublishOutcome, error) {
	raw, err := os.ReadFile(filepath.Join(dir, snapshotManifestName))
	if err != nil {
		return PublishOutcome{}, err
	}
	digest := artifacts.SHA256Of(raw)
	base := artifacts.Digest16(raw)
	return PublishOutcome{
		ManifestRef:    "s3://bucket/" + base + "/manifest.json",
		ArtifactDigest: digest,
	}, nil
}

// shutdownAfterFirstPublish cancels the caller's context with
// ErrFastletShutdown right after the first upload attempt, simulating a
// graceful Fastlet shutdown landing mid-upload.
type shutdownAfterFirstPublish struct {
	AgentClient
	cancel context.CancelCauseFunc
	once   sync.Once
}

func (s *shutdownAfterFirstPublish) PublishImage(ctx context.Context, requestID, kind, key, dir string) (PublishOutcome, error) {
	out, err := s.AgentClient.PublishImage(ctx, requestID, kind, key, dir)
	s.once.Do(func() { s.cancel(runtimecontract.ErrFastletShutdown) })
	return out, err
}

// stallingPublishAgent simulates an S3 endpoint that accepts a PUT and stalls
// indefinitely until the caller's context deadline fires.
type stallingPublishAgent struct {
	AgentClient
	calls int
}

func (s *stallingPublishAgent) PublishImage(ctx context.Context, _, _, _, _ string) (PublishOutcome, error) {
	s.calls++
	<-ctx.Done()
	return PublishOutcome{}, ctx.Err()
}

func (s *stallingPublishAgent) PreparePublishImage(ctx context.Context, requestID, kind, key, dir string) (PublishOutcome, error) {
	if p, ok := s.AgentClient.(agentPublishPreparer); ok {
		return p.PreparePublishImage(ctx, requestID, kind, key, dir)
	}
	return PublishOutcome{}, errors.New("prepare unsupported")
}

func (a *artifactStoreTestAgent) PinImage(context.Context, string, string) (string, error) {
	return "", nil
}

func (a *artifactStoreTestAgent) PinCheckpoint(context.Context, string, string, string, string) (string, error) {
	return "", nil
}

func (a *artifactStoreTestAgent) UnpinImage(_ context.Context, requestID, image string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.unpinCalls = append(a.unpinCalls, image)
	a.unpinReqs = append(a.unpinReqs, requestID)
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
	attempt := len(a.publishCalls)
	if attempt <= a.publishFailTimes {
		return PublishOutcome{}, errors.New("transient runtime-agent connection reset")
	}
	if a.publishErr != nil {
		return PublishOutcome{}, a.publishErr
	}
	// Mirror the real agent: prepare and publish derive the same identity
	// from the staged manifest, so a pre-publish local pin stays consistent
	// with the uploaded artifact.
	out, err := nativePublishIdentity(dir)
	if err != nil {
		return PublishOutcome{}, err
	}
	if a.publishOut.ArtifactDigest != "" {
		out.ArtifactDigest = a.publishOut.ArtifactDigest
	}
	if a.publishOut.ManifestRef != "" {
		out.ManifestRef = a.publishOut.ManifestRef
	}
	return out, nil
}

// PreparePublishImage mirrors the runtime-agent prepare protocol: it returns
// the staged set's final identity without uploading.
func (a *artifactStoreTestAgent) PreparePublishImage(_ context.Context, _, kind, key, dir string) (PublishOutcome, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.prepareCalls++
	if a.prepareErr != nil {
		return PublishOutcome{}, a.prepareErr
	}
	return nativePublishIdentity(dir)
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
		ociEnabled     string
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
			ociEnabled:   "true",
			desired:      fastletapi.SandboxDesiredSpec{Image: testNativeImageRef},
			wantProvider: ArtifactProviderNative,
			wantMode:     fastletapi.SnapshotModeFull,
			wantDigest:   nativeFullDigest,
		},
		{
			name:         "native-rootfs-only-valid",
			ociEnabled:   "true",
			desired:      fastletapi.SandboxDesiredSpec{Image: nativeRootfsRef, RootfsBootDigest: nativeRootfsDigest},
			wantProvider: ArtifactProviderNative,
			wantMode:     fastletapi.SnapshotModeRootfsOnly,
			wantDigest:   nativeRootfsDigest,
		},
		{
			name:       "native-checkpoint-valid",
			ociEnabled: "true",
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
			ociEnabled:     "true",
			desired:        fastletapi.SandboxDesiredSpec{Image: "missing-image:v1"},
			wantErr:        ErrImageNotReady,
			wantNotReadyCb: true,
		},
		{
			name:          "native-rootfs-digest-drift-rejected",
			ociEnabled:    "true",
			desired:       fastletapi.SandboxDesiredSpec{Image: nativeRootfsRef, RootfsBootDigest: strings.Repeat("0", 64)},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "digest mismatch",
		},
		{
			name:       "native-checkpoint-digest-drift-rejected",
			ociEnabled: "true",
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
			ociEnabled: "true",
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
			ociEnabled:   "true",
			desired:      fastletapi.SandboxDesiredSpec{Image: testOCIFullRef},
			wantProvider: ArtifactProviderOCI,
		},
		{
			name:         "oci-rootfs-only-digest-valid",
			ociEnabled:   "true",
			desired:      fastletapi.SandboxDesiredSpec{Image: testOCIDigestRef, RootfsBootDigest: testOCIDigestHex},
			wantProvider: ArtifactProviderOCI,
			wantMode:     fastletapi.SnapshotModeRootfsOnly,
			wantDigest:   testOCIDigestHex,
		},
		{
			name:       "oci-checkpoint-valid",
			ociEnabled: "true",
			desired: fastletapi.SandboxDesiredSpec{
				Image: testOCIFullRef,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    testOCIDigestRef,
					ArtifactDigest: testOCIDigestHex,
				},
			},
			wantProvider: ArtifactProviderOCI,
			wantMode:     fastletapi.SnapshotModeFull,
			wantDigest:   testOCIDigestHex,
		},
		{
			name:          "oci-disabled-rejected",
			ociEnabled:    "false",
			desired:       fastletapi.SandboxDesiredSpec{Image: testOCIFullRef},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "FAST_SANDBOX_OCI_ENABLED=true",
		},
		{
			name:          "oci-invalid-ref-no-tag-rejected",
			ociEnabled:    "true",
			desired:       fastletapi.SandboxDesiredSpec{Image: "oci://r.example/templates/base"},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "tag or digest",
		},
		{
			name:          "oci-rootfs-digest-drift-rejected",
			ociEnabled:    "true",
			desired:       fastletapi.SandboxDesiredSpec{Image: testOCIDigestRef, RootfsBootDigest: strings.Repeat("1", 64)},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "digest mismatch",
		},
		{
			name:       "oci-rootfs-only-and-restore-rejected",
			ociEnabled: "true",
			desired: fastletapi.SandboxDesiredSpec{
				Image:            testOCIDigestRef,
				RootfsBootDigest: testOCIDigestHex,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    testOCIDigestRef,
					ArtifactDigest: testOCIDigestHex,
				},
			},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "RootfsOnly cannot resume a checkpoint",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_OCI_ENABLED", tc.ociEnabled)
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
			assert.NoDirExists(t, h.ociRoot, "ResolveBoot must never create ociRoot")
			assert.NoDirExists(t, filepath.Join(h.stateRoot, sandboxStateDir), "ResolveBoot must never create sandbox state dirs")
		})
	}
}

// ---------------------------------------------------------------------------
// 2. PrepareBoot: OCI joint attachment + rollback, Native cache protection
// ---------------------------------------------------------------------------

func TestArtifactStorePrepareBootOCIRollbackOnValidationFailure(t *testing.T) {
	for _, tc := range []struct {
		name          string
		mutateDoc     func(doc map[string]any)
		mutateState   func(home string)
		restore       *fastletapi.RestoreSpec
		wantErr       error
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
			name: "malformed-pci",
			mutateDoc: func(doc map[string]any) {
				doc["machine"].(map[string]any)["pciEnabled"] = "true"
			},
			wantErrSubstr: "pciEnabled",
		},
		{
			name: "pci-incompatible-vmm",
			mutateDoc: func(doc map[string]any) {
				doc["machine"].(map[string]any)["pciEnabled"] = true
				doc["compatibility"].(map[string]any)["vendor"] = artifacts.VendorAuthenticAMD
			},
			wantErr:       ErrIncompatibleArtifact,
			wantErrSubstr: "incompatible",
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
				ManifestRef:    testOCIDigestRef,
				ArtifactDigest: testOCIDigestHex,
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
				home := seedOCISandboxHome(t, h.ociRoot, h.vmmDir, sandboxID, "/dev/ublkb42", doc, false, nil)
				if tc.mutateState != nil {
					tc.mutateState(home)
				}
				return nil, nil
			}

			cfg := fastletapi.RuntimeSandboxConfig{
				Identity: id,
				Desired:  fastletapi.SandboxDesiredSpec{Image: testOCIFullRef, Restore: tc.restore},
				Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
			}
			source, err := store.ResolveBoot(context.Background(), cfg)
			require.NoError(t, err)

			_, err = store.PrepareBoot(context.Background(), testVMRef(id), source, cfg)
			require.Error(t, err)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}
			require.ErrorContains(t, err, tc.wantErrSubstr)
			assert.Equal(t, []string{"create", "delete"}, h.fsb.subcommands(), "failed PrepareBoot must roll back via fsb-vm delete")
			assert.NoDirExists(t, filepath.Join(h.ociRoot, "sandboxes", id.SandboxUID))
		})
	}
}

func TestArtifactStorePrepareBootOCICredentialRedactionAndLocalOnly(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	store := h.newStore()
	id := artifactTestIdentity("sb-localonly", 1, 1)

	h.fsb.onCreate = func(_ context.Context, _ string, args []string) ([]byte, error) {
		assert.Contains(t, args, "--local-manifest-only")
		return []byte("local artifact unavailable: auth failed for pool-reader:pool-secret-val"), errors.New("exit status 1")
	}

	cfg := fastletapi.RuntimeSandboxConfig{
		Identity: id,
		Desired:  fastletapi.SandboxDesiredSpec{Image: testOCIFullRef, LocalOnly: true},
	}
	source, err := store.ResolveBoot(context.Background(), cfg)
	require.NoError(t, err)

	_, err = store.PrepareBoot(context.Background(), testVMRef(id), source, cfg)
	require.ErrorIs(t, err, runtimecontract.ErrLocalArtifactUnavailable)
	assert.NotContains(t, err.Error(), "pool-secret-val", "credentials must be redacted from error output")
}

func TestArtifactStorePrepareBootOCISuccessAndRootfsOverrides(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rootfsOnly bool
		checkpoint bool
		pci        bool
		wantKind   directvm.BootKind
		wantVCPUs  int
		wantMemMiB int64
	}{
		{name: "full-template", wantKind: directvm.BootKindFull, wantVCPUs: 2, wantMemMiB: 1024},
		{name: "checkpoint-resume", checkpoint: true, wantKind: directvm.BootKindCheckpoint, wantVCPUs: 2, wantMemMiB: 1024},
		{name: "rootfs-only-override", rootfsOnly: true, wantKind: directvm.BootKindRootfsOnly, wantVCPUs: 4, wantMemMiB: 2048},
		{name: "pci-full-template", pci: true, wantKind: directvm.BootKindFull, wantVCPUs: 2, wantMemMiB: 1024},
		{name: "pci-checkpoint-resume", pci: true, checkpoint: true, wantKind: directvm.BootKindCheckpoint, wantVCPUs: 2, wantMemMiB: 1024},
		{name: "pci-rootfs-only-override", pci: true, rootfsOnly: true, wantKind: directvm.BootKindRootfsOnly, wantVCPUs: 4, wantMemMiB: 2048},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newArtifactStoreTestHarness(t)
			store := h.newStore()
			id := artifactTestIdentity("sb-oci-ok", 1, 1)

			cmdline := "pci=off root=/dev/vda rw init=/init"
			if tc.pci {
				cmdline = "root=/dev/vda rw init=/init"
			}
			var owner *artifacts.CheckpointOwner
			if tc.checkpoint {
				owner = &artifacts.CheckpointOwner{SandboxUID: id.SandboxUID, Namespace: id.Namespace}
			}
			h.fsb.onCreate = func(_ context.Context, sandboxID string, _ []string) ([]byte, error) {
				doc := testBootManifestDoc(t, tc.rootfsOnly, owner)
				doc["kernel"].(map[string]any)["cmdline"] = cmdline
				if tc.pci {
					doc["machine"].(map[string]any)["pciEnabled"] = true
				}
				seedOCISandboxHome(t, h.ociRoot, h.vmmDir, sandboxID, "/dev/ublkb99", doc, tc.rootfsOnly, map[string][]byte{
					vaultBundleName: []byte(`{"vault":"ok"}`),
				})
				return nil, nil
			}

			desired := fastletapi.SandboxDesiredSpec{Image: testOCIFullRef}
			limits := fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"}
			if tc.checkpoint {
				desired.Restore = &fastletapi.RestoreSpec{ManifestRef: testOCIDigestRef, ArtifactDigest: testOCIDigestHex}
			}
			if tc.rootfsOnly {
				desired.Image = testOCIDigestRef
				desired.RootfsBootDigest = testOCIDigestHex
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
			assert.Empty(t, prepared.RootfsSource.Ref, "OCI joint attachment must not populate separate RootfsSource")

			assert.Equal(t, cmdline, prepared.Boot.KernelCmdline)
			if tc.pci {
				assert.Equal(t, engineMetaBoolTrue, prepared.Boot.EngineMetadata[EngineMetadataPCIEnabled])
			} else {
				assert.NotContains(t, prepared.Boot.EngineMetadata, EngineMetadataPCIEnabled)
			}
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

func TestArtifactStoreOCIAttemptFenceAfterRestart(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	store1 := h.newStore()

	gen1 := artifactTestIdentity("sb-fenced", 1, 1)
	gen2 := artifactTestIdentity("sb-fenced", 2, 1)
	h.fsb.onCreate = func(_ context.Context, sandboxID string, _ []string) ([]byte, error) {
		seedOCISandboxHome(t, h.ociRoot, h.vmmDir, sandboxID, "/dev/ublkb71", testBootManifestDoc(t, false, nil), false, nil)
		return nil, nil
	}

	cfg := fastletapi.RuntimeSandboxConfig{
		Identity: gen2,
		Desired:  fastletapi.SandboxDesiredSpec{Image: testOCIFullRef},
		Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
	}
	source, err := store1.ResolveBoot(context.Background(), cfg)
	require.NoError(t, err)
	_, err = store1.PrepareBoot(context.Background(), testVMRef(gen2), source, cfg)
	require.NoError(t, err)

	home := filepath.Join(h.ociRoot, "sandboxes", gen2.SandboxUID)
	fencePath := filepath.Join(h.ociRoot, "attempts", gen2.SandboxUID+".json")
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
	unownedHome := seedOCISandboxHome(t, h.ociRoot, h.vmmDir, unowned.SandboxUID, "/dev/ublkb72", testBootManifestDoc(t, false, nil), false, nil)
	err = store2.ReleaseBoot(context.Background(), testVMRef(unowned))
	require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
	assert.DirExists(t, unownedHome)
}

// The node agent binds a completed request ID to the Fastlet Pod that sent it,
// so a Sandbox that moves to another Pod on the same node must not be
// released under the request ID its first Pod already used.
func TestArtifactStoreNativeUnpinRequestIDIsScopedToFastletPod(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	seedNativeCacheEntry(t, h.stateRoot, testNativeImageRef, testBootManifestDoc(t, false, nil), false, true)

	for attempt, podUID := range []string{"pod-a", "pod-b"} {
		store := h.newStore(func(c *ArtifactStoreConfig) { c.PodUID = podUID })
		id := artifactTestIdentity("sb-moved", 1, int64(attempt+1))
		id.FastletPodUID = podUID
		cfg := fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: testNativeImageRef},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
		}
		source, err := store.ResolveBoot(context.Background(), cfg)
		require.NoError(t, err)
		_, err = store.PrepareBoot(context.Background(), testVMRef(id), source, cfg)
		require.NoError(t, err)
		require.NoError(t, store.ReleaseBoot(context.Background(), testVMRef(id)))
	}

	require.Len(t, h.agent.unpinReqs, 2)
	assert.NotEqual(t, h.agent.unpinReqs[0], h.agent.unpinReqs[1])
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
		require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName),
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
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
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

		decoded, err := artifacts.DecodeVMManifest(h.ociPub.lastManifest)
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

func TestArtifactStoreOCIPackOwnerAndCustomStagingCleanup(t *testing.T) {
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
		require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))

		artifact := directvm.BootArtifact{
			SnapshotID: snapID,
			Kind:       fastletapi.SnapshotKindTemplate,
			Mode:       fastletapi.SnapshotModeFull,
			StagingDir: staging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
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
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
		})
		require.ErrorIs(t, err, directvm.ErrIdentityMismatch)
		assert.Zero(t, h.fsb.callCount(), "fsb-vm pack must not run when .pack-owner.json belongs to another Pod")
	})
}

func TestArtifactStoreOCIRecordPublishingRetryAndOwnerRepack(t *testing.T) {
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
		require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))

		artifact := directvm.BootArtifact{
			SnapshotID: snapID,
			Kind:       fastletapi.SnapshotKindTemplate,
			Mode:       fastletapi.SnapshotModeFull,
			StagingDir: staging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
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

		store.oci.publishingMu.Lock()
		tasks := store.oci.publishingTasks
		store.oci.publishingMu.Unlock()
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
		require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))

		// RecordPublishing without SnapshotIdentity packs the ownerless manifest first.
		artifact := directvm.BootArtifact{
			SnapshotID: snapID,
			Kind:       fastletapi.SnapshotKindCheckpoint,
			Mode:       fastletapi.SnapshotModeFull,
			StagingDir: staging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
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

		decoded, err := artifacts.DecodeVMManifest(h.ociPub.lastManifest)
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
		source := directvm.ArtifactRef{Ref: testOCIFullRef, Digest: testOCIDigestHex, Provider: ArtifactProviderOCI}

		home := seedOCISandboxHome(t, h.ociRoot, h.vmmDir, id.SandboxUID, "/dev/ublkb77", testBootManifestDoc(t, false, nil), false, nil)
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
		source := directvm.ArtifactRef{Ref: testOCIFullRef, Provider: ArtifactProviderOCI}

		// Mirror fsb-vm persisting rootfs_device.config before Add returned (empty dev_path).
		home := filepath.Join(h.ociRoot, "sandboxes", id.SandboxUID)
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
		source := directvm.ArtifactRef{Ref: testOCIFullRef, Provider: ArtifactProviderOCI}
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
				home := filepath.Join(h.ociRoot, "sandboxes", id.SandboxUID)
				require.NoError(t, os.MkdirAll(home, 0o750))
				if !tc.omitState {
					require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), []byte(tc.stateBody), 0o600))
				}
				source := directvm.ArtifactRef{Ref: testOCIFullRef, Provider: ArtifactProviderOCI}
				err := store.RecoverBoot(context.Background(), testVMRef(id), source, nil)
				require.Error(t, err, "corrupt durable fsb-vm state must fail closed")
			})
		}
	})

	t.Run("oci-non-nil-prepared-verifies-recorded-device", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()
		id := artifactTestIdentity("sb-verify-prep", 1, 1)
		source := directvm.ArtifactRef{Ref: testOCIFullRef, Provider: ArtifactProviderOCI}
		seedOCISandboxHome(t, h.ociRoot, h.vmmDir, id.SandboxUID, "/dev/ublkb55", testBootManifestDoc(t, false, nil), false, nil)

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
//    (b) OCI Full restore -> same-Pod restart (JSON drops RootfsCutter) ->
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
		source := directvm.ArtifactRef{Ref: testOCIFullRef, Digest: testOCIDigestHex, Provider: ArtifactProviderOCI}
		home := seedOCISandboxHome(t, h.ociRoot, h.vmmDir, id.SandboxUID, "/dev/ublkb61", testBootManifestDoc(t, false, nil), false, nil)

		require.NoError(t, instStore.Commit(context.Background(), directvm.InstanceRecord{
			Attempt:   testVMRef(id),
			Config:    fastletapi.RuntimeSandboxConfig{Identity: id, Desired: fastletapi.SandboxDesiredSpec{Image: testOCIFullRef}},
			Phase:     directvm.InstancePhasePreparing,
			Source:    source,
			Prepared:  nil, // Lost before persistence!
			CreatedAt: time.Now().Unix(),
		}))

		recovered, err := coord.Recover(context.Background())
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
			seedOCISandboxHome(t, h.ociRoot, h.vmmDir, sandboxID, "/dev/ublkb88", testBootManifestDoc(t, false, nil), false, nil)
			return nil, nil
		}

		ctx := context.Background()
		_, err = coord.EnsureSandbox(ctx, &fastletapi.EnsureSandboxInput{
			Sandbox: fastletapi.RuntimeSandboxConfig{
				Identity: id,
				Desired:  fastletapi.SandboxDesiredSpec{Image: testOCIFullRef},
				Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
			},
		})
		require.NoError(t, err)
		assert.Zero(t, storage.prepareCalls, "OCI joint attachment must not use InstanceStorage.Prepare")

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

		// Capture RootfsOnly from this OCI Full-restored instance; VMMState.Capture invokes spec.CutRootFS.
		vmm.onCapture = func(capCtx context.Context, spec directvm.CaptureSpec) (directvm.BootArtifact, error) {
			require.NotNil(t, spec.CutRootFS)
			cutRef, cutErr := spec.CutRootFS(capCtx, spec.StagingDir)
			require.NoError(t, cutErr)
			require.Equal(t, ArtifactProviderOCI, cutRef.Provider)
			require.FileExists(t, filepath.Join(spec.StagingDir, ocitemplate.RootfsUpperName))
			require.FileExists(t, filepath.Join(spec.StagingDir, ocitemplate.UpperDataName))
			require.FileExists(t, filepath.Join(spec.StagingDir, ocitemplate.UpperIndexName))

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
		assert.True(t, strings.HasPrefix(res.ManifestRef, ocitemplate.Prefix))
		assert.NotEmpty(t, res.ArtifactDigest)
		assert.True(t, onPubSawTaskFile, ".publish-task.json must be durable before OnPublishing fires")
		assert.True(t, onPubInfo.LocalConsumable)
		assert.Equal(t, res.ManifestRef, onPubInfo.ManifestRef)
		assert.Equal(t, res.ArtifactDigest, onPubInfo.ArtifactDigest)
		assert.Zero(t, storage.cutCalls, "InstanceStorage cutter must not be invoked for OCI joint disk")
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
		h.ociPub.pushFailTimes = 2
		store := h.newStore()

		snapID := "snap-oci-ckpt"
		staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
		require.NoError(t, os.MkdirAll(staging, 0o700))

		owner := artifacts.CheckpointOwner{SandboxUID: "sb-ckpt", Namespace: "tenant-a"}
		doc := testBootManifestDoc(t, false, nil) // omit checkpoint initially to test owner stamping
		raw, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName),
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
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
			SizeBytes:        4096,
		}

		recorded, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)
		assert.True(t, recorded.LocalConsumable)
		assert.True(t, isProvisionalOCICheckpointRef(recorded.ManifestRef))
		assert.NotEmpty(t, recorded.ArtifactDigest)
		assert.FileExists(t, filepath.Join(staging, publishTaskFileName))
		assert.Empty(t, h.fsb.subcommands(), "provisional checkpoint RecordPublishing must not run fsb-vm pack or cache-checkpoint synchronously")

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
		assert.True(t, strings.HasPrefix(published.Ref, ocitemplate.Prefix))
		assert.NotEqual(t, recorded.ManifestRef, published.Ref)
		assert.NotEmpty(t, published.Digest)
		assert.True(t, published.LocalConsumable)
		assert.DirExists(t, filepath.Join(staging, ".cache-pins"))
		assert.Equal(t, 3, h.ociPub.pushCalls, "transient push errors on locally pinned checkpoint must retry")
		assert.True(t, store.HasRetainedPublishingPin(snapID))

		// Verify PublishedRemotely=true and packed_pinned persisted in .publish-task.json.
		taskRaw, err := os.ReadFile(filepath.Join(staging, publishTaskFileName))
		require.NoError(t, err)
		var task persistedPublishTask
		require.NoError(t, json.Unmarshal(taskRaw, &task))
		assert.Equal(t, publishTaskStagePackedPinned, task.Stage)
		assert.True(t, task.PublishedRemotely)
		assert.Equal(t, recorded.ManifestRef, task.ProvisionalRef)

		// Reject wrong checkpoint owner and non-empty templateName.
		_, err = store.PublishCheckpoint(context.Background(), artifacts.CheckpointOwner{SandboxUID: "other", Namespace: "tenant-a"}, directvm.BootArtifact{
			SnapshotID: "snap-bad-owner", StagingDir: staging, Rootfs: directvm.ArtifactRef{Provider: ArtifactProviderOCI},
		})
		require.Error(t, err)
		_, err = store.PublishCheckpoint(context.Background(), owner, directvm.BootArtifact{
			SnapshotID: "snap-bad-tpl", TemplateName: "forbidden", StagingDir: staging, Rootfs: directvm.ArtifactRef{Provider: ArtifactProviderOCI},
		})
		require.ErrorIs(t, err, ErrInvalidConfig)

		// Verify graceful shutdown during provisional checkpoint preserves staging and .publish-task.json.
		shutSnapID := "snap-oci-shutdown"
		shutStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, shutSnapID)
		require.NoError(t, os.MkdirAll(shutStaging, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(shutStaging, snapshotManifestName), manifestBytes, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(shutStaging, ocitemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))
		shutArt := directvm.BootArtifact{
			SnapshotID:       shutSnapID,
			SnapshotIdentity: snapIdentity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			Mode:             fastletapi.SnapshotModeFull,
			StagingDir:       shutStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
			SizeBytes:        4096,
		}
		shutRecorded, err := store.RecordPublishing(context.Background(), shutArt)
		require.NoError(t, err)
		shutCtx, cancelShut := context.WithCancelCause(context.Background())
		cancelShut(runtimecontract.ErrFastletShutdown)
		_, err = store.PublishCheckpoint(shutCtx, owner, shutRecorded)
		require.Error(t, err)
		assert.FileExists(t, filepath.Join(shutStaging, publishTaskFileName), "shutdown must preserve .publish-task.json for restart recovery")
	})

	t.Run("native-record-publishing-pins-locally-and-template-checkpoint-publish", func(t *testing.T) {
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

		// Degraded path: a prepare failure keeps the legacy passthrough
		// semantics (LocalConsumable=false, no task record, no local pin).
		degradeStaging := makeStagedNative("snap-nat-degrade", false)
		h.agent.prepareErr = errors.New("prepare rejected")
		degradeArtifact := directvm.BootArtifact{
			SnapshotID:   "snap-nat-degrade",
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: "app-degrade",
			StagingDir:   degradeStaging,
			Rootfs:       directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:    2048,
		}
		degradeRecorded, err := store.RecordPublishing(context.Background(), degradeArtifact)
		require.NoError(t, err)
		assert.False(t, degradeRecorded.LocalConsumable)
		assert.Empty(t, degradeRecorded.ManifestRef)
		assert.NoFileExists(t, filepath.Join(degradeStaging, publishTaskFileName))
		pubDegrade, err := store.PublishTemplate(context.Background(), "app-degrade", degradeRecorded)
		require.NoError(t, err)
		assert.False(t, pubDegrade.LocalConsumable)
		assert.NoDirExists(t, degradeStaging, "degraded publish still removes staging")
		assert.FileExists(t, filepath.Join(h.stateRoot, imageCacheDir, imageKey("app-degrade"), rootfsImageName),
			"degraded publish keeps the post-upload cache commit")
		h.agent.prepareErr = nil

		// Local path: RecordPublishing derives the deterministic identity,
		// links the staged set into the image cache, and persists the
		// durable task record — all before any upload.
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
		require.True(t, recorded.LocalConsumable)
		prepared, err := nativePublishIdentity(tplStaging)
		require.NoError(t, err)
		assert.Equal(t, prepared.ManifestRef, recorded.ManifestRef)
		assert.Equal(t, prepared.ArtifactDigest, recorded.ArtifactDigest)
		assert.DirExists(t, tplStaging, "staging must stay intact for the upload after the local pin")
		assert.FileExists(t, filepath.Join(tplStaging, publishTaskFileName))
		cacheRootfs := filepath.Join(h.stateRoot, imageCacheDir, imageKey("app-v2"), rootfsImageName)
		assert.FileExists(t, cacheRootfs)
		stagingInfo, err := os.Stat(filepath.Join(tplStaging, publishedRootfsName))
		require.NoError(t, err)
		cacheInfo, err := os.Stat(cacheRootfs)
		require.NoError(t, err)
		assert.True(t, os.SameFile(stagingInfo, cacheInfo), "pre-publish commit must hardlink staging into the cache")

		h.agent.prepareErr = errors.New("prepare must not run again during publish")
		pubTpl, err := store.PublishTemplate(context.Background(), "app-v2", recorded)
		require.NoError(t, err)
		assert.Equal(t, ArtifactProviderNative, pubTpl.Provider)
		assert.Equal(t, prepared.ManifestRef, pubTpl.Ref, "publish must land at the advertised reference")
		assert.Equal(t, prepared.ArtifactDigest, pubTpl.Digest)
		assert.Equal(t, fastletapi.SnapshotModeFull, pubTpl.Mode)
		assert.Equal(t, int64(2048), pubTpl.SizeBytes)
		assert.True(t, pubTpl.LocalConsumable)
		// A locally pinned upload retains staging with PublishedRemotely
		// recorded so an ack-window restart recovers AlreadyPublished; the
		// retained files are hardlinks into the cache (no extra disk).
		assert.DirExists(t, tplStaging, "published local tasks retain staging until the control-plane ack")
		assert.FileExists(t, cacheRootfs)
		taskRaw, err := os.ReadFile(filepath.Join(tplStaging, publishTaskFileName))
		require.NoError(t, err)
		var doneTask persistedPublishTask
		require.NoError(t, json.Unmarshal(taskRaw, &doneTask))
		assert.True(t, doneTask.PublishedRemotely)
		h.agent.prepareErr = nil

		// Checkpoint path: the identity is stamped with the owner before the
		// prepare, and the pinned cache carries the same stamped manifest.
		ckptStaging := makeStagedNative("snap-nat-ckpt", false)
		owner := artifacts.CheckpointOwner{SandboxUID: "sb-nat-1", Namespace: "tenant-a"}
		ckptRecorded, err := store.RecordPublishing(context.Background(), directvm.BootArtifact{
			SnapshotID:       "snap-nat-ckpt",
			SnapshotIdentity: &fastletapi.SnapshotIdentity{SnapshotUID: "ckpt-uid", Namespace: "tenant-a", Name: "ck", Sandbox: fastletapi.SandboxIdentity{SandboxUID: "sb-nat-1"}},
			Kind:             fastletapi.SnapshotKindCheckpoint,
			StagingDir:       ckptStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:        1024,
		})
		require.NoError(t, err)
		require.True(t, ckptRecorded.LocalConsumable)
		pubCkpt, err := store.PublishCheckpoint(context.Background(), owner, ckptRecorded)
		require.NoError(t, err)
		assert.Equal(t, ArtifactProviderNative, pubCkpt.Provider)
		assert.Equal(t, ckptRecorded.ManifestRef, pubCkpt.Ref)
		assert.True(t, pubCkpt.LocalConsumable)
		require.Len(t, h.agent.publishCalls, 3)
		assert.Equal(t, "template", h.agent.publishCalls[1].kind)
		assert.Equal(t, "app-v2", h.agent.publishCalls[1].key)
		assert.Equal(t, "checkpoint", h.agent.publishCalls[2].kind)
		assert.Empty(t, h.agent.publishCalls[2].key, "checkpoint publication must never write a template index")

		// Committed local checkpoint cache must carry the stamped owner.
		ckptCacheManifest := cachedManifestPath(h.stateRoot, artifacts.CheckpointReference(pubCkpt.Digest))
		raw, err := os.ReadFile(ckptCacheManifest)
		require.NoError(t, err)
		decoded, err := artifacts.DecodeVMManifest(raw)
		require.NoError(t, err)
		require.NotNil(t, decoded.Platform.Checkpoint)
		assert.Equal(t, owner, *decoded.Platform.Checkpoint)
	})

	t.Run("native-recovered-publishing-task-resumes-upload", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()

		staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, "snap-nat-recover")
		require.NoError(t, os.MkdirAll(staging, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(staging, publishedRootfsName), []byte("staged-rootfs"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(staging, vmstateSnapshotName), []byte("staged-vmstate"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(staging, memorySnapshotName), []byte("staged-memory"), 0o640))
		doc := testBootManifestDoc(t, false, nil)
		doc["files"] = map[string]any{
			publishedRootfsName: map[string]any{"sha256": strings.Repeat("a", 64), "sizeBytes": 13},
		}
		raw, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
		prepared, err := nativePublishIdentity(staging)
		require.NoError(t, err)

		// Pre-publish cache commit: the recovered task stays locally
		// consumable across the restart.
		require.NoError(t, func() error {
			_, err := commitSnapshotCacheFiles(h.stateRoot, "app-recover", prepared.ArtifactDigest, staging, true, nil, nil)
			return err
		}())

		// A crash before the record leaves an orphan to sweep; with the
		// record the task reconstructs as locally consumable.
		orphan := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, "snap-nat-orphan")
		require.NoError(t, os.MkdirAll(orphan, 0o700))
		record := persistedPublishTask{
			Provider:       ArtifactProviderNative,
			SnapshotID:     "snap-nat-recover",
			Kind:           fastletapi.SnapshotKindTemplate,
			Mode:           fastletapi.SnapshotModeFull,
			TemplateName:   "app-recover",
			ProducerPodUID: h.podUID,
			ManifestRef:    prepared.ManifestRef,
			ArtifactDigest: prepared.ArtifactDigest,
		}
		require.NoError(t, writePublishTaskAtomic(staging, record))

		recovered, err := store.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		var nativeTask *runtimecontract.RecoveredPublishingTask
		for i := range recovered {
			if recovered[i].SnapshotID == "snap-nat-recover" {
				nativeTask = &recovered[i]
			}
		}
		require.NotNil(t, nativeTask, "native publishing task must be reconstructed")
		assert.True(t, nativeTask.LocalConsumable)
		assert.Equal(t, prepared.ManifestRef, nativeTask.Result.ManifestRef)
		assert.NoDirExists(t, orphan, "abandoned staging without a record must be swept")

		// Resume finishes the idempotent upload, flips the record to
		// PublishedRemotely, and enrolls staging in the shared PostPublishPinTTL
		// retention lifecycle so a lost ack cannot pin bytes forever.
		ttlStore := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.PostPublishPinTTL = 40 * time.Millisecond
			cfg.NativePublishRetryInitial = time.Millisecond
			cfg.NativePublishRetryMax = 2 * time.Millisecond
		})
		_, err = ttlStore.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		result, err := ttlStore.ResumePublishingTask(context.Background(), "snap-nat-recover")
		require.NoError(t, err)
		assert.Equal(t, prepared.ManifestRef, result.ManifestRef)
		assert.Equal(t, prepared.ArtifactDigest, result.ArtifactDigest)
		assert.True(t, ttlStore.HasRetainedPublishingPin("snap-nat-recover"), "resumed upload must enroll in retained-pin TTL lifecycle")
		assert.DirExists(t, staging)
		assert.FileExists(t, filepath.Join(h.stateRoot, imageCacheDir, imageKey("app-recover"), rootfsImageName))
		resumedRaw, err := os.ReadFile(filepath.Join(staging, publishTaskFileName))
		require.NoError(t, err)
		var resumedTask persistedPublishTask
		require.NoError(t, json.Unmarshal(resumedRaw, &resumedTask))
		assert.True(t, resumedTask.PublishedRemotely)
		// A restart inside the ack window reconstructs an AlreadyPublished
		// task instead of resuming (or stranding) the upload.
		recovered, err = store.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		var ackedTask *runtimecontract.RecoveredPublishingTask
		for i := range recovered {
			if recovered[i].SnapshotID == "snap-nat-recover" {
				ackedTask = &recovered[i]
			}
		}
		require.NotNil(t, ackedTask)
		assert.True(t, ackedTask.AlreadyPublished)
		assert.True(t, ackedTask.LocalConsumable)
		assert.Eventually(t, func() bool {
			_, statErr := os.Stat(staging)
			return errors.Is(statErr, os.ErrNotExist)
		}, time.Second, 10*time.Millisecond, "resumed native staging must expire after PostPublishPinTTL if unacknowledged")

		// A non-shutdown terminal failure (retry exhaustion) reclaims staging
		// and drops the recovered map entry so pins cannot leak.
		failStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, "snap-nat-resume-fail")
		require.NoError(t, os.MkdirAll(failStaging, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(failStaging, publishedRootfsName), []byte("staged-rootfs"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(failStaging, snapshotManifestName), raw, 0o600))
		failRecord := record
		failRecord.SnapshotID = "snap-nat-resume-fail"
		failRecord.TemplateName = "app-resume-fail"
		require.NoError(t, writePublishTaskAtomic(failStaging, failRecord))
		retryStore := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.NativePublishRetryInitial = time.Millisecond
			cfg.NativePublishRetryMax = 2 * time.Millisecond
		})
		_, err = retryStore.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		h.agent.publishErr = errors.New("permanent store error")
		_, err = retryStore.ResumePublishingTask(context.Background(), "snap-nat-resume-fail")
		require.Error(t, err)
		assert.NoDirExists(t, failStaging, "non-shutdown terminal resume failure must reclaim staging")
		assert.False(t, retryStore.native.hasRecoveredPublishingTask("snap-nat-resume-fail"))
		h.agent.publishErr = nil

		// Digest drift on resume also reclaims staging and drops the entry.
		driftStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, "snap-nat-resume-drift")
		require.NoError(t, os.MkdirAll(driftStaging, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(driftStaging, publishedRootfsName), []byte("staged-rootfs"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(driftStaging, snapshotManifestName), raw, 0o600))
		driftRecord := record
		driftRecord.SnapshotID = "snap-nat-resume-drift"
		driftRecord.ArtifactDigest = strings.Repeat("f", 64)
		require.NoError(t, writePublishTaskAtomic(driftStaging, driftRecord))
		_, err = retryStore.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		_, err = retryStore.ResumePublishingTask(context.Background(), "snap-nat-resume-drift")
		require.Error(t, err)
		assert.NoDirExists(t, driftStaging, "digest drift during resume must reclaim staging")
		assert.False(t, retryStore.native.hasRecoveredPublishingTask("snap-nat-resume-drift"))

		// Graceful shutdown during resume preserves staging for the next restart.
		shutStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, "snap-nat-resume-shutdown")
		require.NoError(t, os.MkdirAll(shutStaging, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(shutStaging, publishedRootfsName), []byte("staged-rootfs"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(shutStaging, snapshotManifestName), raw, 0o600))
		shutRecord := record
		shutRecord.SnapshotID = "snap-nat-resume-shutdown"
		require.NoError(t, writePublishTaskAtomic(shutStaging, shutRecord))
		shutCtx, cancelShut := context.WithCancelCause(context.Background())
		h.agent.publishErr = errors.New("interrupted by shutdown")
		shutStore := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.AgentClient = &shutdownAfterFirstPublish{AgentClient: h.agent, cancel: cancelShut}
			cfg.NativePublishRetryInitial = time.Millisecond
			cfg.NativePublishRetryMax = 2 * time.Millisecond
		})
		_, err = shutStore.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		_, err = shutStore.ResumePublishingTask(shutCtx, "snap-nat-resume-shutdown")
		require.Error(t, err)
		assert.DirExists(t, shutStaging, "ErrFastletShutdown must preserve staging for restart recovery")
		h.agent.publishErr = nil

		// A broken staging (manifest lost) invalidates LocalConsumable and
		// reclaims the staging instead of resuming.
		broken := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, "snap-nat-broken")
		require.NoError(t, os.MkdirAll(broken, 0o700))
		brokenRecord := record
		brokenRecord.SnapshotID = "snap-nat-broken"
		brokenRecord.TemplateName = "app-broken"
		require.NoError(t, writePublishTaskAtomic(broken, brokenRecord))
		recovered, err = store.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		var brokenTask *runtimecontract.RecoveredPublishingTask
		for i := range recovered {
			if recovered[i].SnapshotID == "snap-nat-broken" {
				brokenTask = &recovered[i]
			}
		}
		require.NotNil(t, brokenTask)
		assert.False(t, brokenTask.LocalConsumable)
		assert.Equal(t, "PublishingArtifactCorrupted", brokenTask.FailedReason)
		assert.NoDirExists(t, broken)
	})

	t.Run("native-pinned-upload-retries-and-preserves-staging-on-shutdown", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.NativePublishRetryInitial = time.Millisecond
			cfg.NativePublishRetryMax = 2 * time.Millisecond
		})

		makeStaged := func(snapID string) string {
			dir := filepath.Join(h.stateRoot, snapshotStagingDir, snapID)
			require.NoError(t, os.MkdirAll(dir, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, publishedRootfsName), []byte("staged-rootfs"), 0o640))
			require.NoError(t, os.WriteFile(filepath.Join(dir, vmstateSnapshotName), []byte("staged-vmstate"), 0o640))
			require.NoError(t, os.WriteFile(filepath.Join(dir, memorySnapshotName), []byte("staged-memory"), 0o640))
			doc := testBootManifestDoc(t, false, nil)
			doc["files"] = map[string]any{
				publishedRootfsName: map[string]any{"sha256": strings.Repeat("a", 64), "sizeBytes": 13},
			}
			raw, err := json.Marshal(doc)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, snapshotManifestName), raw, 0o600))
			return dir
		}

		// A locally pinned checkpoint retries transient upload failures and
		// succeeds: the source VM is already released, so a single attempt
		// would turn a transient error into CheckpointPublishLost.
		retryStaging := makeStaged("snap-nat-retry")
		identity := &fastletapi.SnapshotIdentity{SnapshotUID: "ckpt-retry", Namespace: "tenant-a", Name: "ck", Sandbox: fastletapi.SandboxIdentity{SandboxUID: "sb-retry"}}
		recorded, err := store.RecordPublishing(context.Background(), directvm.BootArtifact{
			SnapshotID:       "snap-nat-retry",
			SnapshotIdentity: identity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			StagingDir:       retryStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:        1024,
		})
		require.NoError(t, err)
		require.True(t, recorded.LocalConsumable)
		h.agent.publishFailTimes = 2
		published, err := store.PublishCheckpoint(context.Background(), artifacts.CheckpointOwner{SandboxUID: "sb-retry", Namespace: "tenant-a"}, recorded)
		require.NoError(t, err, "pinned checkpoint uploads must retry transient agent failures")
		require.True(t, published.LocalConsumable)
		require.Len(t, h.agent.publishCalls, 3, "two transient failures plus the successful attempt")
		assert.DirExists(t, retryStaging, "published local tasks retain staging for ack-window recovery")

		// A graceful Fastlet shutdown during the upload preserves staging
		// and the durable record for startup recovery; the task stays
		// Publishing and the controller observes the Pod loss separately.
		shutdownStaging := makeStaged("snap-nat-shutdown")
		shutdownRecorded, err := store.RecordPublishing(context.Background(), directvm.BootArtifact{
			SnapshotID:       "snap-nat-shutdown",
			SnapshotIdentity: identity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			StagingDir:       shutdownStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:        1024,
		})
		require.NoError(t, err)
		require.True(t, shutdownRecorded.LocalConsumable)
		h.agent.publishErr = errors.New("agent unreachable mid-upload")
		shutdownCtx, cancelShutdown := context.WithCancelCause(context.Background())
		// The shutdown lands mid-upload: the first attempt fails, then the
		// worker context is canceled with ErrFastletShutdown.
		shutdownStore := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.AgentClient = &shutdownAfterFirstPublish{AgentClient: h.agent, cancel: cancelShutdown}
			cfg.NativePublishRetryInitial = time.Millisecond
			cfg.NativePublishRetryMax = 2 * time.Millisecond
		})
		_, err = shutdownStore.PublishCheckpoint(shutdownCtx, artifacts.CheckpointOwner{SandboxUID: "sb-retry", Namespace: "tenant-a"}, shutdownRecorded)
		require.Error(t, err)
		assert.DirExists(t, shutdownStaging, "shutdown must preserve staging, the task record, and the pins")
		assert.FileExists(t, filepath.Join(shutdownStaging, publishTaskFileName))
		shutdownCalls := 0
		for _, call := range h.agent.publishCalls {
			if strings.HasSuffix(call.dir, "snap-nat-shutdown") {
				shutdownCalls++
			}
		}
		assert.Equal(t, 1, shutdownCalls, "a canceled upload stops at the in-flight attempt")

		// A non-shutdown terminal failure removes staging (unpinning the
		// cache entry) so a failed attempt cannot leak pinned bytes.
		failStaging := makeStaged("snap-nat-fail")
		failRecorded, err := store.RecordPublishing(context.Background(), directvm.BootArtifact{
			SnapshotID:       "snap-nat-fail",
			SnapshotIdentity: identity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			StagingDir:       failStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:        1024,
		})
		require.NoError(t, err)
		require.True(t, failRecorded.LocalConsumable)
		_, err = store.PublishCheckpoint(context.Background(), artifacts.CheckpointOwner{SandboxUID: "sb-retry", Namespace: "tenant-a"}, failRecorded)
		require.Error(t, err)
		assert.NoDirExists(t, failStaging, "terminal upload failures reclaim staging")
		h.agent.publishErr = nil

		// Degraded tasks keep the single-attempt legacy behavior.
		degradeStaging := makeStaged("snap-nat-single")
		h.agent.prepareErr = errors.New("prepare rejected")
		degraded, err := store.RecordPublishing(context.Background(), directvm.BootArtifact{
			SnapshotID:       "snap-nat-single",
			SnapshotIdentity: identity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			StagingDir:       degradeStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:        1024,
		})
		require.NoError(t, err)
		require.False(t, degraded.LocalConsumable)
		h.agent.prepareErr = nil
		h.agent.publishErr = errors.New("store unavailable")
		_, err = store.PublishCheckpoint(context.Background(), artifacts.CheckpointOwner{SandboxUID: "sb-retry", Namespace: "tenant-a"}, degraded)
		require.Error(t, err)
		degradeCalls := 0
		for _, call := range h.agent.publishCalls {
			if strings.HasSuffix(call.dir, "snap-nat-single") {
				degradeCalls++
			}
		}
		assert.Equal(t, 1, degradeCalls, "degraded tasks must not retry")
		assert.NoDirExists(t, degradeStaging)
		h.agent.publishErr = nil

		// A lost control-plane acknowledgment cannot pin multi-GiB staging
		// forever: the shared post-publish TTL eventually unpins the bulky
		// hardlinked files while keeping only the lightweight .publish-task.json
		// checkpoint recovery handle (NonLocal=true) alive.
		ttlStore := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.PostPublishPinTTL = 20 * time.Millisecond
			cfg.NativePublishRetryInitial = time.Millisecond
			cfg.NativePublishRetryMax = 2 * time.Millisecond
		})
		ttlStaging := makeStaged("snap-nat-ttl")
		ttlRecorded, err := ttlStore.RecordPublishing(context.Background(), directvm.BootArtifact{
			SnapshotID:       "snap-nat-ttl",
			SnapshotIdentity: identity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			StagingDir:       ttlStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:        1024,
		})
		require.NoError(t, err)
		require.True(t, ttlRecorded.LocalConsumable)
		_, err = ttlStore.PublishCheckpoint(context.Background(), artifacts.CheckpointOwner{SandboxUID: "sb-retry", Namespace: "tenant-a"}, ttlRecorded)
		require.NoError(t, err)
		assert.FileExists(t, filepath.Join(ttlStaging, publishedRootfsName), "completed staging is retained for the acknowledgment window")
		assert.Eventually(t, func() bool {
			if ttlStore.HasRetainedPublishingPin("snap-nat-ttl") {
				return false
			}
			_, statErr := os.Stat(filepath.Join(ttlStaging, publishedRootfsName))
			return errors.Is(statErr, os.ErrNotExist)
		}, time.Second, 10*time.Millisecond, "the post-publish TTL must release retained native hardlink pins when no ack arrives")
		assert.FileExists(t, filepath.Join(ttlStaging, publishTaskFileName), "checkpoint recovery handle survives pin TTL expiry")
	})

	t.Run("native-resolve-local-only-miss-fails-deterministically", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		onNotReadyCalled := false
		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.OnImageNotReady = func(context.Context, string, *fastletapi.RestoreSpec) {
				onNotReadyCalled = true
			}
		})
		_, err := store.ResolveBoot(context.Background(), fastletapi.RuntimeSandboxConfig{
			Desired: fastletapi.SandboxDesiredSpec{
				Image:     "missing-native-template",
				LocalOnly: true,
			},
		})
		require.ErrorIs(t, err, runtimecontract.ErrLocalArtifactUnavailable)
		assert.False(t, onNotReadyCalled, "LocalOnly misses must fail immediately instead of triggering background pull")
	})

	t.Run("native-stalled-upload-bounded-by-detached-publish-ceiling", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		staller := &stallingPublishAgent{AgentClient: h.agent}
		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.AgentClient = staller
			cfg.NativePublishRetryInitial = time.Millisecond
			cfg.NativePublishRetryMax = 2 * time.Millisecond
			cfg.NativePublishMaxDuration = 40 * time.Millisecond
		})

		makeStaged := func(dir string) {
			require.NoError(t, os.MkdirAll(dir, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, publishedRootfsName), []byte("staged-rootfs"), 0o640))
			require.NoError(t, os.WriteFile(filepath.Join(dir, vmstateSnapshotName), []byte("staged-vmstate"), 0o640))
			require.NoError(t, os.WriteFile(filepath.Join(dir, memorySnapshotName), []byte("staged-memory"), 0o640))
			doc := testBootManifestDoc(t, false, nil)
			doc["files"] = map[string]any{
				publishedRootfsName: map[string]any{"sha256": strings.Repeat("a", 64), "sizeBytes": 13},
			}
			raw, err := json.Marshal(doc)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, snapshotManifestName), raw, 0o600))
		}

		// Live publish: stalled PUT is aborted at NativePublishMaxDuration and
		// staging is reclaimed instead of pinning bytes indefinitely.
		liveStaging := filepath.Join(h.stateRoot, snapshotStagingDir, "snap-nat-stall-live")
		makeStaged(liveStaging)
		identity := &fastletapi.SnapshotIdentity{SnapshotUID: "ckpt-stall", Namespace: "tenant-a", Name: "ck", Sandbox: fastletapi.SandboxIdentity{SandboxUID: "sb-stall"}}
		recorded, err := store.RecordPublishing(context.Background(), directvm.BootArtifact{
			SnapshotID:       "snap-nat-stall-live",
			SnapshotIdentity: identity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			StagingDir:       liveStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:        1024,
		})
		require.NoError(t, err)
		require.True(t, recorded.LocalConsumable)
		_, err = store.PublishCheckpoint(context.Background(), artifacts.CheckpointOwner{SandboxUID: "sb-stall", Namespace: "tenant-a"}, recorded)
		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, 1, staller.calls, "ceiling expiry must abort without retrying after deadline")
		assert.NoDirExists(t, liveStaging, "ceiling-aborted live publish must reclaim staging")

		// Recovered resume: stalled PUT is also bounded by NativePublishMaxDuration.
		resumeStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, "snap-nat-stall-resume")
		makeStaged(resumeStaging)
		prepared, err := nativePublishIdentity(resumeStaging)
		require.NoError(t, err)
		require.NoError(t, writePublishTaskAtomic(resumeStaging, persistedPublishTask{
			Provider:       ArtifactProviderNative,
			SnapshotID:     "snap-nat-stall-resume",
			Kind:           fastletapi.SnapshotKindCheckpoint,
			Mode:           fastletapi.SnapshotModeFull,
			ProducerPodUID: h.podUID,
			ManifestRef:    prepared.ManifestRef,
			ArtifactDigest: prepared.ArtifactDigest,
		}))
		_, err = store.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		staller.calls = 0
		_, err = store.ResumePublishingTask(context.Background(), "snap-nat-stall-resume")
		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, 1, staller.calls)
		assert.NoDirExists(t, resumeStaging, "ceiling-aborted resume must reclaim staging")
	})

	t.Run("native-checkpoint-recovery-handle-and-generation-fence", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()

		sbID := artifactTestIdentity("sb-nat-recover", 2, 3)
		snapID := "snap-nat-recover"
		snapUID := "ckpt-nat-recover-uid"
		ckptStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
		require.NoError(t, os.MkdirAll(ckptStaging, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(ckptStaging, publishedRootfsName), []byte("staged-rootfs"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(ckptStaging, vmstateSnapshotName), []byte("staged-vmstate"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(ckptStaging, memorySnapshotName), []byte("staged-memory"), 0o640))
		doc := testBootManifestDoc(t, false, nil)
		doc["files"] = map[string]any{
			publishedRootfsName: map[string]any{"sha256": strings.Repeat("b", 64), "sizeBytes": 13},
		}
		rawDoc, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(ckptStaging, snapshotManifestName), rawDoc, 0o600))

		owner := artifacts.CheckpointOwner{SandboxUID: sbID.SandboxUID, Namespace: sbID.Namespace}
		snapIdentity := &fastletapi.SnapshotIdentity{
			SnapshotUID: snapUID,
			Namespace:   sbID.Namespace,
			Name:        snapID,
			Sandbox:     sbID,
		}
		pubCkpt, err := store.PublishCheckpoint(context.Background(), owner, directvm.BootArtifact{
			SnapshotID:       snapID,
			SnapshotIdentity: snapIdentity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			StagingDir:       ckptStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:        2048,
		})
		require.NoError(t, err)
		assert.False(t, pubCkpt.LocalConsumable)

		// Bulky staging files must be pruned while .publish-task.json survives for restart recovery.
		assert.FileExists(t, filepath.Join(ckptStaging, publishTaskFileName))
		assert.NoFileExists(t, filepath.Join(ckptStaging, publishedRootfsName))
		assert.NoFileExists(t, filepath.Join(ckptStaging, memorySnapshotName))

		// Simulate same-Pod restart with a fresh ArtifactStore instance.
		restarted := h.newStore()
		tasks, err := restarted.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		assert.Equal(t, *snapIdentity, tasks[0].Identity)
		assert.Equal(t, snapID, tasks[0].SnapshotID)
		assert.Equal(t, fastletapi.SnapshotKindCheckpoint, tasks[0].Kind)
		assert.True(t, tasks[0].AlreadyPublished)
		assert.False(t, tasks[0].LocalConsumable)
		assert.Equal(t, pubCkpt.Ref, tasks[0].Result.ManifestRef)
		assert.Equal(t, pubCkpt.Digest, tasks[0].Result.ArtifactDigest)

		// Generation-fenced handle lookup matches only the owning claim and checkpoint.
		hasHandle, err := restarted.HasCheckpointRecoveryHandle(context.Background(), sbID, snapUID)
		require.NoError(t, err)
		assert.True(t, hasHandle)

		staleGen := sbID
		staleGen.InstanceGeneration++
		hasHandle, err = restarted.HasCheckpointRecoveryHandle(context.Background(), staleGen, snapUID)
		require.NoError(t, err)
		assert.False(t, hasHandle)

		staleAttempt := sbID
		staleAttempt.AssignmentAttempt++
		hasHandle, err = restarted.HasCheckpointRecoveryHandle(context.Background(), staleAttempt, snapUID)
		require.NoError(t, err)
		assert.False(t, hasHandle)

		hasHandle, err = restarted.HasCheckpointRecoveryHandle(context.Background(), sbID, "other-ckpt-uid")
		require.NoError(t, err)
		assert.False(t, hasHandle)

		// DeleteSnapshotStaging acknowledges and removes the recovery handle.
		require.NoError(t, restarted.DeleteSnapshotStaging(context.Background(), snapID))
		assert.NoDirExists(t, ckptStaging)
		hasHandle, err = restarted.HasCheckpointRecoveryHandle(context.Background(), sbID, snapUID)
		require.NoError(t, err)
		assert.False(t, hasHandle)

		// An active (pre-upload, PublishedRemotely=false) native checkpoint
		// persisted by RecordPublishing must also be recognized by
		// HasCheckpointRecoveryHandle so same-Pod restart recovery does not
		// thaw a paused source VM while the native Publishing task survives.
		activeSnapID := "snap-nat-active"
		activeSnapUID := "ckpt-nat-active-uid"
		activeStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, activeSnapID)
		require.NoError(t, os.MkdirAll(activeStaging, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(activeStaging, publishedRootfsName), []byte("staged-rootfs"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(activeStaging, vmstateSnapshotName), []byte("staged-vmstate"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(activeStaging, memorySnapshotName), []byte("staged-memory"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(activeStaging, snapshotManifestName), rawDoc, 0o600))
		activeIdentity := &fastletapi.SnapshotIdentity{
			SnapshotUID: activeSnapUID,
			Namespace:   sbID.Namespace,
			Name:        activeSnapID,
			Sandbox:     sbID,
		}
		activeRecorded, err := store.RecordPublishing(context.Background(), directvm.BootArtifact{
			SnapshotID:       activeSnapID,
			SnapshotIdentity: activeIdentity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			StagingDir:       activeStaging,
			Rootfs:           directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:        2048,
		})
		require.NoError(t, err)
		require.True(t, activeRecorded.LocalConsumable)

		restartedActive := h.newStore()
		hasActive, err := restartedActive.HasCheckpointRecoveryHandle(context.Background(), sbID, activeSnapUID)
		require.NoError(t, err)
		assert.True(t, hasActive, "active native checkpoint publishing record must keep paused source fenced across restart")

		hasStaleActive, err := restartedActive.HasCheckpointRecoveryHandle(context.Background(), staleGen, activeSnapUID)
		require.NoError(t, err)
		assert.False(t, hasStaleActive)

		// Removing the staged manifest invalidates the active native handle.
		require.NoError(t, os.Remove(filepath.Join(activeStaging, snapshotManifestName)))
		hasCorruptActive, err := restartedActive.HasCheckpointRecoveryHandle(context.Background(), sbID, activeSnapUID)
		require.NoError(t, err)
		assert.False(t, hasCorruptActive, "native checkpoint handle without staged manifest is not recoverable")
	})

	t.Run("checkpoint-recovery-handle-survives-cache-pin-ttl-expiry", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.PostPublishPinTTL = 25 * time.Millisecond
		})

		ociID := artifactTestIdentity("sb-oci-ttl", 1, 1)
		ociSnapID := "snap-oci-ttl"
		ociSnapUID := "ckpt-oci-ttl-uid"
		natID := artifactTestIdentity("sb-nat-ttl", 1, 1)
		natSnapID := "snap-nat-ttl"
		natSnapUID := "ckpt-nat-ttl-uid"

		// Seed live paused source sandbox state before PublishCheckpoint arms the
		// 25ms PostPublishPinTTL orphan-GC timer on natSnapID; otherwise gcRetainedHandle
		// can fire under -race before state.json exists and delete natStaging.
		for _, pair := range []struct {
			id      fastletapi.SandboxIdentity
			snapUID string
		}{
			{id: ociID, snapUID: ociSnapUID},
			{id: natID, snapUID: natSnapUID},
		} {
			sbDir := filepath.Join(h.stateRoot, sandboxStateDir, pair.id.SandboxUID)
			require.NoError(t, os.MkdirAll(sbDir, 0o750))
			require.NoError(t, saveState(sbDir, &SandboxState{
				Config: fastletapi.RuntimeSandboxConfig{Identity: pair.id},
				Phase:  "running",
				Direct: &directInstanceEnvelope{PausedForCheckpoint: pair.snapUID},
			}))
		}

		// 1. OCI PublishedRemotely checkpoint: pin TTL expires .cache-pins and
		// pin budget, while keeping .publish-task.json (NonLocal=true) intact
		// until explicit DeleteSnapshotStaging.
		ociStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, ociSnapID)
		require.NoError(t, os.MkdirAll(filepath.Join(ociStaging, ".cache-pins"), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(ociStaging, ".cache-pins", "blob.pin"), []byte("pin"), 0o600))
		ociDigest := strings.Repeat("d", 64)
		ociRef := "oci://r.example/ns/ckpt@sha256:" + ociDigest
		ociRecord := persistedPublishTask{
			Identity: fastletapi.SnapshotIdentity{
				SnapshotUID: ociSnapUID,
				Namespace:   ociID.Namespace,
				Name:        ociSnapID,
				Sandbox:     ociID,
			},
			SnapshotID:        ociSnapID,
			Kind:              fastletapi.SnapshotKindCheckpoint,
			Mode:              fastletapi.SnapshotModeFull,
			ProducerPodUID:    h.podUID,
			SizeBytes:         4096,
			PinBytes:          4096,
			ArtifactDigest:    ociDigest,
			Published:         &ocitemplate.PublishedCheckpoint{Reference: ociRef},
			PublishedRemotely: true,
		}
		require.NoError(t, writePublishTaskAtomic(ociStaging, ociRecord))

		// 2. Native non-local checkpoint: retainPublishedHandle arms the
		// PostPublishPinTTL orphan-GC timer, which must preserve the handle
		// while the source sandbox remains paused.
		natStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, natSnapID)
		require.NoError(t, os.MkdirAll(natStaging, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(natStaging, publishedRootfsName), []byte("rootfs"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(natStaging, vmstateSnapshotName), []byte("vmstate"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(natStaging, memorySnapshotName), []byte("memory"), 0o640))
		doc := testBootManifestDoc(t, false, nil)
		doc["files"] = map[string]any{
			publishedRootfsName: map[string]any{"sha256": strings.Repeat("e", 64), "sizeBytes": 6},
		}
		rawDoc, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(natStaging, snapshotManifestName), rawDoc, 0o600))
		_, err = store.PublishCheckpoint(context.Background(), artifacts.CheckpointOwner{
			SandboxUID: natID.SandboxUID,
			Namespace:  natID.Namespace,
		}, directvm.BootArtifact{
			SnapshotID: natSnapID,
			SnapshotIdentity: &fastletapi.SnapshotIdentity{
				SnapshotUID: natSnapUID,
				Namespace:   natID.Namespace,
				Name:        natSnapID,
				Sandbox:     natID,
			},
			Kind:       fastletapi.SnapshotKindCheckpoint,
			StagingDir: natStaging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderNative},
			SizeBytes:  1024,
		})
		require.NoError(t, err)

		// Recover OCI published task to arm its 25ms PostPublishPinTTL timer.
		_, err = store.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		assert.True(t, store.HasRetainedPublishingPin(ociSnapID))

		require.Eventually(t, func() bool {
			if store.HasRetainedPublishingPin(ociSnapID) {
				return false
			}
			_, statErr := os.Stat(filepath.Join(ociStaging, ".cache-pins"))
			return errors.Is(statErr, os.ErrNotExist)
		}, 2*time.Second, 10*time.Millisecond, "OCI cache pin and .cache-pins directory must expire after PostPublishPinTTL")

		// Cache pins are gone, but both checkpoint recovery handles survive on disk
		// because both source sandboxes remain paused for their checkpoints.
		assert.NoDirExists(t, filepath.Join(ociStaging, ".cache-pins"))
		assert.FileExists(t, filepath.Join(ociStaging, publishTaskFileName))
		assert.FileExists(t, filepath.Join(natStaging, publishTaskFileName))

		restarted := h.newStore()
		hasOCI, err := restarted.HasCheckpointRecoveryHandle(context.Background(), ociID, ociSnapUID)
		require.NoError(t, err)
		assert.True(t, hasOCI, "OCI checkpoint recovery handle must survive cache-pin TTL expiry")
		hasNat, err := restarted.HasCheckpointRecoveryHandle(context.Background(), natID, natSnapUID)
		require.NoError(t, err)
		assert.True(t, hasNat, "native checkpoint recovery handle must survive past PostPublishPinTTL")

		tasks, err := restarted.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.Len(t, tasks, 2)
		for _, task := range tasks {
			assert.True(t, task.AlreadyPublished)
			assert.False(t, task.LocalConsumable, "expired OCI and native handles must recover as non-local")
		}

		// Once natID's source sandbox is deleted, startup recovery sweeps its
		// orphaned non-local handle while preserving ociID's live paused handle.
		require.NoError(t, os.RemoveAll(filepath.Join(h.stateRoot, sandboxStateDir, natID.SandboxUID)))
		gcStore := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.PostPublishPinTTL = 25 * time.Millisecond
		})
		recoveredAfterDelete, err := gcStore.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.Len(t, recoveredAfterDelete, 1, "orphaned non-local handle for deleted source must be swept on startup")
		assert.Equal(t, ociSnapID, recoveredAfterDelete[0].SnapshotID)
		assert.NoDirExists(t, natStaging)
		assert.FileExists(t, filepath.Join(ociStaging, publishTaskFileName))

		// Once ociID's source sandbox is also deleted, the periodic GC timer reclaims ociStaging.
		require.NoError(t, os.RemoveAll(filepath.Join(h.stateRoot, sandboxStateDir, ociID.SandboxUID)))
		require.Eventually(t, func() bool {
			_, statErr := os.Stat(ociStaging)
			return errors.Is(statErr, os.ErrNotExist)
		}, 2*time.Second, 10*time.Millisecond, "non-local handle must be GC'd once source sandbox is deleted")
	})

	t.Run("recover-publishing-tasks-fails-closed-on-transient-read-error", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore()
		badStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, "snap-read-err")
		// Creating .publish-task.json as a directory forces a non-ENOENT read error.
		require.NoError(t, os.MkdirAll(filepath.Join(badStaging, publishTaskFileName), 0o700))

		_, err := store.RecoverPublishingTasks(context.Background())
		require.Error(t, err, "transient .publish-task.json read error must fail RecoverPublishingTasks closed")
	})

	t.Run("failed-oci-checkpoint-upload-retains-ownership-handle-for-restart", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		h.ociPub.pushErr = errors.New("registry 503 unavailable")
		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.OCIPushRetryInitial = time.Millisecond
			cfg.OCIPushRetryMax = 2 * time.Millisecond
			cfg.OCIPublishMaxDuration = 10 * time.Millisecond
		})

		sbID := artifactTestIdentity("sb-oci-push-fail", 1, 1)
		snapID := "snap-oci-push-fail"
		snapUID := "ckpt-oci-push-fail-uid"
		staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
		require.NoError(t, os.MkdirAll(staging, 0o700))
		rawDoc, err := json.Marshal(testBootManifestDoc(t, false, nil))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), rawDoc, 0o600))

		owner := artifacts.CheckpointOwner{SandboxUID: sbID.SandboxUID, Namespace: sbID.Namespace}
		snapIdentity := &fastletapi.SnapshotIdentity{
			SnapshotUID: snapUID,
			Namespace:   sbID.Namespace,
			Name:        snapID,
			Sandbox:     sbID,
		}
		recorded, err := store.RecordPublishing(context.Background(), directvm.BootArtifact{
			SnapshotID:       snapID,
			SnapshotIdentity: snapIdentity,
			Kind:             fastletapi.SnapshotKindCheckpoint,
			Mode:             fastletapi.SnapshotModeFull,
			StagingDir:       staging,
			Rootfs: directvm.ArtifactRef{
				Provider: ArtifactProviderOCI,
				Ref:      testOCIFullRef,
			},
			SizeBytes: 2048,
		})
		require.NoError(t, err)
		require.True(t, recorded.LocalConsumable)

		// Seed live paused source sandbox state.
		sbDir := filepath.Join(h.stateRoot, sandboxStateDir, sbID.SandboxUID)
		require.NoError(t, os.MkdirAll(sbDir, 0o750))
		require.NoError(t, saveState(sbDir, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{Identity: sbID},
			Phase:  "running",
			Direct: &directInstanceEnvelope{PausedForCheckpoint: snapUID},
		}))

		_, pubErr := store.PublishCheckpoint(context.Background(), owner, recorded)
		require.Error(t, pubErr)

		// Failed checkpoint upload must preserve a lightweight ownership handle
		// while removing bulky .cache-pins so restart keeps the VM paused.
		assert.FileExists(t, filepath.Join(staging, publishTaskFileName))
		assert.NoDirExists(t, filepath.Join(staging, ".cache-pins"))

		restarted := h.newStore()
		hasHandle, err := restarted.HasCheckpointRecoveryHandle(context.Background(), sbID, snapUID)
		require.NoError(t, err)
		assert.True(t, hasHandle, "failed checkpoint upload must keep a recovery handle while source remains paused")

		tasks, err := restarted.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		assert.Equal(t, snapUID, tasks[0].Identity.SnapshotUID)
		assert.Equal(t, "PublishingUploadFailed", tasks[0].FailedReason)
		assert.NotEmpty(t, tasks[0].FailedMessage)
		assert.False(t, tasks[0].LocalConsumable)

		// Once source sandbox is deleted, startup recovery sweeps the failed handle.
		require.NoError(t, os.RemoveAll(sbDir))
		afterDelete := h.newStore()
		tasks, err = afterDelete.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		assert.Empty(t, tasks)
		assert.NoDirExists(t, staging)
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
		ociEnabled       string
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
			ociEnabled: "true",
			vmmDir:     firecrackervmm.DefaultDir,
			provider:   ArtifactProviderOCI,
			sourceRef:  testOCIFullRef,
			vmmVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull,
			},
		},
		{
			name:       "oci-rootfs-only-qualified-vmm-passes",
			ociEnabled: "true",
			vmmDir:     firecrackervmm.DefaultDir,
			provider:   ArtifactProviderOCI,
			sourceRef:  testOCIFullRef,
			vmmVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly,
			},
		},
		{
			name:       "oci-rootfs-only-wrong-vmm-version-rejected",
			ociEnabled: "true",
			vmmDir:     firecrackervmm.DefaultDir,
			provider:   ArtifactProviderOCI,
			sourceRef:  testOCIFullRef,
			vmmVersion: "1.16.1",
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly,
			},
			wantErr:       runtimecontract.ErrSnapshotUnsupported,
			wantErrSubstr: managedRootfsCaptureVersion,
		},
		{
			name:       "oci-disabled-rejected",
			ociEnabled: "false",
			vmmDir:     firecrackervmm.DefaultDir,
			provider:   ArtifactProviderOCI,
			sourceRef:  testOCIFullRef,
			vmmVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull,
			},
			wantErr:       ErrInvalidConfig,
			wantErrSubstr: "FAST_SANDBOX_OCI_ENABLED=true",
		},
		{
			name:       "native-full-missing-template-name-rejected",
			ociEnabled: "true",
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
			ociEnabled:       "true",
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
			ociEnabled:       "true",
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
			ociEnabled:       "true",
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
			ociEnabled: "true",
			provider:   ArtifactProviderNative,
			sourceRef:  testNativeImageRef,
			input: &runtimecontract.SnapshotInput{
				SandboxID: baseID.SandboxUID, Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeFull,
			},
		},
		{
			name:       "checkpoint-rejects-rootfs-only",
			ociEnabled: "true",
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
			ociEnabled: "true",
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
			t.Setenv("FAST_SANDBOX_OCI_ENABLED", tc.ociEnabled)
			t.Setenv(ociSnapshotRepositoryEnv, "")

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

func TestArtifactStoreReviewRegressions(t *testing.T) {
	t.Run("rootfs_only_prepare_boot_populates_boot_compatibility", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		seedNativeCacheEntry(t, h.stateRoot, testNativeImageRef, testBootManifestDoc(t, true, nil), true, true)

		hostCPU := artifacts.CPUIdentity{
			Vendor:    "AuthenticAMD",
			Family:    25,
			Model:     17,
			Stepping:  1,
			ModelName: "AMD EPYC Host B",
		}
		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.HostCPUIdentity = func() artifacts.CPUIdentity { return hostCPU }
			cfg.HostKernelRelease = func() string { return "6.6.42-host-b" }
		})

		cfg := fastletapi.RuntimeSandboxConfig{
			Identity: artifactTestIdentity("sb-compat", 1, 1),
			Desired:  fastletapi.SandboxDesiredSpec{Image: testNativeImageRef},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
		}
		src, err := store.ResolveBoot(context.Background(), cfg)
		require.NoError(t, err)

		prepared, err := store.PrepareBoot(context.Background(), directvm.VMRef{Identity: cfg.Identity}, src, cfg)
		require.NoError(t, err)
		require.Equal(t, directvm.BootKindRootfsOnly, prepared.Boot.Kind)

		rawCompat := prepared.Boot.EngineMetadata[engineMetaBootCompatibility]
		require.NotEmpty(t, rawCompat)
		var compat artifacts.SnapshotCompatibility
		require.NoError(t, json.Unmarshal([]byte(rawCompat), &compat))
		assert.Equal(t, "AuthenticAMD", compat.Vendor)
		assert.Equal(t, "AMD EPYC Host B", compat.CPUModelName)
		assert.Equal(t, "6.6.42-host-b", compat.HostKernel)
		assert.Equal(t, managedRootfsCaptureVersion, compat.FirecrackerVersion)
	})

	t.Run("direct_spill_cleaned_on_pack_failure_prepack_failure_and_delete", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)

		// 1. Pack failure cleans up direct-spill dir.
		h.fsb.packErr = errors.New("simulated pack ENOSPC")
		store := h.newStore()

		manifestBytes, err := json.Marshal(testBootManifestDoc(t, false, nil))
		require.NoError(t, err)
		stagingPackFail := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, "snap-pack-fail")
		require.NoError(t, os.MkdirAll(stagingPackFail, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(stagingPackFail, snapshotManifestName), manifestBytes, 0o640))
		spillPackFail := filepath.Join(spillRoot, "snap-pack-fail")
		require.NoError(t, os.MkdirAll(spillPackFail, 0o750))
		vmstate1 := filepath.Join(spillPackFail, vmstateSnapshotName)
		mem1 := filepath.Join(spillPackFail, memorySnapshotName)
		require.NoError(t, os.WriteFile(vmstate1, []byte("vmstate"), 0o600))
		require.NoError(t, os.WriteFile(mem1, []byte("memory"), 0o600))

		id := artifactTestIdentity("sb-spill", 1, 1)
		snapID := fastletapi.SnapshotIdentity{Sandbox: id, Namespace: id.Namespace}
		_, err = store.PublishTemplate(context.Background(), "tmpl-pack-fail", directvm.BootArtifact{
			SnapshotID:       "snap-pack-fail",
			SnapshotIdentity: &snapID,
			Kind:             fastletapi.SnapshotKindTemplate,
			Mode:             fastletapi.SnapshotModeFull,
			StagingDir:       stagingPackFail,
			ManifestRef:      testOCIFullRef,
			Rootfs:           directvm.ArtifactRef{Ref: testOCIFullRef, Provider: ArtifactProviderOCI, Mode: fastletapi.SnapshotModeFull},
			StateFiles:       &directvm.VMStateFiles{StatePath: vmstate1, MemoryPath: mem1},
		})
		require.Error(t, err)
		assert.NoDirExists(t, spillPackFail, "direct-spill tmpfs dir must be cleaned when fsb-vm pack fails")

		// 2. Pre-pack failure (corrupt manifest) cleans up direct-spill dir.
		h.fsb.packErr = nil
		stagingPreFail := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, "snap-prefail")
		require.NoError(t, os.MkdirAll(stagingPreFail, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(stagingPreFail, snapshotManifestName), []byte("{invalid-json"), 0o640))
		spillPreFail := filepath.Join(spillRoot, "snap-prefail")
		require.NoError(t, os.MkdirAll(spillPreFail, 0o750))
		vmstate2 := filepath.Join(spillPreFail, vmstateSnapshotName)
		require.NoError(t, os.WriteFile(vmstate2, []byte("vmstate"), 0o600))

		_, err = store.PublishTemplate(context.Background(), "tmpl-prefail", directvm.BootArtifact{
			SnapshotID:       "snap-prefail",
			SnapshotIdentity: &snapID,
			Kind:             fastletapi.SnapshotKindTemplate,
			Mode:             fastletapi.SnapshotModeFull,
			StagingDir:       stagingPreFail,
			ManifestRef:      testOCIFullRef,
			Rootfs:           directvm.ArtifactRef{Ref: testOCIFullRef, Provider: ArtifactProviderOCI, Mode: fastletapi.SnapshotModeFull},
			StateFiles:       &directvm.VMStateFiles{StatePath: vmstate2, MemoryPath: filepath.Join(spillPreFail, memorySnapshotName)},
		})
		require.Error(t, err)
		assert.NoDirExists(t, spillPreFail, "direct-spill tmpfs dir must be cleaned on pre-pack failure")

		// 3. DeleteSnapshotStaging removes any remaining spill dir for the snapshot ID.
		spillDel := filepath.Join(spillRoot, "snap-del-spill")
		require.NoError(t, os.MkdirAll(spillDel, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(spillDel, memorySnapshotName), []byte("mem"), 0o600))
		require.NoError(t, store.DeleteSnapshotStaging(context.Background(), "snap-del-spill"))
		assert.NoDirExists(t, spillDel)
	})

	t.Run("recover_publishing_tasks_releases_budget_sweeps_orphans_and_verifies_digests", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)

		stagingRoot := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID)
		blobDigest := strings.Repeat("f", 64)
		blobPath := filepath.Join(h.stateRoot, "oci/blobs/sha256", blobDigest)
		require.NoError(t, os.MkdirAll(filepath.Dir(blobPath), 0o750))
		require.NoError(t, os.WriteFile(blobPath, []byte("blob-bytes"), 0o640))

		// 1. Valid recoverable publishing task.
		validStaging := filepath.Join(stagingRoot, "snap-rec-valid")
		artifactsDir := filepath.Join(validStaging, "artifacts", "snapshot_snap-rec-valid")
		require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "manifest"), 0o750))
		require.NoError(t, os.MkdirAll(filepath.Join(validStaging, ".cache-pins"), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(validStaging, ".cache-pins", blobDigest), []byte("pin"), 0o640))
		manifestBytes, err := json.Marshal(testBootManifestDoc(t, false, nil))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(validStaging, snapshotManifestName), manifestBytes, 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "manifest", "index.json"), []byte(`{}`), 0o640))
		sum := artifacts.SHA256Of(manifestBytes)
		dest := "r.example/templates/base:snap-rec-valid"
		rec := persistedPublishTask{
			Identity:       fastletapi.SnapshotIdentity{Sandbox: artifactTestIdentity("sb-rec", 1, 1), Namespace: "tenant-a"},
			SnapshotID:     "snap-rec-valid",
			Kind:           fastletapi.SnapshotKindCheckpoint,
			Mode:           fastletapi.SnapshotModeFull,
			ProducerPodUID: h.podUID,
			Destination:    dest,
			Source:         testOCIFullRef,
			SizeBytes:      1024,
			PinBytes:       4096,
			ArtifactDigest: sum,
			Published: &ocitemplate.PublishedCheckpoint{
				Reference:          ocitemplate.Prefix + "r.example/templates/base@sha256:" + sum,
				Metadata:           json.RawMessage(`{"oci":{}}`),
				RequiredLocalBlobs: []string{"sha256:" + blobDigest},
			},
		}
		require.NoError(t, writePublishTaskAtomic(validStaging, rec))

		// 2. Abandoned staging without .publish-task.json (with active pack marker + spill).
		orphanStaging := filepath.Join(stagingRoot, "snap-orphan")
		require.NoError(t, os.MkdirAll(orphanStaging, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(orphanStaging, ".pack-resources-active"), []byte("1"), 0o600))
		orphanSpill := filepath.Join(spillRoot, "snap-orphan")
		require.NoError(t, os.MkdirAll(orphanSpill, 0o750))

		// 3. Staging referenced by an active rootfs-capture journal (must be protected).
		activeCaptureStaging := filepath.Join(stagingRoot, "snap-active-capture")
		require.NoError(t, os.MkdirAll(activeCaptureStaging, 0o750))
		activeSBDir := filepath.Join(h.stateRoot, sandboxStateDir, "sb-active-cap")
		require.NoError(t, os.MkdirAll(activeSBDir, 0o750))
		ownerID := artifactTestIdentity("sb-active-cap", 1, 1)
		j, err := newCaptureJournal(filepath.Join(activeSBDir, "rootfs-capture"), captureRecord{
			Backend:     captureBackendNative,
			FileDevice:  1,
			FileInode:   1001,
			Owner:       &ownerID,
			Incarnation: "boot-1/4201/1",
			Device:      "/dev/null",
			Staging:     activeCaptureStaging,
			Request: guestcontrol.Request{
				Protocol:    guestcontrol.Protocol,
				Epoch:       "epoch-active",
				Generation:  1,
				OperationID: "snap-active-capture",
				LeaseMillis: 10000,
			},
		})
		require.NoError(t, err)
		require.NoError(t, j.Record(captureFreezing))

		// 4. Staging belonging to another Pod via .pack-owner.json (must be protected).
		otherPodStaging := filepath.Join(stagingRoot, "snap-other-pod")
		require.NoError(t, os.MkdirAll(otherPodStaging, 0o750))
		otherOwner := artifactTestIdentity("sb-other", 1, 1)
		otherOwner.FastletPodUID = "pod-other"
		require.NoError(t, persistSnapshotOwner(otherPodStaging, otherOwner))

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.StagingRoot = stagingRoot
		})

		// First recovery sweeps only orphanStaging (+ orphanSpill) and registers snap-rec-valid.
		tasks, err := store.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		assert.Equal(t, "snap-rec-valid", tasks[0].SnapshotID)
		assert.NoDirExists(t, orphanStaging, "abandoned staging without .publish-task.json must be swept")
		assert.NoDirExists(t, orphanSpill, "abandoned staging spill must be swept")
		assert.DirExists(t, validStaging)
		assert.DirExists(t, activeCaptureStaging, "staging referenced by active capture journal must survive sweep")
		assert.DirExists(t, otherPodStaging, "other Pod's staging must survive sweep")

		// Calling RecoverPublishingTasks again must not double-count pin budget.
		_, err = store.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		store.oci.publishingMu.Lock()
		assert.Equal(t, 1, store.oci.publishingTasks)
		assert.Equal(t, int64(4096), store.oci.publishingPinnedBytes)
		store.oci.publishingMu.Unlock()

		// ResumePublishingTask uses PreparePublishVerifyDigest (verifyStagingDigest=true).
		res, err := store.ResumePublishingTask(context.Background(), "snap-rec-valid")
		require.NoError(t, err)
		assert.Equal(t, "snap-rec-valid", res.SnapshotID)
		assert.Equal(t, 1, h.ociPub.verifyCalls, "ResumePublishingTask must verify staging blob digests")

		// Re-recover another task and delete it via DeleteSnapshotStaging before Resume:
		// budget and staging must be released cleanly.
		delStaging := filepath.Join(stagingRoot, "snap-rec-del")
		delArtifactsDir := filepath.Join(delStaging, "artifacts", "snapshot_snap-rec-del")
		require.NoError(t, os.MkdirAll(filepath.Join(delArtifactsDir, "manifest"), 0o750))
		require.NoError(t, os.MkdirAll(filepath.Join(delStaging, ".cache-pins"), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(delStaging, ".cache-pins", blobDigest), []byte("pin"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(delStaging, snapshotManifestName), manifestBytes, 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(delArtifactsDir, "manifest", "index.json"), []byte(`{}`), 0o640))
		recDel := rec
		recDel.SnapshotID = "snap-rec-del"
		recDel.PinBytes = 2048
		require.NoError(t, writePublishTaskAtomic(delStaging, recDel))

		store2 := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.StagingRoot = stagingRoot
		})
		tasks2, err := store2.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(tasks2), 1)

		require.NoError(t, store2.DeleteSnapshotStaging(context.Background(), "snap-rec-del"))
		assert.NoDirExists(t, delStaging)
		store2.oci.publishingMu.Lock()
		_, stillRecovered := store2.oci.recoveredPublishes["snap-rec-del"]
		assert.False(t, stillRecovered)
		store2.oci.publishingMu.Unlock()
	})

	t.Run("orphan_sweep_reclaims_publication_owned_without_task_and_fails_closed_on_corrupt_metadata", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		stagingRoot := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID)

		// 1. Journal with Phase=captureRecovered && PublicationOwned=true but NO
		// .publish-task.json (crash during pack/publish before persisting task)
		// must be swept rather than leaking permanently.
		pubOwnedOrphan := filepath.Join(stagingRoot, "snap-pub-owned-orphan")
		require.NoError(t, os.MkdirAll(pubOwnedOrphan, 0o750))
		sbDir := filepath.Join(h.stateRoot, sandboxStateDir, "sb-pub-owned")
		require.NoError(t, os.MkdirAll(sbDir, 0o750))
		ownerID := artifactTestIdentity("sb-pub-owned", 1, 1)
		j, err := newCaptureJournal(filepath.Join(sbDir, "rootfs-capture"), captureRecord{
			Backend:          captureBackendNative,
			FileDevice:       1,
			FileInode:        1002,
			Owner:            &ownerID,
			Incarnation:      "boot-1/4201/2",
			Device:           "/dev/null",
			Staging:          pubOwnedOrphan,
			PublicationOwned: true,
			Request: guestcontrol.Request{
				Protocol:    guestcontrol.Protocol,
				Epoch:       "epoch-pub",
				Generation:  1,
				OperationID: "snap-pub-owned-orphan",
				LeaseMillis: 10000,
			},
		})
		require.NoError(t, err)
		j.record.Phase = captureRecovered
		j.record.PublicationOwned = true
		require.NoError(t, j.persist())

		// 2. Corrupt .pack-owner.json fails closed (must NOT be swept).
		corruptOwnerStaging := filepath.Join(stagingRoot, "snap-corrupt-owner")
		require.NoError(t, os.MkdirAll(corruptOwnerStaging, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(corruptOwnerStaging, ".pack-owner.json"), []byte("{corrupt"), 0o600))

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.StagingRoot = stagingRoot
		})
		_, err = store.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		assert.NoDirExists(t, pubOwnedOrphan, "PublicationOwned journal without .publish-task.json must be swept")
		assert.DirExists(t, corruptOwnerStaging, "corrupt .pack-owner.json must fail closed and be preserved")

		// 3. Corrupt rootfs-capture journal fails closed and skips the entire orphan sweep.
		corruptJournalSB := filepath.Join(h.stateRoot, sandboxStateDir, "sb-corrupt-journal", "rootfs-capture")
		require.NoError(t, os.MkdirAll(corruptJournalSB, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(corruptJournalSB, "journal.json"), []byte("{corrupt"), 0o600))
		unsweptOrphan := filepath.Join(stagingRoot, "snap-preserved-on-journal-err")
		require.NoError(t, os.MkdirAll(unsweptOrphan, 0o750))

		_, err = store.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		assert.DirExists(t, unsweptOrphan, "orphan sweep must skip deletion when capture journal scan fails")
	})
}

func TestArtifactStoreOCISerializesConcurrentCacheCheckpoint(t *testing.T) {
	t.Run("concurrent_record_publishing_preserves_local_consumable", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		var totalCalls atomic.Int32

		// Simulate a strict non-blocking cache-checkpoint lock: any overlap
		// immediately fails with "operation already in progress".
		h.fsb.onCacheCheckpoint = func(_ context.Context, _ []string) ([]byte, error) {
			cur := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			totalCalls.Add(1)
			if cur > 1 {
				return []byte("Error: operation already in progress"), errors.New("exit status 1")
			}
			time.Sleep(20 * time.Millisecond)
			return nil, nil
		}

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.MaxConcurrentPacks = 3
		})
		const concurrency = 3
		artifactsList := make([]directvm.BootArtifact, concurrency)
		owners := make([]artifacts.CheckpointOwner, concurrency)
		for i := range concurrency {
			snapID := fmt.Sprintf("snap-concurrent-%d", i)
			sbID := fmt.Sprintf("sb-concurrent-%d", i)
			staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
			require.NoError(t, os.MkdirAll(staging, 0o700))

			owner := artifacts.CheckpointOwner{SandboxUID: sbID, Namespace: "tenant-a"}
			owners[i] = owner
			doc := testBootManifestDoc(t, false, &owner)
			raw, err := json.Marshal(doc)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName),
				[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))

			artifactsList[i] = directvm.BootArtifact{
				SnapshotID: snapID,
				SnapshotIdentity: &fastletapi.SnapshotIdentity{
					SnapshotUID: fmt.Sprintf("ckpt-uid-%d", i),
					Namespace:   owner.Namespace,
					Name:        fmt.Sprintf("ckpt-%d", i),
					Sandbox:     artifactTestIdentity(sbID, 1, 1),
				},
				Kind:       fastletapi.SnapshotKindCheckpoint,
				Mode:       fastletapi.SnapshotModeFull,
				StagingDir: staging,
				Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
				SizeBytes:  4096,
			}
		}

		recorded := make([]directvm.BootArtifact, concurrency)
		for i := range concurrency {
			var err error
			recorded[i], err = store.RecordPublishing(context.Background(), artifactsList[i])
			require.NoError(t, err, "sandbox %d RecordPublishing failed", i)
			assert.True(t, recorded[i].LocalConsumable, "sandbox %d must preserve LocalConsumable=true", i)
		}

		start := make(chan struct{})
		published := make([]directvm.ArtifactRef, concurrency)
		errs := make([]error, concurrency)
		var wg sync.WaitGroup
		for i := range concurrency {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				published[idx], errs[idx] = store.PublishCheckpoint(context.Background(), owners[idx], recorded[idx])
			}(i)
		}
		close(start)
		wg.Wait()

		for i := range concurrency {
			require.NoError(t, errs[i], "sandbox %d PublishCheckpoint failed", i)
			assert.True(t, published[i].LocalConsumable, "sandbox %d must preserve LocalConsumable=true", i)
			assert.FileExists(t, filepath.Join(artifactsList[i].StagingDir, publishTaskFileName))
			assert.DirExists(t, filepath.Join(artifactsList[i].StagingDir, ".cache-pins"))
		}
		assert.Equal(t, int32(concurrency), totalCalls.Load())
		assert.Equal(t, int32(1), maxInFlight.Load(), "cache-checkpoint invocations must not overlap")
	})

	t.Run("waiting_caller_honors_context_cancellation", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		entered := make(chan struct{})
		release := make(chan struct{})
		h.fsb.onCacheCheckpoint = func(_ context.Context, _ []string) ([]byte, error) {
			close(entered)
			<-release
			return nil, nil
		}
		store := h.newStore()

		makeStaging := func(snapID string) string {
			dir := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
			require.NoError(t, os.MkdirAll(dir, 0o700))
			return dir
		}
		published := &ocitemplate.PublishedCheckpoint{
			Reference: testOCIDigestRef,
			Metadata:  json.RawMessage(`{"oci":{}}`),
		}

		firstDone := make(chan error, 1)
		go func() {
			firstDone <- store.oci.cacheCheckpointWithPin(context.Background(), makeStaging("snap-hold"), "snap-hold", published, "", "")
		}()
		<-entered

		waitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		err := store.oci.cacheCheckpointWithPin(waitCtx, makeStaging("snap-cancel"), "snap-cancel", published, "", "")
		require.ErrorIs(t, err, context.DeadlineExceeded)

		close(release)
		require.NoError(t, <-firstDone)
	})
}

func TestArtifactStoreOCIBoundsConcurrentUploads(t *testing.T) {
	stageCheckpoint := func(t *testing.T, h *artifactStoreTestHarness, store *ArtifactStore, snapID, sbID string) (artifacts.CheckpointOwner, directvm.BootArtifact) {
		t.Helper()
		staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
		require.NoError(t, os.MkdirAll(staging, 0o700))

		owner := artifacts.CheckpointOwner{SandboxUID: sbID, Namespace: "tenant-a"}
		doc := testBootManifestDoc(t, false, &owner)
		raw, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))

		artifact := directvm.BootArtifact{
			SnapshotID: snapID,
			SnapshotIdentity: &fastletapi.SnapshotIdentity{
				SnapshotUID: "ckpt-uid-" + snapID,
				Namespace:   owner.Namespace,
				Name:        "ckpt-" + snapID,
				Sandbox:     artifactTestIdentity(sbID, 1, 1),
			},
			Kind:       fastletapi.SnapshotKindCheckpoint,
			Mode:       fastletapi.SnapshotModeFull,
			StagingDir: staging,
			Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
			SizeBytes:  4096,
		}
		recorded, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)
		require.True(t, recorded.LocalConsumable)
		return owner, recorded
	}

	seedRecoveredTask := func(t *testing.T, h *artifactStoreTestHarness, stagingRoot, snapID, sbID string) {
		t.Helper()
		blobDigest := strings.Repeat("f", 64)
		blobPath := filepath.Join(h.stateRoot, "oci/blobs/sha256", blobDigest)
		require.NoError(t, os.MkdirAll(filepath.Dir(blobPath), 0o750))
		require.NoError(t, os.WriteFile(blobPath, []byte("blob-bytes"), 0o640))

		staging := filepath.Join(stagingRoot, snapID)
		artifactsDir := filepath.Join(staging, "artifacts", "snapshot_"+snapID)
		require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "manifest"), 0o750))
		require.NoError(t, os.MkdirAll(filepath.Join(staging, ".cache-pins"), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(staging, ".cache-pins", blobDigest), []byte("pin"), 0o640))

		owner := artifacts.CheckpointOwner{SandboxUID: sbID, Namespace: "tenant-a"}
		manifestBytes, err := json.Marshal(testBootManifestDoc(t, false, &owner))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), manifestBytes, 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "manifest", "index.json"), []byte(`{}`), 0o640))

		sum := artifacts.SHA256Of(manifestBytes)
		rec := persistedPublishTask{
			Identity:       fastletapi.SnapshotIdentity{Sandbox: artifactTestIdentity(sbID, 1, 1), Namespace: "tenant-a"},
			SnapshotID:     snapID,
			Kind:           fastletapi.SnapshotKindCheckpoint,
			Mode:           fastletapi.SnapshotModeFull,
			ProducerPodUID: h.podUID,
			Destination:    "r.example/templates/base:" + snapID,
			Source:         testOCIFullRef,
			SizeBytes:      1024,
			PinBytes:       4096,
			ArtifactDigest: sum,
			Published: &ocitemplate.PublishedCheckpoint{
				Reference:          ocitemplate.Prefix + "r.example/templates/base@sha256:" + sum,
				Metadata:           json.RawMessage(`{"oci":{}}`),
				RequiredLocalBlobs: []string{"sha256:" + blobDigest},
			},
		}
		require.NoError(t, writePublishTaskAtomic(staging, rec))
	}

	recordMax := func(maxInFlight *atomic.Int32, cur int32) {
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				return
			}
		}
	}

	t.Run("config_and_env_resolution", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		assert.Equal(t, defaultMaxConcurrentOCIUploads, cap(h.newStore().oci.uploadSem))

		t.Setenv(ociMaxConcurrentUploadsEnv, "3")
		assert.Equal(t, 3, cap(h.newStore().oci.uploadSem))

		for _, invalid := range []string{"0", "-1", "abc"} {
			t.Setenv(ociMaxConcurrentUploadsEnv, invalid)
			assert.Equal(t, defaultMaxConcurrentOCIUploads, cap(h.newStore().oci.uploadSem), "invalid env %q must fall back to default", invalid)
		}

		t.Setenv(ociMaxConcurrentUploadsEnv, "1")
		overrideStore := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.MaxConcurrentOCIUploads = 4
		})
		assert.Equal(t, 4, cap(overrideStore.oci.uploadSem), "explicit ArtifactStoreConfig must override env")
	})

	t.Run("finish_publish_bounds_active_uploads_while_preserving_publishing_queue", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		var totalCalls atomic.Int32
		entered := make(chan struct{}, 8)
		release := make(chan struct{})

		h.ociPub.onPush = func(_ context.Context, _ *ocitemplate.PreparedPublish) error {
			cur := inFlight.Add(1)
			defer inFlight.Add(-1)
			recordMax(&maxInFlight, cur)
			totalCalls.Add(1)
			entered <- struct{}{}
			<-release
			return nil
		}

		store := h.newStore()
		require.Equal(t, defaultMaxConcurrentOCIUploads, cap(store.oci.uploadSem))

		const totalTasks = 6
		owners := make([]artifacts.CheckpointOwner, totalTasks)
		recorded := make([]directvm.BootArtifact, totalTasks)
		for i := range totalTasks {
			owners[i], recorded[i] = stageCheckpoint(t, h, store, fmt.Sprintf("snap-bound-%d", i), fmt.Sprintf("sb-bound-%d", i))
		}

		errs := make([]error, totalTasks)
		var wg sync.WaitGroup
		for i := range totalTasks {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = store.PublishCheckpoint(context.Background(), owners[idx], recorded[idx])
			}(i)
		}

		// Wait until the semaphore is full (2 active uploads), then verify no 3rd
		// upload enters while the first 2 are blocked.
		for range defaultMaxConcurrentOCIUploads {
			<-entered
		}
		select {
		case <-entered:
			t.Fatal("more than defaultMaxConcurrentOCIUploads entered PushPrepared concurrently")
		case <-time.After(30 * time.Millisecond):
		}

		close(release)
		wg.Wait()

		for i := range totalTasks {
			require.NoError(t, errs[i], "publish %d failed", i)
		}
		assert.Equal(t, int32(totalTasks), totalCalls.Load())
		assert.Equal(t, int32(defaultMaxConcurrentOCIUploads), maxInFlight.Load())
		assert.Zero(t, len(store.oci.uploadSem), "all upload slots must be released")
	})

	t.Run("shared_semaphore_across_finish_publish_and_resume_publishing_task", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		stagingRoot := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID)
		seedRecoveredTask(t, h, stagingRoot, "snap-shared-rec-0", "sb-shared-rec-0")
		seedRecoveredTask(t, h, stagingRoot, "snap-shared-rec-1", "sb-shared-rec-1")

		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		var totalCalls atomic.Int32
		entered := make(chan struct{}, 8)
		release := make(chan struct{})

		h.ociPub.onPush = func(_ context.Context, _ *ocitemplate.PreparedPublish) error {
			cur := inFlight.Add(1)
			defer inFlight.Add(-1)
			recordMax(&maxInFlight, cur)
			totalCalls.Add(1)
			entered <- struct{}{}
			<-release
			return nil
		}

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.StagingRoot = stagingRoot
			cfg.MaxConcurrentOCIUploads = 2
		})
		recovered, err := store.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.Len(t, recovered, 2)

		liveOwner0, liveArt0 := stageCheckpoint(t, h, store, "snap-shared-live-0", "sb-shared-live-0")
		liveOwner1, liveArt1 := stageCheckpoint(t, h, store, "snap-shared-live-1", "sb-shared-live-1")

		errs := make([]error, 4)
		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			_, errs[0] = store.ResumePublishingTask(context.Background(), "snap-shared-rec-0")
		}()
		go func() {
			defer wg.Done()
			_, errs[1] = store.ResumePublishingTask(context.Background(), "snap-shared-rec-1")
		}()
		go func() {
			defer wg.Done()
			_, errs[2] = store.PublishCheckpoint(context.Background(), liveOwner0, liveArt0)
		}()
		go func() {
			defer wg.Done()
			_, errs[3] = store.PublishCheckpoint(context.Background(), liveOwner1, liveArt1)
		}()

		for range 2 {
			<-entered
		}
		select {
		case <-entered:
			t.Fatal("combined finishPublish and resumePublishingTask exceeded upload concurrency cap")
		case <-time.After(30 * time.Millisecond):
		}

		close(release)
		wg.Wait()

		for i, err := range errs {
			require.NoError(t, err, "task %d failed", i)
		}
		assert.Equal(t, int32(4), totalCalls.Load())
		assert.Equal(t, int32(2), maxInFlight.Load())
		assert.Zero(t, len(store.oci.uploadSem))
	})

	t.Run("waiting_upload_honors_context_cancellation_and_shutdown_without_leaking_slot", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		enteredFirst := make(chan struct{})
		releaseFirst := make(chan struct{})
		var pushCalls atomic.Int32

		h.ociPub.onPush = func(_ context.Context, _ *ocitemplate.PreparedPublish) error {
			call := pushCalls.Add(1)
			if call == 1 {
				close(enteredFirst)
				<-releaseFirst
			}
			return nil
		}

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.MaxConcurrentOCIUploads = 1
		})

		owner1, art1 := stageCheckpoint(t, h, store, "snap-cancel-hold", "sb-cancel-hold")
		owner2, art2 := stageCheckpoint(t, h, store, "snap-cancel-wait", "sb-cancel-wait")
		owner3, art3 := stageCheckpoint(t, h, store, "snap-shutdown-wait", "sb-shutdown-wait")
		owner4, art4 := stageCheckpoint(t, h, store, "snap-after-release", "sb-after-release")

		firstDone := make(chan error, 1)
		go func() {
			_, err := store.PublishCheckpoint(context.Background(), owner1, art1)
			firstDone <- err
		}()
		<-enteredFirst

		// Explicit publishing cancellation while queued aborts promptly without
		// calling PushPrepared and cleans staging.
		ctx2, cancel2 := context.WithCancelCause(context.Background())
		secondDone := make(chan error, 1)
		go func() {
			_, err := store.PublishCheckpoint(ctx2, owner2, art2)
			secondDone <- err
		}()
		time.Sleep(20 * time.Millisecond)
		cancel2(runtimecontract.ErrPublishingCanceled)
		require.ErrorIs(t, <-secondDone, context.Canceled)
		assert.NoDirExists(t, art2.StagingDir, "publishing cancellation must remove staging")

		// Graceful Fastlet shutdown while queued aborts promptly and preserves staging
		// for post-restart recovery.
		ctx3, cancel3 := context.WithCancelCause(context.Background())
		thirdDone := make(chan error, 1)
		go func() {
			_, err := store.PublishCheckpoint(ctx3, owner3, art3)
			thirdDone <- err
		}()
		time.Sleep(20 * time.Millisecond)
		cancel3(runtimecontract.ErrFastletShutdown)
		require.ErrorIs(t, <-thirdDone, context.Canceled)
		assert.DirExists(t, art3.StagingDir, "ErrFastletShutdown while waiting for upload slot must preserve staging")

		assert.Equal(t, int32(1), pushCalls.Load(), "canceled waiters must not invoke PushPrepared")

		close(releaseFirst)
		require.NoError(t, <-firstDone)

		// Subsequent upload acquires the single slot cleanly, proving no slot leak.
		_, err := store.PublishCheckpoint(context.Background(), owner4, art4)
		require.NoError(t, err)
		assert.Equal(t, int32(2), pushCalls.Load())
		assert.Zero(t, len(store.oci.uploadSem))
	})

	t.Run("retry_backoff_releases_upload_slot_for_sibling_upload", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		var firstFailed atomic.Bool
		firstAttemptFailed := make(chan struct{})
		siblingFinished := make(chan struct{})

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.MaxConcurrentOCIUploads = 1
			cfg.OCIPushRetryInitial = 100 * time.Millisecond
			cfg.OCIPushRetryMax = 100 * time.Millisecond
		})

		ownerA, artA := stageCheckpoint(t, h, store, "snap-retry-a", "sb-retry-a")
		ownerB, artB := stageCheckpoint(t, h, store, "snap-retry-b", "sb-retry-b")

		var orderMu sync.Mutex
		var order []string
		h.ociPub.onPush = func(_ context.Context, prepared *ocitemplate.PreparedPublish) error {
			cur := inFlight.Add(1)
			defer inFlight.Add(-1)
			recordMax(&maxInFlight, cur)

			orderMu.Lock()
			if prepared.ArtifactDigest == artA.ArtifactDigest {
				if firstFailed.CompareAndSwap(false, true) {
					order = append(order, "A-fail")
					orderMu.Unlock()
					close(firstAttemptFailed)
					return errors.New("transient registry 503")
				}
				order = append(order, "A-ok")
				orderMu.Unlock()
				return nil
			}
			order = append(order, "B-ok")
			orderMu.Unlock()
			close(siblingFinished)
			return nil
		}

		doneA := make(chan error, 1)
		go func() {
			_, err := store.PublishCheckpoint(context.Background(), ownerA, artA)
			doneA <- err
		}()

		<-firstAttemptFailed
		_, errB := store.PublishCheckpoint(context.Background(), ownerB, artB)
		require.NoError(t, errB)
		<-siblingFinished
		require.NoError(t, <-doneA)

		orderMu.Lock()
		gotOrder := append([]string(nil), order...)
		orderMu.Unlock()
		assert.Equal(t, []string{"A-fail", "B-ok", "A-ok"}, gotOrder, "sibling upload must proceed while failed upload sleeps in retry backoff")
		assert.Equal(t, int32(1), maxInFlight.Load())
		assert.Zero(t, len(store.oci.uploadSem))
	})

	t.Run("waiting_upload_respects_detached_publish_ceiling", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		enteredFirst := make(chan struct{})
		releaseFirst := make(chan struct{})
		var pushCalls atomic.Int32

		h.ociPub.onPush = func(_ context.Context, _ *ocitemplate.PreparedPublish) error {
			if pushCalls.Add(1) == 1 {
				close(enteredFirst)
				<-releaseFirst
			}
			return nil
		}

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.MaxConcurrentOCIUploads = 1
			cfg.OCIPublishMaxDuration = 40 * time.Millisecond
		})

		owner1, art1 := stageCheckpoint(t, h, store, "snap-ceil-hold", "sb-ceil-hold")
		owner2, art2 := stageCheckpoint(t, h, store, "snap-ceil-wait", "sb-ceil-wait")

		firstDone := make(chan error, 1)
		go func() {
			_, err := store.PublishCheckpoint(context.Background(), owner1, art1)
			firstDone <- err
		}()
		<-enteredFirst

		_, err := store.PublishCheckpoint(context.Background(), owner2, art2)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "ceiling")
		assert.Equal(t, int32(1), pushCalls.Load(), "ceiling-expired waiter must not invoke PushPrepared")

		close(releaseFirst)
		<-firstDone
		assert.Zero(t, len(store.oci.uploadSem))
	})
}

func TestOCIArtifactProviderDeleteConcurrencyAndFSBVMMaxProcs(t *testing.T) {
	t.Run("release_unchecked_bounds_concurrent_fsb_vm_deletes", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		assert.Equal(t, defaultMaxConcurrentDeletes, cap(h.newStore().oci.deleteSem))

		const maxConcurrent = 2
		const totalDeletes = 6

		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		var totalCalls atomic.Int32
		entered := make(chan struct{}, totalDeletes)
		release := make(chan struct{})

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.MaxConcurrentDeletes = maxConcurrent
			cfg.RunFSBVM = func(_ context.Context, _ []string, _ []byte) ([]byte, error) {
				cur := inFlight.Add(1)
				defer inFlight.Add(-1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				totalCalls.Add(1)
				entered <- struct{}{}
				<-release
				return nil, nil
			}
		})

		ids := make([]string, totalDeletes)
		for i := range totalDeletes {
			ids[i] = fmt.Sprintf("sb-del-bound-%d", i)
			require.NoError(t, os.MkdirAll(store.oci.sandboxHome(ids[i]), 0o755))
		}

		errs := make([]error, totalDeletes)
		var wg sync.WaitGroup
		for i := range totalDeletes {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				errs[idx] = store.oci.releaseUnchecked(context.Background(), ids[idx])
			}(i)
		}

		for range maxConcurrent {
			<-entered
		}
		select {
		case <-entered:
			t.Fatal("more than MaxConcurrentDeletes entered fsb-vm delete concurrently")
		case <-time.After(30 * time.Millisecond):
		}

		close(release)
		wg.Wait()

		for i := range totalDeletes {
			require.NoError(t, errs[i], "delete %d failed", i)
		}
		assert.Equal(t, int32(totalDeletes), totalCalls.Load())
		assert.Equal(t, int32(maxConcurrent), maxInFlight.Load())
		assert.Zero(t, len(store.oci.deleteSem), "all delete slots must be released")
	})

	t.Run("release_unchecked_cancels_while_waiting_for_slot", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		enteredFirst := make(chan struct{})
		releaseFirst := make(chan struct{})
		var calls atomic.Int32

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.MaxConcurrentDeletes = 1
			cfg.RunFSBVM = func(_ context.Context, _ []string, _ []byte) ([]byte, error) {
				if calls.Add(1) == 1 {
					close(enteredFirst)
					<-releaseFirst
				}
				return nil, nil
			}
		})
		require.NoError(t, os.MkdirAll(store.oci.sandboxHome("sb-del-hold"), 0o755))
		require.NoError(t, os.MkdirAll(store.oci.sandboxHome("sb-del-wait"), 0o755))

		firstDone := make(chan error, 1)
		go func() {
			firstDone <- store.oci.releaseUnchecked(context.Background(), "sb-del-hold")
		}()
		<-enteredFirst

		waitCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		err := store.oci.releaseUnchecked(waitCtx, "sb-del-wait")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, int32(1), calls.Load(), "canceled waiter must not invoke fsb-vm delete")

		require.NoError(t, store.oci.releaseUncheckedRollback(context.Background(), "sb-del-wait"),
			"create-failure rollback must bypass saturated deleteSem")
		assert.Equal(t, int32(2), calls.Load())

		close(releaseFirst)
		require.NoError(t, <-firstDone)
		assert.Zero(t, len(store.oci.deleteSem))

		// Even with an open slot, skip spawning fsb-vm delete when the remaining
		// deadline is too short to finish cleanly (avoids mid-flight SIGKILL).
		tightCtx, tightCancel := context.WithTimeout(context.Background(), minDeleteExecRemaining/2)
		defer tightCancel()
		err = store.oci.releaseUnchecked(tightCtx, "sb-del-wait")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, int32(2), calls.Load(), "tight deadline must skip invoking fsb-vm delete")
		assert.Zero(t, len(store.oci.deleteSem))
	})

	t.Run("new_fsb_vm_command_pins_gomaxprocs_in_env", func(t *testing.T) {
		assert.Equal(t, 1, fsbVMMaxProcs(0))
		assert.Equal(t, 1, fsbVMMaxProcs(1))
		assert.Equal(t, 2, fsbVMMaxProcs(2))
		assert.Equal(t, 4, fsbVMMaxProcs(16))
		assert.Equal(t, 4, fsbVMMaxProcs(168))

		t.Setenv("GOMAXPROCS", "168")
		cmd := newFSBVMCommand(context.Background(), []string{"delete", "sb-1"})
		var found []string
		for _, entry := range cmd.Env {
			if strings.HasPrefix(entry, "GOMAXPROCS=") {
				found = append(found, entry)
			}
		}
		assert.Equal(t, []string{"GOMAXPROCS=" + strconv.Itoa(fsbVMMaxProcs(runtime.GOMAXPROCS(0)))}, found)
	})
}

func TestNativeCheckpointOwnerValidationAlignedWithOCI(t *testing.T) {
	h := newArtifactStoreTestHarness(t)

	const (
		ckptRef = "native-ckpt-owner"
		tplRef  = "native-tpl-non-ckpt"
	)
	ckptOwner := &artifacts.CheckpointOwner{SandboxUID: "sb-owner", Namespace: "tenant-a"}
	ckptDoc := testBootManifestDoc(t, false, ckptOwner)
	_, ckptDigest := seedNativeCacheEntry(t, h.stateRoot, ckptRef, ckptDoc, false, true)

	tplDoc := testBootManifestDoc(t, false, nil)
	_, tplDigest := seedNativeCacheEntry(t, h.stateRoot, tplRef, tplDoc, false, true)

	t.Run("matching owner resumes cleanly", func(t *testing.T) {
		cfg := fastletapi.RuntimeSandboxConfig{
			Identity: artifactTestIdentity("sb-owner", 2, 1),
			Desired: fastletapi.SandboxDesiredSpec{
				Image: tplRef,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    "s3://bucket/checkpoints/ckpt/manifest.json",
					ArtifactDigest: ckptDigest,
				},
			},
		}
		loaded, err := loadAndValidateNativeManifest(h.stateRoot, ckptRef, cfg, true)
		require.NoError(t, err)
		assert.True(t, loaded.present)
		assert.Equal(t, ckptDigest, loaded.digest)
	})

	t.Run("rejects mismatched SandboxUID", func(t *testing.T) {
		cfg := fastletapi.RuntimeSandboxConfig{
			Identity: artifactTestIdentity("sb-other", 2, 1),
			Desired: fastletapi.SandboxDesiredSpec{
				Image: tplRef,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    "s3://bucket/checkpoints/ckpt/manifest.json",
					ArtifactDigest: ckptDigest,
				},
			},
		}
		_, err := loadAndValidateNativeManifest(h.stateRoot, ckptRef, cfg, true)
		require.ErrorIs(t, err, ErrInvalidConfig)
		require.ErrorContains(t, err, "belongs to a different sandbox")
	})

	t.Run("rejects mismatched Namespace", func(t *testing.T) {
		id := artifactTestIdentity("sb-owner", 2, 1)
		id.Namespace = "tenant-b"
		cfg := fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired: fastletapi.SandboxDesiredSpec{
				Image: tplRef,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    "s3://bucket/checkpoints/ckpt/manifest.json",
					ArtifactDigest: ckptDigest,
				},
			},
		}
		_, err := loadAndValidateNativeManifest(h.stateRoot, ckptRef, cfg, true)
		require.ErrorIs(t, err, ErrInvalidConfig)
		require.ErrorContains(t, err, "belongs to a different sandbox")
	})

	t.Run("rejects booting checkpoint manifest without Desired.Restore", func(t *testing.T) {
		cfg := fastletapi.RuntimeSandboxConfig{
			Identity: artifactTestIdentity("sb-owner", 1, 1),
			Desired:  fastletapi.SandboxDesiredSpec{Image: ckptRef},
		}
		_, err := loadAndValidateNativeManifest(h.stateRoot, ckptRef, cfg, true)
		require.ErrorIs(t, err, ErrInvalidConfig)
		require.ErrorContains(t, err, "belongs to a different sandbox")
	})

	t.Run("rejects restoring non-checkpoint template manifest", func(t *testing.T) {
		cfg := fastletapi.RuntimeSandboxConfig{
			Identity: artifactTestIdentity("sb-owner", 2, 1),
			Desired: fastletapi.SandboxDesiredSpec{
				Image: tplRef,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    "s3://bucket/templates/tpl/manifest.json",
					ArtifactDigest: tplDigest,
				},
			},
		}
		_, err := loadAndValidateNativeManifest(h.stateRoot, tplRef, cfg, true)
		require.ErrorIs(t, err, ErrInvalidConfig)
		require.ErrorContains(t, err, "not a checkpoint")
	})
}

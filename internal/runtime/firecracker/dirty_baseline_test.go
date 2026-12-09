package firecracker

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

type dirtyBaselineHarness struct {
	stateRoot     string
	ociRoot       string
	uid           string
	identity      fastletapi.SandboxIdentity
	sandboxDir    string
	server        *vmmFakeServer
	store         *FileInstanceStore
	engine        *VMMEngine
	artifacts     *ArtifactStore
	bootBaseLayer oci.Descriptor
	ckptRepo      string

	probeMu    sync.Mutex
	probeCalls []probeCallRecord
	probeFn    func(ctx context.Context, repository string, blobs []oci.Descriptor) (bool, error)

	publishMu      sync.Mutex
	localConsume   bool
	packSquashTo   *oci.Descriptor
	snapVsizeBytes int64
	lastPrepared   map[string]*ocitemplate.PreparedPublish
}

type probeCallRecord struct {
	repository string
	digests    []string
}

func newDirtyBaselineHarness(t *testing.T) *dirtyBaselineHarness {
	return newDirtyBaselineHarnessWithRepo(t, "registry.example.com/checkpoints/live")
}

func newDirtyBaselineHarnessWithRepo(t *testing.T, ckptRepo string) *dirtyBaselineHarness {
	t.Helper()
	t.Setenv("FAST_SANDBOX_DISABLE_DIFF_MEMORY_SNAPSHOT", "")
	t.Setenv(ociSnapshotRepositoryEnv, ckptRepo)

	prevProbe := probeSparseHoleDir
	probeSparseHoleDir = func(string) bool { return true }
	t.Cleanup(func() { probeSparseHoleDir = prevProbe })

	stateRoot := t.TempDir()
	ociRoot := filepath.Join(stateRoot, "oci-pod")
	uid := "sb-live-diff"
	identity := fastletapi.SandboxIdentity{
		SandboxUID:         uid,
		Namespace:          "default",
		Name:               "sb-live-diff",
		FastletPodUID:      "pod-1",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-1",
		RouteGeneration:    1,
	}

	baseBlob := []byte("golden-template-base-snapfiles")
	bootBaseLayer := oci.Descriptor{
		MediaType: ocitemplate.OverlayBDLayerMediaType,
		Digest:    digest.FromBytes(baseBlob),
		Size:      int64(len(baseBlob)),
	}
	const bootVsizeBytes int64 = 4 << 30

	// Seed fsb-vm boot attachment layout (rootfs upper + shared snapfiles parent).
	ociHome := filepath.Join(ociRoot, "sandboxes", uid)
	sharedKey := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	sharedHome := filepath.Join(ociRoot, "sandboxes", ".snapfiles", sharedKey)
	require.NoError(t, os.MkdirAll(filepath.Join(ociHome, "upper"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(ociHome, "mnt"), 0o750))
	require.NoError(t, os.MkdirAll(sharedHome, 0o750))

	upperData := filepath.Join(ociHome, "upper", "writable_data")
	upperIndex := filepath.Join(ociHome, "upper", "writable_index")
	require.NoError(t, os.WriteFile(upperData, []byte("upper-data"), 0o600))
	require.NoError(t, os.WriteFile(upperIndex, []byte("upper-index"), 0o600))

	rootfsCfg, err := json.Marshal(map[string]any{
		"repoBlobUrl": "https://registry.example.com/v2/templates/base/blobs",
		"lowers": []map[string]any{
			{"digest": digest.FromString("rootfs-base").String(), "size": 1024},
		},
		"upper": map[string]any{
			"data":  upperData,
			"index": upperIndex,
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(ociHome, "rootfs.config.v1.json"), rootfsCfg, 0o600))

	fsbState, err := json.Marshal(map[string]any{
		"sandbox_id":            uid,
		"shared_snapfiles":      sharedKey,
		"snapfiles_base_layers": 1,
		"snapfiles_vsize_bytes": bootVsizeBytes,
		"rootfs_base_layers":    1,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(ociHome, "state.json"), fsbState, 0o600))

	snapCfg, err := json.Marshal(map[string]any{
		"repoBlobUrl": "https://registry.example.com/v2/templates/base/blobs",
		"lowers": []map[string]any{
			{"digest": bootBaseLayer.Digest.String(), "size": bootBaseLayer.Size},
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(sharedHome, "snapfiles.config.v1.json"), snapCfg, 0o600))

	manifestJSON := []byte(`{
		"schemaVersion": 1,
		"runtime": "firecracker",
		"machine": {"vcpuCount": 2, "memoryMiB": 512, "rootfsSizeMiB": 1024, "rootfsDriveId": "rootfs", "rootfsDrivePath": "rootfs.dev"},
		"kernel": {"version": "5.10", "sha256": "` + digest.FromString("kernel").Encoded() + `"},
		"guestNetwork": {"iface": "eth0", "mac": "02:fc:00:00:00:01", "ip": "10.0.0.2/24", "gateway": "10.0.0.1"},
		"compatibility": {"firecrackerVersion": "1.17.0", "cpuArch": "x86_64", "cpuTemplate": "none", "vendor": "GenuineIntel", "cpuFamily": 6, "cpuModel": 85, "cpuStepping": 7},
		"platform": {"envs": {}}
	}`)
	require.NoError(t, os.WriteFile(filepath.Join(ociHome, "mnt", "manifest.json"), manifestJSON, 0o600))

	server := newVMMFakeServer(t)
	server.state = vmRunning

	store, err := NewFileInstanceStore(FileInstanceStoreConfig{
		StateRoot: stateRoot,
		PodUID:    "pod-1",
	})
	require.NoError(t, err)

	sandboxDirPath, err := ensureSandboxDir(stateRoot, uid)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(sandboxDirPath, rootfsDeviceName), []byte("rootfs-dev"), 0o600))

	rec := directvm.InstanceRecord{
		Attempt: directvm.VMRef{
			Identity:        identity,
			Dir:             sandboxDirPath,
			ControlEndpoint: server.socket,
		},
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: identity,
			Desired: fastletapi.SandboxDesiredSpec{
				Image: "oci://registry.example.com/templates/base:v1",
			},
			Limits: fastletapi.SandboxRuntimeLimits{
				CPU:    "2",
				Memory: "512Mi",
			},
		},
		Phase: directvm.InstancePhaseRunning,
		Source: directvm.ArtifactRef{
			Ref:      "oci://registry.example.com/templates/base:v1",
			Provider: ArtifactProviderOCI,
			Mode:     fastletapi.SnapshotModeFull,
		},
		Prepared: &directvm.PreparedBoot{
			Source: directvm.ArtifactRef{
				Ref:      "oci://registry.example.com/templates/base:v1",
				Provider: ArtifactProviderOCI,
				Mode:     fastletapi.SnapshotModeFull,
			},
			Boot: directvm.BootParameters{
				Kind:           directvm.BootKindFull,
				VCPUCount:      2,
				MemoryMiB:      512,
				RootfsSizeMiB:  1024,
				EngineMetadata: map[string]string{EngineMetadataDirtyPagesTracked: "true"},
			},
		},
		PID: 4242,
	}
	require.NoError(t, store.Commit(context.Background(), rec))

	h := &dirtyBaselineHarness{
		stateRoot:      stateRoot,
		ociRoot:        ociRoot,
		uid:            uid,
		identity:       identity,
		sandboxDir:     sandboxDirPath,
		server:         server,
		store:          store,
		bootBaseLayer:  bootBaseLayer,
		ckptRepo:       ckptRepo,
		localConsume:   true,
		snapVsizeBytes: bootVsizeBytes,
		lastPrepared:   make(map[string]*ocitemplate.PreparedPublish),
	}

	regProvider := dirtyBaselineRegistryProvider{
		"registry.example.com/templates/base":   {Username: "tpl", Password: "secret"},
		"registry.example.com/checkpoints/live": {Username: "ckpt", Password: "secret"},
	}

	fcCfg := runtimecatalog.FirecrackerConfig{
		StateRoot: stateRoot,
		VMMDir:    t.TempDir(),
	}

	h.engine = NewVMMEngine(VMMEngineConfig{
		Config:           fcCfg,
		PodUID:           "pod-1",
		OCIRoot:          ociRoot,
		StagingRoot:      filepath.Join(stateRoot, snapshotStagingDir, "pod-1"),
		InstanceStore:    store,
		RegistryProvider: regProvider,
		SnapshotFree:     func(string) int64 { return 64 << 30 },
		ProbeRemoteBlobs: func(ctx context.Context, repository string, blobs []oci.Descriptor) (bool, error) {
			digests := make([]string, 0, len(blobs))
			for _, b := range blobs {
				digests = append(digests, b.Digest.String())
			}
			h.probeMu.Lock()
			h.probeCalls = append(h.probeCalls, probeCallRecord{repository: repository, digests: digests})
			fn := h.probeFn
			h.probeMu.Unlock()
			if fn != nil {
				return fn(ctx, repository, blobs)
			}
			return true, nil
		},
	})

	h.artifacts = NewArtifactStore(ArtifactStoreConfig{
		Config:           fcCfg,
		OCIRoot:          ociRoot,
		PodUID:           "pod-1",
		StagingRoot:      filepath.Join(stateRoot, snapshotStagingDir, "pod-1"),
		InstanceStore:    store,
		RegistryProvider: regProvider,
		RunFSBVM:         h.fakeFSBVM,
		OCIPublisher:     h,
	})

	return h
}

type dirtyBaselineRegistryProvider map[string]registryconfig.Credential

func (p dirtyBaselineRegistryProvider) Credentials(reference string) (registryconfig.Credential, bool, error) {
	trimmed := strings.TrimPrefix(reference, ocitemplate.Prefix)
	for prefix, cred := range p {
		if strings.HasPrefix(trimmed, prefix) {
			return cred, true, nil
		}
	}
	return registryconfig.Credential{}, false, nil
}

func (h *dirtyBaselineHarness) fakeFSBVM(_ context.Context, args []string, _ []byte) ([]byte, error) {
	for i, arg := range args {
		switch arg {
		case "pack":
			return h.fakePack(args[i+1:])
		case "cache-checkpoint":
			return h.fakeCacheCheckpoint(args[i+1:])
		}
	}
	return nil, nil
}

func dirtyBaselineFlagValue(args []string, name string) string {
	for i := 0; i < len(args)-1; i++ {
		if args[i] == name {
			return args[i+1]
		}
	}
	return ""
}

func (h *dirtyBaselineHarness) fakePack(args []string) ([]byte, error) {
	bundleDir := dirtyBaselineFlagValue(args, "--bundle-dir")
	outputName := dirtyBaselineFlagValue(args, "--output")
	snapID := strings.TrimPrefix(outputName, "snapshot:")
	artifactsDir := filepath.Join(bundleDir, "artifacts", "snapshot_"+snapID)
	if err := os.MkdirAll(filepath.Join(artifactsDir, "manifest"), 0o750); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(artifactsDir, "blobs", "sha256"), 0o750); err != nil {
		return nil, err
	}

	newLayerBytes := []byte("packed-snapfiles-" + snapID)
	newLayerDesc := oci.Descriptor{
		MediaType: ocitemplate.OverlayBDLayerMediaType,
		Digest:    digest.FromBytes(newLayerBytes),
		Size:      int64(len(newLayerBytes)),
	}
	if err := os.WriteFile(filepath.Join(artifactsDir, "blobs", "sha256", newLayerDesc.Digest.Encoded()), newLayerBytes, 0o600); err != nil {
		return nil, err
	}

	var snapLayers []oci.Descriptor
	annotations := map[string]string{}
	h.publishMu.Lock()
	squashOverride := h.packSquashTo
	vsizeBytes := h.snapVsizeBytes
	h.publishMu.Unlock()

	if parent, err := ocitemplate.ReadSnapfilesParent(bundleDir); err == nil {
		vsizeBytes = parent.VirtualSizeBytes
		if parent.BaseLayers > 0 {
			annotations[ocitemplate.AnnotationSnapfilesBaseLayers] = strconv.Itoa(parent.BaseLayers)
		}
		if squashOverride != nil {
			sqBytes := []byte("squashed-" + snapID)
			sqDesc := oci.Descriptor{
				MediaType: ocitemplate.OverlayBDLayerMediaType,
				Digest:    digest.FromBytes(sqBytes),
				Size:      int64(len(sqBytes)),
			}
			if err := os.WriteFile(filepath.Join(artifactsDir, "blobs", "sha256", sqDesc.Digest.Encoded()), sqBytes, 0o600); err != nil {
				return nil, err
			}
			snapLayers = append(append([]oci.Descriptor(nil), parent.Lowers[:parent.BaseLayers]...), sqDesc)
		} else {
			snapLayers = append(append([]oci.Descriptor(nil), parent.Lowers...), newLayerDesc)
		}
	} else {
		// Full snapshot produces a fresh 1-layer snapfiles stack.
		snapLayers = []oci.Descriptor{newLayerDesc}
	}

	cfgBytes := []byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}`)
	cfgDesc := oci.Descriptor{MediaType: oci.MediaTypeImageConfig, Digest: digest.FromBytes(cfgBytes), Size: int64(len(cfgBytes))}
	if err := os.WriteFile(filepath.Join(artifactsDir, "blobs", "sha256", cfgDesc.Digest.Encoded()), cfgBytes, 0o600); err != nil {
		return nil, err
	}

	rootBytes := []byte("packed-rootfs-" + snapID)
	rootLayerDesc := oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromBytes(rootBytes), Size: int64(len(rootBytes))}
	if err := os.WriteFile(filepath.Join(artifactsDir, "blobs", "sha256", rootLayerDesc.Digest.Encoded()), rootBytes, 0o600); err != nil {
		return nil, err
	}

	rootManifestBytes, err := json.Marshal(oci.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: oci.MediaTypeImageManifest,
		Config:    cfgDesc,
		Layers:    []oci.Descriptor{rootLayerDesc},
	})
	if err != nil {
		return nil, err
	}
	snapManifestBytes, err := json.Marshal(oci.Manifest{
		Versioned:   specs.Versioned{SchemaVersion: 2},
		MediaType:   oci.MediaTypeImageManifest,
		Config:      cfgDesc,
		Layers:      snapLayers,
		Annotations: annotations,
	})
	if err != nil {
		return nil, err
	}

	rootFile := "snapshot_" + snapID + "_rootfs.json"
	snapFile := "snapshot_" + snapID + "_snapfiles.json"
	if err := os.WriteFile(filepath.Join(artifactsDir, "manifest", rootFile), rootManifestBytes, 0o600); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(artifactsDir, "manifest", snapFile), snapManifestBytes, 0o600); err != nil {
		return nil, err
	}

	indexRaw, err := json.Marshal(map[string]any{
		"schema_version":        1,
		"source_ref":            "checkpoint",
		"snapfiles_vsize_bytes": vsizeBytes,
		"images": []map[string]any{
			{"name": "snapshot:" + snapID + "_rootfs", "manifest_file": rootFile, "manifest_digest": digest.FromBytes(rootManifestBytes).String()},
			{"name": "snapshot:" + snapID + "_snapfiles", "manifest_file": snapFile, "manifest_digest": digest.FromBytes(snapManifestBytes).String()},
		},
	})
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(artifactsDir, "manifest", "index.json"), indexRaw, 0o600); err != nil {
		return nil, err
	}
	return nil, nil
}

func (h *dirtyBaselineHarness) fakeCacheCheckpoint(args []string) ([]byte, error) {
	artifactsDir := dirtyBaselineFlagValue(args, "--artifacts")
	pinDir := dirtyBaselineFlagValue(args, "--pin-dir")
	blobCacheDir := filepath.Join(h.stateRoot, "oci/blobs/sha256")
	if err := os.MkdirAll(blobCacheDir, 0o750); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(filepath.Join(artifactsDir, "blobs", "sha256"))
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		src := filepath.Join(artifactsDir, "blobs", "sha256", entry.Name())
		dst := filepath.Join(blobCacheDir, entry.Name())
		if _, statErr := os.Lstat(dst); os.IsNotExist(statErr) {
			if err := os.Link(src, dst); err != nil {
				return nil, err
			}
		}
		if pinDir != "" {
			pinPath := filepath.Join(pinDir, "blobs", entry.Name())
			if err := os.MkdirAll(filepath.Dir(pinPath), 0o700); err != nil {
				return nil, err
			}
			_ = os.Link(dst, pinPath)
		}
	}
	return nil, nil
}

func (h *dirtyBaselineHarness) PreparePublish(
	_ context.Context,
	artifactsDir, destination string,
	_ []byte,
	_ ocitemplate.CredentialFunc,
	_ string,
	_ ...ocitemplate.RepositoryOption,
) (*ocitemplate.PreparedPublish, error) {
	rawIndex, err := os.ReadFile(filepath.Join(artifactsDir, "manifest", "index.json"))
	if err != nil {
		return nil, err
	}
	var idx struct {
		Images []struct {
			Name string `json:"name"`
			File string `json:"manifest_file"`
		} `json:"images"`
	}
	if err := json.Unmarshal(rawIndex, &idx); err != nil {
		return nil, err
	}
	repoOnly, _, _ := strings.Cut(destination, ":")
	manifests := map[string]json.RawMessage{}
	var snapRef string
	var snapDigest digest.Digest
	for _, img := range idx.Images {
		raw, err := os.ReadFile(filepath.Join(artifactsDir, "manifest", img.File))
		if err != nil {
			return nil, err
		}
		sum := digest.FromBytes(raw)
		ref := repoOnly + "@" + sum.String()
		manifests[ref] = raw
		if strings.HasSuffix(img.Name, "_snapfiles") {
			snapRef = ref
			snapDigest = sum
		}
	}
	h.publishMu.Lock()
	localConsumable := h.localConsume
	h.publishMu.Unlock()

	prepared := &ocitemplate.PreparedPublish{
		Published: &ocitemplate.PublishedCheckpoint{
			Reference: ocitemplate.Prefix + snapRef,
			Manifests: manifests,
		},
		ArtifactDigest:  snapDigest.Encoded(),
		LocalConsumable: localConsumable,
	}
	h.publishMu.Lock()
	h.lastPrepared[destination] = prepared
	h.publishMu.Unlock()
	return prepared, nil
}

func (h *dirtyBaselineHarness) PushPrepared(
	_ context.Context,
	_ *ocitemplate.PreparedPublish,
	_ string,
	_ ocitemplate.CredentialFunc,
	_ ...ocitemplate.RepositoryOption,
) error {
	return nil
}

func (h *dirtyBaselineHarness) capture(t *testing.T, snapID string) directvm.BootArtifact {
	t.Helper()
	staging := filepath.Join(h.stateRoot, snapshotStagingDir, "pod-1", snapID)
	artifact, err := h.engine.Capture(context.Background(), directvm.CaptureSpec{
		VM: directvm.VMRef{
			Identity:        h.identity,
			Dir:             h.sandboxDir,
			ControlEndpoint: h.server.socket,
		},
		SnapshotID: snapID,
		SnapshotIdentity: &fastletapi.SnapshotIdentity{
			SnapshotUID: snapID,
			Namespace:   h.identity.Namespace,
			Name:        snapID,
			Sandbox:     h.identity,
		},
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-" + snapID,
		Disk: directvm.DiskAttachment{
			Ref:  directvm.DiskRef{Identity: h.identity, Provider: ArtifactProviderOCI},
			Path: filepath.Join(h.sandboxDir, rootfsDeviceName),
		},
		StagingDir: staging,
	})
	require.NoError(t, err)
	return artifact
}

func (h *dirtyBaselineHarness) probeCount() int {
	h.probeMu.Lock()
	defer h.probeMu.Unlock()
	return len(h.probeCalls)
}

func TestDirtyBaselineRepeatedDiffSnapshotsEndToEnd(t *testing.T) {
	h := newDirtyBaselineHarness(t)
	ctx := context.Background()

	// Snapshot #1: Capture -> Diff against boot base layer [L0].
	art1 := h.capture(t, "snap-1")
	require.Len(t, h.server.snapshotCreates, 1)
	require.Equal(t, "Diff", h.server.snapshotCreates[0].SnapshotType)

	parent1, err := ocitemplate.ReadSnapfilesParent(art1.StagingDir)
	require.NoError(t, err)
	require.Equal(t, "registry.example.com/templates/base", parent1.Repository)
	require.Equal(t, []oci.Descriptor{h.bootBaseLayer}, parent1.Lowers)

	// Right after Capture (before RecordPublishing), baseline is unready and epoch=1.
	stateAfterCapture1, err := loadState(h.sandboxDir)
	require.NoError(t, err)
	require.False(t, stateAfterCapture1.DirtyPagesTracked)
	require.NotNil(t, stateAfterCapture1.DirtyBaseline)
	require.Equal(t, uint64(1), stateAfterCapture1.DirtyBaseline.Epoch)
	require.False(t, stateAfterCapture1.DirtyBaseline.Ready)

	// RecordPublishing (LocalConsumable=true) advances baseline to [L0, L1] BEFORE OnPublishing.
	art1, err = h.artifacts.RecordPublishing(ctx, art1)
	require.NoError(t, err)
	require.True(t, art1.LocalConsumable)

	stateAfterRec1, err := loadState(h.sandboxDir)
	require.NoError(t, err)
	require.True(t, stateAfterRec1.DirtyPagesTracked)
	require.NotNil(t, stateAfterRec1.DirtyBaseline)
	require.True(t, stateAfterRec1.DirtyBaseline.Ready)
	require.False(t, stateAfterRec1.DirtyBaseline.RemoteConfirmed)
	require.Equal(t, h.ckptRepo, stateAfterRec1.DirtyBaseline.Parent.Repository)
	require.Len(t, stateAfterRec1.DirtyBaseline.Parent.Lowers, 2)
	require.Len(t, stateAfterRec1.DirtyBaseline.LocalOnlyDigests, 1)
	l1Digest := stateAfterRec1.DirtyBaseline.Parent.Lowers[1].Digest

	// Snapshot #2 starts while Snapshot #1 is still Publishing (remote push not done yet).
	art2 := h.capture(t, "snap-2")
	require.Len(t, h.server.snapshotCreates, 2)
	require.Equal(t, "Diff", h.server.snapshotCreates[1].SnapshotType)
	// Cross-repo baseline verifies the uncached base layer L0 in checkpoints/live,
	// while locally pinned L1 is never probed remotely.
	require.Equal(t, 1, h.probeCount())
	require.Equal(t, h.ckptRepo, h.probeCalls[0].repository)
	require.Equal(t, []string{h.bootBaseLayer.Digest.String()}, h.probeCalls[0].digests)

	// Snapshot #2 created a short-lived local pin for L1 under staging/.parent-blob-pins.
	_, statErr := os.Lstat(filepath.Join(art2.StagingDir, parentBlobPinsDirName, l1Digest.Encoded()))
	require.NoError(t, statErr)

	parent2, err := ocitemplate.ReadSnapfilesParent(art2.StagingDir)
	require.NoError(t, err)
	require.Equal(t, h.ckptRepo, parent2.Repository)
	require.Len(t, parent2.Lowers, 2)
	require.Equal(t, l1Digest, parent2.Lowers[1].Digest)

	art2, err = h.artifacts.RecordPublishing(ctx, art2)
	require.NoError(t, err)

	// Late completion of Snapshot #1 (epoch 1) must NOT overwrite Snapshot #2's epoch 2 baseline.
	_, err = h.artifacts.PublishTemplate(ctx, "tpl-snap-1", art1)
	require.NoError(t, err)
	stateAfterLatePub1, err := loadState(h.sandboxDir)
	require.NoError(t, err)
	require.Equal(t, uint64(2), stateAfterLatePub1.DirtyBaseline.Epoch)
	require.Len(t, stateAfterLatePub1.DirtyBaseline.Parent.Lowers, 3)
	require.False(t, stateAfterLatePub1.DirtyBaseline.RemoteConfirmed)

	// Snapshot #2 finishes remote publish -> epoch 2 upgrades to RemoteConfirmed=true.
	_, err = h.artifacts.PublishTemplate(ctx, "tpl-snap-2", art2)
	require.NoError(t, err)
	stateAfterPub2, err := loadState(h.sandboxDir)
	require.NoError(t, err)
	require.Equal(t, uint64(2), stateAfterPub2.DirtyBaseline.Epoch)
	require.True(t, stateAfterPub2.DirtyBaseline.Ready)
	require.True(t, stateAfterPub2.DirtyBaseline.RemoteConfirmed)
	require.Empty(t, stateAfterPub2.DirtyBaseline.LocalOnlyDigests)
	// Post-publish staging prune removed the short-lived parent pin directory.
	_, statErr = os.Stat(filepath.Join(art2.StagingDir, parentBlobPinsDirName))
	require.True(t, os.IsNotExist(statErr))
}

func TestDirtyBaselineFullFallbackAndSelfHeal(t *testing.T) {
	h := newDirtyBaselineHarness(t)
	ctx := context.Background()

	// Snapshot #1 dumps (consuming epoch 1) but fails before RecordPublishing.
	_ = h.capture(t, "snap-fail-1")
	require.Equal(t, "Diff", h.server.snapshotCreates[0].SnapshotType)

	// Snapshot #2 sees baseline_unready -> safely falls back to Full.
	art2 := h.capture(t, "snap-full-2")
	require.Equal(t, "Full", h.server.snapshotCreates[1].SnapshotType)
	_, err := ocitemplate.ReadSnapfilesParent(art2.StagingDir)
	require.True(t, os.IsNotExist(err))

	// Publishing the Full snapshot self-heals DirtyBaseline to the 1-layer Full stack.
	art2, err = h.artifacts.RecordPublishing(ctx, art2)
	require.NoError(t, err)
	_, err = h.artifacts.PublishTemplate(ctx, "tpl-snap-full-2", art2)
	require.NoError(t, err)

	stateAfterFull, err := loadState(h.sandboxDir)
	require.NoError(t, err)
	require.True(t, stateAfterFull.DirtyPagesTracked)
	require.NotNil(t, stateAfterFull.DirtyBaseline)
	require.True(t, stateAfterFull.DirtyBaseline.Ready)
	require.True(t, stateAfterFull.DirtyBaseline.RemoteConfirmed)
	require.Equal(t, uint64(2), stateAfterFull.DirtyBaseline.Epoch)
	require.Len(t, stateAfterFull.DirtyBaseline.Parent.Lowers, 1)
	require.Equal(t, 0, stateAfterFull.DirtyBaseline.Parent.BaseLayers)
	require.Equal(t, int64(4<<30), stateAfterFull.DirtyBaseline.Parent.VirtualSizeBytes)
	fullLayer := stateAfterFull.DirtyBaseline.Parent.Lowers[0]

	// Snapshot #3 automatically recovers to Diff stacked over the 1-layer Full baseline!
	art3 := h.capture(t, "snap-diff-3")
	require.Equal(t, "Diff", h.server.snapshotCreates[2].SnapshotType)
	parent3, err := ocitemplate.ReadSnapfilesParent(art3.StagingDir)
	require.NoError(t, err)
	require.Equal(t, []oci.Descriptor{fullLayer}, parent3.Lowers)
	require.Equal(t, 0, parent3.BaseLayers)
}

func TestDirtyBaselineOptionARemoteProbeAndFallback(t *testing.T) {
	ctx := context.Background()

	t.Run("same-repo hot path hits local oci/blobs with zero remote HEAD probes", func(t *testing.T) {
		h := newDirtyBaselineHarnessWithRepo(t, "registry.example.com/templates/base")
		art1 := h.capture(t, "snap-1")
		art1, err := h.artifacts.RecordPublishing(ctx, art1)
		require.NoError(t, err)
		_, err = h.artifacts.PublishTemplate(ctx, "tpl-1", art1)
		require.NoError(t, err)

		_ = h.capture(t, "snap-2")
		require.Equal(t, "Diff", h.server.snapshotCreates[1].SnapshotType)
		require.Equal(t, 0, h.probeCount())
	})

	t.Run("same-repo remote-confirmed evicted locally hits HEAD and stays Diff", func(t *testing.T) {
		h := newDirtyBaselineHarnessWithRepo(t, "registry.example.com/templates/base")
		art1 := h.capture(t, "snap-1")
		art1, err := h.artifacts.RecordPublishing(ctx, art1)
		require.NoError(t, err)
		_, err = h.artifacts.PublishTemplate(ctx, "tpl-1", art1)
		require.NoError(t, err)

		state, err := loadState(h.sandboxDir)
		require.NoError(t, err)
		l1 := state.DirtyBaseline.Parent.Lowers[1]

		// Simulate LRU eviction from local oci/blobs after PostPublishPinTTL.
		require.NoError(t, os.Remove(filepath.Join(h.stateRoot, "oci/blobs/sha256", l1.Digest.Encoded())))

		h.probeFn = func(_ context.Context, _ string, _ []oci.Descriptor) (bool, error) {
			return true, nil
		}
		_ = h.capture(t, "snap-2")
		require.Equal(t, "Diff", h.server.snapshotCreates[1].SnapshotType)
		// Only non-base evicted layer L1 is probed; same-repo base layer L0 is skipped.
		require.Equal(t, 1, h.probeCount())
		require.Equal(t, []string{l1.Digest.String()}, h.probeCalls[0].digests)
	})

	t.Run("cross-repo missing base layer falls back to Full even when delta is cached locally", func(t *testing.T) {
		h := newDirtyBaselineHarness(t)
		art1 := h.capture(t, "snap-1")
		art1, err := h.artifacts.RecordPublishing(ctx, art1)
		require.NoError(t, err)
		_, err = h.artifacts.PublishTemplate(ctx, "tpl-1", art1)
		require.NoError(t, err)

		// L1 stays cached locally, but L0 was GC'd from the separate checkpoint repo.
		h.probeFn = func(_ context.Context, _ string, _ []oci.Descriptor) (bool, error) {
			return false, nil
		}
		_ = h.capture(t, "snap-2")
		require.Equal(t, "Full", h.server.snapshotCreates[1].SnapshotType)
		require.Equal(t, 1, h.probeCount())
		require.Equal(t, []string{h.bootBaseLayer.Digest.String()}, h.probeCalls[0].digests)
	})

	t.Run("remote-confirmed evicted locally and 404 remotely falls back to Full before pause", func(t *testing.T) {
		h := newDirtyBaselineHarness(t)
		art1 := h.capture(t, "snap-1")
		art1, err := h.artifacts.RecordPublishing(ctx, art1)
		require.NoError(t, err)
		_, err = h.artifacts.PublishTemplate(ctx, "tpl-1", art1)
		require.NoError(t, err)

		state, err := loadState(h.sandboxDir)
		require.NoError(t, err)
		l1 := state.DirtyBaseline.Parent.Lowers[1]
		require.NoError(t, os.Remove(filepath.Join(h.stateRoot, "oci/blobs/sha256", l1.Digest.Encoded())))

		h.probeFn = func(_ context.Context, _ string, _ []oci.Descriptor) (bool, error) {
			return false, nil
		}
		_ = h.capture(t, "snap-2")
		require.Equal(t, "Full", h.server.snapshotCreates[1].SnapshotType)
		require.Equal(t, 1, h.probeCount())
	})

	t.Run("unconfirmed local-only layer missing from oci/blobs falls back to Full with zero remote probes", func(t *testing.T) {
		h := newDirtyBaselineHarness(t)
		art1 := h.capture(t, "snap-1")
		art1, err := h.artifacts.RecordPublishing(ctx, art1)
		require.NoError(t, err)

		state, err := loadState(h.sandboxDir)
		require.NoError(t, err)
		l1 := state.DirtyBaseline.Parent.Lowers[1]
		// Simulate Publishing failure + cache eviction of L1.
		require.NoError(t, os.Remove(filepath.Join(h.stateRoot, "oci/blobs/sha256", l1.Digest.Encoded())))

		_ = h.capture(t, "snap-2")
		require.Equal(t, "Full", h.server.snapshotCreates[1].SnapshotType)
		require.Equal(t, 0, h.probeCount())
	})
}

func TestDirtyBaselineLayerCapRebaseAndSquashManifest(t *testing.T) {
	prevCap := maxLiveSnapfilesLayers
	maxLiveSnapfilesLayers = 3
	t.Cleanup(func() { maxLiveSnapfilesLayers = prevCap })

	h := newDirtyBaselineHarness(t)
	ctx := context.Background()

	// Snap #1: [L0] -> [L0, L1] (2 layers)
	art1 := h.capture(t, "snap-1")
	require.Equal(t, "Diff", h.server.snapshotCreates[0].SnapshotType)
	art1, err := h.artifacts.RecordPublishing(ctx, art1)
	require.NoError(t, err)
	_, err = h.artifacts.PublishTemplate(ctx, "tpl-1", art1)
	require.NoError(t, err)

	// Snap #2: [L0, L1] -> [L0, L1, L2] (3 layers, hits cap=3)
	art2 := h.capture(t, "snap-2")
	require.Equal(t, "Diff", h.server.snapshotCreates[1].SnapshotType)
	art2, err = h.artifacts.RecordPublishing(ctx, art2)
	require.NoError(t, err)
	_, err = h.artifacts.PublishTemplate(ctx, "tpl-2", art2)
	require.NoError(t, err)

	// Snap #3: 3 layers >= cap(3) -> triggers Full rebase back to 1 layer!
	art3 := h.capture(t, "snap-3")
	require.Equal(t, "Full", h.server.snapshotCreates[2].SnapshotType)
	art3, err = h.artifacts.RecordPublishing(ctx, art3)
	require.NoError(t, err)
	_, err = h.artifacts.PublishTemplate(ctx, "tpl-3", art3)
	require.NoError(t, err)

	// Snap #4: 1 layer < cap(3) -> recovers back to Diff!
	art4 := h.capture(t, "snap-4")
	require.Equal(t, "Diff", h.server.snapshotCreates[3].SnapshotType)

	// Verify squash manifest replaces tail layers in DirtyBaseline.
	dummySquash := oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("sq"), Size: 10}
	h.publishMu.Lock()
	h.packSquashTo = &dummySquash
	h.publishMu.Unlock()

	// Re-arm with a fresh harness where BaseLayers=1 to verify squash preserves BaseLayers=1.
	h2 := newDirtyBaselineHarness(t)
	h2.packSquashTo = &dummySquash
	sqArt := h2.capture(t, "snap-sq")
	sqArt, err = h2.artifacts.RecordPublishing(ctx, sqArt)
	require.NoError(t, err)
	sqState, err := loadState(h2.sandboxDir)
	require.NoError(t, err)
	require.Len(t, sqState.DirtyBaseline.Parent.Lowers, 2)
	require.Equal(t, 1, sqState.DirtyBaseline.Parent.BaseLayers)
	require.Equal(t, h2.bootBaseLayer, sqState.DirtyBaseline.Parent.Lowers[0])
	_ = art4
}

func TestDirtyBaselineLocalConsumableFalseAdvancesOnPublish(t *testing.T) {
	h := newDirtyBaselineHarness(t)
	h.localConsume = false
	ctx := context.Background()

	art1 := h.capture(t, "snap-1")
	require.Equal(t, "Diff", h.server.snapshotCreates[0].SnapshotType)
	art1, err := h.artifacts.RecordPublishing(ctx, art1)
	require.NoError(t, err)
	require.False(t, art1.LocalConsumable)

	// Not locally consumable -> baseline stays unready until remote push succeeds.
	stMid, err := loadState(h.sandboxDir)
	require.NoError(t, err)
	require.False(t, stMid.DirtyBaseline.Ready)

	_, err = h.artifacts.PublishTemplate(ctx, "tpl-1", art1)
	require.NoError(t, err)

	// After remote publish succeeds, baseline advances with RemoteConfirmed=true.
	stAfter, err := loadState(h.sandboxDir)
	require.NoError(t, err)
	require.True(t, stAfter.DirtyPagesTracked)
	require.True(t, stAfter.DirtyBaseline.Ready)
	require.True(t, stAfter.DirtyBaseline.RemoteConfirmed)

	_ = h.capture(t, "snap-2")
	require.Equal(t, "Diff", h.server.snapshotCreates[1].SnapshotType)
}

func TestDirtyBaselineConcurrentStoreCommitsAndCAS(t *testing.T) {
	h := newDirtyBaselineHarness(t)
	ctx := context.Background()

	staleBootRecord, err := h.store.Current(ctx, h.uid)
	require.NoError(t, err)
	require.Equal(t, engineMetaBoolTrue, staleBootRecord.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])

	// Consume epoch 1.
	snapType, epoch1, tracked, err := h.store.ConsumeDirtyEpoch(ctx, h.identity, "snap-1", true)
	require.NoError(t, err)
	require.Equal(t, "Diff", snapType)
	require.Equal(t, uint64(1), epoch1)
	require.True(t, tracked)

	// Stale boot Commit must NEVER re-enable DirtyPagesTracked while epoch 1 is unready.
	staleBootRecord.CaptureFenced = false
	require.NoError(t, h.store.Commit(ctx, *staleBootRecord))
	st, err := loadState(h.sandboxDir)
	require.NoError(t, err)
	require.False(t, st.DirtyPagesTracked)
	require.False(t, st.DirtyBaseline.Ready)

	staleConsumedRecord, err := h.store.Current(ctx, h.uid)
	require.NoError(t, err)
	require.Equal(t, engineMetaBoolFalse, staleConsumedRecord.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])

	// Advance epoch 1 to ready baseline.
	parent := ocitemplate.SnapfilesParent{
		Repository:       h.ckptRepo,
		VirtualSizeBytes: 4 << 30,
		Lowers:           []oci.Descriptor{h.bootBaseLayer},
		BaseLayers:       1,
	}
	advanced, err := h.store.AdvanceDirtyBaseline(ctx, h.identity, epoch1, "snap-1", parent, nil, true)
	require.NoError(t, err)
	require.True(t, advanced)

	// Stale consumed Commit holding EngineMetadata="false" must NEVER disarm the ready baseline.
	require.NoError(t, h.store.Commit(ctx, *staleConsumedRecord))
	st, err = loadState(h.sandboxDir)
	require.NoError(t, err)
	require.True(t, st.DirtyPagesTracked)
	require.True(t, st.DirtyBaseline.Ready)
	require.Equal(t, engineMetaBoolTrue, st.Direct.Prepared.Boot.EngineMetadata[engineMetaDirtyPagesTracked])

	// Concurrent commits and epoch operations under -race.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rec := *staleConsumedRecord
			rec.CaptureFenced = idx%2 == 0
			_ = h.store.Commit(ctx, rec)
			_, _ = h.store.AdvanceDirtyBaseline(ctx, h.identity, 999, fmt.Sprintf("stale-%d", idx), parent, nil, true)
		}(i)
	}
	wg.Wait()

	st, err = loadState(h.sandboxDir)
	require.NoError(t, err)
	require.Equal(t, uint64(1), st.DirtyBaseline.Epoch)
	require.True(t, st.DirtyBaseline.Ready)
	_ = artifacts.MemorySnapshotTypeDiff
}

func TestDirtyBaselineFullFallbackReservesFullSpace(t *testing.T) {
	h := newDirtyBaselineHarness(t)
	ctx := context.Background()

	// Snapshot #1 succeeds and advances DirtyBaseline.
	art1 := h.capture(t, "snap-1")
	art1, err := h.artifacts.RecordPublishing(ctx, art1)
	require.NoError(t, err)
	_, err = h.artifacts.PublishTemplate(ctx, "tpl-1", art1)
	require.NoError(t, err)

	// 512 MiB VM with no spill dir:
	//   Diff footprint ~ 3*upper + 512 MiB + 512 MiB (~1 GiB)
	//   Full footprint ~ 3*upper + 3*512 MiB + 512 MiB (~2 GiB)
	// Offer 1.5 GiB free: enough for Diff, insufficient for Full.
	h.engine.cfg.SnapshotFree = func(string) int64 { return (1536 << 20) }
	h.engine.cfg.SnapshotCapacityWait = 0
	// Force Diff parent validation to reject via remote 404.
	h.probeFn = func(_ context.Context, _ string, _ []oci.Descriptor) (bool, error) {
		return false, nil
	}

	staging2 := filepath.Join(h.stateRoot, snapshotStagingDir, "pod-1", "snap-2-low-space")
	_, err = h.engine.Capture(ctx, directvm.CaptureSpec{
		VM: directvm.VMRef{
			Identity:        h.identity,
			Dir:             h.sandboxDir,
			ControlEndpoint: h.server.socket,
		},
		SnapshotID: "snap-2-low-space",
		SnapshotIdentity: &fastletapi.SnapshotIdentity{
			SnapshotUID: "snap-2-low-space",
			Namespace:   h.identity.Namespace,
			Name:        "snap-2-low-space",
			Sandbox:     h.identity,
		},
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-snap-2",
		Disk: directvm.DiskAttachment{
			Ref:  directvm.DiskRef{Identity: h.identity, Provider: ArtifactProviderOCI},
			Path: filepath.Join(h.sandboxDir, rootfsDeviceName),
		},
		StagingDir: staging2,
	})
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
	// Rejected strictly before pausing/dumping the VM (still only Snapshot #1).
	require.Len(t, h.server.snapshotCreates, 1)
	// Staging directory and any temporary parent pins were cleaned up.
	_, statErr := os.Stat(staging2)
	require.True(t, os.IsNotExist(statErr))
}

func TestDirtyBaselineParentPinUsesBlobCacheSharedFlock(t *testing.T) {
	stateRoot := t.TempDir()
	blobCacheRoot := filepath.Join(stateRoot, "oci/blobs")
	blobCacheDir := filepath.Join(blobCacheRoot, "sha256")
	require.NoError(t, os.MkdirAll(blobCacheDir, 0o750))

	deltaBytes := []byte("cached-delta-blob")
	deltaDesc := oci.Descriptor{
		MediaType: ocitemplate.OverlayBDLayerMediaType,
		Digest:    digest.FromBytes(deltaBytes),
		Size:      int64(len(deltaBytes)),
	}
	baseDesc := oci.Descriptor{
		MediaType: ocitemplate.OverlayBDLayerMediaType,
		Digest:    digest.FromString("remote-base-blob"),
		Size:      16,
	}
	deltaPath := filepath.Join(blobCacheDir, deltaDesc.Digest.Encoded())
	require.NoError(t, os.WriteFile(deltaPath, deltaBytes, 0o600))

	// Hold exclusive flock on <blobCacheRoot>/.locks/cache.lock to simulate trimBlobCache.
	lockDir := filepath.Join(blobCacheRoot, blobCacheLocksDirName)
	require.NoError(t, os.MkdirAll(lockDir, 0o750))
	lockFile, err := os.OpenFile(filepath.Join(lockDir, blobCacheLockName+".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	require.NoError(t, err)
	defer lockFile.Close()
	require.NoError(t, syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))

	candidate := resolvedDiffCandidate{
		parent: ocitemplate.SnapfilesParent{
			Repository:       "registry.example.com/checkpoints/live",
			VirtualSizeBytes: 4 << 30,
			Lowers:           []oci.Descriptor{baseDesc, deltaDesc},
			BaseLayers:       1,
		},
		fromBaseline:     true,
		sameRepoAsBoot:   false,
		remoteConfirmed:  false,
		localOnlyDigests: map[string]struct{}{deltaDesc.Digest.String(): {}},
	}

	// Sub-scenario 1: trimBlobCache evicts deltaPath before releasing LOCK_EX ->
	// pinAndVerifyDiffParent waits for LOCK_SH and cleanly sees local_parent_blob_missing.
	staging1 := filepath.Join(stateRoot, "staging-evict")
	require.NoError(t, os.MkdirAll(staging1, 0o750))
	doneCh := make(chan string, 1)
	go func() {
		ok, reason := pinAndVerifyDiffParent(context.Background(), stateRoot, staging1, candidate, nil)
		if ok {
			doneCh <- "ok"
		} else {
			doneCh <- reason
		}
	}()

	select {
	case res := <-doneCh:
		t.Fatalf("pinAndVerifyDiffParent did not wait for blob cache flock; returned early with %q", res)
	case <-time.After(40 * time.Millisecond):
	}

	require.NoError(t, os.Remove(deltaPath))
	require.NoError(t, syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN))
	require.Equal(t, "local_parent_blob_missing", <-doneCh)

	// Sub-scenario 2: when blob survives, pinAndVerifyDiffParent pins it under LOCK_SH
	// and releases LOCK_SH BEFORE invoking probeRemote.
	require.NoError(t, os.WriteFile(deltaPath, deltaBytes, 0o600))
	staging2 := filepath.Join(stateRoot, "staging-keep")
	require.NoError(t, os.MkdirAll(staging2, 0o750))
	probeSawUnlocked := false
	ok, reason := pinAndVerifyDiffParent(context.Background(), stateRoot, staging2, candidate, func(_ context.Context, _ string, blobs []oci.Descriptor) (bool, error) {
		require.Equal(t, []oci.Descriptor{baseDesc}, blobs)
		if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
			probeSawUnlocked = true
			_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		}
		return true, nil
	})
	require.True(t, ok, "unexpected fallback reason: %s", reason)
	require.True(t, probeSawUnlocked, "blob cache flock must be released before remote HEAD probe")

	info, err := os.Lstat(deltaPath)
	require.NoError(t, err)
	stat, okStat := info.Sys().(*syscall.Stat_t)
	require.True(t, okStat)
	require.GreaterOrEqual(t, uint64(stat.Nlink), uint64(2))
}

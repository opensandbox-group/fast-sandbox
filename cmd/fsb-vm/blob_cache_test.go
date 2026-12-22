package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/content"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
)

func setupBlobCache(t *testing.T) {
	t.Helper()
	setupManifestCache(t)
	global.blobCacheDir = filepath.Join(t.TempDir(), "blobs")
	global.blobCacheMaxBytes = 1 << 20
}

func retainTestBlob(t *testing.T, value string) (oci.Descriptor, os.FileInfo) {
	t.Helper()
	desc := oci.Descriptor{Digest: digest.FromString(value), Size: int64(len(value))}
	artifacts := t.TempDir()
	path := filepath.Join(artifacts, "blobs/sha256", desc.Digest.Encoded())
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
	require.NoError(t, os.WriteFile(path, []byte(value), 0600))
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.NoError(t, retainCheckpointLayers(context.Background(), []oci.Descriptor{desc}, artifacts))
	require.NoFileExists(t, path, "retention moves, rather than copies, the source")
	cached, err := os.Stat(blobCachePath(desc.Digest))
	require.NoError(t, err)
	require.True(t, os.SameFile(info, cached), "same inode survives staging cleanup")
	return desc, info
}

func blobTestImage(t *testing.T, desc oci.Descriptor) resolvedImage {
	t.Helper()
	// Decode through the actual manifest path instead of duplicating its type.
	root := cacheTestManifest(t, "placeholder")
	var manifest oci.Manifest
	require.NoError(t, json.Unmarshal(root, &manifest))
	manifest.Layers = []oci.Descriptor{desc}
	raw, err := json.Marshal(manifest)
	require.NoError(t, err)
	registry := newManifestCacheRegistry(t, raw)
	image, err := resolveImage(context.Background(), registry.reference(digest.FromBytes(raw).String()), dockerConfig{})
	require.NoError(t, err)
	return image
}

func TestLocalBlobPinsSurviveEvictionUntilDeviceCleanup(t *testing.T) {
	setupBlobCache(t)
	desc, source := retainTestBlob(t, "checkpoint")
	image := blobTestImage(t, desc)
	home := t.TempDir()
	lowers := cachedLowers(t.Context(), home, image)
	require.Len(t, lowers, 1)
	require.NotEmpty(t, lowers[0].File)
	pin, err := os.Stat(lowers[0].File)
	require.NoError(t, err)
	require.True(t, os.SameFile(source, pin))
	require.Equal(t, desc.Digest.String(), lowers[0].Digest)
	require.ErrorContains(t, trimBlobCache(0, 0, 0, trimForRecovery), "live device files retained")
	require.FileExists(t, blobCachePath(desc.Digest))
	require.Equal(t, lowers, cachedLowers(t.Context(), home, image), "pin creation is idempotent")
	// Existing teardown removes the owning directory after device release.
	require.NoError(t, os.RemoveAll(home))
	require.NoError(t, trimBlobCache(0, 0, 0, trimForRecovery))
	require.Empty(t, cachedLowers(t.Context(), t.TempDir(), image)[0].File, "evicted blobs use remote digest/size")
}

func TestLocalBlobCacheEvictsOldestAndProtectsPinnedBudget(t *testing.T) {
	setupBlobCache(t)
	first, _ := retainTestBlob(t, "old")
	second, _ := retainTestBlob(t, "new")
	old := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(blobCachePath(first.Digest), old, old))
	require.NoError(t, trimBlobCache(3, 1, 0, trimForRecovery))
	require.NoFileExists(t, blobCachePath(first.Digest))
	require.FileExists(t, blobCachePath(second.Digest))
	image := blobTestImage(t, second)
	require.NotEmpty(t, cachedLowers(t.Context(), t.TempDir(), image)[0].File)
	global.blobCacheMaxBytes = 3
	path := filepath.Join(t.TempDir(), "incoming")
	require.NoError(t, os.WriteFile(path, []byte("add"), 0600))
	require.Error(t, retainBlob(path, digest.FromString("add"), 3))
	require.FileExists(t, path, "rejected admission leaves staging for normal cleanup")
	require.FileExists(t, blobCachePath(second.Digest))
	require.Error(t, trimBlobCache(100, 100, ^uint64(0), trimForRecovery), "free-space protection preserves live files")
}

func TestBlobAdmissionKeepsEvictableFilesWhenPinsPreventFit(t *testing.T) {
	for _, link := range []bool{false, true} {
		t.Run(fmt.Sprintf("link=%t", link), func(t *testing.T) {
			setupBlobCache(t)
			cold, _ := retainTestBlob(t, "ab")
			live, _ := retainTestBlob(t, "12345678")
			pin := filepath.Join(t.TempDir(), "pin")
			require.NoError(t, os.Link(blobCachePath(live.Digest), pin))
			global.blobCacheMaxBytes = 10
			source := filepath.Join(t.TempDir(), "incoming")
			require.NoError(t, os.WriteFile(source, []byte("xyz"), 0600))
			sum := digest.FromString("xyz")

			require.ErrorContains(t, retainBlobWithMode(source, sum, 3, link), "live device files retained")
			require.FileExists(t, source)
			require.NoFileExists(t, blobCachePath(sum))
			require.FileExists(t, blobCachePath(cold.Digest))
			require.FileExists(t, blobCachePath(live.Digest))

			// At the exact boundary, evicting the cold file is sufficient.
			global.blobCacheMaxBytes = 11
			require.NoError(t, retainBlobWithMode(source, sum, 3, link))
			require.NoFileExists(t, blobCachePath(cold.Digest))
			require.FileExists(t, blobCachePath(live.Digest))
			require.FileExists(t, blobCachePath(sum))
		})
	}
}

func TestBlobCachePinnedFileLimitStillAllowsStagingRecovery(t *testing.T) {
	setupBlobCache(t)
	cold, _ := retainTestBlob(t, "cold")
	live, _ := retainTestBlob(t, "live")
	require.NoError(t, os.Link(blobCachePath(live.Digest), filepath.Join(t.TempDir(), "pin")))

	require.ErrorContains(t, trimBlobCache(100, 0, 0, trimForAdmission), "live device files retained")
	require.FileExists(t, blobCachePath(cold.Digest))
	require.ErrorContains(t, trimBlobCache(100, 0, 0, trimForRecovery), "live device files retained")
	require.NoFileExists(t, blobCachePath(cold.Digest))
	require.FileExists(t, blobCachePath(live.Digest))
}

func TestLocalBlobCacheBusyDisabledAndInvalidSource(t *testing.T) {
	setupBlobCache(t)
	desc, _ := retainTestBlob(t, "data")
	image := blobTestImage(t, desc)
	unlock, err := tryLock(blobCacheRoot(), "cache")
	require.NoError(t, err)

	readDir := t.TempDir()
	shortCtx, cancelShort := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancelShort()
	require.Empty(t, cachedLowers(shortCtx, readDir, image)[0].File)
	writeDir := t.TempDir()
	shortWriteCtx, cancelShortWrite := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancelShortWrite()
	err = retainCheckpointLayers(shortWriteCtx, nil, writeDir)
	require.ErrorIs(t, err, errBusy)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	go func() {
		time.Sleep(25 * time.Millisecond)
		unlock()
	}()
	require.NoError(t, retainCheckpointLayers(t.Context(), nil, t.TempDir()))

	// Concurrent readers holding a shared lock must still hit the local blob cache.
	unlockShared, err := trySharedLock(blobCacheRoot(), "cache")
	require.NoError(t, err)
	require.NotEmpty(t, cachedLowers(t.Context(), t.TempDir(), image)[0].File)
	go func() {
		time.Sleep(25 * time.Millisecond)
		unlockShared()
	}()
	require.NoError(t, retainCheckpointLayers(t.Context(), nil, t.TempDir()))

	global.blobCacheMaxBytes = 0
	require.Empty(t, cachedLowers(t.Context(), t.TempDir(), image)[0].File)
	require.NoError(t, retainCheckpointLayers(context.Background(), nil, t.TempDir()))
	global.blobCacheMaxBytes = 1024
	artifacts := t.TempDir()
	path := filepath.Join(artifacts, "blobs/sha256", desc.Digest.Encoded())
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
	require.NoError(t, os.Symlink(blobCachePath(desc.Digest), path))
	require.ErrorContains(t, retainCheckpointLayers(context.Background(), []oci.Descriptor{desc}, artifacts), "type mismatch")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, retainCheckpointLayers(ctx, []oci.Descriptor{desc}, artifacts), context.Canceled)
}

func TestLocalBlobCacheConcurrentPinAndReadWaitCleanly(t *testing.T) {
	setupBlobCache(t)
	seedDesc, _ := retainTestBlob(t, "shared-base-layer")
	image := blobTestImage(t, seedDesc)

	const workers = 4
	start := make(chan struct{})
	errs := make(chan error, workers*2)
	var wg sync.WaitGroup

	for i := range workers {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			payload := fmt.Sprintf("concurrent-checkpoint-%d", idx)
			desc := oci.Descriptor{Digest: digest.FromString(payload), Size: int64(len(payload))}
			staging := t.TempDir()
			artifactsDir := filepath.Join(staging, "artifacts")
			blobPath := filepath.Join(artifactsDir, "blobs/sha256", desc.Digest.Encoded())
			if err := os.MkdirAll(filepath.Dir(blobPath), 0o700); err != nil {
				errs <- err
				return
			}
			if err := os.WriteFile(blobPath, []byte(payload), 0o600); err != nil {
				errs <- err
				return
			}
			<-start
			errs <- retainCheckpointLayersWithPin(
				t.Context(),
				[]oci.Descriptor{seedDesc, desc},
				artifactsDir,
				filepath.Join(staging, ".cache-pins"),
				map[digest.Digest]bool{seedDesc.Digest: true, desc.Digest: true},
			)
		}(i)

		go func() {
			defer wg.Done()
			home := t.TempDir()
			<-start
			lowers := cachedLowers(t.Context(), home, image)
			if len(lowers) != 1 || lowers[0].File == "" {
				errs <- fmt.Errorf("cachedLowers missed local blob under contention: %+v", lowers)
				return
			}
			errs <- nil
		}()
	}

	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func TestLocalCheckpointMetadataAndBlobsSurviveStagingCleanup(t *testing.T) {
	setupBlobCache(t)
	root, snap := cacheTestManifest(t, "inherited"), cacheTestManifest(t, "checkpoint")
	registry := newManifestCacheRegistry(t, root)
	registry.byDigest[digest.FromBytes(snap).String()] = snap
	rootRef, snapRef := registry.reference(digest.FromBytes(root).String()), registry.reference(digest.FromBytes(snap).String())
	metadata, err := json.Marshal(map[string]any{"oci": ocitemplate.Pair{Rootfs: rootRef, Snapfiles: snapRef}})
	require.NoError(t, err)
	result := &ocitemplate.PublishedCheckpoint{Reference: ocitemplate.Prefix + snapRef, Metadata: metadata, Manifests: map[string]json.RawMessage{rootRef: root, snapRef: snap}}
	artifacts := t.TempDir()
	path := filepath.Join(artifacts, "blobs/sha256", digest.FromString("checkpoint").Encoded())
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
	require.NoError(t, os.WriteFile(path, []byte("checkpoint"), 0600))
	require.NoError(t, cacheCheckpoint(context.Background(), result, dockerConfig{}, artifacts))
	require.NoError(t, os.RemoveAll(artifacts))
	registry.mu.Lock()
	registry.deny = true
	registry.mu.Unlock()
	var template templateFile
	template.Template.Reference = result.Reference
	require.NoError(t, resolveTemplate(context.Background(), &template, dockerConfig{}))
	image, err := resolveImage(context.Background(), template.Template.Snapfiles, dockerConfig{})
	require.NoError(t, err)
	lowers := cachedLowers(t.Context(), t.TempDir(), image)
	content, err := os.ReadFile(lowers[0].File)
	require.NoError(t, err)
	require.Equal(t, "checkpoint", string(content))
	require.Zero(t, registry.requestCount(), "publication seeds metadata without fetching it")
	// Invalid publication metadata cannot be admitted even with valid files.
	result.Manifests[rootRef] = snap
	require.ErrorContains(t, cacheCheckpoint(context.Background(), result, dockerConfig{}, artifacts), "digest mismatch")
}

func TestSingleImageRootfsCacheAndPrepareWithoutSnapfiles(t *testing.T) {
	setupBlobCache(t)
	policy := []byte("{\"allow\":[\"example.com\"]}\n")
	policyFile := filepath.Join(t.TempDir(), "policy.json")
	require.NoError(t, os.WriteFile(policyFile, policy, 0600))
	doc := rootfsBootManifest()
	doc.Platform.StateFiles = map[string]artifacts.ManifestFile{
		"policy.json": {SHA256: digest.FromBytes(policy).Encoded(), SizeBytes: int64(len(policy))},
	}
	vm, err := json.Marshal(doc)
	require.NoError(t, err)
	config, err := ocitemplate.EncodeRootfsConfig(minimalImageConfig(), vm, map[string]string{"policy.json": policyFile})
	require.NoError(t, err)
	configDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, config)
	var image oci.Manifest
	require.NoError(t, json.Unmarshal(cacheTestManifest(t, "rootfs"), &image))
	image.Config = configDesc
	image.Annotations = map[string]string{ocitemplate.AnnotationRootfsMetadata: ocitemplate.RootfsMetadataVersion}
	root, err := json.Marshal(image)
	require.NoError(t, err)
	registry := newManifestCacheRegistry(t, root)
	ref := registry.reference(digest.FromBytes(root).String())
	metadata, err := json.Marshal(map[string]any{"oci": ocitemplate.Pair{
		Rootfs: ref, Metadata: &ocitemplate.RootfsMetadata{Manifest: vm, StateFiles: map[string][]byte{"policy.json": policy}},
	}})
	require.NoError(t, err)
	result := &ocitemplate.PublishedCheckpoint{Reference: ocitemplate.Prefix + ref, Metadata: metadata, Manifests: map[string]json.RawMessage{ref: root}}
	staging := t.TempDir()
	blob := filepath.Join(staging, "blobs", "sha256", configDesc.Digest.Encoded())
	require.NoError(t, os.MkdirAll(filepath.Dir(blob), 0700))
	symlinkTarget := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(symlinkTarget, config, 0600))
	require.NoError(t, os.Symlink(symlinkTarget, blob))
	require.ErrorContains(t, cacheCheckpoint(t.Context(), result, dockerConfig{}, staging), "type mismatch")
	require.NoError(t, os.Remove(blob))
	require.NoError(t, os.WriteFile(blob, config, 0600))
	require.NoError(t, cacheCheckpoint(t.Context(), result, dockerConfig{}, staging))
	require.NoError(t, os.RemoveAll(staging))
	var template templateFile
	template.Template.Reference = result.Reference
	require.NoError(t, resolveTemplate(t.Context(), &template, dockerConfig{}))
	require.Empty(t, template.snapfilesRef())
	home := t.TempDir()
	state := &sandboxState{MountPoint: filepath.Join(home, "mnt")}
	require.NoError(t, prepareTemplateMetadata(t.Context(), nil, home, state, template.RootfsMetadata, dockerConfig{}))
	raw, err := os.ReadFile(filepath.Join(state.MountPoint, inDiskManifest))
	require.NoError(t, err)
	require.JSONEq(t, string(vm), string(raw))
	gotPolicy, err := os.ReadFile(filepath.Join(state.MountPoint, "policy.json"))
	require.NoError(t, err)
	require.Equal(t, policy, gotPolicy)
	info, err := os.Stat(filepath.Join(state.MountPoint, "policy.json"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0600), info.Mode().Perm())
	require.Empty(t, state.SharedSnapfiles)
	require.Nil(t, state.Snapfiles)
	require.Zero(t, registry.requestCount())
	imageRef, err := parseRegistryReference(ref)
	require.NoError(t, err)
	imageRef.Reference = configDesc.Digest.String()
	path, err := createManifestCachePath(imageRef, dockerConfig{})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, append(config, ' '), 0600))
	var retry templateFile
	retry.Template.Reference = result.Reference
	require.Error(t, resolveTemplate(t.Context(), &retry, dockerConfig{}), "a corrupted config must be fetched again")
	require.Positive(t, registry.requestCount())
}

func TestLocalBlobAdmissionFailureKeepsManifestSeed(t *testing.T) {
	setupBlobCache(t)
	raw := cacheTestManifest(t, "large")
	registry := newManifestCacheRegistry(t, raw)
	ref := registry.reference(digest.FromBytes(raw).String())
	metadata, err := json.Marshal(map[string]any{"oci": ocitemplate.Pair{Rootfs: ref, Snapfiles: ref}})
	require.NoError(t, err)
	result := &ocitemplate.PublishedCheckpoint{Reference: ocitemplate.Prefix + ref, Metadata: metadata, Manifests: map[string]json.RawMessage{ref: raw}}
	artifacts := t.TempDir()
	path := filepath.Join(artifacts, "blobs/sha256", digest.FromString("large").Encoded())
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
	require.NoError(t, os.WriteFile(path, []byte("large"), 0600))
	global.blobCacheMaxBytes = 1
	require.ErrorContains(t, cacheCheckpoint(context.Background(), result, dockerConfig{}, artifacts), "exceeds")
	_, err = resolveImage(context.Background(), ref, dockerConfig{})
	require.NoError(t, err)
	require.Zero(t, registry.requestCount())
	require.FileExists(t, path)
}

func TestLocalBlobCrossFilesystemFallsBackWithoutCopy(t *testing.T) {
	setupBlobCache(t)
	other, err := os.MkdirTemp("/dev/shm", "fsb-blob-test-")
	if err != nil {
		t.Skip("separate tmpfs unavailable")
	}
	t.Cleanup(func() { _ = os.RemoveAll(other) })
	desc, cached := retainTestBlob(t, "cross-device")
	remoteDir, err := os.Stat(other)
	require.NoError(t, err)
	if cached.Sys().(*syscall.Stat_t).Dev == remoteDir.Sys().(*syscall.Stat_t).Dev {
		t.Skip("test requires separate filesystems")
	}
	require.Empty(t, cachedLowers(t.Context(), other, blobTestImage(t, desc))[0].File)
	path := filepath.Join(other, "source")
	require.NoError(t, os.WriteFile(path, []byte("new"), 0600))
	err = retainBlob(path, digest.FromString("new"), 3)
	require.ErrorIs(t, err, syscall.EXDEV)
	require.FileExists(t, path)
	require.NoFileExists(t, blobCachePath(digest.FromString("new")))
}

func TestTrimBlobCacheForSnapshotCapacity(t *testing.T) {
	setupBlobCache(t)
	unpinned, _ := retainTestBlob(t, "reclaimable")
	pinned, _ := retainTestBlob(t, "live")
	home := t.TempDir()
	lower := cachedLowers(t.Context(), home, blobTestImage(t, pinned))[0]
	require.NotEmpty(t, lower.File)
	run := func(ctx context.Context, minFree uint64) error {
		command := newTrimBlobCacheCommand()
		command.SetContext(ctx)
		command.SetArgs([]string{"--min-free-bytes", strconv.FormatUint(minFree, 10)})
		return command.Execute()
	}
	// Even with entries below the byte/file budget, a staging-space request
	// reclaims unpinned data. An impossible target must not unlink live files.
	require.ErrorContains(t, run(t.Context(), ^uint64(0)), "live device files retained")
	require.NoFileExists(t, blobCachePath(unpinned.Digest))
	require.FileExists(t, blobCachePath(pinned.Digest))
	data, err := os.ReadFile(lower.File)
	require.NoError(t, err)
	require.Equal(t, "live", string(data))

	// Disabling admission must not strand old cache contents. Reclamation
	// uses the same lock as admission and device pin creation.
	require.NoError(t, os.RemoveAll(home))
	global.blobCacheMaxBytes = 0
	unlock, err := tryLock(blobCacheRoot(), "cache")
	require.NoError(t, err)
	busyCtx, cancelBusy := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancelBusy()
	require.ErrorIs(t, run(busyCtx, 0), errBusy)
	require.FileExists(t, blobCachePath(pinned.Digest))
	go func() {
		time.Sleep(25 * time.Millisecond)
		unlock()
	}()
	require.NoError(t, run(t.Context(), 0))
	require.NoFileExists(t, blobCachePath(pinned.Digest))
}

func TestCacheCheckpointWithPinProtectsBlobsAndManifestsDuringUpload(t *testing.T) {
	setupBlobCache(t)
	root, snap := cacheTestManifest(t, "inherited"), cacheTestManifest(t, "publishing-layer")
	registry := newManifestCacheRegistry(t, root)
	registry.byDigest[digest.FromBytes(snap).String()] = snap
	rootRef := registry.reference(digest.FromBytes(root).String())
	snapRef := registry.reference(digest.FromBytes(snap).String())
	metadata, err := json.Marshal(map[string]any{"oci": ocitemplate.Pair{Rootfs: rootRef, Snapfiles: snapRef}})
	require.NoError(t, err)
	result := &ocitemplate.PublishedCheckpoint{
		Reference: ocitemplate.Prefix + snapRef,
		Metadata:  metadata,
		Manifests: map[string]json.RawMessage{rootRef: root, snapRef: snap},
	}

	staging := t.TempDir()
	artifactsDir := filepath.Join(staging, "artifacts")
	pinDir := filepath.Join(staging, ".cache-pins")
	layerSum := digest.FromString("publishing-layer")
	stagedBlob := filepath.Join(artifactsDir, "blobs/sha256", layerSum.Encoded())
	require.NoError(t, os.MkdirAll(filepath.Dir(stagedBlob), 0700))
	require.NoError(t, os.WriteFile(stagedBlob, []byte("publishing-layer"), 0600))

	// Exercise the CLI command with --pin-dir end-to-end.
	publishedFile := filepath.Join(staging, "published.json")
	authFile := filepath.Join(staging, "auth.json")
	pubBytes, err := json.Marshal(result)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(publishedFile, pubBytes, 0600))
	require.NoError(t, os.WriteFile(authFile, []byte(`{"auths":{}}`), 0600))
	cmd := newCacheCheckpointCommand()
	cmd.SetArgs([]string{
		"--published", publishedFile,
		"--docker-auth-file", authFile,
		"--artifacts", artifactsDir,
		"--pin-dir", pinDir,
	})
	require.NoError(t, cmd.Execute())

	// Staging blob must still exist (hardlinked, not moved) and share inode with cache (Nlink == 2).
	stagedInfo, err := os.Stat(stagedBlob)
	require.NoError(t, err)
	cachedBlobInfo, err := os.Stat(blobCachePath(layerSum))
	require.NoError(t, err)
	require.True(t, os.SameFile(stagedInfo, cachedBlobInfo))
	require.EqualValues(t, 2, cachedBlobInfo.Sys().(*syscall.Stat_t).Nlink)

	// Root manifest, snapfiles manifest, and .template must all have Nlink == 2.
	rootCachePath := testManifestCachePath(t, rootRef, dockerConfig{})
	snapCachePath := testManifestCachePath(t, snapRef, dockerConfig{})
	templateCachePath := snapCachePath + ".template"
	for _, path := range []string{rootCachePath, snapCachePath, templateCachePath} {
		info, statErr := os.Stat(path)
		require.NoError(t, statErr)
		require.EqualValues(t, 2, info.Sys().(*syscall.Stat_t).Nlink, "expected Nlink==2 for %s", path)
	}

	// Aggressive eviction must preserve 100% of pinned blobs and manifests.
	require.ErrorContains(t, trimBlobCache(0, 0, 0, trimForRecovery), "live device files retained")
	require.FileExists(t, blobCachePath(layerSum))
	require.NoError(t, trimManifestCache(manifestCacheRoot(), 0, 0))
	for _, path := range []string{rootCachePath, snapCachePath, templateCachePath} {
		require.FileExists(t, path)
	}

	// Removing staging drops Nlink back to 1 and allows normal LRU reclamation.
	require.NoError(t, os.RemoveAll(staging))
	require.NoError(t, trimBlobCache(0, 0, 0, trimForRecovery))
	require.NoFileExists(t, blobCachePath(layerSum))
	require.NoError(t, trimManifestCache(manifestCacheRoot(), 0, 0))
	for _, path := range []string{rootCachePath, snapCachePath, templateCachePath} {
		require.NoFileExists(t, path)
	}
}

func TestCacheCheckpointWithPinRootfsOnlyAndPreexistingBlob(t *testing.T) {
	setupBlobCache(t)
	policy := []byte("{\"allow\":[\"example.com\"]}\n")
	policyFile := filepath.Join(t.TempDir(), "policy.json")
	require.NoError(t, os.WriteFile(policyFile, policy, 0600))
	doc := rootfsBootManifest()
	doc.Platform.StateFiles = map[string]artifacts.ManifestFile{
		"policy.json": {SHA256: digest.FromBytes(policy).Encoded(), SizeBytes: int64(len(policy))},
	}
	vm, err := json.Marshal(doc)
	require.NoError(t, err)
	configBytes, err := ocitemplate.EncodeRootfsConfig(minimalImageConfig(), vm, map[string]string{"policy.json": policyFile})
	require.NoError(t, err)
	configDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, configBytes)
	var image oci.Manifest
	require.NoError(t, json.Unmarshal(cacheTestManifest(t, "rootfs-pinned"), &image))
	image.Config = configDesc
	image.Annotations = map[string]string{ocitemplate.AnnotationRootfsMetadata: ocitemplate.RootfsMetadataVersion}
	rootBytes, err := json.Marshal(image)
	require.NoError(t, err)
	registry := newManifestCacheRegistry(t, rootBytes)
	ref := registry.reference(digest.FromBytes(rootBytes).String())
	metadata, err := json.Marshal(map[string]any{"oci": ocitemplate.Pair{
		Rootfs:   ref,
		Metadata: &ocitemplate.RootfsMetadata{Manifest: vm, StateFiles: map[string][]byte{"policy.json": policy}},
	}})
	require.NoError(t, err)
	result := &ocitemplate.PublishedCheckpoint{
		Reference: ocitemplate.Prefix + ref,
		Metadata:  metadata,
		Manifests: map[string]json.RawMessage{ref: rootBytes},
	}

	// Pre-populate the blob cache with a separate inode (Nlink == 1) to verify
	// cacheCheckpointWithPin still pins the existing cache entry via pinDir.
	layerDesc := image.Layers[0]
	retainTestBlob(t, "rootfs-pinned")
	beforeInfo, err := os.Stat(blobCachePath(layerDesc.Digest))
	require.NoError(t, err)
	require.EqualValues(t, 1, beforeInfo.Sys().(*syscall.Stat_t).Nlink)

	staging := t.TempDir()
	artifactsDir := filepath.Join(staging, "artifacts")
	pinDir := filepath.Join(staging, ".cache-pins")
	require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "blobs/sha256"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs/sha256", configDesc.Digest.Encoded()), configBytes, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs/sha256", layerDesc.Digest.Encoded()), []byte("rootfs-pinned"), 0600))

	require.NoError(t, cacheCheckpointWithPin(t.Context(), result, dockerConfig{}, artifactsDir, pinDir))

	// Both the pre-existing blob and RootfsOnly manifest + config must be pinned (Nlink == 2).
	afterBlobInfo, err := os.Stat(blobCachePath(layerDesc.Digest))
	require.NoError(t, err)
	require.EqualValues(t, 2, afterBlobInfo.Sys().(*syscall.Stat_t).Nlink)

	rootCachePath := testManifestCachePath(t, ref, dockerConfig{})
	configRef, err := parseRegistryReference(ref)
	require.NoError(t, err)
	configRef.Reference = configDesc.Digest.String()
	configCachePath, err := createManifestCachePath(configRef, dockerConfig{})
	require.NoError(t, err)
	for _, path := range []string{rootCachePath, configCachePath} {
		info, statErr := os.Stat(path)
		require.NoError(t, statErr)
		require.EqualValues(t, 2, info.Sys().(*syscall.Stat_t).Nlink)
	}

	require.ErrorContains(t, trimBlobCache(0, 0, 0, trimForRecovery), "live device files retained")
	require.NoError(t, trimManifestCache(manifestCacheRoot(), 0, 0))
	require.FileExists(t, blobCachePath(layerDesc.Digest))
	require.FileExists(t, rootCachePath)
	require.FileExists(t, configCachePath)

	// Disabling blob cache fails closed when pinDir is requested.
	global.blobCacheMaxBytes = 0
	require.ErrorContains(t, cacheCheckpointWithPin(t.Context(), result, dockerConfig{}, artifactsDir, filepath.Join(t.TempDir(), "pins")), "disabled")

	// After removing pinDir, pre-existing blob and RootfsOnly manifests reclaim normally.
	global.blobCacheMaxBytes = 1 << 20
	require.NoError(t, os.RemoveAll(pinDir))
	require.NoError(t, trimBlobCache(0, 0, 0, trimForRecovery))
	require.NoFileExists(t, blobCachePath(layerDesc.Digest))
	require.NoError(t, trimManifestCache(manifestCacheRoot(), 0, 0))
	require.NoFileExists(t, rootCachePath)
	require.NoFileExists(t, configCachePath)
}

func TestCacheCheckpointWithPinProtectsInheritedCachedBlobsAbsentFromStaging(t *testing.T) {
	setupBlobCache(t)
	// Seed an inherited layer (e.g. from a failed-parent chain or cross-registry
	// source) in the shared blob cache with Nlink == 1, while leaving it absent
	// from staging/artifacts. Also include a remote-only base layer absent from
	// both staging and the local blob cache.
	inheritedDesc, _ := retainTestBlob(t, "inherited-chain-layer")
	remoteBaseDesc := oci.Descriptor{
		MediaType: overlaybdZfileLayerMediaType,
		Digest:    digest.FromString("remote-base-layer"),
		Size:      int64(len("remote-base-layer")),
	}
	newDesc := oci.Descriptor{
		MediaType: overlaybdZfileLayerMediaType,
		Digest:    digest.FromString("new-delta-layer"),
		Size:      int64(len("new-delta-layer")),
	}

	var rootManifest oci.Manifest
	require.NoError(t, json.Unmarshal(cacheTestManifest(t, "placeholder"), &rootManifest))
	rootManifest.Layers = []oci.Descriptor{remoteBaseDesc, inheritedDesc, newDesc}
	rootRaw, err := json.Marshal(rootManifest)
	require.NoError(t, err)
	snapRaw := cacheTestManifest(t, "snap-delta-layer")

	reg := newManifestCacheRegistry(t, rootRaw)
	reg.byDigest[digest.FromBytes(snapRaw).String()] = snapRaw
	rootRef := reg.reference(digest.FromBytes(rootRaw).String())
	snapRef := reg.reference(digest.FromBytes(snapRaw).String())
	meta, err := json.Marshal(map[string]any{"oci": ocitemplate.Pair{Rootfs: rootRef, Snapfiles: snapRef}})
	require.NoError(t, err)
	result := &ocitemplate.PublishedCheckpoint{
		Reference: ocitemplate.Prefix + snapRef,
		Metadata:  meta,
		Manifests: map[string]json.RawMessage{rootRef: rootRaw, snapRef: snapRaw},
	}

	staging := t.TempDir()
	artifactsDir := filepath.Join(staging, "artifacts")
	pinDir := filepath.Join(staging, ".cache-pins")
	require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "blobs/sha256"), 0o700))
	// Only write the newly packed layers into staging; inheritedDesc is absent.
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs/sha256", newDesc.Digest.Encoded()), []byte("new-delta-layer"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs/sha256", digest.FromString("snap-delta-layer").Encoded()), []byte("snap-delta-layer"), 0o600))

	require.NoError(t, cacheCheckpointWithPin(t.Context(), result, dockerConfig{}, artifactsDir, pinDir))

	// Inherited cached blob must now have Nlink == 2 via pinDir and survive LRU eviction.
	inheritedInfo, err := os.Stat(blobCachePath(inheritedDesc.Digest))
	require.NoError(t, err)
	require.EqualValues(t, 2, inheritedInfo.Sys().(*syscall.Stat_t).Nlink)
	require.ErrorContains(t, trimBlobCache(0, 0, 0, trimForRecovery), "live device files retained")
	require.FileExists(t, blobCachePath(inheritedDesc.Digest))
	require.FileExists(t, blobCachePath(newDesc.Digest))

	// Removing staging drops Nlink back to 1 and allows normal LRU reclamation.
	require.NoError(t, os.RemoveAll(staging))
	require.NoError(t, trimBlobCache(0, 0, 0, trimForRecovery))
	require.NoFileExists(t, blobCachePath(inheritedDesc.Digest))
	require.NoFileExists(t, blobCachePath(newDesc.Digest))

	// When a required local blob vanished from the blob cache before pinning
	// acquired the cache lock, cacheCheckpointWithPin must fail closed and
	// release any manifest pins created during the same call.
	vanishedStaging := t.TempDir()
	vanishedArtifacts := filepath.Join(vanishedStaging, "artifacts")
	vanishedPinDir := filepath.Join(vanishedStaging, ".cache-pins")
	require.NoError(t, os.MkdirAll(filepath.Join(vanishedArtifacts, "blobs/sha256"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(vanishedArtifacts, "blobs/sha256", newDesc.Digest.Encoded()), []byte("new-delta-layer"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(vanishedArtifacts, "blobs/sha256", digest.FromString("snap-delta-layer").Encoded()), []byte("snap-delta-layer"), 0o600))
	result.RequiredLocalBlobs = []string{inheritedDesc.Digest.String()}
	err = cacheCheckpointWithPin(t.Context(), result, dockerConfig{}, vanishedArtifacts, vanishedPinDir)
	require.ErrorContains(t, err, "missing from local cache")
	require.NoError(t, trimManifestCache(manifestCacheRoot(), 0, 0))
	require.NoFileExists(t, testManifestCachePath(t, rootRef, dockerConfig{}))

	// Conflicting sizes for the same digest across rootfs and snapfiles must be rejected.
	var conflictSnap oci.Manifest
	require.NoError(t, json.Unmarshal(snapRaw, &conflictSnap))
	conflictSnap.Layers = []oci.Descriptor{{
		MediaType: overlaybdZfileLayerMediaType,
		Digest:    newDesc.Digest,
		Size:      newDesc.Size + 1,
	}}
	conflictSnapRaw, err := json.Marshal(conflictSnap)
	require.NoError(t, err)
	conflictSnapRef := reg.reference(digest.FromBytes(conflictSnapRaw).String())
	conflictMeta, err := json.Marshal(map[string]any{"oci": ocitemplate.Pair{Rootfs: rootRef, Snapfiles: conflictSnapRef}})
	require.NoError(t, err)
	conflictResult := &ocitemplate.PublishedCheckpoint{
		Reference: ocitemplate.Prefix + conflictSnapRef,
		Metadata:  conflictMeta,
		Manifests: map[string]json.RawMessage{rootRef: rootRaw, conflictSnapRef: conflictSnapRaw},
	}
	err = cacheCheckpointWithPin(t.Context(), conflictResult, dockerConfig{}, vanishedArtifacts, filepath.Join(t.TempDir(), "pins"))
	require.ErrorContains(t, err, "conflicting checkpoint layer size")
}

func TestCacheCheckpointWithPinEXDEVFailsClosedAtBothStages(t *testing.T) {
	setupBlobCache(t)
	otherFS, err := os.MkdirTemp("/dev/shm", "fsb-exdev-pin-test-")
	if err != nil {
		t.Skip("separate tmpfs unavailable")
	}
	t.Cleanup(func() { _ = os.RemoveAll(otherFS) })

	localInfo, err := os.Stat(global.stateDir)
	require.NoError(t, err)
	otherInfo, err := os.Stat(otherFS)
	require.NoError(t, err)
	if localInfo.Sys().(*syscall.Stat_t).Dev == otherInfo.Sys().(*syscall.Stat_t).Dev {
		t.Skip("test requires separate filesystems")
	}

	root, snap := cacheTestManifest(t, "exdev-root"), cacheTestManifest(t, "exdev-snap")
	reg := newManifestCacheRegistry(t, root)
	reg.byDigest[digest.FromBytes(snap).String()] = snap
	rootRef := reg.reference(digest.FromBytes(root).String())
	snapRef := reg.reference(digest.FromBytes(snap).String())
	metadata, err := json.Marshal(map[string]any{"oci": ocitemplate.Pair{Rootfs: rootRef, Snapfiles: snapRef}})
	require.NoError(t, err)
	result := &ocitemplate.PublishedCheckpoint{
		Reference: ocitemplate.Prefix + snapRef,
		Metadata:  metadata,
		Manifests: map[string]json.RawMessage{rootRef: root, snapRef: snap},
	}

	// Stage 1: EXDEV at manifest pinning leaves zero pins in otherFS.
	localArtifacts := filepath.Join(t.TempDir(), "artifacts")
	require.NoError(t, os.MkdirAll(filepath.Join(localArtifacts, "blobs/sha256"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(localArtifacts, "blobs/sha256", digest.FromString("exdev-snap").Encoded()), []byte("exdev-snap"), 0o600))
	crossPinDir := filepath.Join(otherFS, "pins")
	err = cacheCheckpointWithPin(t.Context(), result, dockerConfig{}, localArtifacts, crossPinDir)
	require.ErrorIs(t, err, syscall.EXDEV)
	entries, readErr := os.ReadDir(filepath.Join(crossPinDir, "manifests"))
	require.True(t, os.IsNotExist(readErr) || len(entries) == 0)

	// Stage 2: manifests pin on the same fs, then blob pinning hits EXDEV;
	// manifest pins must be rolled back (evictable) and staging blob stays intact.
	crossArtifacts := filepath.Join(otherFS, "artifacts")
	stagedBlob := filepath.Join(crossArtifacts, "blobs/sha256", digest.FromString("exdev-snap").Encoded())
	require.NoError(t, os.MkdirAll(filepath.Dir(stagedBlob), 0o700))
	require.NoError(t, os.WriteFile(stagedBlob, []byte("exdev-snap"), 0o600))
	localPinDir := filepath.Join(t.TempDir(), "pins")
	err = cacheCheckpointWithPin(t.Context(), result, dockerConfig{}, crossArtifacts, localPinDir)
	require.ErrorIs(t, err, syscall.EXDEV)
	require.FileExists(t, stagedBlob)
	require.NoError(t, trimManifestCache(manifestCacheRoot(), 0, 0))
	require.NoFileExists(t, testManifestCachePath(t, rootRef, dockerConfig{}))
	require.NoFileExists(t, testManifestCachePath(t, snapRef, dockerConfig{}))
}

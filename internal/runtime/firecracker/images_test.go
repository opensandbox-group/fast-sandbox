package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/directvm"
)

func TestImageCachePathIsContentAddressed(t *testing.T) {
	root := t.TempDir()
	first, err := imageCachePath(root, "example.com/app:v1")
	require.NoError(t, err)
	second, err := imageCachePath(root, "example.com/app@sha256:deadbeef")
	require.NoError(t, err)
	require.NotEqual(t, first, second)
	require.Equal(t, filepath.Join(root, imageCacheDir, imageKey("example.com/app:v1"), rootfsImageName), first)

	_, err = imageCachePath(root, "")
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestResolveRootfsImage(t *testing.T) {
	root := t.TempDir()
	image := "example.com/app:v1"

	_, err := resolveRootfsImage(root, image)
	require.True(t, errors.Is(err, ErrImageNotReady))

	path, err := imageCachePath(root, image)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte("rootfs"), 0o640))

	resolved, err := resolveRootfsImage(root, image)
	require.NoError(t, err)
	require.Equal(t, path, resolved)
}

func TestLocalCacheRejectsIncompleteManifest(t *testing.T) {
	root, image := t.TempDir(), "example.com/legacy-overlaybd:v1"
	path, err := imageCachePath(root, image)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	for _, name := range []string{rootfsImageName, vmstateSnapshotName, memorySnapshotName} {
		require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(path), name), []byte(name), 0o640))
	}
	manifest := cachedManifestPath(root, image)
	require.NoError(t, os.WriteFile(manifest, []byte(`{"format":"overlaybd"}`), 0o640))
	require.ErrorIs(t, verifyRestorableImage(root, image), ErrInvalidConfig)
	cfg := firecrackerConfigForTest(t, root)
	services := newFirecrackerBackendServices(BackendConfig{}, cfg, "")
	require.ErrorIs(t, services.PullImage(context.Background(), image), ErrInvalidConfig)

	// The supported native cache remains usable without a runtime-agent.
	raw, err := json.Marshal(testManifestDocument(t))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(manifest, raw, 0o640))
	require.NoError(t, verifyRestorableImage(root, image))
	require.NoError(t, services.PullImage(context.Background(), image))
}

func TestListCachedImagesAndDriverSurfaces(t *testing.T) {
	root := t.TempDir()
	services := newFirecrackerBackendServices(BackendConfig{}, firecrackerConfigForTest(t, root), "")

	images, err := services.ListImages(context.Background())
	require.NoError(t, err)
	require.Empty(t, images)

	require.True(t, errors.Is(services.PullImage(context.Background(), "example.com/missing:v1"), ErrImageNotReady))

	path, err := imageCachePath(root, "example.com/app:v1")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte("rootfs"), 0o640))
	require.NoError(t, services.PullImage(context.Background(), "example.com/app:v1"))

	images, err = services.ListImages(context.Background())
	require.NoError(t, err)
	require.ElementsMatch(t, []string{imageKey("example.com/app:v1")}, images)
}

func TestGarbageCollectImages(t *testing.T) {
	root := t.TempDir()
	useCount := make(map[string]int64)
	seedImage := func(image string) string {
		path, err := imageCachePath(root, image)
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte("rootfs"), 0o640))
		return imageKey(image)
	}
	// hot and cold are both unreferenced; the LFU order evicts cold first.
	hot := seedImage("example.com/hot:v1")
	cold := seedImage("example.com/cold:v1")
	useCount[hot] = 100
	useCount[cold] = 1
	// unknown has no recorded use: it counts as zero and is the first victim.
	unknown := seedImage("example.com/unknown:v1")

	// A managed Sandbox pins its image through its durable state.
	used := seedImage("example.com/used:v1")
	useCount[used] = 5
	directory, err := ensureSandboxDir(root, "sbx-1")
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{Desired: fastletapi.SandboxDesiredSpec{Image: "example.com/used:v1"}, Identity: fastletapi.SandboxIdentity{SandboxUID: "sbx-1"}},
		Phase:  PhaseRunning,
	}))

	// Unknown content in the cache root is never collected.
	junk := filepath.Join(root, imageCacheDir, "not-a-digest")
	require.NoError(t, os.MkdirAll(junk, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(junk, "rootfs.img"), []byte("junk"), 0o640))

	// The limit fits exactly the referenced image (6 bytes): everything
	// unreferenced is evicted, hot last because it is the most frequently
	// used.
	var pins imageCachePins
	removed, err := pins.garbageCollectImages(root, 6, useCount)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{unknown, cold, hot}, removed)
	_, err = os.Stat(filepath.Join(root, imageCacheDir, used))
	require.NoError(t, err, "referenced image must survive GC")
	_, err = os.Stat(junk)
	require.NoError(t, err, "non-digest entries must be left alone")

	// With a limit of two images the least frequently used are evicted first
	// and the hot image survives.
	cold = seedImage("example.com/cold:v1")
	unknown = seedImage("example.com/unknown:v1")
	hot = seedImage("example.com/hot:v1")
	removed, err = pins.garbageCollectImages(root, 12, useCount)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{unknown, cold}, removed)
	_, err = os.Stat(filepath.Join(root, imageCacheDir, hot))
	require.NoError(t, err, "high-frequency image must survive eviction")

	// Unreadable Sandbox state aborts the collection entirely.
	second, err := ensureSandboxDir(root, "sbx-2")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(metaPath(second), []byte("{corrupt"), 0o600))
	_, err = pins.garbageCollectImages(root, 12, useCount)
	require.Error(t, err)
	_, err = os.Stat(filepath.Join(root, imageCacheDir, hot))
	require.NoError(t, err, "collection must not remove anything when a state cannot be read")

	// After the referencing Sandbox is deleted the image becomes evictable;
	// the lower-frequency one goes first.
	require.NoError(t, removeSandboxDir(directory))
	require.NoError(t, os.Remove(metaPath(second)))
	removed, err = pins.garbageCollectImages(root, 6, useCount)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{used}, removed)
	_, err = os.Stat(filepath.Join(root, imageCacheDir, hot))
	require.NoError(t, err, "high-frequency image must survive eviction")
}

// TestGarbageCollectImagesSkipsLinkedPublishingEntries covers the
// publishing-window pin: a cache entry whose files are hardlinked from a
// snapshot staging directory (st_nlink >= 2) must never be evicted, even
// when the cache is over its limit and the entry has no recorded use. Once
// the staging link is gone (upload finished), the entry becomes evictable.
func TestGarbageCollectImagesSkipsLinkedPublishingEntries(t *testing.T) {
	root := t.TempDir()
	publishingPath, err := imageCachePath(root, "publishing-tpl")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(publishingPath), 0o750))
	require.NoError(t, os.WriteFile(publishingPath, []byte("rootfs"), 0o640))
	// The staging link: hardlink the cache rootfs into a staging directory,
	// exactly as commitSnapshotCacheFiles does before the upload.
	staging := filepath.Join(root, snapshotStagingDir, "snap-linked")
	require.NoError(t, os.MkdirAll(staging, 0o750))
	require.NoError(t, os.Link(publishingPath, filepath.Join(staging, publishedRootfsName)))

	plainPath, err := imageCachePath(root, "example.com/plain:v1")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(plainPath), 0o750))
	require.NoError(t, os.WriteFile(plainPath, []byte("rootfs"), 0o640))

	// The limit (5 bytes) fits nothing: every evictable entry goes, but the
	// linked entry is pinned even though it is unreferenced and has no
	// recorded use.
	var pins imageCachePins
	removed, err := pins.garbageCollectImages(root, 5, map[string]int64{})
	require.NoError(t, err)
	require.Equal(t, []string{imageKey("example.com/plain:v1")}, removed)
	_, err = os.Stat(publishingPath)
	require.NoError(t, err, "a publishing-window cache entry must survive GC")

	// Releasing staging (the post-publish cleanup) unpins the entry.
	require.NoError(t, os.RemoveAll(staging))
	removed, err = pins.garbageCollectImages(root, 5, map[string]int64{})
	require.NoError(t, err)
	require.Equal(t, []string{imageKey("publishing-tpl")}, removed)
}

func TestRelinkCommittedCacheToStagingConcurrentPinsAndOptionalBundles(t *testing.T) {
	root := t.TempDir()
	ref := "relink-concurrent-tpl"
	cacheDir := filepath.Join(root, imageCacheDir, imageKey(ref))

	seedStaging := func(name string) (string, string) {
		dir := filepath.Join(root, snapshotStagingDir, name)
		require.NoError(t, os.MkdirAll(dir, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(dir, publishedRootfsName), []byte("rootfs-bytes"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(dir, vmstateSnapshotName), []byte("vmstate-bytes"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(dir, memorySnapshotName), []byte("memory-bytes"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(dir, vaultBundleName), []byte("vault-bytes"), 0o640))
		require.NoError(t, os.WriteFile(filepath.Join(dir, policyBundleName), []byte("policy-bytes"), 0o640))
		doc := testBootManifestDoc(t, false, nil)
		doc["files"] = map[string]any{
			publishedRootfsName: map[string]any{"sha256": artifacts.SHA256Of([]byte("rootfs-bytes")), "sizeBytes": 12},
			vmstateSnapshotName: map[string]any{"sha256": artifacts.SHA256Of([]byte("vmstate-bytes")), "sizeBytes": 13},
			memorySnapshotName:  map[string]any{"sha256": artifacts.SHA256Of([]byte("memory-bytes")), "sizeBytes": 12},
		}
		raw, err := json.Marshal(doc)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, snapshotManifestName), raw, 0o600))
		return dir, artifacts.SHA256Of(raw)
	}

	nlink := func(path string) uint64 {
		info, err := os.Stat(path)
		require.NoError(t, err)
		stat, ok := info.Sys().(*syscall.Stat_t)
		require.True(t, ok)
		return uint64(stat.Nlink)
	}

	// Initial commit by task 0, followed by task 0 acknowledgment dropping nlink back to 1.
	staging0, digest := seedStaging("snap-relink-0")
	pinned, err := commitSnapshotCacheFiles(root, ref, digest, staging0, true, nil, nil)
	require.NoError(t, err)
	require.True(t, pinned)
	require.NoError(t, os.RemoveAll(staging0))
	require.Equal(t, uint64(1), nlink(filepath.Join(cacheDir, rootfsImageName)))
	require.Equal(t, uint64(1), nlink(filepath.Join(cacheDir, vaultBundleName)))
	require.Equal(t, uint64(1), nlink(filepath.Join(cacheDir, policyBundleName)))

	// Task A and Task B concurrently commit the same already-cached set: both
	// must relink cache -> staging, stacking independent hardlink pins (nlink=3)
	// across core files and optional vault/policy bundles.
	stagingA, _ := seedStaging("snap-relink-a")
	pinnedA, err := commitSnapshotCacheFiles(root, ref, digest, stagingA, true, nil, nil)
	require.NoError(t, err)
	require.True(t, pinnedA)
	require.Equal(t, uint64(2), nlink(filepath.Join(cacheDir, rootfsImageName)))
	require.Equal(t, uint64(2), nlink(filepath.Join(cacheDir, vaultBundleName)))
	require.Equal(t, uint64(2), nlink(filepath.Join(cacheDir, policyBundleName)))

	stagingB, _ := seedStaging("snap-relink-b")
	pinnedB, err := commitSnapshotCacheFiles(root, ref, digest, stagingB, true, nil, nil)
	require.NoError(t, err)
	require.True(t, pinnedB)
	require.Equal(t, uint64(3), nlink(filepath.Join(cacheDir, rootfsImageName)))
	require.Equal(t, uint64(3), nlink(filepath.Join(cacheDir, vaultBundleName)))
	require.Equal(t, uint64(3), nlink(filepath.Join(cacheDir, policyBundleName)))

	// Releasing Task A must leave Task B's pin intact (nlink=2), so GC cannot evict.
	require.NoError(t, os.RemoveAll(stagingA))
	require.Equal(t, uint64(2), nlink(filepath.Join(cacheDir, rootfsImageName)))
	var pins imageCachePins
	removed, err := pins.garbageCollectImages(root, 1, map[string]int64{})
	require.NoError(t, err)
	require.Empty(t, removed, "cache entry still pinned by Task B must survive GC")

	// Missing cached optional bundle causes relink to fail cleanly without leaving temp files.
	require.NoError(t, os.Remove(filepath.Join(cacheDir, policyBundleName)))
	stagingC, _ := seedStaging("snap-relink-c")
	require.False(t, relinkCommittedCacheToStaging(root, ref, stagingC, true))
	entries, err := os.ReadDir(stagingC)
	require.NoError(t, err)
	for _, entry := range entries {
		require.False(t, strings.HasPrefix(entry.Name(), ".relink-"), "failed relink must not leave temp files: %s", entry.Name())
	}

	// Releasing Task B drops nlink to 1, allowing GC to reclaim the entry.
	require.NoError(t, os.RemoveAll(stagingB))
	removed, err = pins.garbageCollectImages(root, 1, map[string]int64{})
	require.NoError(t, err)
	require.Equal(t, []string{imageKey(ref)}, removed)
}

// TestGarbageCollectImagesPinsRestoreCheckpoint covers a Sandbox resumed from
// a pause checkpoint: its later snapshots read the checkpoint's cached
// manifest as the source image, so the GC must keep that entry as well as the
// template image.
func TestGarbageCollectImagesPinsRestoreCheckpoint(t *testing.T) {
	root := t.TempDir()
	seed := func(reference string) string {
		path, err := imageCachePath(root, reference)
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte("rootfs"), 0o640))
		return imageKey(reference)
	}
	digest := strings.Repeat("ab", 32)
	template := seed("tpl-resumed")
	checkpoint := seed(artifacts.CheckpointReference(digest))
	other := seed("example.com/other:v1")

	directory, err := ensureSandboxDir(root, "sbx-resumed")
	require.NoError(t, err)
	require.NoError(t, saveState(directory, &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Desired: fastletapi.SandboxDesiredSpec{Image: "tpl-resumed", Restore: &fastletapi.RestoreSpec{
				ManifestRef: "s3://bucket/publish/abababababababab/manifest.json", ArtifactDigest: digest,
			}},
			Identity: fastletapi.SandboxIdentity{SandboxUID: "sbx-resumed"},
		},
		Phase: PhaseRunning,
	}))

	// The limit (6 bytes) fits only one entry: every unpinned entry goes,
	// the pinned ones stay even though the cache remains over the limit.
	var pins imageCachePins
	removed, err := pins.garbageCollectImages(root, 6, map[string]int64{})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{other}, removed)
	for _, pinned := range []string{template, checkpoint} {
		_, err = os.Stat(filepath.Join(root, imageCacheDir, pinned))
		require.NoError(t, err, "the template and the restore checkpoint of a live Sandbox must survive GC")
	}
}

func TestImageGCStaleScanCannotEvictRestoreAfterPreparingCommit(t *testing.T) {
	root, services := newDeliveryServices(t, nil, 0)
	services.imageCacheLimitBytes = 1
	store, err := NewFileInstanceStore(FileInstanceStoreConfig{StateRoot: root})
	require.NoError(t, err)
	restore := &fastletapi.RestoreSpec{
		ManifestRef: "s3://bucket/checkpoint/manifest.json", ArtifactDigest: strings.Repeat("ab", 32),
	}
	ref := artifacts.CheckpointReference(restore.ArtifactDigest)
	seedCachedRestoreSet(t, root, ref)
	desired := fastletapi.SandboxDesiredSpec{Image: "template", Restore: restore}
	id := testIdentity("resuming")

	// Stop after candidate selection, before the final eviction check.
	finish := services.imagePins.beginScan()
	referenced, err := collectReferencedImageKeys(root)
	require.NoError(t, err)
	entries, _, err := collectEvictableImages(root, referenced, nil)
	require.NoError(t, err)
	require.Len(t, entries, 1)

	release := services.pinBootSource(desired)
	require.NoError(t, store.Commit(t.Context(), directvm.InstanceRecord{
		Attempt: directvm.VMRef{Identity: id},
		Config:  fastletapi.RuntimeSandboxConfig{Identity: id, Desired: desired},
		Phase:   directvm.InstancePhasePreparing,
		Source:  directvm.ArtifactRef{Ref: ref, Provider: ArtifactProviderNative},
	}))
	release()
	evicted, err := services.imagePins.evictCachedImageIfUnpinned(root, entries[0].digest)
	require.NoError(t, err)
	require.False(t, evicted)
	finish()

	services.gcImageCache()
	require.FileExists(t, cachedManifestPath(root, ref))
	require.NoError(t, store.Forget(t.Context(), id))
	services.gcImageCache()
	require.NoFileExists(t, cachedManifestPath(root, ref))
}

func TestImageGCOnlyBlocksPinsForDigestBeingRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var pins imageCachePins
		finish := pins.beginRemoval("busy")
		require.NotNil(t, finish)
		acquired := make(chan struct{})
		go func() {
			defer pins.pin("busy")()
			close(acquired)
		}()
		synctest.Wait()
		select {
		case <-acquired:
			t.Fatal("pin acquired during removal")
		default:
		}
		pins.pin("other")()
		finish()
		<-acquired
	})
}

func TestImageGCOverlappingBootPins(t *testing.T) {
	root, services := newDeliveryServices(t, nil, 0)
	services.imageCacheLimitBytes = 1
	desired := fastletapi.SandboxDesiredSpec{Image: deliveryTestImage}
	seedCachedRestoreSet(t, root, desired.Image)
	first := services.pinBootSource(desired)
	second := services.pinBootSource(desired)
	first()
	services.gcImageCache()
	require.FileExists(t, cachedManifestPath(root, desired.Image))
	second()
	services.gcImageCache()
	require.NoFileExists(t, cachedManifestPath(root, desired.Image))
}

// TestImageGCLoopRunsIndependently verifies the cache GC is driven by its own
// periodic loop, not by Sandbox lifecycle events, and stops on Close.
func TestImageGCLoopRunsIndependently(t *testing.T) {
	root := t.TempDir()
	config := firecrackerConfigForTest(t, root)
	profile := runtimecatalog.RuntimeProfile{
		Name: apiv1alpha2.RuntimeFirecracker, Firecracker: &config,
		Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
	}
	const gcInterval = 30 * time.Millisecond

	seedImage := func(image string) string {
		path, err := imageCachePath(root, image)
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte("rootfs"), 0o640))
		return imageKey(image)
	}
	waitFor := func(image string, gone bool) {
		t.Helper()
		path := filepath.Join(root, imageCacheDir, image)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			_, err := os.Stat(path)
			if (err != nil && gone) || (err == nil && !gone) {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		require.Failf(t, "timeout waiting for image %s (gone=%v)", image, gone)
	}

	// Over its limit, the loop evicts the unreferenced image without any Sandbox event.
	assembled, err := OpenBackend(context.Background(), BackendConfig{
		Profile:              profile,
		ImageGCInterval:      gcInterval,
		ImageCacheLimitBytes: 1,
		CheckStorage:         func(context.Context, string) error { return nil },
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = assembled.Close() })

	unused := seedImage("example.com/unused:v1")
	waitFor(unused, true)

	// Close stops the loop: an image added afterwards is left alone.
	require.NoError(t, assembled.Close())
	after := seedImage("example.com/after:v1")
	time.Sleep(3 * gcInterval)
	_, err = os.Stat(filepath.Join(root, imageCacheDir, after))
	require.NoError(t, err, "loop must stop when the backend is closed")

	// Under its limit, a freshly opened loop leaves images alone even when unreferenced.
	underLimit, err := OpenBackend(context.Background(), BackendConfig{
		Profile:              profile,
		ImageGCInterval:      gcInterval,
		ImageCacheLimitBytes: 1024,
		CheckStorage:         func(context.Context, string) error { return nil },
	})
	require.NoError(t, err)
	defer func() { _ = underLimit.Close() }()
	hot := seedImage("example.com/hot:v1")
	time.Sleep(3 * gcInterval)
	_, err = os.Stat(filepath.Join(root, imageCacheDir, hot))
	require.NoError(t, err, "image under the cache limit must survive the loop")
}

// Native cold boots need only rootfs and declared platform files, but the
// manifest remains the commit point and every declared digest must match.
func TestNativeRootfsDeliveryRequiresCommittedCompleteCache(t *testing.T) {
	root, image := t.TempDir(), "native-rootfs"
	dir := filepath.Dir(cachedManifestPath(root, image))
	require.NoError(t, os.MkdirAll(dir, 0o700))
	disk, policy := []byte("native-disk"), []byte(`{"version":1}`)
	manifest := newMetadataTestVMManifest()
	manifest.Platform = &artifacts.VMPlatform{SnapshotMode: "rootfsOnly", StateFiles: map[string]artifacts.ManifestFile{
		"policy.json": {SHA256: artifacts.SHA256Of(policy), SizeBytes: int64(len(policy))},
	}}
	manifest.Kernel.Cmdline = "root=/dev/vda rw"
	manifest.Files = map[string]artifacts.ManifestFile{
		"rootfs.ext4": {SHA256: artifacts.SHA256Of(disk), SizeBytes: int64(len(disk))},
	}
	raw, err := artifacts.MarshalVMManifest(manifest)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, rootfsImageName), disk, 0o600))
	require.ErrorIs(t, verifyDeliveredImage(root, image, true), ErrImageNotReady)

	// A committed manifest must not hide a missing declared platform file.
	require.NoError(t, os.WriteFile(cachedManifestPath(root, image), raw, 0o600))
	require.ErrorIs(t, verifyDeliveredImage(root, image, true), ErrImageNotReady)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "policy.json"), policy, 0o600))
	require.NoError(t, verifyDeliveredImage(root, image, true))
	require.NoFileExists(t, filepath.Join(dir, vmstateSnapshotName))
	require.NoFileExists(t, filepath.Join(dir, memorySnapshotName))

	// Size-only checks cannot detect a corrupt native disk or policy bundle.
	for name, content := range map[string][]byte{rootfsImageName: disk, "policy.json": policy} {
		t.Run(name, func(t *testing.T) {
			corrupt := append([]byte(nil), content...)
			corrupt[0] ^= 1
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), corrupt, 0o600))
			require.ErrorIs(t, verifyDeliveredImage(root, image, true), ErrImageNotReady)
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), content, 0o600))
			require.NoError(t, verifyDeliveredImage(root, image, true))
		})
	}
}

func TestLocalFileStoragePrepareClonesAndIsolates(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.img")
	dst := filepath.Join(dir, "dst.img")
	original := []byte("firecracker-rootfs-clone-test-payload")
	require.NoError(t, os.WriteFile(src, original, 0o600))

	_, err := NewLocalFileStorage().Prepare(t.Context(), dst, src)
	require.NoError(t, err)
	got, err := os.ReadFile(dst)
	require.NoError(t, err)
	require.Equal(t, original, got)

	// Mutating the clone must never mutate the source.
	mutated := append([]byte(nil), original...)
	mutated[0] ^= 0xff
	require.NoError(t, os.WriteFile(dst, mutated, 0o600))
	stillOriginal, err := os.ReadFile(src)
	require.NoError(t, err)
	require.Equal(t, original, stillOriginal)
}

func TestGarbageCollectImagesCountsAllocatedBytesAndPinsSnapshotFiles(t *testing.T) {
	root := t.TempDir()

	// Entry A has a 64 MiB sparse rootfs.img with <4 MiB actually allocated on disk.
	// Using logical size would falsely exceed the 16 MiB cache limit and evict it.
	sparsePath, err := imageCachePath(root, "example.com/sparse:v1")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(sparsePath), 0o750))
	f, err := os.Create(sparsePath)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("sparse-ext4"), 0)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(64<<20))
	require.NoError(t, f.Close())

	var pins imageCachePins
	removed, err := pins.garbageCollectImages(root, 16<<20, map[string]int64{})
	require.NoError(t, err)
	require.Empty(t, removed, "sparse rootfs within allocated-byte limit must not be evicted")

	// Adding dense memory.snap + vmstate.snap bytes pushes allocated total above a small limit.
	denseMem := filepath.Join(filepath.Dir(sparsePath), memorySnapshotName)
	denseState := filepath.Join(filepath.Dir(sparsePath), vmstateSnapshotName)
	require.NoError(t, os.WriteFile(denseMem, make([]byte, 32<<10), 0o640))
	require.NoError(t, os.WriteFile(denseState, make([]byte, 8<<10), 0o640))

	// Hardlinking memory.snap or vmstate.snap into staging pins the entry even if rootfs.img has Nlink == 1.
	staging := filepath.Join(root, snapshotStagingDir, "snap-mem-pin")
	require.NoError(t, os.MkdirAll(staging, 0o750))
	require.NoError(t, os.Link(denseMem, filepath.Join(staging, memorySnapshotName)))

	removed, err = pins.garbageCollectImages(root, 1024, map[string]int64{})
	require.NoError(t, err)
	require.Empty(t, removed, "hardlinked memory.snap must pin cache entry against GC")

	require.NoError(t, os.Remove(filepath.Join(staging, memorySnapshotName)))
	require.NoError(t, os.Link(denseState, filepath.Join(staging, vmstateSnapshotName)))
	removed, err = pins.garbageCollectImages(root, 1024, map[string]int64{})
	require.NoError(t, err)
	require.Empty(t, removed, "hardlinked vmstate.snap must pin cache entry against GC")

	// Once staging links are removed, allocated memory.snap + vmstate.snap bytes trigger eviction.
	require.NoError(t, os.RemoveAll(staging))
	removed, err = pins.garbageCollectImages(root, 1024, map[string]int64{})
	require.NoError(t, err)
	require.Equal(t, []string{imageKey("example.com/sparse:v1")}, removed)
}

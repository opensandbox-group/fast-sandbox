package firecracker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	agentpull "fast-sandbox/internal/runtime/firecracker/agent"
)

// imageCachePinMu synchronizes image-cache GC eviction against relinking an
// existing cache entry into a new publishing task's staging directory so GC
// cannot remove an entry between its nlink re-check and os.RemoveAll while a
// concurrent relink is establishing a pin.
var imageCachePinMu sync.RWMutex

// imageCacheDir holds content-addressed rootfs images:
//
//	<StateRoot>/images/<digest>/rootfs.img
//
// Images are produced by the OCI conversion pipeline (out of band); the
// driver never converts an image on the Sandbox create hot path.
const imageCacheDir = "images"

// rootfsImageName is the converted rootfs file inside each image directory.
const rootfsImageName = "rootfs.img"

// ErrImageNotReady reports that a rootfs image has not been converted and
// cached yet; the conversion build job must run before the Sandbox can boot.
// The sentinel lives in the runtime contract so the firecracker runtime-agent
// pull layer can reuse it; this alias keeps the driver's exported identity.
var ErrImageNotReady = runtimecontract.ErrImageNotReady

// imageKey derives the content-addressed cache key of an image reference.
func imageKey(image string) string {
	digest := sha256.Sum256([]byte(image))
	return hex.EncodeToString(digest[:])
}

// imageCachePath returns the rootfs image path for an image reference. The
// cache key is the reference digest, not the reference string, so cache
// entries are stable across naming schemes.
func imageCachePath(stateRoot, image string) (string, error) {
	if strings.TrimSpace(image) == "" {
		return "", fmt.Errorf("%w: image reference is required", ErrInvalidConfig)
	}
	return filepath.Join(stateRoot, imageCacheDir, imageKey(image), rootfsImageName), nil
}

// resolveRootfsImage returns the cached rootfs image path or ErrImageNotReady
// when the conversion pipeline has not produced it yet.
func resolveRootfsImage(stateRoot, image string) (string, error) {
	path, err := imageCachePath(stateRoot, image)
	if err != nil {
		return "", err
	}
	if info, err := os.Stat(path); err != nil || info.IsDir() {
		return "", fmt.Errorf("%w: %q", ErrImageNotReady, image)
	}
	// Local and agent-unreachable restores must not bypass the removal of
	// OverlayBD object-store templates by reusing an old raw-file cache.
	payload, err := os.ReadFile(cachedManifestPath(stateRoot, image))
	if err == nil {
		document, err := artifacts.DecodeVMManifest(payload)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		if len(document.Files) == 0 {
			return "", fmt.Errorf("%w: cached native image has no files", ErrInvalidConfig)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return path, nil
}

// verifyRestorableImage checks the native restore set in the local cache;
// OCI references defer storage preparation to fsb-vm. For native images this is
// the single readiness criterion shared by async delivery and EnsureSandbox,
// so a partially delivered cache (rootfs committed while vmstate/memory are
// still transferring) never reports ready. Without it, a parked boot worker
// polls EnsureSandbox in the delivery window, and every attempt acquires a
// network slot only to release-destroy it on the snapshot check — burning
// the slot pool faster than replenishment and failing the cold create.
func verifyRestorableImage(stateRoot, image string) error {
	if strings.HasPrefix(image, ocitemplate.Prefix) {
		// OCI storage is prepared on demand by fsb-vm, not delivered by the agent.
		return validateOCIReference(image)
	}
	if isProvisionalOCICheckpointRef(image) {
		if _, _, ok := parseProvisionalOCICheckpointRef(image); !ok {
			return fmt.Errorf("%w: invalid provisional OCI checkpoint reference %q", ErrInvalidConfig, image)
		}
		return nil
	}
	if _, err := resolveRootfsImage(stateRoot, image); err != nil {
		return err
	}
	if payload, err := os.ReadFile(cachedManifestPath(stateRoot, image)); err == nil {
		if document, err := artifacts.DecodeVMManifest(payload); err == nil && document.IsRootfsOnly() {
			ready, err := agentpull.ImageReady(stateRoot, image)
			if err != nil {
				return err
			}
			if !ready {
				return ErrImageNotReady
			}
			return nil
		}
	}
	if _, _, err := resolveRestoreSnapshotFiles(stateRoot, image); err != nil {
		return err
	}
	return nil
}

// verifyDeliveredImage is verifyRestorableImage plus, when requireCommit is
// set, the pull's commit point. The runtime-agent renames rootfs, vmstate and
// memory into the cache before it writes manifest.json, so in agent mode the
// artifacts alone can be a pull still inside its commit window; reporting it
// delivered lets the boot worker reach the restore path, which reads the
// manifest, while it is absent. Callers set requireCommit only in agent mode:
// a local-mode cache is hand-seeded and may have no manifest at all.
func verifyDeliveredImage(stateRoot, image string, requireCommit bool) error {
	if err := verifyRestorableImage(stateRoot, image); err != nil {
		return err
	}
	if !requireCommit || isOCICheckpointOrTemplateRef(image) {
		return nil
	}
	if _, err := os.Stat(cachedManifestPath(stateRoot, image)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %q has no committed manifest yet", ErrImageNotReady, image)
		}
		return err
	}
	return nil
}

// listCachedImages returns the converted image references stored under the
// StateRoot, keyed by their content-addressed cache directory.
func listCachedImages(stateRoot string) ([]string, error) {
	base := filepath.Join(stateRoot, imageCacheDir)
	entries, err := os.ReadDir(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	images := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if _, err := os.Stat(filepath.Join(base, entry.Name(), rootfsImageName)); err == nil {
			images = append(images, entry.Name())
		}
	}
	return images, nil
}

// instanceRootfsName is the per-Sandbox writable copy of the cached rootfs.
// The cached image stays immutable and content-addressed; the instance copy
// is the VM root drive.
const instanceRootfsName = "rootfs.img"

func copyFile(source, target string) error {
	return copyFileContext(context.Background(), source, target, writableDiskFileMode)
}

// defaultImageCacheLimitBytes bounds the converted-image cache. When the
// cache exceeds it, the GC evicts unreferenced images in least-frequently-used
// order. 20 GiB holds roughly a few dozen rootfs images.
const defaultImageCacheLimitBytes = 20 << 30

// garbageCollectImages evicts cached rootfs images to keep the cache under
// limitBytes. Candidates are images no managed Sandbox references; among them
// the least frequently used (recorded in memory by the driver, not derived
// from filesystem timestamps) are removed first, newest/unknown entries
// counting as zero uses. References are read from the durable per-Sandbox
// state, so a VM that died with its Fastlet still pins its image until its
// state directory is removed. A Sandbox also pins the cache entry it was
// restored from (the checkpoint of a resume): its rootfs is an independent
// reflink copy, but its later snapshots read that entry's manifest as their
// source image. A Sandbox
// whose state cannot be read aborts the whole collection: it might reference
// an image, and the cost of keeping a few hundred MiB beats breaking a
// recoverable Sandbox.
type gcImageEntry struct {
	digest string
	bytes  int64
	uses   int64
}

func isCachedImagePinned(stateRoot, digest string) bool {
	dir := filepath.Join(stateRoot, imageCacheDir, digest)
	for _, name := range []string{
		rootfsImageName,
		vmstateSnapshotName,
		memorySnapshotName,
		vaultBundleName,
		policyBundleName,
	} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		if stat, ok := info.Sys().(*syscall.Stat_t); ok && stat.Nlink > 1 {
			return true
		}
	}
	return false
}

func cachedImageAllocatedBytes(dir string) (int64, error) {
	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, entry := range dirEntries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		_, allocated := artifacts.AllocatedFileInfoBytes(info)
		total += allocated
	}
	return total, nil
}

func collectReferencedImageKeys(stateRoot string) (map[string]struct{}, error) {
	referenced := make(map[string]struct{})
	directories, err := listSandboxDirs(stateRoot)
	if err != nil {
		return nil, err
	}
	for _, directory := range directories {
		state, err := loadState(directory)
		if err != nil {
			// A directory without durable state is a deletion in progress;
			// it pins no image. Any other read failure aborts the whole
			// collection: the Sandbox might reference an image, and keeping a
			// few hundred MiB beats breaking a recoverable Sandbox.
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("read Sandbox state %s for image GC: %w", directory, err)
		}
		referenced[imageKey(state.Config.Desired.Image)] = struct{}{}
		if source, err := restoreReference(state.Config.Desired); err == nil {
			referenced[imageKey(source)] = struct{}{}
		}
	}
	return referenced, nil
}

func collectEvictableImages(stateRoot string, referenced map[string]struct{}, useCount map[string]int64) ([]gcImageEntry, int64, error) {
	cached, err := listCachedImages(stateRoot)
	if err != nil {
		return nil, 0, err
	}
	entries := make([]gcImageEntry, 0, len(cached))
	total := int64(0)
	for _, digest := range cached {
		// Only content-addressed cache directories (64 lowercase hex chars)
		// are eligible; anything else in the cache root is left untouched.
		if !validImageDigest(digest) {
			continue
		}
		dir := filepath.Join(stateRoot, imageCacheDir, digest)
		if _, err := os.Stat(filepath.Join(dir, rootfsImageName)); err != nil {
			continue
		}
		entryBytes, err := cachedImageAllocatedBytes(dir)
		if err != nil {
			continue
		}
		// Publishing windows link the staged artifact set into the cache
		// entry (st_nlink >= 2) so the upload can still read its staging
		// copy. Such entries are pinned until staging is removed and are
		// never eviction candidates — but their bytes still count toward
		// the limit, so reclaimable entries stay eligible for eviction
		// while the pins hold.
		total += entryBytes
		if isCachedImagePinned(stateRoot, digest) {
			continue
		}
		if _, used := referenced[digest]; used {
			continue
		}
		entries = append(entries, gcImageEntry{digest: digest, bytes: entryBytes, uses: useCount[digest]})
	}
	// Least-frequently-used first; ties resolve deterministically by digest.
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].uses != entries[j].uses {
			return entries[i].uses < entries[j].uses
		}
		return entries[i].digest < entries[j].digest
	})
	return entries, total, nil
}

func evictCachedImageIfUnpinned(stateRoot, digest string) (bool, error) {
	imageCachePinMu.Lock()
	defer imageCachePinMu.Unlock()
	if isCachedImagePinned(stateRoot, digest) {
		return false, nil
	}
	if err := os.RemoveAll(filepath.Join(stateRoot, imageCacheDir, digest)); err != nil {
		return false, err
	}
	return true, nil
}

func garbageCollectImages(stateRoot string, limitBytes int64, useCount map[string]int64) ([]string, error) {
	referenced, err := collectReferencedImageKeys(stateRoot)
	if err != nil {
		return nil, err
	}
	reclaimOrphanedSnapshotCacheStaging(stateRoot)
	entries, total, err := collectEvictableImages(stateRoot, referenced, useCount)
	if err != nil {
		return nil, err
	}
	removed := make([]string, 0, len(entries))
	for _, candidate := range entries {
		if total <= limitBytes {
			break
		}
		// Re-check under imageCachePinMu before removing so eviction never
		// races away an entry a concurrent publishing task just pinned.
		evicted, err := evictCachedImageIfUnpinned(stateRoot, candidate.digest)
		if err != nil {
			return removed, err
		}
		if !evicted {
			continue
		}
		total -= candidate.bytes
		removed = append(removed, candidate.digest)
	}
	return removed, nil
}

// validImageDigest reports whether name is a lowercase sha256 hex digest.
func validImageDigest(name string) bool {
	if len(name) != sha256.Size*2 {
		return false
	}
	for _, character := range name {
		if !((character >= '0' && character <= '9') || (character >= 'a' && character <= 'f')) {
			return false
		}
	}
	return true
}

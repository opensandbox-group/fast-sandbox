package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/opencontainers/go-digest"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote/auth"
)

const (
	manifestCacheMaxBytes = 128 << 20
	manifestCacheMaxFiles = 4096
)

func manifestCacheRoot() string {
	if global.manifestCacheDir != "" {
		return global.manifestCacheDir
	}
	return filepath.Join(global.stateDir, ".manifest-cache")
}

// createManifestCachePath scopes immutable manifests to the registry access
// context. Credential rotation cannot reuse another credential's cached metadata;
// only a hash of the scope is persisted, never the credential itself.
func createManifestCachePath(ref registry.Reference, config dockerConfig) (string, error) {
	if !strings.HasPrefix(ref.Reference, "sha256:") {
		return "", nil // mutable tags retain their remote resolution semantics
	}
	expected := digest.Digest(ref.Reference)
	if err := expected.Validate(); err != nil {
		return "", err
	}
	credential, _, err := credentialFor(config, ref)
	if err != nil {
		return "", err
	}
	scope, err := json.Marshal(struct {
		Repository string
		PlainHTTP  bool
		Credential auth.Credential
	}{ref.Registry + "/" + ref.Repository, global.plainHTTP, credential})
	if err != nil {
		return "", err
	}
	return filepath.Join(manifestCacheRoot(), digest.FromBytes(scope).Encoded(), expected.Encoded()+".json"), nil
}

func readCachedManifest(path string, maxBytes int64) ([]byte, bool) {
	if path == "" {
		return nil, false
	}
	var raw []byte
	var err error
	if maxBytes > 0 {
		file, openErr := os.Open(path)
		if openErr != nil {
			return nil, false
		}
		defer file.Close()
		raw, err = io.ReadAll(io.LimitReader(file, maxBytes+1))
	} else {
		raw, err = os.ReadFile(path)
	}
	if err != nil || (maxBytes > 0 && int64(len(raw)) > maxBytes) {
		return nil, false
	}
	now := time.Now()
	_ = os.Chtimes(path, now, now)
	return raw, true
}

func cacheImageManifest(path, reference string, raw []byte) error {
	// fetchManifestJSON may have selected a platform manifest from an index.
	// Never install that child's bytes under its parent's digest.
	if !isCacheableImageManifest(path, reference, raw) {
		return nil
	}
	return cacheManifestFile(path, raw)
}

func cacheImageManifestPinned(path, reference string, raw []byte, pinPath string) error {
	if pinPath == "" {
		return cacheImageManifest(path, reference, raw)
	}
	if !isCacheableImageManifest(path, reference, raw) {
		return fmt.Errorf("cannot pin manifest: digest mismatch for %s", reference)
	}
	return cacheManifestFilePinned(path, raw, pinPath)
}

func isCacheableImageManifest(path, reference string, raw []byte) bool {
	return path != "" && digest.FromBytes(raw).String() == reference
}

// A nil policy keeps Create best-effort. Prewarm stages writes until all
// metadata passes validation, then checks that the entries survived eviction.
type manifestCachePolicy map[string]manifestCacheEntry

type manifestCacheEntry struct {
	digest string
	size   int64
	raw    []byte
}

func (cache manifestCachePolicy) read(path, expectedDigest string, maxBytes int64) ([]byte, bool) {
	if cache == nil {
		maxBytes = 0
	}
	if entry := cache[path]; entry.raw != nil {
		if entry.size <= maxBytes && (expectedDigest == "" || entry.digest == expectedDigest) {
			return entry.raw, true
		}
		return nil, false
	}
	raw, ok := readCachedManifest(path, maxBytes)
	if !ok || (expectedDigest != "" && digest.FromBytes(raw).String() != expectedDigest) {
		return nil, false
	}
	return raw, true
}

func (cache manifestCachePolicy) record(path, expectedDigest string, size int) {
	if _, tracked := cache[path]; cache != nil && !tracked {
		cache[path] = manifestCacheEntry{digest: expectedDigest, size: int64(size)}
	}
}

func (cache manifestCachePolicy) commit(ctx context.Context) error {
	for path, entry := range cache {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.raw != nil {
			if err := cacheManifestFile(path, entry.raw); err != nil {
				if errors.Is(err, fs.ErrPermission) {
					return errors.New("write OCI metadata cache: permission denied")
				}
				return errors.New("write OCI metadata cache: failed to store entry")
			}
		}
	}
	for path, entry := range cache {
		raw, ok := readCachedManifest(path, entry.size)
		if !ok || digest.FromBytes(raw).String() != entry.digest {
			return errors.New("verify OCI metadata cache: missing or invalid entry")
		}
	}
	return nil
}

func (cache manifestCachePolicy) store(path, expectedDigest string, raw []byte, stage string) {
	if cache != nil {
		cache[path] = manifestCacheEntry{digest: expectedDigest, size: int64(len(raw)), raw: raw}
		return
	}
	if err := cacheManifestFile(path, raw); err != nil {
		fmt.Fprintf(os.Stderr, "warning: %s: %v\n", stage, err)
	}
}

func (cache manifestCachePolicy) storeImage(path, reference string, raw []byte, stage string) error {
	if !isCacheableImageManifest(path, reference, raw) {
		if cache != nil {
			return fmt.Errorf("%s: immutable metadata digest mismatch", stage)
		}
		return nil
	}
	cache.store(path, reference, raw, stage)
	return nil
}

func cacheManifestFile(path string, raw []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	if err := writeFileAtomic(path, raw, 0o600); err != nil {
		return err
	}
	return trimManifestCache(manifestCacheRoot(), manifestCacheMaxBytes, manifestCacheMaxFiles)
}

// cacheManifestFilePinned writes raw into path and pins it via hardlink at
// pinPath before LRU eviction runs, so Nlink >= 2 holds without an eviction window.
func cacheManifestFilePinned(path string, raw []byte, pinPath string) error {
	if pinPath == "" {
		return cacheManifestFile(path, raw)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(pinPath), 0o700); err != nil {
		return err
	}
	// Reuse an identical existing inode so concurrent Publishing pins share Nlink.
	if existing, err := os.ReadFile(path); err == nil && bytes.Equal(existing, raw) {
		if err := ensureHardlink(path, pinPath); err == nil {
			pathInfo, err1 := os.Lstat(path)
			pinInfo, err2 := os.Lstat(pinPath)
			if err1 == nil && err2 == nil && os.SameFile(pathInfo, pinInfo) {
				now := time.Now()
				_ = os.Chtimes(path, now, now)
				return trimManifestCache(manifestCacheRoot(), manifestCacheMaxBytes, manifestCacheMaxFiles)
			}
		} else if errors.Is(err, syscall.EXDEV) {
			return err
		}
	}
	if err := writePinnedFileAtomic(path, pinPath, raw, 0o600); err != nil {
		return err
	}
	return trimManifestCache(manifestCacheRoot(), manifestCacheMaxBytes, manifestCacheMaxFiles)
}

func writePinnedFileAtomic(path, pinPath string, payload []byte, mode os.FileMode) error {
	temp, err := os.CreateTemp(filepath.Dir(path), ".write-*.tmp")
	if err != nil {
		return err
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if err := temp.Chmod(mode); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := temp.Write(payload); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	if err := os.Remove(pinPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Link(tempName, pinPath); err != nil {
		return err
	}
	if err := os.Rename(tempName, path); err != nil {
		_ = os.Remove(pinPath)
		return err
	}
	return nil
}

func ensureHardlink(src, dst string) error {
	if err := os.Link(src, dst); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrExist) {
		return err
	}
	srcInfo, err := os.Lstat(src)
	if err != nil {
		return err
	}
	dstInfo, err := os.Lstat(dst)
	if err != nil {
		return err
	}
	if os.SameFile(srcInfo, dstInfo) {
		return nil
	}
	if err := os.Remove(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.Link(src, dst)
}

// Eviction removes only unpinned metadata (Nlink == 1), preserving entries
// pinned by in-flight Publishing uploads. Atomic writes and cache-miss fallback
// also tolerate concurrent CLI processes.
func trimManifestCache(root string, maxBytes int64, maxFiles int) error {
	type entry struct {
		path string
		info fs.FileInfo
	}
	var entries []entry
	var directories []string
	var total int64
	err := filepath.WalkDir(root, func(path string, item fs.DirEntry, err error) error {
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if item.IsDir() {
			if path != root {
				directories = append(directories, path)
			}
			return nil
		}
		if !strings.HasSuffix(path, ".json") && !strings.HasSuffix(path, ".json.template") {
			return nil
		}
		info, err := item.Info()
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			entries = append(entries, entry{path, info})
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		return err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].info.ModTime().Before(entries[j].info.ModTime()) })
	count := len(entries)
	for _, item := range entries {
		if total <= maxBytes && count <= maxFiles {
			break
		}
		if stat, ok := item.info.Sys().(*syscall.Stat_t); ok && stat.Nlink > 1 {
			continue
		}
		if err := os.Remove(item.path); err != nil && !os.IsNotExist(err) {
			return err
		}
		total -= item.info.Size()
		count--
	}
	// Remove only empty scope directories; another writer may still use them.
	for i := len(directories) - 1; i >= 0; i-- {
		_ = os.Remove(directories[i])
	}
	return nil
}

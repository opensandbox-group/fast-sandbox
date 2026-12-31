package agent

// Cache layout:
//
//	<StateRoot>/images/<sha256(image)>/
//	├── rootfs.img      # ← published rootfs.ext4
//	├── vmstate.snap
//	├── memory.snap
//	└── manifest.json   # commit point, written last
//
// The imageKey derivation must stay byte-identical to the driver's cache
// key (internal/runtime/firecracker/images.go) so the driver's
// resolveRootfsImage and GC work on the pulled artifacts unchanged.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
)

const (
	imageCacheDir = "images"
	manifestName  = "manifest.json"
	cacheFileMode = 0o640
	cacheDirMode  = 0o750

	// nativeRootfsCacheName is the cache name of the published rootfs
	// artifact (rootfs.ext4), kept byte-identical to the driver's
	// rootfsImageName so the existing resolveRootfsImage consumer works
	// on pulled artifacts unchanged.
	nativeRootfsCacheName = "rootfs.img"

	// verifiedDigestSettleWindow guards against coarse filesystem mtime
	// ticks (typically 1-4ms on Linux CONFIG_HZ): a file whose mtime is
	// still within the current clock quantum could accept an in-place
	// mutation without advancing mtime. Only files whose mtime has already
	// settled past this window (or were backdated at commit time) are
	// memoized in the verified-digest cache.
	verifiedDigestSettleWindow = 100 * time.Millisecond

	// committedFileMtimeBackdate backdates an immutable cache artifact's
	// mtime immediately before atomic rename into the cache so its stat
	// identity is settled immediately: any subsequent in-place write
	// advances mtime to the current kernel clock and invalidates the
	// cached digest even within the same filesystem timestamp tick.
	committedFileMtimeBackdate = 2 * time.Second

	// maxVerifiedDigestCacheEntries caps the process-local verified-digest
	// map so long-lived fastlet/agent processes never grow unboundedly.
	maxVerifiedDigestCacheEntries = 4096
)

type fileIdentity struct {
	dev       uint64
	ino       uint64
	size      int64
	mtimeNano int64
	ctimeNano int64
}

type verifiedDigestEntry struct {
	id     fileIdentity
	sha256 string
}

type verifiedDigestCache struct {
	mu      sync.RWMutex
	entries map[string]verifiedDigestEntry
	order   []string
	maxSize int
}

// VerifiedFile binds a verified SHA-256 digest to the stat identity observed
// on the open file descriptor that was hashed, allowing a later local cache
// commit to prove inode continuity before prewarming the verified-digest cache.
type VerifiedFile struct {
	id     fileIdentity
	sha256 string
	valid  bool
}

var (
	defaultVerifiedDigests = &verifiedDigestCache{entries: make(map[string]verifiedDigestEntry)}
	// fileMatchesHashCount counts full-file SHA-256 reads performed by
	// fileMatches (inspected by unit tests to verify cache hits).
	fileMatchesHashCount atomic.Int64
)

// SHA256 returns the verified lowercase hex SHA-256 digest.
func (v VerifiedFile) SHA256() string {
	return v.sha256
}

// MatchesFile reports whether the open file descriptor still refers to the
// exact unmodified inode (dev/ino/size/mtime/ctime) that was hashed.
func (v VerifiedFile) MatchesFile(file *os.File) bool {
	if !v.valid || file == nil {
		return false
	}
	info, err := file.Stat()
	if err != nil {
		return false
	}
	id, ok := fileIdentityFromInfo(info)
	return ok && id == v.id
}

// HashAndTrackFile hashes path over a single open file descriptor and records
// its stat identity before and after reading so callers can later prove inode
// continuity across an atomic cache commit.
func HashAndTrackFile(path string) (string, int64, VerifiedFile, error) {
	input, err := os.Open(path)
	if err != nil {
		return "", 0, VerifiedFile{}, err
	}
	defer input.Close()
	beforeInfo, err := input.Stat()
	if err != nil {
		return "", 0, VerifiedFile{}, err
	}
	sum, err := artifacts.SHA256OpenedFile(input)
	if err != nil {
		return "", 0, VerifiedFile{}, err
	}
	afterInfo, err := input.Stat()
	if err != nil {
		return "", 0, VerifiedFile{}, err
	}
	beforeID, okBefore := fileIdentityFromInfo(beforeInfo)
	afterID, okAfter := fileIdentityFromInfo(afterInfo)
	tracked := VerifiedFile{sha256: sum}
	if okBefore && okAfter && beforeID == afterID {
		tracked.id = afterID
		tracked.valid = true
	}
	return sum, afterInfo.Size(), tracked, nil
}

func (c *verifiedDigestCache) matches(path string, id fileIdentity, expected string) bool {
	cleaned := filepath.Clean(path)
	c.mu.RLock()
	entry, ok := c.entries[cleaned]
	c.mu.RUnlock()
	return ok && entry.id == id && entry.sha256 == expected
}

func (c *verifiedDigestCache) record(path string, id fileIdentity, digest string) {
	cleaned := filepath.Clean(path)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]verifiedDigestEntry)
	}
	if _, exists := c.entries[cleaned]; exists {
		c.entries[cleaned] = verifiedDigestEntry{id: id, sha256: digest}
		return
	}
	limit := c.maxSize
	if limit <= 0 {
		limit = maxVerifiedDigestCacheEntries
	}
	for len(c.entries) >= limit {
		if len(c.order) > 0 {
			victim := c.order[0]
			c.order[0] = ""
			c.order = c.order[1:]
			delete(c.entries, victim)
			continue
		}
		for victim := range c.entries {
			delete(c.entries, victim)
			break
		}
	}
	if cap(c.order) > limit*2 {
		compacted := make([]string, 0, len(c.entries)+1)
		for _, key := range c.order {
			if _, ok := c.entries[key]; ok {
				compacted = append(compacted, key)
			}
		}
		c.order = compacted
	}
	c.entries[cleaned] = verifiedDigestEntry{id: id, sha256: digest}
	c.order = append(c.order, cleaned)
}

func (c *verifiedDigestCache) invalidate(path string) {
	cleaned := filepath.Clean(path)
	c.mu.Lock()
	delete(c.entries, cleaned)
	if len(c.order) > 0 {
		writeIdx := 0
		for _, key := range c.order {
			if key != cleaned {
				c.order[writeIdx] = key
				writeIdx++
			}
		}
		for i := writeIdx; i < len(c.order); i++ {
			c.order[i] = ""
		}
		c.order = c.order[:writeIdx]
	}
	c.mu.Unlock()
}

// PrepareCommittedCacheFile backdates a newly verified artifact's mtime
// before committing it into the node-local cache so its stat identity is
// immediately settled against coarse filesystem timestamp ticks.
func PrepareCommittedCacheFile(path string) {
	backdated := time.Now().Add(-committedFileMtimeBackdate)
	_ = os.Chtimes(path, backdated, backdated)
}

// RecordVerifiedCacheFile memoizes the verified SHA-256 of an immutable
// committed cache file using the stat identity of the verified open file
// descriptor (never re-stating path by name). If a concurrent replacement
// overwrote path between rename and recording, the entry stays bound to file's
// inode so subsequent stat checks on the replacement miss.
func RecordVerifiedCacheFile(path string, file *os.File, digest string) {
	if file == nil || digest == "" {
		return
	}
	info, err := file.Stat()
	if err != nil {
		return
	}
	recordVerifiedFile(path, info, digest, time.Now())
}

func recordVerifiedFile(path string, info os.FileInfo, digest string, now time.Time) {
	if now.Sub(info.ModTime()) < verifiedDigestSettleWindow {
		return
	}
	id, ok := fileIdentityFromInfo(info)
	if !ok {
		return
	}
	defaultVerifiedDigests.record(path, id, digest)
}

// imageKey derives the content-addressed cache key of an image reference.
func imageKey(image string) string {
	digest := sha256.Sum256([]byte(image))
	return hex.EncodeToString(digest[:])
}

// imageDir returns the cache directory of an image reference.
func imageDir(stateRoot, image string) string {
	return filepath.Join(stateRoot, imageCacheDir, imageKey(image))
}

// ImageRootfsPath returns the cached native rootfs path of an image
// reference. The derivation is byte-identical to the driver's image cache
// key (internal/runtime/firecracker/images.go), so the runtime-agent server
// and the driver resolve the same file.
func ImageRootfsPath(stateRoot, image string) string {
	return filepath.Join(imageDir(stateRoot, image), nativeRootfsCacheName)
}

// ImageReady reports whether the image reference has a committed pull in the
// local cache: the commit-point manifest plus a native file set whose
// digests match.
func ImageReady(stateRoot, image string) (bool, error) {
	return cacheComplete(imageDir(stateRoot, image))
}

// ImageReadyAtDigest checks the committed manifest and its files together.
// An empty digest accepts any complete manifest.
func ImageReadyAtDigest(stateRoot, image, digest string) (bool, error) {
	return cacheCompleteAtDigest(imageDir(stateRoot, image), digest)
}

// CheckpointReady reports whether reference has a committed non-rootfsOnly
// checkpoint pull whose manifest digest matches artifactDigest and whose full
// native artifact set is present and verified.
func CheckpointReady(stateRoot, reference, artifactDigest string) (bool, error) {
	dir := imageDir(stateRoot, reference)
	payload, err := os.ReadFile(filepath.Join(dir, manifestName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if artifactDigest != "" && sha256Hex(payload) != artifactDigest {
		return false, nil
	}
	document, err := parseManifest(payload)
	if err != nil {
		return false, nil //nolint:nilerr // a corrupt cached manifest means the checkpoint is not complete
	}
	if artifacts.VMManifest(document).IsRootfsOnly() {
		return false, nil
	}
	return manifestFilesComplete(dir, document)
}

// CachedManifestDigest returns the sha256 digest of the committed local
// manifest of an image reference. The digest matches the index
// artifactDigest the pull verified, so callers can trust it without a
// network request. An image without a committed manifest reports false.
func CachedManifestDigest(stateRoot, image string) (string, bool, error) {
	dir := imageDir(stateRoot, image)
	payload, err := os.ReadFile(filepath.Join(dir, manifestName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, err
	}
	if _, err := parseManifest(payload); err != nil {
		return "", false, nil //nolint:nilerr // a corrupt cached manifest means no committed pull; treat as not ready
	}
	return sha256Hex(payload), true, nil
}

// cacheComplete reports whether the image directory holds a committed pull:
// the local manifest plus a native file set whose digests match. It is the
// idempotency check: a complete cache is never touched again (the trade-off
// is documented on Client.PullImage).
func cacheComplete(dir string) (bool, error) {
	return cacheCompleteAtDigest(dir, "")
}

func cacheCompleteAtDigest(dir, digest string) (bool, error) {
	payload, err := os.ReadFile(filepath.Join(dir, manifestName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	document, err := parseManifest(payload)
	if err != nil {
		return false, nil //nolint:nilerr // a corrupt cached manifest means the pull is not complete
	}
	if digest != "" && sha256Hex(payload) != digest {
		return false, fmt.Errorf("%w: cached manifest", ErrImageDigestMismatch)
	}
	return manifestFilesComplete(dir, document)
}

func manifestFilesComplete(dir string, document manifest) (bool, error) {
	files, err := document.downloadFiles()
	if err != nil {
		return false, nil //nolint:nilerr // an incomplete native file set means the pull is not complete
	}
	for _, file := range files {
		match, err := fileMatches(filepath.Join(dir, file.cache), file)
		if err != nil || !match {
			return false, nil //nolint:nilerr // any mismatch or read failure means the pull is not complete; the next pull redoes it
		}
	}
	return true, nil
}

// stageFile ensures the artifact is in the cache with the expected size and
// digest: an existing matching file is skipped (resume semantics), a
// mismatching file is deleted and re-pulled, and the download lands in a
// temporary file that is renamed into place only after the whole content
// verifies. The object is fetched through the client, which routes artifact
// bytes over the P2P gateway when configured (falling back to direct S3).
func stageFile(ctx context.Context, c *Client, dir, storeKey string, file nativeFile) error {
	target := filepath.Join(dir, file.cache)
	match, err := fileMatches(target, file)
	if err == nil && match {
		return nil
	}
	if err == nil {
		// Corrupt cache entry: drop it before re-pulling. The local
		// manifest is left alone; the commit-point check decides whether
		// the whole pull needs redoing.
		klog.InfoS("corrupt cache entry detected; dropping it and re-pulling", "path", target)
		if removeErr := os.Remove(target); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			return removeErr
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	body, err := c.getArtifact(ctx, storeKey)
	if err != nil {
		return err
	}
	defer body.Close()

	tmp, err := os.CreateTemp(dir, file.cache+".tmp-*")
	if err != nil {
		return err
	}
	keep := false
	closed := false
	defer func() {
		if !closed {
			_ = tmp.Close()
		}
		if !keep {
			_ = os.Remove(tmp.Name())
		}
	}()
	digest := sha256.New()
	written, err := copySparse(tmp, io.TeeReader(body, digest))
	if err != nil {
		return fmt.Errorf("download %s: %w", file.publish, err)
	}
	if written != file.sizeBytes {
		return fmt.Errorf("artifact %s size mismatch: got %d bytes, want %d", file.publish, written, file.sizeBytes)
	}
	sum := hex.EncodeToString(digest.Sum(nil))
	if sum != file.sha256 {
		return fmt.Errorf("artifact %s digest mismatch: got %s, want %s", file.publish, sum, file.sha256)
	}
	if err := tmp.Chmod(cacheFileMode); err != nil {
		return err
	}
	// Keep the verified temporary file open across the rename so the
	// post-rename stat identity is derived from its open descriptor (fstat)
	// rather than re-stating target by name.
	PrepareCommittedCacheFile(tmp.Name())
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), target); err != nil {
		return err
	}
	keep = true
	info, statErr := tmp.Stat()
	if err := tmp.Close(); err != nil {
		return err
	}
	closed = true
	if statErr == nil {
		recordVerifiedFile(target, info, sum, time.Now())
	}
	return nil
}

// copySparse copies into a new, empty file, seeking over all-zero chunks.
// Buffering keeps hole detection independent of network read boundaries.
// The caller hashes the entire input, including zeros skipped on disk.
func copySparse(output *os.File, input io.Reader) (int64, error) {
	var buffer, zeros [32 << 10]byte
	var written int64
	buffered := 0
	for {
		n, readErr := input.Read(buffer[buffered:])
		buffered += n
		if buffered > 0 && (buffered == len(buffer) || readErr != nil) {
			var err error
			if bytes.Equal(buffer[:buffered], zeros[:buffered]) {
				_, err = output.Seek(int64(buffered), io.SeekCurrent)
			} else {
				_, err = output.Write(buffer[:buffered])
			}
			if err != nil {
				return written, err
			}
			written += int64(buffered)
			buffered = 0
		}
		if errors.Is(readErr, io.EOF) {
			// Seeking alone does not extend a file that ends in a hole.
			return written, output.Truncate(written)
		}
		if readErr != nil {
			return written, readErr
		}
	}
}

// commitManifest writes the downloaded manifest as the pull commit point:
// its presence with matching files means the pull is complete. The write is
// atomic so a crash never leaves a half-written manifest.
func commitManifest(dir string, payload []byte) error {
	tmp, err := os.CreateTemp(dir, manifestName+".tmp-*")
	if err != nil {
		return err
	}
	closed := false
	renamed := false
	defer func() {
		if !closed {
			_ = tmp.Close()
		}
		if !renamed {
			_ = os.Remove(tmp.Name())
		}
	}()
	if _, err := tmp.Write(payload); err != nil {
		return err
	}
	if err := tmp.Chmod(cacheFileMode); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	// Flush before the rename so the committed name never points at a
	// half-written file; the deferred cleanup skips the already-closed file.
	if err := tmp.Close(); err != nil {
		return err
	}
	closed = true
	if err := os.Rename(tmp.Name(), filepath.Join(dir, manifestName)); err != nil {
		return err
	}
	renamed = true
	return nil
}

// fileMatches reports whether the file exists with the expected size and
// sha256. The size is compared first via stat and unchanged settled files
// hit a process-local stat-identity cache (dev/ino/size/mtime/ctime), so
// repeated warm readiness checks avoid re-hashing multi-GiB artifacts while
// still catching any replacement or in-place mutation.
func fileMatches(path string, file nativeFile) (bool, error) {
	info, err := os.Stat(path)
	if err != nil {
		defaultVerifiedDigests.invalidate(path)
		return false, err
	}
	if !info.Mode().IsRegular() || info.Size() != file.sizeBytes {
		defaultVerifiedDigests.invalidate(path)
		return false, nil
	}
	statID, hasStatID := fileIdentityFromInfo(info)
	if hasStatID && defaultVerifiedDigests.matches(path, statID, file.sha256) {
		return true, nil
	}
	input, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer input.Close()
	beforeInfo, err := input.Stat()
	if err != nil {
		return false, err
	}
	if !beforeInfo.Mode().IsRegular() || beforeInfo.Size() != file.sizeBytes {
		defaultVerifiedDigests.invalidate(path)
		return false, nil
	}
	fileMatchesHashCount.Add(1)
	sum, err := artifacts.SHA256OpenedFile(input)
	if err != nil {
		return false, err
	}
	if sum != file.sha256 {
		defaultVerifiedDigests.invalidate(path)
		return false, nil
	}
	afterInfo, err := input.Stat()
	if err == nil {
		beforeID, okBefore := fileIdentityFromInfo(beforeInfo)
		afterID, okAfter := fileIdentityFromInfo(afterInfo)
		if hasStatID && okBefore && okAfter && statID == beforeID && beforeID == afterID {
			recordVerifiedFile(path, afterInfo, sum, time.Now())
		}
	}
	return true, nil
}

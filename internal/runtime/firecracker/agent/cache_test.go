package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

// TestStageFileFailureCleanup 验证摘要不匹配、长度不匹配及 HTTP 响应中断时，
// 下载返回错误，且正式缓存和临时文件都不会残留。
func TestStageFileFailureCleanup(t *testing.T) {
	content := make([]byte, 128<<10)
	copy(content, "rootfs-header")
	cases := []struct {
		name        string
		size        int64
		digest      string
		interrupted bool
		wantError   string
	}{
		{"digest-mismatch", int64(len(content)), sha256Hex([]byte("different-rootfs")), false, "digest mismatch"},
		{"size-mismatch", int64(len(content) + 1), sha256Hex(content), false, "size mismatch"},
		{"interrupted", int64(len(content)), sha256Hex(content), true, "unexpected EOF"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", strconv.Itoa(len(content)))
				if tc.interrupted {
					_, _ = w.Write(content[:len(content)/2])
					return
				}
				_, _ = w.Write(content)
			}))
			defer server.Close()
			client := &Client{s3: &s3Client{endpoint: server.URL, bucket: testBucket, region: "huatuo-region", http: server.Client()}}
			dir := t.TempDir()
			file := nativeFile{publish: "rootfs.ext4", cache: "rootfs.img", sizeBytes: tc.size, sha256: tc.digest}
			err := stageFile(context.Background(), client, dir, file.publish, file)
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Errorf("stageFile error = %v, want %q", err, tc.wantError)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Errorf("read cache directory: %v", err)
				return
			}
			if len(entries) != 0 {
				t.Errorf("failed download left %d files", len(entries))
			}
		})
	}
}

// TestCopySparse 验证短读取不会破坏分块与摘要，尾部数据不会被截断；
// 同时覆盖随数据返回 EOF、读取中断、定位/写入失败和空文件截断失败。
func TestCopySparse(t *testing.T) {
	content := make([]byte, (1<<20)+23)
	copy(content, "rootfs-header")
	copy(content[1<<19:], "rootfs-middle")
	copy(content[len(content)-7:], "trailer")
	cases := []struct {
		name    string
		reader  io.Reader
		closed  bool
		wantErr error
	}{
		{name: "short-reads", reader: iotest.HalfReader(bytes.NewReader(content))},
		{name: "data-with-eof", reader: iotest.DataErrReader(bytes.NewReader(content))},
		{name: "read-error", reader: io.MultiReader(bytes.NewReader(content), iotest.ErrReader(io.ErrClosedPipe)), wantErr: io.ErrClosedPipe},
		{name: "unexpected-eof", reader: io.MultiReader(bytes.NewReader(content), iotest.ErrReader(io.ErrUnexpectedEOF)), wantErr: io.ErrUnexpectedEOF},
		{name: "seek-error", reader: bytes.NewReader(make([]byte, 32<<10)), closed: true, wantErr: os.ErrClosed},
		{name: "write-error", reader: bytes.NewReader(content), closed: true, wantErr: os.ErrClosed},
		{name: "truncate-error", reader: bytes.NewReader(nil), closed: true, wantErr: os.ErrClosed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			output, err := os.CreateTemp(t.TempDir(), "rootfs-*")
			if err != nil {
				t.Errorf("create output: %v", err)
				return
			}
			defer output.Close()
			if tc.closed {
				if err := output.Close(); err != nil {
					t.Errorf("close output: %v", err)
					return
				}
			}
			digest := sha256.New()
			written, err := copySparse(output, io.TeeReader(tc.reader, digest))
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("copy error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil || err != nil {
				return
			}
			if written != int64(len(content)) {
				t.Errorf("copied %d bytes, want %d", written, len(content))
			}
			if hex.EncodeToString(digest.Sum(nil)) != sha256Hex(content) {
				t.Error("input digest changed")
			}
			actual, err := os.ReadFile(output.Name())
			if err != nil {
				t.Errorf("read output: %v", err)
				return
			}
			if !bytes.Equal(actual, content) {
				t.Error("output differs from input")
			}
		})
	}
}

// TestFileMatchesSizeFastPath verifies the stat-first size check: a file
// with the wrong size is rejected without reading (the fast path), a file
// with the right size but wrong content is rejected by the digest, and an
// exact match passes.
func TestFileMatchesSizeFastPath(t *testing.T) {
	content := bytes.Repeat([]byte{0xab}, 1<<20)
	file := nativeFile{publish: "rootfs.ext4", cache: "rootfs.img", sha256: sha256Hex(content), sizeBytes: int64(len(content))}
	path := filepath.Join(t.TempDir(), "rootfs.img")

	// Missing file.
	match, err := fileMatches(path, file)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.False(t, match)

	// Wrong size: rejected by stat, no content read needed.
	require.NoError(t, os.WriteFile(path, []byte("tiny"), cacheFileMode))
	match, err = fileMatches(path, file)
	require.NoError(t, err)
	require.False(t, match)

	// Right size, wrong content: caught by the digest.
	wrong := bytes.Repeat([]byte{0x00}, len(content))
	require.NoError(t, os.WriteFile(path, wrong, cacheFileMode))
	match, err = fileMatches(path, file)
	require.NoError(t, err)
	require.False(t, match)

	// Exact match.
	require.NoError(t, os.WriteFile(path, content, cacheFileMode))
	match, err = fileMatches(path, file)
	require.NoError(t, err)
	require.True(t, match)
}

// TestCacheComplete checks the committed-pull predicate: any missing,
// resized, or corrupted file (or a missing manifest) invalidates the cache.
func TestCacheComplete(t *testing.T) {
	artifacts := map[string][]byte{
		"rootfs.ext4":  bytes.Repeat([]byte{0xab}, 1<<16),
		"vmstate.snap": []byte("vmstate"),
		"memory.snap":  []byte("memory"),
	}
	manifestPayload := testManifest(artifacts)
	document, err := parseManifest(manifestPayload)
	require.NoError(t, err)
	files, err := document.nativeFiles()
	require.NoError(t, err)

	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(dir, cacheDirMode))

	// No manifest: not complete.
	complete, err := cacheComplete(dir)
	require.NoError(t, err)
	require.False(t, complete)

	// Manifest but no files: not complete.
	require.NoError(t, os.WriteFile(filepath.Join(dir, manifestName), manifestPayload, cacheFileMode))
	complete, err = cacheComplete(dir)
	require.NoError(t, err)
	require.False(t, complete)

	// A file with the wrong size: not complete (fast path).
	for _, file := range files[:1] {
		require.NoError(t, os.WriteFile(filepath.Join(dir, file.cache), []byte("tiny"), cacheFileMode))
	}
	complete, err = cacheComplete(dir)
	require.NoError(t, err)
	require.False(t, complete)

	// All files exact: complete.
	for _, file := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, file.cache), artifacts[file.publish], cacheFileMode))
	}
	complete, err = cacheComplete(dir)
	require.NoError(t, err)
	require.True(t, complete)

	// Any single corrupt file breaks the commit.
	require.NoError(t, os.WriteFile(filepath.Join(dir, files[1].cache), []byte("tampered"), cacheFileMode))
	complete, err = cacheComplete(dir)
	require.NoError(t, err)
	require.False(t, complete)
}

func TestFileMatchesVerifiedDigestCache(t *testing.T) {
	content := bytes.Repeat([]byte{0x5a}, 64<<10)
	file := nativeFile{publish: "rootfs.ext4", cache: "rootfs.img", sha256: sha256Hex(content), sizeBytes: int64(len(content))}
	path := filepath.Join(t.TempDir(), "rootfs.img")

	// A freshly written file whose mtime has not settled past the coarse-tick
	// guard is not memoized, so immediate same-tick mutations cannot hide.
	require.NoError(t, os.WriteFile(path, content, cacheFileMode))
	before := fileMatchesHashCount.Load()
	match, err := fileMatches(path, file)
	require.NoError(t, err)
	require.True(t, match)
	require.Equal(t, before+1, fileMatchesHashCount.Load())

	match, err = fileMatches(path, file)
	require.NoError(t, err)
	require.True(t, match)
	require.Equal(t, before+2, fileMatchesHashCount.Load())

	// Once committed with PrepareCommittedCacheFile (backdated mtime), the
	// first verified hash populates the stat-identity cache and subsequent
	// checks skip full-file hashing.
	PrepareCommittedCacheFile(path)
	before = fileMatchesHashCount.Load()
	match, err = fileMatches(path, file)
	require.NoError(t, err)
	require.True(t, match)
	require.Equal(t, before+1, fileMatchesHashCount.Load())

	match, err = fileMatches(path, file)
	require.NoError(t, err)
	require.True(t, match)
	require.Equal(t, before+1, fileMatchesHashCount.Load(), "warm hit must not re-hash unchanged file")

	// Even an immediate same-size in-place WriteAt advances mtime away from
	// the backdated value and invalidates the cache deterministically.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte{content[0] ^ 0xff}, 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	match, err = fileMatches(path, file)
	require.NoError(t, err)
	require.False(t, match, "same-size in-place corruption must invalidate verified digest cache")

	// RecordVerifiedCacheFile pre-warms the cache from the verified open
	// descriptor after rename so the very first check hits without hashing.
	tmpFile, err := os.Create(path + ".replacement")
	require.NoError(t, err)
	_, err = tmpFile.Write(content)
	require.NoError(t, err)
	require.NoError(t, tmpFile.Chmod(cacheFileMode))
	PrepareCommittedCacheFile(tmpFile.Name())
	require.NoError(t, os.Rename(tmpFile.Name(), path))
	RecordVerifiedCacheFile(path, tmpFile, file.sha256)
	require.NoError(t, tmpFile.Close())

	before = fileMatchesHashCount.Load()
	match, err = fileMatches(path, file)
	require.NoError(t, err)
	require.True(t, match)
	require.Equal(t, before, fileMatchesHashCount.Load(), "pre-recorded committed file must hit without hashing")
}

// TestRecordVerifiedCacheFileInterleavedReplacementNeverHits verifies that
// interleaving a same-size replacement between rename and digest recording
// cannot bind the old SHA to the replacement inode.
func TestRecordVerifiedCacheFileInterleavedReplacementNeverHits(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "rootfs.img")
	contentA := bytes.Repeat([]byte{0xaa}, 64<<10)
	contentB := bytes.Repeat([]byte{0xbb}, 64<<10)
	fileA := nativeFile{publish: "rootfs.ext4", cache: "rootfs.img", sha256: sha256Hex(contentA), sizeBytes: int64(len(contentA))}
	fileB := nativeFile{publish: "rootfs.ext4", cache: "rootfs.img", sha256: sha256Hex(contentB), sizeBytes: int64(len(contentB))}

	// Writer A stages and renames inode A into target while keeping its fd open.
	tmpA, err := os.Create(filepath.Join(dir, "rootfs.tmp-a"))
	require.NoError(t, err)
	defer tmpA.Close()
	_, err = tmpA.Write(contentA)
	require.NoError(t, err)
	PrepareCommittedCacheFile(tmpA.Name())
	require.NoError(t, os.Rename(tmpA.Name(), target))

	// Writer B concurrently replaces target with a same-size inode B before
	// Writer A records its verified digest.
	tmpB, err := os.Create(filepath.Join(dir, "rootfs.tmp-b"))
	require.NoError(t, err)
	_, err = tmpB.Write(contentB)
	require.NoError(t, err)
	PrepareCommittedCacheFile(tmpB.Name())
	require.NoError(t, os.Rename(tmpB.Name(), target))
	require.NoError(t, tmpB.Close())

	// Writer A records against its own verified open fd (inode A).
	RecordVerifiedCacheFile(target, tmpA, fileA.sha256)

	// Target currently holds inode B, so checking against manifest A must miss
	// the cache, hash inode B, and reject it.
	before := fileMatchesHashCount.Load()
	match, err := fileMatches(target, fileA)
	require.NoError(t, err)
	require.False(t, match, "replacement inode B must never hit cached digest for A")
	require.Equal(t, before+1, fileMatchesHashCount.Load())

	// Checking against manifest B succeeds.
	match, err = fileMatches(target, fileB)
	require.NoError(t, err)
	require.True(t, match)
}

func TestVerifiedDigestCacheSingleEntryEvictionAndInPlaceUpdate(t *testing.T) {
	cache := &verifiedDigestCache{
		entries: make(map[string]verifiedDigestEntry),
		maxSize: 3,
	}
	id1 := fileIdentity{ino: 1, size: 10}
	id2 := fileIdentity{ino: 2, size: 20}
	id3 := fileIdentity{ino: 3, size: 30}
	id4 := fileIdentity{ino: 4, size: 40}

	cache.record("/cache/a", id1, "sha-a")
	cache.record("/cache/b", id2, "sha-b")
	cache.record("/cache/c", id3, "sha-c")

	// Updating an existing key at full capacity must not evict any entry.
	id2Updated := fileIdentity{ino: 22, size: 20}
	cache.record("/cache/b", id2Updated, "sha-b2")
	require.True(t, cache.matches("/cache/a", id1, "sha-a"))
	require.True(t, cache.matches("/cache/b", id2Updated, "sha-b2"))
	require.True(t, cache.matches("/cache/c", id3, "sha-c"))

	// Recording a new key at capacity evicts only the oldest entry (/cache/a), not the whole map.
	cache.record("/cache/d", id4, "sha-d")
	require.False(t, cache.matches("/cache/a", id1, "sha-a"))
	require.True(t, cache.matches("/cache/b", id2Updated, "sha-b2"))
	require.True(t, cache.matches("/cache/c", id3, "sha-c"))
	require.True(t, cache.matches("/cache/d", id4, "sha-d"))
}

func TestHashAndTrackFileSparse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sparse-track.img")
	f, err := os.Create(path)
	require.NoError(t, err)
	const size = 16 << 20
	_, err = f.WriteAt([]byte("sparse-header"), 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("sparse-tail"), 12<<20)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(size))
	require.NoError(t, f.Close())

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	wantSum := sha256Hex(raw)

	gotSum, gotSize, tracked, err := HashAndTrackFile(path)
	require.NoError(t, err)
	require.Equal(t, wantSum, gotSum)
	require.Equal(t, int64(size), gotSize)
	require.Equal(t, wantSum, tracked.SHA256())

	reopened, err := os.Open(path)
	require.NoError(t, err)
	defer reopened.Close()
	require.True(t, tracked.MatchesFile(reopened))
}

func TestVerifiedDigestCacheInvalidateCleansFIFOOrder(t *testing.T) {
	cache := &verifiedDigestCache{maxSize: 2}
	idA := fileIdentity{dev: 1, ino: 1, size: 10}
	idB := fileIdentity{dev: 1, ino: 2, size: 20}
	idC := fileIdentity{dev: 1, ino: 3, size: 30}

	cache.record("/images/a", idA, "sum-a")
	cache.invalidate("/images/a")
	cache.record("/images/b", idB, "sum-b")
	cache.record("/images/a", idA, "sum-a2")
	// Adding "c" when full (size 2: ["b", "a"]) must evict oldest "b", NOT "a" via a stale FIFO entry.
	cache.record("/images/c", idC, "sum-c")

	require.False(t, cache.matches("/images/b", idB, "sum-b"))
	require.True(t, cache.matches("/images/a", idA, "sum-a2"))
	require.True(t, cache.matches("/images/c", idC, "sum-c"))
}

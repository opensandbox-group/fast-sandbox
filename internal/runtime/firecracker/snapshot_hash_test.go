package firecracker

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	agentpull "fast-sandbox/internal/runtime/firecracker/agent"
)

// countStagedHashes wraps the staged-file hash and returns the base names
// it read, one entry per read.
func countStagedHashes(t *testing.T) func() []string {
	t.Helper()
	var (
		mu    sync.Mutex
		calls []string
	)
	original := hashStagedFile
	hashStagedFile = func(path string) (string, int64, agentpull.VerifiedFile, error) {
		mu.Lock()
		calls = append(calls, filepath.Base(path))
		mu.Unlock()
		return original(path)
	}
	t.Cleanup(func() { hashStagedFile = original })
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), calls...)
	}
}

func proveFile(t *testing.T, path string) agentpull.VerifiedFile {
	t.Helper()
	_, _, proof, err := agentpull.HashAndTrackFile(path)
	require.NoError(t, err)
	return proof
}

func TestHashStagedFilesUsesKnownDigests(t *testing.T) {
	dir := t.TempDir()
	for name, payload := range map[string]string{"a": "alpha", "b": "beta"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(payload), 0o640))
	}
	known := map[string]agentpull.VerifiedFile{"a": proveFile(t, filepath.Join(dir, "a"))}
	hashed := countStagedHashes(t)

	cache, verified, err := hashStagedFiles(dir, []string{"a", "b"}, known)
	require.NoError(t, err)
	require.Equal(t, []string{"b"}, hashed(), "a file with a valid proof is not read again")
	for _, name := range []string{"a", "b"} {
		want, err := artifacts.SHA256File(filepath.Join(dir, name))
		require.NoError(t, err)
		require.Equal(t, want, cache[filepath.Join(dir, name)])
		require.Equal(t, want, verified[name].SHA256(), "every hashed file carries its proof")
	}

	_, _, err = hashStagedFiles(dir, []string{"missing"}, nil)
	require.Error(t, err)
}

// A proof of a file that changed since it was hashed is not trusted.
func TestHashStagedFilesRehashesStaleProof(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a")
	require.NoError(t, os.WriteFile(path, []byte("alpha"), 0o640))
	known := map[string]agentpull.VerifiedFile{"a": proveFile(t, path)}
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.WriteFile(path, []byte("omega"), 0o640))
	hashed := countStagedHashes(t)

	cache, _, err := hashStagedFiles(dir, []string{"a"}, known)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, hashed())
	want, err := artifacts.SHA256File(path)
	require.NoError(t, err)
	require.Equal(t, want, cache[path])
}

// An unknown name before known ones starts a hashing goroutine first; the
// known digests must not be written to the maps concurrently with it (run
// with -race).
func TestHashStagedFilesUnknownBeforeKnown(t *testing.T) {
	dir := t.TempDir()
	var names []string
	known := map[string]agentpull.VerifiedFile{}
	for i := range 16 {
		name := "f" + string(rune('a'+i))
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte{byte(i)}, 4096), 0o640))
		names = append(names, name)
		if i%2 == 1 {
			known[name] = proveFile(t, path)
		}
	}
	for range 20 {
		cache, verified, err := hashStagedFiles(dir, names, known)
		require.NoError(t, err)
		require.Len(t, cache, len(names))
		require.Len(t, verified, len(names))
		for _, name := range names {
			want, err := artifacts.SHA256File(filepath.Join(dir, name))
			require.NoError(t, err)
			require.Equal(t, want, cache[filepath.Join(dir, name)])
		}
	}
}

// A Full snapshot reads each staged file once for its manifest, and the

// The manifest entries read each native staged file once, in parallel,
// and reuse a proof that still matches its file.
func TestCollectSnapshotManifestEntriesHashesEachFileOnce(t *testing.T) {
	staging := t.TempDir()
	for _, name := range []string{publishedRootfsName, vmstateSnapshotName, memorySnapshotName} {
		require.NoError(t, os.WriteFile(filepath.Join(staging, name), []byte(name+"-bytes"), 0o640))
	}
	known := map[string]agentpull.VerifiedFile{publishedRootfsName: proveFile(t, filepath.Join(staging, publishedRootfsName))}
	hashed := countStagedHashes(t)

	entries, err := collectSnapshotManifestEntries(staging, "", "", false, known)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{vmstateSnapshotName, memorySnapshotName}, hashed(), "the proven rootfs is not read again")
	for _, name := range []string{publishedRootfsName, vmstateSnapshotName, memorySnapshotName} {
		want, err := artifacts.SHA256File(filepath.Join(staging, name))
		require.NoError(t, err)
		require.Equal(t, want, entries.Files[name].SHA256)
		require.Equal(t, want, entries.Verified[name].SHA256())
	}
}

// The cloned rootfs is hashed in the background; the assembly gets its proof
// and does not read the file again.
func TestBackgroundRootfsHashFeedsTheAssembly(t *testing.T) {
	staging := t.TempDir()
	for _, name := range []string{publishedRootfsName, vmstateSnapshotName, memorySnapshotName} {
		require.NoError(t, os.WriteFile(filepath.Join(staging, name), []byte(name+"-bytes"), 0o640))
	}
	plan := &dumpPlan{staging: staging}
	plan.startRootfsHash(filepath.Join(staging, publishedRootfsName))
	plan.awaitRootfsHash()
	require.Nil(t, plan.rootfsHash)
	require.Contains(t, plan.verifiedFiles, publishedRootfsName)

	hashed := countStagedHashes(t)
	_, err := collectSnapshotManifestEntries(staging, "", "", false, plan.verifiedFiles)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{vmstateSnapshotName, memorySnapshotName}, hashed())
}

// A failed background hash is dropped; the assembly hashes the file itself.
func TestFailedBackgroundRootfsHashFallsBack(t *testing.T) {
	original := hashStagedRootfs
	t.Cleanup(func() { hashStagedRootfs = original })
	hashStagedRootfs = func(string) (string, int64, agentpull.VerifiedFile, error) {
		return "", 0, agentpull.VerifiedFile{}, os.ErrPermission
	}
	plan := &dumpPlan{staging: t.TempDir()}
	plan.startRootfsHash(filepath.Join(plan.staging, publishedRootfsName))
	plan.awaitRootfsHash()
	require.Empty(t, plan.verifiedFiles)
}

// Discarding the staged set waits for the hash that reads from it.
func TestDiscardStagingWaitsForBackgroundRootfsHash(t *testing.T) {
	original := hashStagedRootfs
	t.Cleanup(func() { hashStagedRootfs = original })
	release := make(chan struct{})
	var finished bool
	hashStagedRootfs = func(path string) (string, int64, agentpull.VerifiedFile, error) {
		<-release
		finished = true
		return original(path)
	}
	staging := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(staging, publishedRootfsName), []byte("rootfs"), 0o640))
	plan := &dumpPlan{staging: staging}
	plan.startRootfsHash(filepath.Join(staging, publishedRootfsName))
	close(release)
	plan.discardStaging()
	require.True(t, finished, "staging is removed only after the hash finished")
	require.NoDirExists(t, staging)
}

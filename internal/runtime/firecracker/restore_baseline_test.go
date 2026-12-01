package firecracker

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTrackedRestorePinsMemoryAcrossCacheReplacement(t *testing.T) {
	for _, mode := range []string{"direct", "jailed"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_NATIVE_MEMORY_DIFF", "1")
			f := newDriverFixture(t)
			if mode == "jailed" {
				f.enableJailer()
			}
			image := f.sandboxSpec.Desired.Image
			f.prepareCachedImage(t, image)
			require.NoError(t, f.driver.Initialize(t.Context(), ""))
			cached := filepath.Join(f.stateRoot, imageCacheDir, imageKey(image), memorySnapshotName)
			require.NoError(t, os.WriteFile(cached, []byte("A"), 0600))
			newClient := f.driver.newClient
			f.driver.newClient = func(addr string) *Client {
				replacement := cached + ".new"
				require.NoError(t, os.WriteFile(replacement, []byte("B"), 0600))
				require.NoError(t, os.Rename(replacement, cached))
				return newClient(addr)
			}
			_, err := f.driver.EnsureSandbox(t.Context(), ensureInput(&f.sandboxSpec))
			require.NoError(t, err)
			loads := f.server.recordedSnapshotLoads()
			require.Len(t, loads, 1)
			require.True(t, loads[0].TrackDirtyPages)
			loaded := loads[0].MemBackend.BackendPath
			uid := f.sandboxSpec.Identity.SandboxUID
			if mode == "jailed" {
				loaded = filepath.Join(jailerRoot(filepath.Join(f.stateRoot, jailerChrootBaseDir), "firecracker", uid), loaded)
			}
			base := filepath.Join(f.stateRoot, sandboxStateDir, uid, memoryDiffBaseName)
			for _, path := range []string{loaded, base} {
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, "A", string(data), path)
			}
		})
	}
}

func TestTrackedRestoreWithoutHardLinkStartsWithFull(t *testing.T) {
	t.Setenv("FAST_SANDBOX_NATIVE_MEMORY_DIFF", "1")
	f := newDriverFixture(t)
	image := f.sandboxSpec.Desired.Image
	cache := filepath.Join(f.stateRoot, imageCacheDir, imageKey(image))
	// Put the source files on a different device. The production driver
	// can load them directly but cannot hard-link a baseline into StateRoot.
	remote := separateSnapshotDevice(t, f.stateRoot)
	require.NoError(t, os.MkdirAll(filepath.Dir(cache), 0750))
	require.NoError(t, os.Symlink(remote, cache))
	f.prepareCachedImage(t, image)
	require.NoError(t, f.driver.Initialize(t.Context(), ""))
	_, err := f.driver.EnsureSandbox(t.Context(), ensureInput(&f.sandboxSpec))
	require.NoError(t, err)
	loads := f.server.recordedSnapshotLoads()
	require.Len(t, loads, 1)
	require.True(t, loads[0].TrackDirtyPages)
	dir := filepath.Join(f.stateRoot, sandboxStateDir, f.sandboxSpec.Identity.SandboxUID)
	require.NoFileExists(t, filepath.Join(dir, memoryDiffBaseName))
	plan := dumpPlan{sandboxDir: dir, staging: t.TempDir()}
	base, err := prepareMemoryCapture(&plan, true, "", "")
	require.NoError(t, err)
	require.Empty(t, base)
	require.Equal(t, "Full", plan.snapshotType)
}

func TestTrackedRestoreKeepsRelativeSymlinkAtOriginalPath(t *testing.T) {
	t.Setenv("FAST_SANDBOX_NATIVE_MEMORY_DIFF", "1")
	f := newDriverFixture(t)
	image := f.sandboxSpec.Desired.Image
	f.prepareCachedImage(t, image)
	dir := filepath.Join(f.stateRoot, imageCacheDir, imageKey(image))
	memory := filepath.Join(dir, memorySnapshotName)
	require.NoError(t, os.Rename(memory, filepath.Join(dir, "original.snap")))
	require.NoError(t, os.Symlink("original.snap", memory))
	require.NoError(t, f.driver.Initialize(t.Context(), ""))
	_, err := f.driver.EnsureSandbox(t.Context(), ensureInput(&f.sandboxSpec))
	require.NoError(t, err)
	loads := f.server.recordedSnapshotLoads()
	require.Len(t, loads, 1)
	require.Equal(t, memory, loads[0].MemBackend.BackendPath)
	require.True(t, loads[0].TrackDirtyPages)
	base := filepath.Join(f.stateRoot, sandboxStateDir, f.sandboxSpec.Identity.SandboxUID, memoryDiffBaseName)
	_, err = os.Lstat(base)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestSnapshotStagingOnSeparateDeviceFallsBackToFull(t *testing.T) {
	dir := t.TempDir()
	plan := dumpPlan{sandboxDir: dir, staging: separateSnapshotDevice(t, dir)}
	base := filepath.Join(dir, memoryDiffBaseName)
	require.NoError(t, os.WriteFile(base, []byte("base"), 0600))
	parent, err := prepareMemoryCapture(&plan, true, "", "")
	require.NoError(t, err)
	require.Empty(t, parent)
	require.Equal(t, "Full", plan.snapshotType)
	require.NoFileExists(t, base)
}

func separateSnapshotDevice(t *testing.T, dir string) string {
	t.Helper()
	remote, err := os.MkdirTemp("/dev/shm", "memory-snapshot-test-")
	if err != nil {
		t.Skipf("requires a writable second filesystem: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(remote) })
	var sourceFS, stateFS syscall.Stat_t
	require.NoError(t, syscall.Stat(remote, &sourceFS))
	require.NoError(t, syscall.Stat(dir, &stateFS))
	if sourceFS.Dev == stateFS.Dev {
		t.Skip("requires two distinct filesystems")
	}
	return remote
}

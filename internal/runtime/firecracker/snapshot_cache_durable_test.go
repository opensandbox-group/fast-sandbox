package firecracker

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCommitSnapshotCacheSyncsBeforeCommitting(t *testing.T) {
	root := t.TempDir()
	templateName := "durable-template-v1"
	cacheDir := filepath.Join(root, imageCacheDir, imageKey(templateName))
	seedStaging := func(name string) string {
		staging := filepath.Join(root, snapshotStagingDir, name)
		require.NoError(t, os.MkdirAll(staging, 0o750))
		for _, file := range []string{publishedRootfsName, vmstateSnapshotName, memorySnapshotName, snapshotManifestName} {
			require.NoError(t, os.WriteFile(filepath.Join(staging, file), []byte(file+"-bytes"), 0o600))
		}
		return staging
	}
	staging := seedStaging("snap-durable")

	var syncedFiles, syncedDirs []string
	previousFile, previousDir := syncSnapshotCacheFile, syncSnapshotCacheDir
	t.Cleanup(func() { syncSnapshotCacheFile, syncSnapshotCacheDir = previousFile, previousDir })
	syncSnapshotCacheFile = func(path string) error {
		_, err := os.Stat(cacheDir)
		require.True(t, os.IsNotExist(err), "%s is synced before the entry is committed", path)
		syncedFiles = append(syncedFiles, filepath.Base(path))
		return previousFile(path)
	}
	syncSnapshotCacheDir = func(dir string) error {
		syncedDirs = append(syncedDirs, dir)
		return previousDir(dir)
	}

	pinned, err := commitSnapshotCacheFiles(root, templateName, "", staging, true, nil, nil)
	require.NoError(t, err)
	require.True(t, pinned)

	require.ElementsMatch(t, []string{rootfsImageName, vmstateSnapshotName, memorySnapshotName, snapshotManifestName}, syncedFiles)
	require.Len(t, syncedDirs, 2)
	// The staging directory is synced before it is renamed into place, then
	// the images root after the rename.
	require.Contains(t, filepath.Base(syncedDirs[0]), snapshotCacheStagingPrefix)
	require.Equal(t, filepath.Join(root, imageCacheDir), syncedDirs[1])
	_, err = os.Stat(filepath.Join(cacheDir, rootfsImageName))
	require.NoError(t, err)

	// A file that cannot be made durable fails the commit and leaves no
	// entry behind; the caller logs it and restores pull from the store.
	syncSnapshotCacheFile = func(string) error { return os.ErrPermission }
	_, err = commitSnapshotCacheFiles(root, "durable-template-v2", "", seedStaging("snap-durable-2"), true, nil, nil)
	require.ErrorIs(t, err, os.ErrPermission)
	_, err = os.Stat(filepath.Join(root, imageCacheDir, imageKey("durable-template-v2")))
	require.True(t, os.IsNotExist(err))
}

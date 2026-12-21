package firecracker

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNativeRestoreKeepsPinnedMemoryAcrossRetry(t *testing.T) {
	t.Setenv("FAST_SANDBOX_NATIVE_MEMORY_DIFF", "1")
	dir := t.TempDir()
	memory := filepath.Join(dir, memorySnapshotName)
	require.NoError(t, os.WriteFile(memory, []byte("original"), 0o600))
	var attempts []bool
	load := func(path string, tracked bool) error {
		attempts = append(attempts, tracked)
		require.Equal(t, filepath.Join(dir, memoryDiffBaseName), path)
		if tracked {
			replacement := memory + ".new"
			require.NoError(t, os.WriteFile(replacement, []byte("new"), 0o600))
			require.NoError(t, os.Rename(replacement, memory))
			return errors.New("load Firecracker snapshot: firecracker PUT /snapshot/load failed with 400 Bad Request: {\"fault_message\":\"unknown field `track_dirty_pages`\"}")
		}
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, "original", string(got))
		return nil
	}
	require.NoError(t, configureNativeRestore(t.Context(), dir, "", memory, "vm-1", load))
	require.Equal(t, []bool{true, false}, attempts)
	require.NoFileExists(t, filepath.Join(dir, memoryDiffBaseName))
	require.False(t, nativeTrackingActive(dir, "vm-1"))
}

func TestNativeRestorePinsExactSourceAndRecordsRuntimeIdentity(t *testing.T) {
	t.Setenv("FAST_SANDBOX_NATIVE_MEMORY_DIFF", "1")
	dir := t.TempDir()
	memory := filepath.Join(dir, memorySnapshotName)
	require.NoError(t, os.WriteFile(memory, []byte("original"), 0o600))
	require.NoError(t, configureNativeRestore(t.Context(), dir, "", memory, "vm-1", func(path string, tracked bool) error {
		require.True(t, tracked)
		require.Equal(t, filepath.Join(dir, memoryDiffBaseName), path)
		return nil
	}))
	require.True(t, nativeTrackingActive(dir, "vm-1"))
	require.False(t, nativeTrackingActive(dir, "vm-2"))
}

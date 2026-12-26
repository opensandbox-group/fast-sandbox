//go:build unix

package cmd

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDownloadThroughSymlinkParent(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "real", "nested"), 0o700))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "real", "out"), 0o700))
	require.NoError(t, os.Symlink("real/nested", filepath.Join(dir, "link")))

	// Only real/out exists. Joining the full path lexically would drop link/..
	// and try to stage the download under the nonexistent dir/out instead.
	local := filepath.Join(dir, "link") + "/../out/target"
	require.NoError(t, downloadFile(t.Context(), newDownloadTestClient(t), "/ok", local))
	got, err := os.ReadFile(filepath.Join(dir, "real", "out", "target"))
	require.NoError(t, err)
	require.Equal(t, "complete", string(got))
}

func TestDownloadPreservesOwnership(t *testing.T) {
	local := filepath.Join(t.TempDir(), "target")
	require.NoError(t, os.WriteFile(local, []byte("original"), 0o600))
	info, err := os.Stat(local)
	require.NoError(t, err)
	original := info.Sys().(*syscall.Stat_t)
	groups, err := os.Getgroups()
	require.NoError(t, err)
	if os.Geteuid() == 0 {
		groups = append(groups, 0, 1)
	}
	for _, gid := range groups {
		if gid == int(original.Gid) || os.Chown(local, -1, gid) != nil {
			continue
		}
		require.NoError(t, os.Chmod(local, 0o660))
		require.NoError(t, downloadFile(t.Context(), newDownloadTestClient(t), "/ok", local))
		info, err = os.Stat(local)
		require.NoError(t, err)
		updated := info.Sys().(*syscall.Stat_t)
		require.Equal(t, original.Uid, updated.Uid)
		require.Equal(t, gid, int(updated.Gid))
		require.Equal(t, os.FileMode(0o660), info.Mode().Perm())
		return
	}
	t.Skip("no alternate group available for the destination")
}

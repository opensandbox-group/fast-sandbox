package cmd

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestDownloadAccessACL(t *testing.T) {
	const access = "system.posix_acl_access"
	client := newDownloadTestClient(t)
	// Linux posix_acl_xattr v2, with a named user denied access even
	// though the file is world-readable. No setfacl binary is needed.
	acl := func(owner byte) []byte {
		return []byte{
			2, 0, 0, 0,
			1, 0, owner, 0, 255, 255, 255, 255, // owner
			2, 0, 0, 0, 254, 255, 0, 0, // uid 65534
			4, 0, 4, 0, 255, 255, 255, 255, // owning group
			16, 0, 4, 0, 255, 255, 255, 255, // mask
			32, 0, 4, 0, 255, 255, 255, 255, // other
		}
	}
	setACL := func(t *testing.T, path, name string, value []byte) {
		t.Helper()
		err := unix.Setxattr(path, name, value, 0)
		if errors.Is(err, unix.ENOTSUP) {
			t.Skip("filesystem does not support POSIX ACLs")
		}
		require.NoError(t, err)
	}

	t.Run("existing access ACL", func(t *testing.T) {
		local := filepath.Join(t.TempDir(), "target")
		require.NoError(t, os.WriteFile(local, []byte("original"), 0o600))
		want := acl(6)
		setACL(t, local, access, want)
		require.NoError(t, downloadFile(t.Context(), client, "/ok", local))
		got := make([]byte, len(want))
		n, err := unix.Getxattr(local, access, got)
		require.NoError(t, err)
		require.Equal(t, want, got[:n])
	})

	t.Run("default ACL applies only to new files", func(t *testing.T) {
		dir := t.TempDir()
		local := filepath.Join(dir, "existing")
		require.NoError(t, os.WriteFile(local, []byte("original"), 0o600))
		setACL(t, dir, "system.posix_acl_default", acl(7))

		fresh := filepath.Join(dir, "new")
		require.NoError(t, downloadFile(t.Context(), client, "/ok", fresh))
		n, err := unix.Getxattr(fresh, access, nil)
		require.NoError(t, err)
		require.Positive(t, n)

		require.NoError(t, downloadFile(t.Context(), client, "/ok", local))
		_, err = unix.Getxattr(local, access, nil)
		require.ErrorIs(t, err, unix.ENODATA)
	})

	t.Run("default ACL removes owner write from new directories", func(t *testing.T) {
		dir := t.TempDir()
		existing := filepath.Join(dir, "existing")
		require.NoError(t, os.WriteFile(existing, []byte("original"), 0o600))
		setACL(t, dir, "system.posix_acl_default", acl(5))

		fresh := filepath.Join(dir, "new")
		require.NoError(t, downloadFile(t.Context(), client, "/ok", fresh))
		want := acl(4) // Files inherit read access without the directory's execute bit.
		got := make([]byte, len(want))
		n, err := unix.Getxattr(fresh, access, got)
		require.NoError(t, err)
		require.Equal(t, want, got[:n])

		require.NoError(t, downloadFile(t.Context(), client, "/ok", existing))
		info, err := os.Stat(existing)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		require.Len(t, entries, 2)
	})
}

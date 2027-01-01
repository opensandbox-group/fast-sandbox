package cmd

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestDownloadSELinuxLabel(t *testing.T) {
	const original, staged = 1, 2
	const label = "test-context\x00"
	for _, scenario := range []string{"copy", "matching", "absent", "unsupported", "read denied", "set denied", "ignored", "unlabeled target"} {
		t.Run(scenario, func(t *testing.T) {
			labels := map[int]string{original: label, staged: "initial\x00"}
			switch scenario {
			case "matching":
				labels[staged] = label
			case "absent":
				labels = nil
			case "unlabeled target":
				delete(labels, original)
			}
			ops := downloadLabelOps{
				get: func(fd int, key string, buf []byte) (int, error) {
					require.Equal(t, "security.selinux", key)
					switch scenario {
					case "read denied":
						return 0, unix.EACCES
					case "unsupported":
						return 0, unix.ENOTSUP
					}
					value, ok := labels[fd]
					if !ok {
						return 0, unix.ENODATA
					}
					copy(buf, value)
					return len(value), nil
				},
				set: func(fd int, key string, value []byte, flags int) error {
					require.Equal(t, staged, fd)
					require.Equal(t, "security.selinux", key)
					require.Equal(t, label, string(value))
					require.Zero(t, flags)
					switch scenario {
					case "copy":
						labels[staged] = string(value)
					case "ignored":
					case "set denied":
						return unix.EPERM
					default:
						t.Fatal("unexpected relabel")
					}
					return nil
				},
			}
			dst := downloadDestination{fd: original}
			err := ops.preserve(&dst, staged)
			switch scenario {
			case "copy", "matching":
				require.NoError(t, err)
				require.Equal(t, label, labels[staged])
				require.NoError(t, dst.verifyLabel())
				for _, fd := range []int{original, staged} {
					labels[fd] = "changed"
					require.Error(t, dst.verifyLabel())
					labels[fd] = label
				}
			case "absent", "unsupported":
				require.NoError(t, err)
				require.NoError(t, dst.verifyLabel())
			default:
				require.Error(t, err)
			}
		})
	}
}

func TestDownloadNoReplaceFallback(t *testing.T) {
	for _, cause := range []error{unix.ENOSYS, unix.EINVAL, unix.EOPNOTSUPP} {
		t.Run(cause.Error(), func(t *testing.T) {
			parent := t.TempDir()
			dir := filepath.Join(parent, "private")
			require.NoError(t, os.Mkdir(dir, 0o700))
			stage := filepath.Join(dir, stagedName)
			target := filepath.Join(parent, "target")
			require.NoError(t, os.WriteFile(stage, []byte("complete"), 0o600))
			p, err := os.Open(parent)
			require.NoError(t, err)
			defer p.Close()
			d, err := os.Open(dir)
			require.NoError(t, err)
			defer d.Close()
			publish := func(err error) error {
				return finishNewDownload(int(d.Fd()), int(p.Fd()), "target", err)
			}
			for _, other := range []error{unix.EACCES, unix.EPERM, unix.EEXIST, unix.EIO} {
				require.ErrorIs(t, publish(other), other)
				require.NoFileExists(t, target)
			}
			require.NoError(t, os.WriteFile(target, []byte("independent"), 0o600))
			require.ErrorIs(t, publish(cause), unix.EEXIST)
			got, err := os.ReadFile(target)
			require.NoError(t, err)
			require.Equal(t, "independent", string(got))
			require.NoError(t, os.Remove(target))
			require.NoError(t, publish(cause))
			require.NoError(t, os.Remove(stage))
			got, err = os.ReadFile(target)
			require.NoError(t, err)
			require.Equal(t, "complete", string(got))
		})
	}
}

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

	t.Run("named entry changed with unchanged mode and ctime", func(t *testing.T) {
		grant := acl(6)
		grant[14] = 4 // read access for the named user
		checkDownloadACLChange(t,
			func(path string) { setACL(t, path, access, grant) },
			func(path string) { setACL(t, path, access, acl(6)) })
	})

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

	t.Run("staging directory lost setgid", func(t *testing.T) {
		parent := t.TempDir()
		dir := filepath.Join(parent, "private")
		require.NoError(t, os.Mkdir(dir, 0o700))
		// Model the state after chmod dropped setgid without needing root.
		// Give the parent a distinct ACL to check where the file is created.
		require.NoError(t, os.Chmod(dir, 0o700))
		require.NoError(t, os.Chmod(parent, os.ModeSetgid|0o700))
		setACL(t, parent, "system.posix_acl_default", acl(5))
		staged := filepath.Join(dir, "download")
		pfd, err := unix.Open(parent, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		require.NoError(t, err)
		defer unix.Close(pfd)
		dfd, err := unix.Open(dir, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		require.NoError(t, err)
		defer unix.Close(dfd)
		file, err := createGroupDownload(pfd, dfd)
		if errors.Is(err, unix.EOPNOTSUPP) {
			require.NoFileExists(t, staged)
			t.Skip("filesystem does not support anonymous temporary files")
		}
		require.NoError(t, err)
		require.NoError(t, file.Close())
		want := acl(4)
		got := make([]byte, len(want))
		n, err := unix.Getxattr(staged, access, got)
		require.NoError(t, err)
		require.Equal(t, want, got[:n])
		entries, err := os.ReadDir(parent)
		require.NoError(t, err)
		require.Len(t, entries, 1)
	})

	t.Run("cannot inherit from parent", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.Chmod(dir, 0o700))
		staged := filepath.Join(dir, "download")
		dfd, err := unix.Open(dir, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		require.NoError(t, err)
		defer unix.Close(dfd)
		_, err = createGroupDownload(-1, dfd)
		require.ErrorIs(t, err, unix.EBADF)
		require.NoFileExists(t, staged)
	})
}

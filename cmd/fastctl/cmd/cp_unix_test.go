//go:build unix

package cmd

import (
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestDownloadDestinationChanges(t *testing.T) {
	t.Run("permissions tightened", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "target")
		require.NoError(t, os.WriteFile(target, []byte("original"), 0o600))
		require.NoError(t, os.Chmod(target, 0o644))
		stream := io.MultiReader(strings.NewReader("partial"), downloadReadHook(func() {
			require.NoError(t, os.Chmod(target, 0o600))
		}))
		require.Error(t, saveDownload(stream, target))
		info, err := os.Stat(target)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		got, err := os.ReadFile(target)
		require.NoError(t, err)
		require.Equal(t, "original", string(got))
	})

	for _, change := range []string{"replaced", "removed", "created"} {
		t.Run(change, func(t *testing.T) {
			dir := t.TempDir()
			target := filepath.Join(dir, "target")
			original := filepath.Join(dir, "original")
			if change != "created" {
				require.NoError(t, os.WriteFile(target, []byte("before"), 0o600))
			}
			stream := io.MultiReader(strings.NewReader("partial"), downloadReadHook(func() {
				if change != "created" {
					require.NoError(t, os.Rename(target, original))
				}
				if change != "removed" {
					require.NoError(t, os.WriteFile(target, []byte("independent"), 0o644))
				}
			}), strings.NewReader("end"))
			require.Error(t, saveDownload(stream, target))
			if change != "created" {
				got, err := os.ReadFile(original)
				require.NoError(t, err)
				require.Equal(t, "before", string(got))
			}
			if change == "removed" {
				require.NoFileExists(t, target)
			} else {
				got, err := os.ReadFile(target)
				require.NoError(t, err)
				require.Equal(t, "independent", string(got))
			}
			left, err := filepath.Glob(filepath.Join(dir, ".fastctl-cp-*"))
			require.NoError(t, err)
			require.Empty(t, left)
		})
	}
}

func TestDownloadWithOwnerReadMasked(t *testing.T) {
	if downloadParentFlags == os.O_RDONLY {
		t.Skip("no search-only directory handles on this platform")
	}
	if os.Getenv("FASTCTL_TEST_MASK_READ") == "1" {
		dir := t.TempDir()
		target := filepath.Join(dir, "target")
		require.NoError(t, os.WriteFile(target, []byte("original"), 0o600))
		defer syscall.Umask(syscall.Umask(0o400))
		require.NoError(t, saveDownload(strings.NewReader("complete"), target))
		got, err := os.ReadFile(target)
		require.NoError(t, err)
		require.Equal(t, "complete", string(got))
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		return
	}
	// The umask is process-wide. Keep it out of the other tests.
	cmd := exec.Command(os.Args[0], "-test.run=^TestDownloadWithOwnerReadMasked$")
	cmd.Env = append(os.Environ(), "FASTCTL_TEST_MASK_READ=1")
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, string(output))
}

func TestDownloadWithoutDirectoryListing(t *testing.T) {
	if downloadParentFlags == os.O_RDONLY {
		t.Skip("platform requires read access for a directory handle")
	}
	parent := t.TempDir()
	require.NoError(t, os.Chmod(parent, 0o300))
	defer os.Chmod(parent, 0o700)
	target := filepath.Join(parent, "target")
	require.NoError(t, saveDownload(strings.NewReader("complete"), target))
	got, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "complete", string(got))
}

func TestDownloadLeavesReplacedStagingEntriesAlone(t *testing.T) {
	for _, scenario := range []string{"directory", "interrupted", "file"} {
		t.Run(scenario, func(t *testing.T) {
			parent := t.TempDir()
			dst := filepath.Join(parent, "target")
			require.NoError(t, os.WriteFile(dst, []byte("original"), 0o600))
			require.NoError(t, os.Chmod(dst, 0o644))

			// Pause after the first write so the transfer owns an open file.
			r, w := io.Pipe()
			defer w.Close()
			done := make(chan error, 1)
			go func() {
				err := saveDownload(r, dst)
				_ = r.CloseWithError(err)
				done <- err
			}()
			_, err := w.Write([]byte("data"))
			require.NoError(t, err)
			dirs, err := filepath.Glob(filepath.Join(parent, ".fastctl-cp-*"))
			require.NoError(t, err)
			require.Len(t, dirs, 1)
			entry := filepath.Join(dirs[0], "download")
			moved := filepath.Join(parent, "moved")
			if scenario == "file" {
				require.NoError(t, os.Rename(entry, moved))
			} else {
				require.NoError(t, os.Rename(dirs[0], moved))
				require.NoError(t, os.Mkdir(dirs[0], 0o700))
			}
			require.NoError(t, os.WriteFile(entry, []byte("unrelated"), 0o600))
			if scenario == "interrupted" {
				require.NoError(t, w.CloseWithError(io.ErrUnexpectedEOF))
			} else {
				require.NoError(t, w.Close())
			}
			require.Error(t, <-done)
			got, err := os.ReadFile(dst)
			require.NoError(t, err)
			require.Equal(t, "original", string(got))
			got, err = os.ReadFile(entry)
			require.NoError(t, err)
			require.Equal(t, "unrelated", string(got))
			info, err := os.Stat(entry)
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
			if scenario != "file" {
				require.NoFileExists(t, filepath.Join(moved, "download"))
			}
		})
	}
}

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

func checkDownloadACLChange(t *testing.T, initial, change func(string)) {
	t.Helper()
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	require.NoError(t, os.WriteFile(target, []byte("original"), 0o644))
	initial(target)
	parent, err := os.Open(dir)
	require.NoError(t, err)
	defer parent.Close()
	fd := int(parent.Fd())
	dst, err := openDownloadDestination(fd, "target")
	require.NoError(t, err)
	defer unix.Close(dst.fd)

	out, err := os.Create(filepath.Join(dir, stagedName))
	require.NoError(t, err)
	defer out.Close()
	var staged unix.Stat_t
	require.NoError(t, unix.Fstat(int(out.Fd()), &staged))
	require.NoError(t, dst.applyMetadata(out, &staged))
	_, err = out.WriteString("replacement")
	require.NoError(t, err)
	change(target)
	require.NoError(t, out.Close())

	// Model a filesystem where both ACL changes fall in the same ctime tick.
	var current unix.Stat_t
	require.NoError(t, unix.Fstat(dst.fd, &current))
	require.Equal(t, dst.stat.Mode, current.Mode)
	dst.stat.Ctim = current.Ctim
	require.ErrorContains(t, dst.publish(fd, fd, "target"), "ACL")
	got, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "original", string(got))
}

//go:build unix

package cmd

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

const stagedName = "download"

func stageDownload(download io.Reader, parent, name string) error {
	pfd, err := unix.Open(parent, downloadParentFlags|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return &os.PathError{Op: "open", Path: parent, Err: err}
	}
	defer unix.Close(pfd)

	// Keep both directories pinned. A writable parent lets other users move
	// even a private directory while the download is in progress.
	temp := ".fastctl-cp-" + rand.Text()
	if err := unix.Mkdirat(pfd, temp, 0o700); err != nil {
		return err
	}
	const flags = unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	dfd, err := unix.Openat(pfd, temp, downloadDirFlags|flags, 0)
	// A umask of 0400 leaves search but no read access. Keep the
	// no-follow handle for ownership checks and permission restoration.
	if errors.Is(err, unix.EACCES) && downloadParentFlags != downloadDirFlags {
		dfd, err = unix.Openat(pfd, temp, downloadParentFlags|flags, 0)
	}
	if err != nil {
		return err
	}
	defer unix.Close(dfd)
	var dir unix.Stat_t
	if err := unix.Fstat(dfd, &dir); err != nil {
		return err
	}
	if int(dir.Uid) != os.Geteuid() || dir.Mode&0o077 != 0 {
		return fmt.Errorf("download staging directory is not private")
	}
	defer func() {
		if sameDownloadEntry(pfd, temp, &dir) {
			_ = unix.Unlinkat(pfd, temp, unix.AT_REMOVEDIR)
		}
	}()

	out, err := createStagedDownload(pfd, dfd, uint32(dir.Mode))
	if err != nil {
		return err
	}
	defer out.Close()
	var staged unix.Stat_t
	if err := unix.Fstat(int(out.Fd()), &staged); err != nil {
		return err
	}
	defer func() {
		if sameDownloadEntry(dfd, stagedName, &staged) {
			_ = unix.Unlinkat(dfd, stagedName, 0)
		}
	}()
	if _, err := io.Copy(out, download); err != nil {
		return err
	}
	if err := preserveDownloadMetadata(pfd, name, out, &staged); err != nil {
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	if !sameDownloadEntry(pfd, temp, &dir) || !sameDownloadEntry(dfd, stagedName, &staged) {
		return fmt.Errorf("download staging entry changed")
	}
	return unix.Renameat(dfd, stagedName, pfd, name)
}

func sameDownloadEntry(dir int, name string, want *unix.Stat_t) bool {
	var got unix.Stat_t
	return unix.Fstatat(dir, name, &got, unix.AT_SYMLINK_NOFOLLOW) == nil &&
		got.Dev == want.Dev && got.Ino == want.Ino
}

func createStagedDownload(parent, dir int, mode uint32) (*os.File, error) {
	// A default ACL can strip owner access from the new directory.
	if mode&0o700 != 0o700 {
		if err := restoreDownloadAccess(dir, 0o700|mode&unix.S_ISGID); err != nil {
			return nil, err
		}
		if mode&unix.S_ISGID != 0 {
			var restored unix.Stat_t
			if err := unix.Fstat(dir, &restored); err != nil {
				return nil, err
			}
			if restored.Mode&unix.S_ISGID == 0 {
				return createGroupDownload(parent, dir)
			}
		}
	}
	fd, err := unix.Openat(dir, stagedName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0o666)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), stagedName), nil
}

func preserveDownloadMetadata(parent int, name string, out *os.File, staged *unix.Stat_t) error {
	var target unix.Stat_t
	if err := unix.Fstatat(parent, name, &target, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	if target.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("cannot replace non-regular file %q", name)
	}
	// Check write access without truncating. Read the ACL from the same file.
	fd, err := unix.Openat(parent, name, unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var existing unix.Stat_t
	if err := unix.Fstat(fd, &existing); err != nil {
		return err
	}
	if existing.Dev != target.Dev || existing.Ino != target.Ino {
		return fmt.Errorf("download destination %q changed", name)
	}
	if staged.Uid != existing.Uid || staged.Gid != existing.Gid {
		if err := out.Chown(int(existing.Uid), int(existing.Gid)); err != nil {
			return err
		}
	}
	if err := preserveDownloadAccessACL(int(out.Fd()), fd); err != nil {
		return fmt.Errorf("preserve access ACL for %q: %w", name, err)
	}
	return out.Chmod(os.FileMode(existing.Mode & 0o777))
}

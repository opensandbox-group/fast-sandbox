package cmd

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// O_PATH also works when the default ACL stripped owner read access.
const downloadDirFlags = unix.O_PATH
const downloadParentFlags = unix.O_PATH

func publishNewDownload(dir, parent int, name string) error {
	err := unix.Renameat2(dir, stagedName, parent, name, unix.RENAME_NOREPLACE)
	return finishNewDownload(dir, parent, name, err)
}

func finishNewDownload(dir, parent int, name string, err error) error {
	if !errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.EOPNOTSUPP) {
		return err
	}
	// A hard link publishes the complete inode only if the name is free.
	// stageDownload's identity-checked cleanup removes the staging link.
	return unix.Linkat(dir, stagedName, parent, name, 0)
}

func restoreDownloadAccess(dir int, mode uint32) error {
	err := unix.Fchmodat(dir, "", mode, unix.AT_EMPTY_PATH)
	if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.EINVAL) {
		// Kernels without fchmodat2 can still address the pinned directory.
		return unix.Chmod(fmt.Sprintf("/proc/self/fd/%d", dir), mode)
	}
	return err
}

// Linux can silently clear setgid on chmod for nonmembers of the group.
func createGroupDownload(parent, dir int) (*os.File, error) {
	// Inherit the group and ACL directly from the parent, but give the file
	// a name only inside the private directory. Never fall back to a wrong GID.
	fd, err := unix.Openat(parent, ".", unix.O_TMPFILE|unix.O_WRONLY|unix.O_CLOEXEC, 0o666)
	if err != nil {
		return nil, fmt.Errorf("preserve download group: %w", err)
	}
	file := os.NewFile(uintptr(fd), stagedName)
	// Linking via procfs works without the privilege required by AT_EMPTY_PATH.
	src := fmt.Sprintf("/proc/self/fd/%d", fd)
	if err := unix.Linkat(unix.AT_FDCWD, src, dir, stagedName, unix.AT_SYMLINK_FOLLOW); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("link staged download: %w", err)
	}
	return file, nil
}

func preserveDownloadAccessACL(staged, destination int) error {
	const access = "system.posix_acl_access"
	size, err := unix.Fgetxattr(destination, access, nil)
	switch {
	case errors.Is(err, unix.ENOTSUP):
		return nil
	case errors.Is(err, unix.ENODATA):
		// A default ACL on the parent may have given the staged file
		// named entries that were absent from the destination.
		err := unix.Fremovexattr(staged, access)
		if errors.Is(err, unix.ENODATA) {
			return nil
		}
		return err
	case err != nil:
		return err
	}

	acl := make([]byte, size)
	n, err := unix.Fgetxattr(destination, access, acl)
	if err != nil {
		return err
	}
	return unix.Fsetxattr(staged, access, acl[:n], 0)
}

package cmd

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func createStagedDownload(parent, staged string, checkSetgid bool) (*os.File, error) {
	if !checkSetgid {
		return os.Create(staged)
	}
	// chmod can silently clear setgid when the caller isn't in the group.
	dir, err := os.Lstat(filepath.Dir(staged))
	if err != nil {
		return nil, err
	}
	if dir.Mode()&os.ModeSetgid != 0 {
		return os.Create(staged)
	}

	// Inherit the group and ACL directly from the parent, but give the file
	// a name only inside the private directory. Never fall back to a wrong GID.
	fd, err := unix.Open(parent, unix.O_TMPFILE|unix.O_WRONLY|unix.O_CLOEXEC, 0o666)
	if err != nil {
		return nil, fmt.Errorf("preserve download group in %q: %w", parent, err)
	}
	file := os.NewFile(uintptr(fd), staged)
	// Linking via procfs works without the privilege required by AT_EMPTY_PATH.
	src := fmt.Sprintf("/proc/self/fd/%d", fd)
	if err := unix.Linkat(unix.AT_FDCWD, src, unix.AT_FDCWD, staged, unix.AT_SYMLINK_FOLLOW); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("link staged download %q: %w", staged, err)
	}
	return file, nil
}

func preserveDownloadAccessACL(staged, destination string) error {
	const access = "system.posix_acl_access"
	size, err := unix.Lgetxattr(destination, access, nil)
	switch {
	case errors.Is(err, unix.ENOTSUP):
		return nil
	case errors.Is(err, unix.ENODATA):
		// A default ACL on the parent may have given the staged file
		// named entries that were absent from the destination.
		err := unix.Removexattr(staged, access)
		if errors.Is(err, unix.ENODATA) {
			return nil
		}
		return err
	case err != nil:
		return err
	}

	acl := make([]byte, size)
	n, err := unix.Lgetxattr(destination, access, acl)
	if err != nil {
		return err
	}
	return unix.Setxattr(staged, access, acl[:n], 0)
}

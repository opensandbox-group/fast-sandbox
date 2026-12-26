package cmd

import (
	"errors"

	"golang.org/x/sys/unix"
)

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

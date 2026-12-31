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

const downloadACL = "system.posix_acl_access"

// A nil snapshot means ACLs are unsupported. An absent ACL must instead
// clear any default entries inherited by the staged file.
func readDownloadACL(fd int) ([]byte, error) {
	size, err := unix.Fgetxattr(fd, downloadACL, nil)
	switch {
	case errors.Is(err, unix.ENOTSUP):
		return nil, nil
	case errors.Is(err, unix.ENODATA):
		return []byte{}, nil
	case err != nil:
		return nil, err
	case size == 0:
		return nil, errors.New("empty download ACL")
	}
	acl := make([]byte, size)
	n, err := unix.Fgetxattr(fd, downloadACL, acl)
	if err != nil {
		return nil, err
	}
	if n != size {
		return nil, errors.New("download ACL changed while reading")
	}
	return acl, nil
}

func setDownloadACL(staged int, acl []byte) error {
	if acl == nil {
		return nil
	}
	if len(acl) == 0 {
		err := unix.Fremovexattr(staged, downloadACL)
		if errors.Is(err, unix.ENODATA) {
			return nil
		}
		return err
	}
	return unix.Fsetxattr(staged, downloadACL, acl, 0)
}

const downloadSELinux = "security.selinux"

type downloadLabelOps struct {
	get func(int, string, []byte) (int, error)
	set func(int, string, []byte, int) error
}

func (dst *downloadDestination) preserveLabel(staged int) error {
	ops := downloadLabelOps{get: unix.Fgetxattr, set: unix.Fsetxattr}
	return ops.preserve(dst, staged)
}

// Keep unsupported filesystems distinct from files with no label. An
// unavailable label must never cause us to remove a staging restriction.
type downloadLabel struct {
	value       string
	unsupported bool
}

func (ops downloadLabelOps) read(fd int) (downloadLabel, error) {
	size, err := ops.get(fd, downloadSELinux, nil)
	switch {
	case errors.Is(err, unix.ENOTSUP):
		return downloadLabel{unsupported: true}, nil
	case errors.Is(err, unix.ENODATA):
		return downloadLabel{}, nil
	case err != nil:
		return downloadLabel{}, err
	case size == 0:
		return downloadLabel{}, errors.New("empty SELinux label")
	}
	buf := make([]byte, size)
	n, err := ops.get(fd, downloadSELinux, buf)
	if err != nil {
		return downloadLabel{}, err
	}
	if n != size {
		return downloadLabel{}, errors.New("SELinux label changed while reading")
	}
	return downloadLabel{value: string(buf)}, nil
}

func (ops downloadLabelOps) preserve(dst *downloadDestination, staged int) error {
	want, err := ops.read(dst.fd)
	if err != nil {
		return err
	}
	got, err := ops.read(staged)
	if err != nil {
		return err
	}
	if got != want {
		if want.value == "" || got.unsupported {
			return errors.New("cannot preserve SELinux label")
		}
		if err := ops.set(staged, downloadSELinux, []byte(want.value), 0); err != nil {
			return fmt.Errorf("set staged SELinux label: %w", err)
		}
	}
	// Verify both pinned descriptors before writing and again before close.
	original := dst.fd
	dst.verifyLabel = func() error {
		for _, fd := range []int{original, staged} {
			current, err := ops.read(fd)
			if err != nil {
				return err
			}
			if current != want {
				return errors.New("download SELinux label does not match destination")
			}
		}
		return nil
	}
	return dst.verifyLabel()
}

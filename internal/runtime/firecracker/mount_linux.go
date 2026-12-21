//go:build linux

package firecracker

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// bindMount bind-mounts source over target (the snapshot spill area into a
// jailed VMM's chroot for the dump window).
func bindMount(source, target string) error {
	return syscall.Mount(source, target, "", syscall.MS_BIND, "")
}

// bindMountReadOnly bind-mounts source over target and atomically remounts the
// bind mount read-only so host-level ROX write protection cannot be bypassed.
func bindMountReadOnly(source, target string) error {
	if err := unix.Mount(source, target, "", unix.MS_BIND, ""); err != nil {
		return err
	}
	if err := unix.Mount("", target, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""); err != nil {
		_ = unix.Unmount(target, unix.MNT_DETACH)
		return err
	}
	return nil
}

// unmountPath detaches the mount at target.
func unmountPath(target string) error {
	return syscall.Unmount(target, 0)
}

// detachMount lazily detaches a mount at target using MNT_DETACH so subsequent
// jail directory removal never fails with EBUSY.
func detachMount(target string) error {
	return unix.Unmount(target, unix.MNT_DETACH)
}

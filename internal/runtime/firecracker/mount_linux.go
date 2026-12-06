//go:build linux

package firecracker

import (
	"syscall"

	"github.com/moby/sys/mountinfo"
)

// bindMount bind-mounts source over target (the snapshot spill area into a
// jailed VMM's chroot for the dump window).
func bindMount(source, target string) error {
	return syscall.Mount(source, target, "", syscall.MS_BIND, "")
}

// unmountPath detaches the mount at target.
func unmountPath(target string) error {
	mounted, err := mountinfo.Mounted(target)
	if err != nil || !mounted {
		return err
	}
	return syscall.Unmount(target, 0)
}

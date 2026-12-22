//go:build linux

package fsimage

import "golang.org/x/sys/unix"

// forceSyncPath issues statx(AT_STATX_FORCE_SYNC) to bypass local NFS attribute
// timers (acdirmin) and force a server GETATTR, invalidating stale negative
// dentries or cached readdir pages when the directory's change attribute
// advanced on another node.
func forceSyncPath(path string) error {
	var stx unix.Statx_t
	return unix.Statx(unix.AT_FDCWD, path, unix.AT_STATX_FORCE_SYNC, unix.STATX_BASIC_STATS, &stx)
}

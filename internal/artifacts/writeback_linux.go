//go:build linux

package artifacts

import "golang.org/x/sys/unix"

func kickAsyncWritebackOS(fd int, offset, length int64) {
	if fd < 0 || length <= 0 {
		return
	}
	// Non-blocking background writeback hint only (no WAIT flags, no barrier).
	_ = unix.SyncFileRange(fd, offset, length, unix.SYNC_FILE_RANGE_WRITE)
}

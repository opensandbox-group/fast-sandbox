//go:build darwin

package main

import (
	"fmt"
	"runtime"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	seekDataWhence = unix.SEEK_DATA
	seekHoleWhence = unix.SEEK_HOLE
)

func renameNoReplace(oldpath, newpath string) error {
	return unix.RenameatxNp(unix.AT_FDCWD, oldpath, unix.AT_FDCWD, newpath, unix.RENAME_EXCL)
}

func blockDeviceSize(devPath string) (int64, error) {
	return 0, fmt.Errorf("ioctl BLKGETSIZE64 on %s: unsupported on %s", devPath, runtime.GOOS)
}

func seekSparse(fd int, offset int64, whence int) (int64, error) {
	return unix.Seek(fd, offset, whence)
}

func punchHoleFD(int, int64, int64) error {
	return unix.EOPNOTSUPP
}

func terminateProcess(record processRecord, _ time.Duration) error {
	if record.PID <= 0 {
		return nil
	}
	return fmt.Errorf("pidfd_open %d: unsupported on %s", record.PID, runtime.GOOS)
}

func statCtime(st *unix.Stat_t) (sec, nsec int64) {
	return st.Ctim.Sec, st.Ctim.Nsec
}

func syncAllFilesystems() {
	_ = syscall.Sync()
}

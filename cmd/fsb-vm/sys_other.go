//go:build !linux && !darwin

package main

import (
	"fmt"
	"os"
	"runtime"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	seekDataWhence = 3
	seekHoleWhence = 4
)

func renameNoReplace(oldpath, newpath string) error {
	if _, err := os.Lstat(newpath); err == nil {
		return syscall.EEXIST
	} else if !os.IsNotExist(err) {
		return err
	}
	return os.Rename(oldpath, newpath)
}

func blockDeviceSize(devPath string) (int64, error) {
	return 0, fmt.Errorf("ioctl BLKGETSIZE64 on %s: unsupported on %s", devPath, runtime.GOOS)
}

func seekSparse(int, int64, int) (int64, error) {
	return 0, syscall.EINVAL
}

func punchHoleFD(int, int64, int64) error {
	return syscall.EOPNOTSUPP
}

func terminateProcess(record processRecord, _ time.Duration) error {
	if record.PID <= 0 {
		return nil
	}
	return fmt.Errorf("pidfd_open %d: unsupported on %s", record.PID, runtime.GOOS)
}

func statCtime(*unix.Stat_t) (sec, nsec int64) {
	return 0, 0
}

func syncAllFilesystems() {
	_ = unix.Sync()
}

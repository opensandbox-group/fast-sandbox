//go:build linux

package main

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	seekDataWhence = unix.SEEK_DATA
	seekHoleWhence = unix.SEEK_HOLE
)

func renameNoReplace(oldpath, newpath string) error {
	return unix.Renameat2(unix.AT_FDCWD, oldpath, unix.AT_FDCWD, newpath, unix.RENAME_NOREPLACE)
}

// blockDeviceSize returns a block device's byte capacity. stat(2) reports a
// meaningless size for block devices, so BLKGETSIZE64 is used.
func blockDeviceSize(devPath string) (int64, error) {
	device, err := os.OpenFile(devPath, os.O_RDONLY, 0)
	if err != nil {
		return 0, fmt.Errorf("open probe device %s: %w", devPath, err)
	}
	defer device.Close()
	var size uint64
	_, _, errno := unix.Syscall(unix.SYS_IOCTL, device.Fd(), unix.BLKGETSIZE64, uintptr(unsafe.Pointer(&size)))
	if errno != 0 {
		return 0, fmt.Errorf("ioctl BLKGETSIZE64 on %s: %w", devPath, errno)
	}
	return int64(size), nil
}

func seekSparse(fd int, offset int64, whence int) (int64, error) {
	return unix.Seek(fd, offset, whence)
}

func punchHoleFD(fd int, offset, length int64) error {
	for {
		err := unix.Fallocate(fd, unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, offset, length)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

// terminateProcess stops the recorded process: SIGTERM, then SIGKILL if it
// has not exited within grace. Signals go through a pidfd obtained before the
// identity is re-verified, so the number cannot be recycled between the
// check and the signal. A process that is already gone, or that is no longer
// the recorded one, is not an error.
func terminateProcess(record processRecord, grace time.Duration) error {
	if record.PID <= 0 {
		return nil
	}
	pidfd, err := unix.PidfdOpen(record.PID, 0)
	if err != nil {
		if errors.Is(err, unix.ESRCH) {
			return nil
		}
		return fmt.Errorf("pidfd_open %d: %w", record.PID, err)
	}
	defer unix.Close(pidfd)
	// The pidfd pins the process it was opened for; a matching identity now
	// proves the fd refers to the recorded process.
	if !record.matches() {
		return nil
	}
	for _, step := range []struct {
		signal syscall.Signal
		wait   time.Duration
	}{{syscall.SIGTERM, grace}, {syscall.SIGKILL, 5 * time.Second}} {
		if err := unix.PidfdSendSignal(pidfd, step.signal, nil, 0); err != nil {
			if errors.Is(err, unix.ESRCH) {
				return nil
			}
			return fmt.Errorf("signal pid %d with %s: %w", record.PID, step.signal, err)
		}
		exited, err := waitPidfd(pidfd, step.wait)
		if err != nil {
			return err
		}
		if exited {
			return nil
		}
	}
	return fmt.Errorf("pid %d did not exit after SIGKILL", record.PID)
}

// waitPidfd waits until the process behind pidfd exits (the fd turns
// readable) or timeout elapses.
func waitPidfd(pidfd int, timeout time.Duration) (bool, error) {
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining < 0 {
			remaining = 0
		}
		fds := []unix.PollFd{{Fd: int32(pidfd), Events: unix.POLLIN}}
		ready, err := unix.Poll(fds, int(remaining.Milliseconds()))
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return false, fmt.Errorf("poll pidfd: %w", err)
		}
		if ready > 0 {
			return true, nil
		}
		if remaining == 0 {
			return false, nil
		}
	}
}

func statCtime(st *unix.Stat_t) (sec, nsec int64) {
	return st.Ctim.Sec, st.Ctim.Nsec
}

func syncAllFilesystems() {
	syscall.Sync()
}

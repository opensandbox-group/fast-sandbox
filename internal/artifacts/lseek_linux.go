//go:build linux

package artifacts

import (
	"os"
	"syscall"
)

// lseek(2) SEEK_DATA/SEEK_HOLE constants — Linux: DATA=3, HOLE=4.
// (macOS uses the swapped values; see lseek_darwin.go.)
const (
	seekDataConst = 3
	seekHoleConst = 4
)

func seekData(file *os.File, offset int64) (int64, error) {
	position, _, errno := syscall.Syscall(syscall.SYS_LSEEK, file.Fd(), uintptr(offset), seekDataConst)
	if errno != 0 {
		return 0, errno
	}
	return int64(position), nil
}

func seekHole(file *os.File, offset int64) (int64, error) {
	position, _, errno := syscall.Syscall(syscall.SYS_LSEEK, file.Fd(), uintptr(offset), seekHoleConst)
	if errno != 0 {
		return 0, errno
	}
	return int64(position), nil
}

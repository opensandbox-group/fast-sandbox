//go:build darwin

package artifacts

import (
	"os"
	"syscall"
)

// lseek(2) SEEK_DATA/SEEK_HOLE constants — macOS: DATA=4, HOLE=3.
// (Linux uses the swapped values; see lseek_linux.go.)
const (
	seekDataConst = 4
	seekHoleConst = 3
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

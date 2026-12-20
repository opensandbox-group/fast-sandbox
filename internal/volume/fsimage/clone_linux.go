//go:build linux

package fsimage

import (
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

func tryFICLONE(src, dst *os.File) error {
	return unix.IoctlFileClone(int(dst.Fd()), int(src.Fd()))
}

func tryCopyFileRange(src, dst *os.File, total int64) error {
	var srcOff int64
	var dstOff int64
	const maxStep = 1 << 30 // 1 GiB per syscall
	for srcOff < total {
		remaining := total - srcOff
		step := int(min(remaining, int64(maxStep)))
		n, err := unix.CopyFileRange(int(src.Fd()), &srcOff, int(dst.Fd()), &dstOff, step, 0)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			if srcOff < total {
				return io.ErrUnexpectedEOF
			}
			break
		}
	}
	return nil
}

package artifacts

import (
	"bytes"
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

const sparsePageBytes = 4096

// CopyFileSparseZeroSkipping copies srcPath to dstPath while leaving both
// SEEK_HOLE regions and allocated all-zero 4 KiB pages unwritten as sparse
// holes. Use only for Full memory snapshots that have no parent memory layer.
func CopyFileSparseZeroSkipping(srcPath, dstPath string, flags int, mode os.FileMode, seek func(int, int64, int) (int64, error)) (resultErr error) {
	info, err := os.Stat(srcPath)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", srcPath)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := os.OpenFile(dstPath, flags, mode) //nolint:gosec // caller-validated staging or mounted snapfiles path
	if err != nil {
		return err
	}
	defer func() {
		if resultErr != nil {
			_ = dst.Close()
			if flags&os.O_EXCL != 0 {
				_ = os.Remove(dstPath)
			}
		}
	}()
	length := info.Size()
	if err = dst.Truncate(length); err != nil {
		return err
	}
	if err = copyExtentsZeroSkipping(src, dst, length, seek); err != nil {
		return err
	}
	if err = dst.Sync(); err != nil {
		return err
	}
	return dst.Close()
}

func copyExtentsZeroSkipping(src, dst *os.File, length int64, seek func(int, int64, int) (int64, error)) error {
	buffer := make([]byte, 1<<20)
	zeros := make([]byte, sparsePageBytes)
	for offset := int64(0); offset < length; {
		data, seekErr := seek(int(src.Fd()), offset, unix.SEEK_DATA)
		if errors.Is(seekErr, unix.ENXIO) {
			return nil
		}
		if errors.Is(seekErr, unix.EINVAL) || errors.Is(seekErr, unix.ENOTSUP) {
			return copyRangeNonZero(src, dst, 0, length, buffer, zeros)
		}
		if seekErr != nil {
			return fmt.Errorf("seek data extent: %w", seekErr)
		}
		hole, seekErr := seek(int(src.Fd()), data, unix.SEEK_HOLE)
		if errors.Is(seekErr, unix.EINVAL) || errors.Is(seekErr, unix.ENOTSUP) {
			return copyRangeNonZero(src, dst, data, length, buffer, zeros)
		}
		if seekErr != nil {
			return fmt.Errorf("seek hole extent: %w", seekErr)
		}
		if hole > length {
			hole = length
		}
		if hole <= data {
			return fmt.Errorf("invalid extent [%d, %d)", data, hole)
		}
		if err := copyRangeNonZero(src, dst, data, hole, buffer, zeros); err != nil {
			return err
		}
		offset = hole
	}
	return nil
}

func copyRangeNonZero(src, dst *os.File, startOffset, endOffset int64, buffer, zeros []byte) error {
	for pos := startOffset; pos < endOffset; {
		size := int64(len(buffer))
		if endOffset-pos < size {
			size = endOffset - pos
		}
		chunk := buffer[:size]
		if _, err := src.ReadAt(chunk, pos); err != nil {
			return err
		}
		if err := writeNonZeroRuns(chunk, pos, zeros, dst); err != nil {
			return err
		}
		pos += size
	}
	return nil
}

func writeNonZeroRuns(chunk []byte, baseOffset int64, zeros []byte, dst *os.File) error {
	pageSize := len(zeros)
	runStart := -1
	for start := 0; start < len(chunk); start += pageSize {
		end := start + pageSize
		if end > len(chunk) {
			end = len(chunk)
		}
		if bytes.Equal(chunk[start:end], zeros[:end-start]) {
			if runStart >= 0 {
				if _, err := dst.WriteAt(chunk[runStart:start], baseOffset+int64(runStart)); err != nil {
					return err
				}
				runStart = -1
			}
			continue
		}
		if runStart < 0 {
			runStart = start
		}
	}
	if runStart >= 0 {
		_, err := dst.WriteAt(chunk[runStart:], baseOffset+int64(runStart))
		return err
	}
	return nil
}

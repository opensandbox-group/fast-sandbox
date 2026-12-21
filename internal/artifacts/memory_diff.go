package artifacts

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// ApplyMemoryDiff overlays a native Firecracker diff on a disposable copy
// of its parent. Reject backing filesystems that may report holes as data.
func ApplyMemoryDiff(basePath, diffPath string) error {
	src, err := os.Open(diffPath)
	if err != nil {
		return err
	}
	defer src.Close()
	if !supportsMemoryDiffFile(src) {
		return fmt.Errorf("memory diff filesystem cannot reliably preserve page holes")
	}
	srcInfo, err := src.Stat()
	if err != nil {
		return err
	}
	dstInfo, err := os.Lstat(basePath)
	if err != nil {
		return fmt.Errorf("inspect parent memfile %s: %w", basePath, err)
	}
	if !dstInfo.Mode().IsRegular() {
		return fmt.Errorf("parent memfile %s is not a regular file", basePath)
	}
	if os.SameFile(srcInfo, dstInfo) {
		return fmt.Errorf("memory diff and base must be distinct files")
	}
	if dstInfo.Size() != srcInfo.Size() {
		return fmt.Errorf("parent memfile size %d does not match diff snapshot size %d", dstInfo.Size(), srcInfo.Size())
	}
	// Open without O_TRUNC so untouched blocks keep their parent layer mapping.
	dst, err := os.OpenFile(basePath, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	length := srcInfo.Size()
	buffer := make([]byte, 1<<20)
	for offset := int64(0); offset < length; {
		data, seekErr := unix.Seek(int(src.Fd()), offset, unix.SEEK_DATA)
		if errors.Is(seekErr, unix.ENXIO) {
			break
		}
		if seekErr != nil {
			_ = dst.Close()
			return fmt.Errorf("seek diff memory data extent: %w", seekErr)
		}
		hole, seekErr := unix.Seek(int(src.Fd()), data, unix.SEEK_HOLE)
		if seekErr != nil {
			_ = dst.Close()
			return fmt.Errorf("seek diff memory hole extent: %w", seekErr)
		}
		if hole > length {
			hole = length
		}
		if data < offset || hole <= data {
			_ = dst.Close()
			return fmt.Errorf("invalid diff memory extent [%d, %d)", data, hole)
		}
		for pos := data; pos < hole; {
			chunk := min(int64(len(buffer)), hole-pos)
			if _, err := src.ReadAt(buffer[:chunk], pos); err != nil {
				_ = dst.Close()
				return err
			}
			if _, err := dst.WriteAt(buffer[:chunk], pos); err != nil {
				_ = dst.Close()
				return err
			}
			pos += chunk
		}
		offset = hole
	}
	return dst.Close()
}

// SupportsMemoryDiffExtents checks the dump filesystem before pausing the
// VM. Filesystems that report holes as data cannot safely carry a Diff.
func SupportsMemoryDiffExtents(directory string) bool {
	page := int64(os.Getpagesize())
	probe, err := os.CreateTemp(directory, ".memory-extents-")
	if err != nil {
		return false
	}
	defer os.Remove(probe.Name())
	defer probe.Close()
	if !supportsMemoryDiffFile(probe) {
		return false
	}
	if err := probe.Truncate(3 * page); err != nil {
		return false
	}
	if _, err := probe.WriteAt(make([]byte, page), page); err != nil {
		return false
	}
	data, dataErr := seekData(probe, 0)
	hole, holeErr := seekHole(probe, page)
	return dataErr == nil && holeErr == nil && data == page && hole == 2*page
}

//go:build linux

package artifacts

import (
	"os"

	"golang.org/x/sys/unix"
)

// lseek(2) SEEK_DATA/SEEK_HOLE constants — Linux: DATA=3, HOLE=4.
// (macOS uses the swapped values; see lseek_darwin.go.)
const (
	seekDataConst = 3
	seekHoleConst = 4
)

// A tmpfs huge folio can expose unwritten pages as data. Its allocation
// policy can change between probing and capture, even on a huge=never mount.
func supportsMemoryDiffFile(f *os.File) bool {
	var fs unix.Statfs_t
	return unix.Fstatfs(int(f.Fd()), &fs) == nil && fs.Type != unix.TMPFS_MAGIC
}

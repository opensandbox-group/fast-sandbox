//go:build linux

package fsimage

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func Fdatasync(f *os.File) error {
	if f == nil {
		return nil
	}
	return unix.Fdatasync(int(f.Fd()))
}

func EvictFile(f *os.File) error {
	if f == nil {
		return nil
	}
	return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
}

// FlushAndEvict optionally flushes dirty extents via fdatasync (for RWO
// attachments) and drops host page cache via POSIX_FADV_DONTNEED so duplicate
// host+guest caching cannot trigger Fastlet memcg OOM kills.
func FlushAndEvict(path string, flush bool) error {
	flags := os.O_RDONLY
	if flush {
		flags = os.O_RDWR
	}
	f, err := os.OpenFile(path, flags, 0) //nolint:gosec // validated claim disk path
	if err != nil {
		return err
	}
	var flushErr error
	if flush {
		flushErr = Fdatasync(f)
	}
	evictErr := EvictFile(f)
	closeErr := f.Close()
	if flushErr != nil {
		return fmt.Errorf("fdatasync %q: %w", path, flushErr)
	}
	if evictErr != nil {
		return fmt.Errorf("fadvise dontneed %q: %w", path, evictErr)
	}
	return closeErr
}

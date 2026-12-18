//go:build !linux

package fsimage

import (
	"fmt"
	"os"
)

func Fdatasync(f *os.File) error {
	if f == nil {
		return nil
	}
	return f.Sync()
}

func EvictFile(_ *os.File) error {
	return nil
}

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
	closeErr := f.Close()
	if flushErr != nil {
		return fmt.Errorf("sync %q: %w", path, flushErr)
	}
	return closeErr
}

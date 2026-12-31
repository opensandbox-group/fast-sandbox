package artifacts

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

const (
	sparsePageBytes          = 4096
	sparseCopyBufferBytes    = 4 << 20
	asyncWritebackChunkBytes = 32 << 20
)

var kickAsyncWriteback = kickAsyncWritebackOS

// AsyncWritebackKicker batches sequential dirty writes on a file and issues
// non-blocking SYNC_FILE_RANGE_WRITE hints every 32 MiB so kernel writeback
// overlaps with copying instead of stalling at close or unmount.
type AsyncWritebackKicker struct {
	fd         int
	start      int64
	end        int64
	dirtyBytes int64
}

func NewAsyncWritebackKicker(fd int) AsyncWritebackKicker {
	return AsyncWritebackKicker{fd: fd, start: -1}
}

func (k *AsyncWritebackKicker) Record(offset, length int64) {
	if length <= 0 {
		return
	}
	if k.start < 0 || offset < k.start {
		k.start = offset
	}
	if end := offset + length; end > k.end {
		k.end = end
	}
	k.dirtyBytes += length
	if k.dirtyBytes >= asyncWritebackChunkBytes {
		k.Flush()
	}
}

func (k *AsyncWritebackKicker) Flush() {
	if k.start >= 0 && k.end > k.start {
		kickAsyncWriteback(k.fd, k.start, k.end-k.start)
	}
	k.start = -1
	k.end = 0
	k.dirtyBytes = 0
}

// CopyFileSparseZeroSkipping copies srcPath to dstPath while leaving both
// SEEK_HOLE regions and allocated all-zero 4 KiB pages unwritten as sparse
// holes, then fsyncs dstPath. Use only for Full memory snapshots without a
// parent memory layer.
func CopyFileSparseZeroSkipping(srcPath, dstPath string, flags int, mode os.FileMode, seek func(int, int64, int) (int64, error)) error {
	return copyFileSparseZeroSkipping(context.Background(), srcPath, dstPath, flags, mode, true, false, seek)
}

// CopyFileSparseZeroSkippingNoSync behaves like CopyFileSparseZeroSkipping
// without calling fsync on dstPath; callers must flush and check writeback
// errors (e.g. via syncfs(2)) before unmounting or sealing.
func CopyFileSparseZeroSkippingNoSync(srcPath, dstPath string, flags int, mode os.FileMode, seek func(int, int64, int) (int64, error)) error {
	return copyFileSparseZeroSkipping(context.Background(), srcPath, dstPath, flags, mode, false, false, seek)
}

// CopyFileSparseZeroSkippingContext copies srcPath to dstPath while preserving
// sparse holes and skipping all-zero 4 KiB pages, respecting ctx cancellation,
// and removing dstPath on any copy or cancellation failure.
func CopyFileSparseZeroSkippingContext(ctx context.Context, srcPath, dstPath string, flags int, mode os.FileMode) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return copyFileSparseZeroSkipping(ctx, srcPath, dstPath, flags, mode, false, true, unix.Seek)
}

func copyFileSparseZeroSkipping(ctx context.Context, srcPath, dstPath string, flags int, mode os.FileMode, syncFile, removeAlwaysOnError bool, seek func(int, int64, int) (int64, error)) (resultErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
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
			if removeAlwaysOnError || flags&os.O_EXCL != 0 {
				_ = os.Remove(dstPath)
			}
		}
	}()
	length := info.Size()
	if err = dst.Truncate(length); err != nil {
		return err
	}
	if err = copyExtentsZeroSkipping(ctx, src, dst, length, seek); err != nil {
		return err
	}
	if syncFile {
		if err = dst.Sync(); err != nil {
			return err
		}
	}
	return dst.Close()
}

func copyExtentsZeroSkipping(ctx context.Context, src, dst *os.File, length int64, seek func(int, int64, int) (int64, error)) error {
	buffer := make([]byte, sparseCopyBufferBytes)
	zeros := make([]byte, sparsePageBytes)
	writeback := NewAsyncWritebackKicker(int(dst.Fd()))
	defer writeback.Flush()
	for offset := int64(0); offset < length; {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, seekErr := seek(int(src.Fd()), offset, unix.SEEK_DATA)
		if errors.Is(seekErr, unix.ENXIO) {
			return nil
		}
		if errors.Is(seekErr, unix.EINVAL) || errors.Is(seekErr, unix.ENOTSUP) || errors.Is(seekErr, errors.ErrUnsupported) {
			return copyRangeNonZero(ctx, src, dst, 0, length, buffer, zeros, &writeback)
		}
		if seekErr != nil {
			return fmt.Errorf("seek data extent: %w", seekErr)
		}
		hole, seekErr := seek(int(src.Fd()), data, unix.SEEK_HOLE)
		if errors.Is(seekErr, unix.EINVAL) || errors.Is(seekErr, unix.ENOTSUP) || errors.Is(seekErr, errors.ErrUnsupported) {
			return copyRangeNonZero(ctx, src, dst, data, length, buffer, zeros, &writeback)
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
		if err := copyRangeNonZero(ctx, src, dst, data, hole, buffer, zeros, &writeback); err != nil {
			return err
		}
		offset = hole
	}
	return nil
}

func copyRangeNonZero(ctx context.Context, src, dst *os.File, startOffset, endOffset int64, buffer, zeros []byte, writeback *AsyncWritebackKicker) error {
	for pos := startOffset; pos < endOffset; {
		if err := ctx.Err(); err != nil {
			return err
		}
		size := int64(len(buffer))
		if endOffset-pos < size {
			size = endOffset - pos
		}
		chunk := buffer[:size]
		if _, err := src.ReadAt(chunk, pos); err != nil {
			return err
		}
		if err := writeNonZeroRuns(chunk, pos, zeros, dst, writeback); err != nil {
			return err
		}
		pos += size
	}
	return nil
}

func writeNonZeroRuns(chunk []byte, baseOffset int64, zeros []byte, dst *os.File, writeback *AsyncWritebackKicker) error {
	pageSize := len(zeros)
	runStart := -1
	for start := 0; start < len(chunk); start += pageSize {
		end := start + pageSize
		if end > len(chunk) {
			end = len(chunk)
		}
		if bytes.Equal(chunk[start:end], zeros[:end-start]) {
			if runStart >= 0 {
				off := baseOffset + int64(runStart)
				n := start - runStart
				if _, err := dst.WriteAt(chunk[runStart:start], off); err != nil {
					return err
				}
				writeback.Record(off, int64(n))
				runStart = -1
			}
			continue
		}
		if runStart < 0 {
			runStart = start
		}
	}
	if runStart >= 0 {
		off := baseOffset + int64(runStart)
		n := len(chunk) - runStart
		if _, err := dst.WriteAt(chunk[runStart:], off); err != nil {
			return err
		}
		writeback.Record(off, int64(n))
	}
	return nil
}

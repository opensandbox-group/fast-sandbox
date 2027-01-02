package fsimage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

type CloneMethod string

const (
	CloneMethodFICLONE       CloneMethod = "ficlone"
	CloneMethodCopyFileRange CloneMethod = "copy_file_range"
	CloneMethodSeekData      CloneMethod = "seek_data"
)

// CloneOptions configures which fast-clone primitives CloneFile attempts before
// falling back to CopySparseExtents.
type CloneOptions struct {
	PreferFICLONE        bool
	DisableFICLONE       bool
	DisableCopyFileRange bool
}

const (
	sparseChunkBytes = 1 << 20
	zeroPageBytes    = 4096
)

// CloneFile clones src into dst using the fastest supported mechanism
// (FICLONE -> copy_file_range -> SEEK_DATA sparse extent copy) and ensures dst
// has logical size equal to sizeBytes.
func CloneFile(src, dst *os.File, sizeBytes int64, opts CloneOptions) (CloneMethod, error) {
	if src == nil || dst == nil {
		return "", fmt.Errorf("clone source and destination files must not be nil")
	}
	srcInfo, err := src.Stat()
	if err != nil {
		return "", fmt.Errorf("stat clone source: %w", err)
	}
	srcSize := srcInfo.Size()
	if sizeBytes <= 0 {
		sizeBytes = srcSize
	}

	if opts.PreferFICLONE && !opts.DisableFICLONE {
		if err := tryFICLONE(src, dst); err == nil {
			if sizeBytes != srcSize {
				if err := dst.Truncate(sizeBytes); err != nil {
					return "", fmt.Errorf("truncate cloned file to %d: %w", sizeBytes, err)
				}
			}
			return CloneMethodFICLONE, nil
		} else if !isCloneFallbackError(err) {
			return "", fmt.Errorf("ficlone: %w", err)
		}
	}

	if !opts.DisableCopyFileRange {
		if err := tryCopyFileRange(src, dst, srcSize); err == nil {
			if sizeBytes != srcSize {
				if err := dst.Truncate(sizeBytes); err != nil {
					return "", fmt.Errorf("truncate copy_file_range output to %d: %w", sizeBytes, err)
				}
			}
			return CloneMethodCopyFileRange, nil
		} else if !isCloneFallbackError(err) {
			return "", fmt.Errorf("copy_file_range: %w", err)
		}
		// Reset destination in case copy_file_range failed partway before falling back.
		if err := dst.Truncate(0); err != nil {
			return "", fmt.Errorf("reset clone destination before sparse fallback: %w", err)
		}
	}

	if err := CopySparseExtents(src, dst, sizeBytes); err != nil {
		return "", err
	}
	return CloneMethodSeekData, nil
}

// CopySparseExtents copies only allocated data extents from src to dst via
// SEEK_DATA / SEEK_HOLE and preserves logical holes with ftruncate.
func CopySparseExtents(src, dst *os.File, sizeBytes int64) error {
	srcInfo, err := src.Stat()
	if err != nil {
		return fmt.Errorf("stat sparse source: %w", err)
	}
	srcSize := srcInfo.Size()
	if sizeBytes <= 0 {
		sizeBytes = srcSize
	}
	copyLen := min(srcSize, sizeBytes)
	if err := dst.Truncate(sizeBytes); err != nil {
		return fmt.Errorf("truncate sparse destination to %d: %w", sizeBytes, err)
	}

	buf := make([]byte, sparseChunkBytes)
	srcFD := int(src.Fd())
	for offset := int64(0); offset < copyLen; {
		dataStart, seekErr := unix.Seek(srcFD, offset, unix.SEEK_DATA)
		if seekErr != nil {
			if errors.Is(seekErr, unix.ENXIO) {
				// Remaining tail is all holes.
				return nil
			}
			if errors.Is(seekErr, unix.EINVAL) || errors.Is(seekErr, unix.EOPNOTSUPP) || errors.Is(seekErr, unix.ENOSYS) {
				return copyZeroSkipping(src, dst, offset, copyLen, buf)
			}
			return fmt.Errorf("seek SEEK_DATA at %d: %w", offset, seekErr)
		}
		if dataStart >= copyLen {
			return nil
		}
		holeStart, holeErr := unix.Seek(srcFD, dataStart, unix.SEEK_HOLE)
		if holeErr != nil {
			if errors.Is(holeErr, unix.ENXIO) {
				holeStart = copyLen
			} else if errors.Is(holeErr, unix.EINVAL) || errors.Is(holeErr, unix.EOPNOTSUPP) || errors.Is(holeErr, unix.ENOSYS) {
				return copyZeroSkipping(src, dst, dataStart, copyLen, buf)
			} else {
				return fmt.Errorf("seek SEEK_HOLE at %d: %w", dataStart, holeErr)
			}
		}
		if holeStart > copyLen {
			holeStart = copyLen
		}
		if err := copyRangeZeroSkipping(src, dst, dataStart, holeStart, buf); err != nil {
			return err
		}
		offset = holeStart
	}
	return nil
}

func copyZeroSkipping(src, dst *os.File, start, end int64, buf []byte) error {
	return copyRangeZeroSkipping(src, dst, start, end, buf)
}

func copyRangeZeroSkipping(src, dst *os.File, start, end int64, buf []byte) error {
	var zeroPage [zeroPageBytes]byte
	for pos := start; pos < end; {
		chunk := min(int64(len(buf)), end-pos)
		n, err := src.ReadAt(buf[:chunk], pos)
		if n > 0 {
			data := buf[:n]
			for rel := 0; rel < len(data); {
				step := min(zeroPageBytes, len(data)-rel)
				block := data[rel : rel+step]
				if step != zeroPageBytes || !bytes.Equal(block, zeroPage[:]) {
					if _, werr := dst.WriteAt(block, pos+int64(rel)); werr != nil {
						return fmt.Errorf("write sparse extent at %d: %w", pos+int64(rel), werr)
					}
				}
				rel += step
			}
			pos += int64(n)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("read sparse extent at %d: %w", pos, err)
		}
	}
	return nil
}

func isCloneFallbackError(err error) bool {
	return errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.EXDEV) ||
		errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.EINVAL) ||
		errors.Is(err, unix.ENOTTY) ||
		errors.Is(err, unix.EPERM) ||
		errors.Is(err, errors.ErrUnsupported)
}

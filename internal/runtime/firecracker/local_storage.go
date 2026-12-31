package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
)

const (
	writableDiskFileMode os.FileMode = 0o640
	writableDiskDirMode  os.FileMode = 0o750
)

// LocalFileStorage manages per-instance writable rootfs disks backed by
// host-local file clones (CoW reflink first, falling back to a cancellable
// sparse zero-skipping copy).
type LocalFileStorage struct {
	clone        func(source, target string) error
	fallbackCopy func(ctx context.Context, source, target string) error
}

// NewLocalFileStorage returns a LocalFileStorage backed by the platform
// reflink implementation with a cancellable full-copy fallback.
func NewLocalFileStorage() *LocalFileStorage {
	return &LocalFileStorage{
		clone: reflinkOnly,
	}
}

func (s *LocalFileStorage) cloneFunc() func(source, target string) error {
	if s != nil && s.clone != nil {
		return s.clone
	}
	return reflinkOnly
}

func (s *LocalFileStorage) copyFunc() func(ctx context.Context, source, target string) error {
	if s != nil && s.fallbackCopy != nil {
		return s.fallbackCopy
	}
	return func(ctx context.Context, source, target string) error {
		return copyFileContext(ctx, source, target, writableDiskFileMode)
	}
}

// Prepare materializes a per-instance writable rootfs copy at targetPath from
// sourcePath. It stages into a same-directory temporary file and commits via
// atomic rename so failed or canceled copies never leave a half-written disk.
func (s *LocalFileStorage) Prepare(ctx context.Context, targetPath, sourcePath string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(sourcePath) == "" || strings.TrimSpace(targetPath) == "" {
		return "", fmt.Errorf("%w: source and target rootfs paths are required", ErrInvalidConfig)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	srcInfo, err := os.Stat(sourcePath)
	if err != nil {
		return "", fmt.Errorf("stat source rootfs %q: %w", sourcePath, err)
	}
	if !srcInfo.Mode().IsRegular() {
		return "", fmt.Errorf("%w: source rootfs %q is not a regular file", ErrInvalidConfig, sourcePath)
	}
	if dstInfo, err := os.Stat(targetPath); err == nil && dstInfo.IsDir() {
		return "", fmt.Errorf("%w: target rootfs %q is a directory", ErrInvalidConfig, targetPath)
	}

	parentDir := filepath.Dir(targetPath)
	if err := os.MkdirAll(parentDir, writableDiskDirMode); err != nil {
		return "", fmt.Errorf("create target rootfs directory %q: %w", parentDir, err)
	}
	tmpFile, err := os.CreateTemp(parentDir, "."+filepath.Base(targetPath)+".tmp-*")
	if err != nil {
		return "", fmt.Errorf("create temporary rootfs file in %q: %w", parentDir, err)
	}
	tmpPath := tmpFile.Name()
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()

	if reflinkErr := s.cloneFunc()(sourcePath, tmpPath); reflinkErr != nil {
		// A failed reflink probe or ioctl may leave a partial temp file behind.
		_ = os.Remove(tmpPath)
		klog.FromContext(ctx).V(2).Info("reflink copy unavailable, falling back to full copy",
			"source", sourcePath, "target", targetPath, "reflinkErr", reflinkErr)
		if err := s.copyFunc()(ctx, sourcePath, tmpPath); err != nil {
			return "", err
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// Preserve group-readable 0o640 permissions regardless of platform reflink or CreateTemp defaults.
	if err := os.Chmod(tmpPath, writableDiskFileMode); err != nil { //nolint:gosec // intentional 0o640 permission matching existing instance rootfs images
		return "", err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return "", fmt.Errorf("commit writable rootfs %q: %w", targetPath, err)
	}
	committed = true
	return targetPath, nil
}

// Recover verifies that an existing writable rootfs file is present, regular,
// non-empty, and readable during restart recovery.
func (s *LocalFileStorage) Recover(ctx context.Context, targetPath string) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	if strings.TrimSpace(targetPath) == "" {
		return "", fmt.Errorf("%w: writable disk path is required", ErrInvalidConfig)
	}
	info, err := os.Stat(targetPath)
	if err != nil {
		return "", fmt.Errorf("recover writable disk %q: %w", targetPath, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%w: writable disk %q is not a regular file", ErrInvalidConfig, targetPath)
	}
	if info.Size() == 0 {
		return "", fmt.Errorf("%w: writable disk %q is empty", ErrInvalidConfig, targetPath)
	}
	file, err := os.Open(targetPath)
	if err != nil {
		return "", fmt.Errorf("open writable disk %q: %w", targetPath, err)
	}
	_ = file.Close()
	return targetPath, nil
}

// Release idempotently removes a separately managed writable disk file.
// Missing files succeed; empty paths and directories are rejected to prevent
// accidental removal of parent state directories.
func (s *LocalFileStorage) Release(ctx context.Context, targetPath string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if strings.TrimSpace(targetPath) == "" {
		return fmt.Errorf("%w: writable disk path is required", ErrInvalidConfig)
	}
	cleaned := filepath.Clean(targetPath)
	if cleaned == "." || cleaned == string(filepath.Separator) {
		return fmt.Errorf("%w: refusing to remove path %q", ErrInvalidConfig, targetPath)
	}
	info, err := os.Lstat(targetPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat writable disk %q: %w", targetPath, err)
	}
	if info.IsDir() {
		return fmt.Errorf("%w: refusing to remove directory %q as writable disk", ErrInvalidConfig, targetPath)
	}
	if err := os.Remove(targetPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove writable disk %q: %w", targetPath, err)
	}
	return nil
}

// copyFileContext copies source to target while preserving sparse holes and
// skipping all-zero 4 KiB pages, honoring ctx cancellation, and removing
// partially written output on any copy, cancellation, or close error.
func copyFileContext(ctx context.Context, source, target string, mode os.FileMode) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return artifacts.CopyFileSparseZeroSkippingContext(ctx, source, target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
}

package firecracker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"

	"fast-sandbox/internal/runtime/directvm"
)

const (
	preFlushBlockChunkBytes int64 = 16 << 20
	preFlushFileChunkBytes  int64 = 32 << 20
)

// captureRootfsUpper connects the transaction to the actual block-device flush and existing upper capture function.
// The lease must resolve and verify the device and path, rather than accepting them directly from requests, and remain valid until return.
// Staging must be private to this operation. Only a nil return permits subsequent packing and publication.
func captureRootfsUpper(ctx context.Context, tx rootfsCapture, device *os.File, ociRoot, sandboxID, staging string, policy upperCopyPolicy) error {
	tx.Flush = func() error { return flushCapturedBlock(device) }
	if tx.Disk.VM.Identity.SandboxUID != sandboxID {
		return errCaptureIdentityMismatch
	}
	cutter := ociDiskCutter{root: ociRoot, disk: tx.Disk, policy: policy}
	tx.Cut = func(ctx context.Context) error {
		_, err := cutter.CutRootFS(ctx, tx.Disk, staging)
		return err
	}
	return tx.run(ctx)
}

func preFlushRootfsSource(ctx context.Context, device *os.File, native bool, ociRoot, sandboxID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, finishPreFlush := startStage(ctx, "snapshot.pre_flush")
	var err error
	if native {
		if _, _, err = captureNativeIdentity(device); err == nil {
			err = preFlushRegularFile(ctx, device)
		}
	} else {
		err = preFlushOCIBlockAndUpper(ctx, device, ociRoot, sandboxID)
	}
	if err == nil {
		err = ctx.Err()
	}
	finishPreFlush(err)
	if err != nil {
		return fmt.Errorf("pre-flush rootfs source: %w", err)
	}
	return nil
}

// preFlushOCIBlockAndUpper drains dirty pages in two online stages while the
// source VM stays running:
//  1. Chunked sync_file_range on the /dev/ublkb* block device (16 MiB per step)
//     pushes host block-device page-cache dirties through overlaybd-ublkd into
//     the backing XFS upper files without submitting a monolithic 4+ GiB
//     UBLK_IO_OP_FLUSH barrier that would starve Firecracker's single Sync VMM
//     event loop (shared by virtio-blk and virtio-net).
//  2. Chunked sync_file_range on the backing host XFS upper files
//     (writable_data, writable_index) flushes those pages down to storage
//     before VM.Pause, leaving the authoritative unix.Fsync(device) inside
//     VM.Pause to commit only the small post-pre-flush delta and metadata.
func preFlushOCIBlockAndUpper(ctx context.Context, device *os.File, ociRoot, sandboxID string) error {
	if err := preFlushBlockDevice(ctx, device); err != nil {
		return err
	}
	return preFlushOCIUpper(ctx, ociRoot, sandboxID)
}

func preFlushBlockDevice(ctx context.Context, device *os.File) error {
	if device == nil {
		return fmt.Errorf("capture pre-flush requires an open block device")
	}
	var stat unix.Stat_t
	if err := unix.Fstat(int(device.Fd()), &stat); err != nil {
		return fmt.Errorf("stat capture device for pre-flush: %w", err)
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFBLK {
		return fmt.Errorf("capture pre-flush requires a block device")
	}
	size, err := device.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("size capture device for pre-flush: %w", err)
	}
	defer func() { _, _ = device.Seek(0, io.SeekStart) }()
	if size <= 0 {
		return nil
	}
	return syncFileRangeWindowed(ctx, int(device.Fd()), size, preFlushBlockChunkBytes, false)
}

func preFlushOCIUpper(ctx context.Context, ociRoot, sandboxID string) error {
	upper, err := ociSandboxLayout(ociRoot, sandboxID).WritableUpper()
	if err != nil {
		return fmt.Errorf("resolve oci upper for pre-flush: %w", err)
	}
	for _, path := range []string{upper.Data, upper.Index} {
		if err := preFlushFilePath(ctx, path); err != nil {
			return fmt.Errorf("pre-flush %s: %w", filepath.Base(path), err)
		}
	}
	return nil
}

func preFlushFilePath(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	return preFlushRegularFile(ctx, file)
}

func preFlushRegularFile(ctx context.Context, file *os.File) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("pre-flush requires a regular file")
	}
	size := info.Size()
	if size <= 0 {
		return nil
	}
	if err := syncFileRangeWindowed(ctx, int(file.Fd()), size, preFlushFileChunkBytes, true); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Commit XFS extent/log metadata for the flushed upper inside
	// snapshot.pre_flush so the subsequent journal persistence fsync on the
	// same filesystem does not stall before Guest.FreezeAndWait.
	return unix.Fdatasync(int(file.Fd()))
}

// syncFileRangeWindowed drains [0, size) in bounded chunks via sync_file_range.
// When pipeline is false (block device), each chunk completes before starting
// the next so in-flight ublk writeback stays bounded to one chunk; when true
// (backing XFS file), one chunk is queued ahead to keep NVMe busy.
func syncFileRangeWindowed(ctx context.Context, fd int, size, chunkBytes int64, pipeline bool) error {
	return syncFileRangeWindowedWith(ctx, fd, size, chunkBytes, pipeline, unix.SyncFileRange)
}

func isSyncFileRangeUnsupported(err error) bool {
	return errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP)
}

func syncFileRangeWindowedWith(ctx context.Context, fd int, size, chunkBytes int64, pipeline bool, syncRange func(int, int64, int64, int) error) error {
	const waitFlags = unix.SYNC_FILE_RANGE_WAIT_BEFORE | unix.SYNC_FILE_RANGE_WRITE | unix.SYNC_FILE_RANGE_WAIT_AFTER
	var prevOffset, prevLen int64
	for offset := int64(0); offset < size; offset += chunkBytes {
		if err := ctx.Err(); err != nil {
			return err
		}
		length := min(chunkBytes, size-offset)
		if !pipeline {
			if err := syncRange(fd, offset, length, waitFlags); err != nil {
				if isSyncFileRangeUnsupported(err) {
					return nil
				}
				return err
			}
			continue
		}
		if err := syncRange(fd, offset, length, unix.SYNC_FILE_RANGE_WRITE); err != nil {
			if isSyncFileRangeUnsupported(err) {
				return nil
			}
			return err
		}
		if prevLen > 0 {
			if err := syncRange(fd, prevOffset, prevLen, waitFlags); err != nil {
				return err
			}
		}
		prevOffset, prevLen = offset, length
	}
	if !pipeline || prevLen == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return syncRange(fd, prevOffset, prevLen, waitFlags)
}

// flushCapturedBlock flushes an open block device; it does not drain the VMM.
// Callers must first freeze the Guest, pause vCPUs, and verify that neither the VMM nor the backend can submit writes beyond this boundary.
// Sync and Async both rely on a verified Guest filesystem completion boundary; this function neither submits nor consumes VMM queue entries.
// The descriptor must identify the source VM lease's device and remain open throughout capture.
//
// This call intentionally has no context wrapper: canceling a goroutine cannot cancel fsync.
// Callers must hold the lifecycle fence until the call returns, even if capture has timed out.
// Backend sync errors must propagate; unpatched OverlayBD versions that swallow these errors do not qualify.
func flushCapturedBlock(device *os.File) error {
	if device == nil {
		return fmt.Errorf("capture flush requires an open block device")
	}
	var stat unix.Stat_t
	if err := unix.Fstat(int(device.Fd()), &stat); err != nil {
		return fmt.Errorf("stat capture device: %w", err)
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFBLK {
		return fmt.Errorf("capture flush requires a block device")
	}
	if err := unix.Fsync(int(device.Fd())); err != nil {
		return fmt.Errorf("flush capture block device: %w", err)
	}
	return nil
}

// captureNativeIdentity requires the independently qualified XFS file backend.
func captureNativeIdentity(file *os.File) (uint64, uint64, error) {
	var stat unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &stat); err != nil {
		return 0, 0, err
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFREG {
		return 0, 0, fmt.Errorf("native capture requires a regular disk image")
	}
	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(file.Fd()), &fs); err != nil {
		return 0, 0, err
	}
	if fs.Type != unix.XFS_SUPER_MAGIC {
		return 0, 0, fmt.Errorf("native capture currently requires qualified XFS reflink storage")
	}
	return uint64(stat.Dev), stat.Ino, nil
}

// Clone the held inode, never a reopened pathname. There is no full-copy fallback
// inside the protected window; the source lease remains held until ioctl returns.
func cutNativeRootfs(source *os.File, staging string) (resultErr error) {
	if _, _, err := captureNativeIdentity(source); err != nil {
		return err
	}
	target := filepath.Join(staging, publishedRootfsName)
	out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, out.Close()) }()
	if err := unix.IoctlFileClone(int(out.Fd()), int(source.Fd())); err != nil {
		return fmt.Errorf("native reflink cut: %w", err)
	}
	if err := out.Sync(); err != nil {
		return err
	}
	return syncCaptureDirectory(staging)
}

func captureNativeRootfs(ctx context.Context, tx rootfsCapture, source *os.File, staging string) error {
	tx.Flush = func() error {
		if _, _, err := captureNativeIdentity(source); err != nil {
			return err
		}
		return source.Sync()
	}
	cutter := nativeDiskCutter{source: source, disk: tx.Disk}
	tx.Cut = func(ctx context.Context) error {
		_, err := cutter.CutRootFS(ctx, tx.Disk, staging)
		return err
	}
	return tx.run(ctx)
}

// The capture lease already verified the instance, the device, and its
// ownership. The cutters stay bound to that verified input until release.
type ociDiskCutter struct {
	root   string
	disk   directvm.DiskRef
	policy upperCopyPolicy
}

func (c ociDiskCutter) CutRootFS(ctx context.Context, disk directvm.DiskRef, staging string) (directvm.ArtifactRef, error) {
	if disk != c.disk {
		return directvm.ArtifactRef{}, errCaptureIdentityMismatch
	}
	err := captureOCIUpper(ctx, c.root, disk.VM.Identity.SandboxUID, staging, c.policy)
	return directvm.ArtifactRef{Reference: staging}, err
}

type nativeDiskCutter struct {
	source *os.File
	disk   directvm.DiskRef
}

func (c nativeDiskCutter) CutRootFS(_ context.Context, disk directvm.DiskRef, staging string) (directvm.ArtifactRef, error) {
	if disk != c.disk {
		return directvm.ArtifactRef{}, errCaptureIdentityMismatch
	}
	return directvm.ArtifactRef{Reference: staging}, cutNativeRootfs(c.source, staging)
}

var _ directvm.RootfsCutter = ociDiskCutter{}
var _ directvm.RootfsCutter = nativeDiskCutter{}

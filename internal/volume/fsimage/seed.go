package fsimage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// DefaultSeedSizes lists the standard pre-formatted ext4 seed tiers from OSEP-0037.
var DefaultSeedSizes = []int64{
	1 * gib,
	10 * gib,
	20 * gib,
	50 * gib,
}

// FormatExt4Func formats an already-truncated regular file at path as an ext4
// filesystem with metadata_csum and metadata_csum_seed enabled.
type FormatExt4Func func(ctx context.Context, path string, sizeBytes int64) error

// ResizeExt4Func resizes a freshly cloned, never-mounted ext4 image at path
// to match its new truncated sizeBytes.
type ResizeExt4Func func(ctx context.Context, path string, sizeBytes int64) error

// ProvisionOptions configures seed cloning, on-demand formatting, and offline
// resizing of newly created .tmp disk images.
type ProvisionOptions struct {
	Clone         CloneOptions
	MkfsPath      string
	Resize2fsPath string
	FormatExt4    FormatExt4Func
	ResizeExt4    ResizeExt4Func
	// CheckMountReady, when non-nil, is invoked before EnsureSeeds writes to
	// <root>/.seeds/ so unmounted paths cannot silently write onto host /.
	CheckMountReady func() error
}

func (o ProvisionOptions) formatExt4(ctx context.Context, path string, sizeBytes int64) error {
	if o.FormatExt4 != nil {
		return o.FormatExt4(ctx, path, sizeBytes)
	}
	bin := o.MkfsPath
	if bin == "" {
		bin = "mkfs.ext4"
	}
	cmd := exec.CommandContext(ctx, bin, //nolint:gosec // configured system mkfs.ext4 binary
		"-F",
		"-m", "0",
		"-O", "metadata_csum,metadata_csum_seed",
		"-E", "lazy_itable_init=1,lazy_journal_init=1",
		path,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s %q (%d bytes): %w: %s", bin, path, sizeBytes, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (o ProvisionOptions) resizeExt4(ctx context.Context, path string, sizeBytes int64) error {
	if o.ResizeExt4 != nil {
		return o.ResizeExt4(ctx, path, sizeBytes)
	}
	bin := o.Resize2fsPath
	if bin == "" {
		bin = "resize2fs"
	}
	// Offline resize2fs runs strictly on freshly cloned, never-mounted .tmp
	// seed copies during first creation.
	cmd := exec.CommandContext(ctx, bin, "-f", path) //nolint:gosec // configured system resize2fs binary
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s %q (%d bytes): %w: %s", bin, path, sizeBytes, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// EnsureSeeds creates any missing read-only pre-formatted ext4 seed files under
// <root>/.seeds/ serialized by <root>/.seeds/.init.lock.
func EnsureSeeds(ctx context.Context, layout Layout, locker Locker, sizes []int64, opts ProvisionOptions) error {
	if locker == nil {
		return fmt.Errorf("seed initialization requires a non-nil locker")
	}
	if opts.CheckMountReady != nil {
		if err := opts.CheckMountReady(); err != nil {
			return err
		}
	}
	if len(sizes) == 0 {
		sizes = DefaultSeedSizes
	}
	if err := os.MkdirAll(layout.SeedsDir(), dirPerm); err != nil {
		return fmt.Errorf("create seeds directory: %w", err)
	}
	lockHandle, err := locker.Lock(ctx, layout.SeedInitLockPath(), LockExclusive)
	if err != nil {
		return fmt.Errorf("lock seed init: %w", err)
	}
	defer func() { _ = lockHandle.Unlock() }()

	for _, sizeBytes := range sizes {
		if sizeBytes <= 0 {
			return fmt.Errorf("seed size must be positive, got %d", sizeBytes)
		}
		seedPath := layout.SeedPath(sizeBytes)
		if _, err := os.Stat(seedPath); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("stat seed %q: %w", seedPath, err)
		}
		revalidateAncestors(layout.Root, seedPath, forceSyncPath)
		if _, err := os.Stat(seedPath); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("stat seed %q: %w", seedPath, err)
		}
		if err := createSeedFile(ctx, seedPath, sizeBytes, opts); err != nil {
			return err
		}
	}
	return nil
}

func createSeedFile(ctx context.Context, seedPath string, sizeBytes int64, opts ProvisionOptions) (retErr error) {
	dir := filepath.Dir(seedPath)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(seedPath)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp seed: %w", err)
	}
	tmpPath := tmp.Name()
	defer func() {
		if retErr != nil {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Truncate(sizeBytes); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("truncate temp seed to %d: %w", sizeBytes, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp seed before format: %w", err)
	}

	if err := opts.formatExt4(ctx, tmpPath, sizeBytes); err != nil {
		return err
	}
	// Flush with O_RDWR before chmod 0444 so NFS/FUSE backends accept fdatasync
	// on a writable file descriptor.
	f, err := openNoFollow(tmpPath, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open temp seed for sync: %w", err)
	}
	syncErr := Fdatasync(f)
	closeErr := f.Close()
	if syncErr != nil {
		return fmt.Errorf("fdatasync temp seed: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close temp seed: %w", closeErr)
	}
	if err := os.Chmod(tmpPath, seedPerm); err != nil { //nolint:gosec // read-only 0444 shared seed per OSEP-0037
		return fmt.Errorf("chmod seed %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, seedPath); err != nil {
		return fmt.Errorf("rename seed %q: %w", seedPath, err)
	}
	return syncDir(dir)
}

// ProvisionDisk creates a freshly provisioned ext4 image at dstTmpPath with
// logical size sizeBytes and stamps fsUUID into its primary superblock.
//
// Provisioning prefers an exact seed match, then the largest seed <= sizeBytes
// followed by Truncate + offline resize2fs on the never-mounted .tmp copy, and
// falls back to on-demand mkfs.ext4 when no smaller seed exists.
func ProvisionDisk(ctx context.Context, layout Layout, dstTmpPath string, sizeBytes int64, fsUUID string, opts ProvisionOptions) (method CloneMethod, retErr error) {
	if sizeBytes <= 0 {
		return "", fmt.Errorf("disk size must be positive, got %d", sizeBytes)
	}
	if err := os.MkdirAll(filepath.Dir(dstTmpPath), dirPerm); err != nil {
		return "", fmt.Errorf("create disk staging dir: %w", err)
	}
	defer func() {
		if retErr != nil {
			_ = os.Remove(dstTmpPath)
		}
	}()

	seedPath, seedSize, found := findBestSeed(layout, sizeBytes)
	if found {
		if seedSize == sizeBytes {
			return cloneSeedAndStampToTemp(seedPath, dstTmpPath, sizeBytes, fsUUID, opts.Clone)
		}
		clonedMethod, err := cloneSeedToTemp(seedPath, dstTmpPath, sizeBytes, opts.Clone)
		if err != nil {
			return "", err
		}
		method = clonedMethod
		if err := opts.resizeExt4(ctx, dstTmpPath, sizeBytes); err != nil {
			return "", err
		}
	} else {
		f, err := openNoFollow(dstTmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, filePerm)
		if err != nil {
			return "", fmt.Errorf("create disk temp file: %w", err)
		}
		truncErr := f.Truncate(sizeBytes)
		closeErr := f.Close()
		if truncErr != nil {
			return "", fmt.Errorf("truncate disk temp file to %d: %w", sizeBytes, truncErr)
		}
		if closeErr != nil {
			return "", fmt.Errorf("close disk temp file before format: %w", closeErr)
		}
		if err := opts.formatExt4(ctx, dstTmpPath, sizeBytes); err != nil {
			return "", err
		}
	}

	if err := StampUUIDFile(dstTmpPath, fsUUID); err != nil {
		return "", err
	}
	return method, nil
}

func cloneSeedAndStampToTemp(seedPath, dstTmpPath string, sizeBytes int64, fsUUID string, cloneOpts CloneOptions) (CloneMethod, error) {
	src, err := os.Open(seedPath) //nolint:gosec // validated seed path
	if err != nil {
		return "", fmt.Errorf("open seed %q: %w", seedPath, err)
	}
	defer src.Close()

	dst, err := openNoFollow(dstTmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, filePerm)
	if err != nil {
		return "", fmt.Errorf("create disk temp file %q: %w", dstTmpPath, err)
	}
	method, cloneErr := CloneFile(src, dst, sizeBytes, cloneOpts)
	var stampErr error
	if cloneErr == nil {
		stampErr = StampUUIDFromReader(src, dst, fsUUID)
	}
	closeErr := dst.Close()
	if cloneErr != nil {
		return "", cloneErr
	}
	if stampErr != nil {
		return "", stampErr
	}
	if closeErr != nil {
		return "", fmt.Errorf("close cloned disk temp file: %w", closeErr)
	}
	return method, nil
}

func cloneSeedToTemp(seedPath, dstTmpPath string, sizeBytes int64, cloneOpts CloneOptions) (CloneMethod, error) {
	src, err := os.Open(seedPath) //nolint:gosec // validated seed path
	if err != nil {
		return "", fmt.Errorf("open seed %q: %w", seedPath, err)
	}
	defer src.Close()

	dst, err := openNoFollow(dstTmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, filePerm)
	if err != nil {
		return "", fmt.Errorf("create disk temp file %q: %w", dstTmpPath, err)
	}
	method, cloneErr := CloneFile(src, dst, sizeBytes, cloneOpts)
	closeErr := dst.Close()
	if cloneErr != nil {
		return "", cloneErr
	}
	if closeErr != nil {
		return "", fmt.Errorf("close cloned disk temp file: %w", closeErr)
	}
	return method, nil
}

func findBestSeed(layout Layout, targetSize int64) (bestPath string, bestSize int64, ok bool) {
	exact := layout.SeedPath(targetSize)
	if info, err := os.Stat(exact); err == nil && info.Mode().IsRegular() {
		return exact, targetSize, true
	} else if errors.Is(err, os.ErrNotExist) {
		revalidateAncestors(layout.Root, exact, forceSyncPath)
		if info, err := os.Stat(exact); err == nil && info.Mode().IsRegular() {
			return exact, targetSize, true
		}
	}
	entries, err := os.ReadDir(layout.SeedsDir())
	if err != nil {
		return "", 0, false
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil || !info.Mode().IsRegular() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, "ext4-") || !strings.HasSuffix(name, ".seed") {
			continue
		}
		tier := strings.TrimSuffix(strings.TrimPrefix(name, "ext4-"), ".seed")
		size, err := ParseTier(tier)
		if err != nil || size > targetSize {
			continue
		}
		if !ok || size > bestSize {
			bestSize = size
			bestPath = filepath.Join(layout.SeedsDir(), name)
			ok = true
		}
	}
	return bestPath, bestSize, ok
}

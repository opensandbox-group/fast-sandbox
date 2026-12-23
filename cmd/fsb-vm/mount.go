package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// errSnapfilesNeedsRecovery marks a sealed snapfiles layer whose ext4 journal
// was never checkpointed because the layer was not cleanly unmounted when it
// was packed (#544). The last metadata updates exist only in that journal, so
// mounting with noload would silently expose stale vmstate/memfile contents;
// the layer must be re-created instead.
var errSnapfilesNeedsRecovery = errors.New("snapfiles layer has an unrecovered ext4 journal (it was not cleanly unmounted when packed); re-create the checkpoint or rebuild the template")

// mountReadOnly mounts the snapfiles ext4 device read-only at mountPoint
// (ADR-006). The snapfiles image is never written, so ro protects the shared
// read-only layer.
func mountReadOnly(device, mountPoint string) error {
	err := mountExt4(device, mountPoint, "ro")
	if err != nil && ext4NeedsRecovery(device) {
		return fmt.Errorf("%w: %w", errSnapfilesNeedsRecovery, err)
	}
	return err
}

// ext4NeedsRecovery reports whether device carries an ext4 journal that still
// needs replay. mount(8) only reports "cannot mount read-only"; the cause is in
// the superblock feature flags. Any probe failure keeps the original error.
func ext4NeedsRecovery(device string) bool {
	output, err := exec.Command("dumpe2fs", "-h", device).Output()
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(output), "\n") {
		if key, value, found := strings.Cut(line, ":"); found && strings.TrimSpace(key) == "Filesystem features" {
			return slices.Contains(strings.Fields(value), "needs_recovery")
		}
	}
	return false
}

// mountReadWrite mounts an ext4 device writable (build flow: init-script
// injection into the rootfs device).
func mountReadWrite(device, mountPoint string) error {
	return mountExt4(device, mountPoint, "rw")
}

// mountSnapfilesReadWrite mounts an ephemeral snapfiles upper for packing.
// Disabling atime and journal barriers avoids write amplification on throwaway
// uppers that are discarded on failure and mounted read-only after sealing.
func mountSnapfilesReadWrite(device, mountPoint string) error {
	return mountExt4(device, mountPoint, "rw,noatime,barrier=0")
}

// mountExt4 mounts device at mountPoint with the given ext4 mount mode. The
// filesystems come from untrusted images, so device nodes and setuid bits on
// them are never honoured on the host.
func mountExt4(device, mountPoint, mode string) error {
	if err := os.MkdirAll(mountPoint, 0o750); err != nil {
		return fmt.Errorf("create mount point %s: %w", mountPoint, err)
	}
	command := exec.Command("mount", "-t", "ext4", "-o", mode+",nodev,nosuid", device, mountPoint)
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("mount %s at %s: %w: %s", device, mountPoint, err, output)
	}
	return nil
}

// mkfsExt4 formats a blank snapfiles device as ext4. Snapfiles layers hold a
// handful of large files, are sealed immutable, and are mounted read-only
// (ADR-006), so journaling, initial discard, root reservation, and dense inode
// tables are disabled to avoid unnecessary ublk writes.
func mkfsExt4(ctx context.Context, device string) error {
	command := exec.CommandContext(ctx, "mkfs.ext4", "-F", "-q",
		"-O", "^has_journal",
		"-E", "nodiscard",
		"-m", "0",
		"-i", "4194304",
		device)
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("mkfs.ext4 %s: %w: %s", device, err, output)
	}
	return nil
}

func repairExt4(ctx context.Context, device string) error {
	output, err := exec.CommandContext(ctx, "e2fsck", "-fy", device).CombinedOutput()
	if err == nil {
		return nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 {
		return nil
	}
	return fmt.Errorf("e2fsck -fy %s: %w: %s", device, err, output)
}

func resizeExt4(ctx context.Context, device string, targetGiB int) error {
	if targetGiB <= 0 {
		return fmt.Errorf("resize2fs target must be positive, got %d GiB", targetGiB)
	}
	output, err := exec.CommandContext(ctx, "resize2fs", device, fmt.Sprintf("%dG", targetGiB)).CombinedOutput()
	if err != nil {
		return fmt.Errorf("resize2fs %s to %d GiB: %w: %s", device, targetGiB, err, output)
	}
	return nil
}

func verifyExt4(ctx context.Context, device string) error {
	output, err := exec.CommandContext(ctx, "e2fsck", "-fn", device).CombinedOutput()
	if err != nil {
		return fmt.Errorf("e2fsck -fn %s: %w: %s", device, err, output)
	}
	return nil
}

func ext4SizeBytes(ctx context.Context, device string) (int64, error) {
	output, err := exec.CommandContext(ctx, "dumpe2fs", "-h", device).CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("dumpe2fs -h %s: %w: %s", device, err, output)
	}
	return parseExt4Size(string(output))
}

func parseExt4Size(output string) (int64, error) {
	var blockCount, blockSize uint64
	var haveBlockCount, haveBlockSize bool
	for _, line := range strings.Split(output, "\n") {
		key, value, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		switch strings.TrimSpace(key) {
		case "Block count":
			parsed, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("parse ext4 block count: %w", err)
			}
			blockCount, haveBlockCount = parsed, true
		case "Block size":
			parsed, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("parse ext4 block size: %w", err)
			}
			blockSize, haveBlockSize = parsed, true
		}
	}
	if !haveBlockCount || !haveBlockSize || blockCount == 0 || blockSize == 0 {
		return 0, fmt.Errorf("dumpe2fs output lacks positive block count and block size")
	}
	maxInt64 := ^uint64(0) >> 1
	if blockCount > maxInt64/blockSize {
		return 0, fmt.Errorf("ext4 geometry %d blocks × %d bytes overflows int64", blockCount, blockSize)
	}
	return int64(blockCount * blockSize), nil
}

var syncfsFD = unix.Syncfs

// syncFilesystemChecked flushes mountPoint via syncfs(2) and surfaces delayed
// writeback errors (ENOSPC/EIO) so snapfiles capture fails closed before seal.
func syncFilesystemChecked(mountPoint string) error {
	dir, err := os.Open(mountPoint)
	if err != nil {
		return fmt.Errorf("open %s for syncfs: %w", mountPoint, err)
	}
	defer dir.Close()
	if err := syncfsFD(int(dir.Fd())); err != nil {
		return fmt.Errorf("syncfs %s: %w", mountPoint, err)
	}
	return nil
}

// syncFilesystem flushes mountPoint via syncfs(2) to avoid host-wide sync(2) stalls.
func syncFilesystem(mountPoint string) {
	if syncFilesystemChecked(mountPoint) != nil {
		syscall.Sync()
	}
}

var (
	waitDeviceReleased  = waitBlockDeviceReleased
	openDeviceExclusive = func(device string) (int, error) {
		return unix.Open(device, unix.O_RDONLY|unix.O_EXCL|unix.O_CLOEXEC, 0)
	}
	deviceReleaseTimeout = 10 * time.Second
	deviceReleasePoll    = 20 * time.Millisecond
)

// waitBlockDeviceReleased blocks until no superblock in any mount namespace
// still holds device. umount(2) only removes this namespace's mount: a copy
// cloned by a concurrent unshare(CLONE_NEWNS) keeps the superblock alive, and
// its deferred ext4_put_super would write to the ublk device after detach and
// leave the sealed layer dirty. An O_EXCL open of a block device fails with
// EBUSY while any superblock still uses it. A missing node means the device
// is already gone, so there is nothing left to protect.
func waitBlockDeviceReleased(ctx context.Context, device string) error {
	deadline := time.Now().Add(deviceReleaseTimeout)
	for {
		fd, err := openDeviceExclusive(device)
		if err == nil {
			return unix.Close(fd)
		}
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.ENOENT):
			return nil
		case !errors.Is(err, unix.EBUSY):
			return fmt.Errorf("open %s exclusively: %w", device, err)
		case time.Now().After(deadline):
			return fmt.Errorf("block device %s is still in use after unmount (mounted in another mount namespace?): %w", device, err)
		}
		timer := time.NewTimer(deviceReleasePoll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("wait for %s release: %w", device, ctx.Err())
		case <-timer.C:
		}
	}
}

// writableMount is a read-write ext4 mount whose device must stay attached
// until every mount namespace has dropped its superblock.
type writableMount struct {
	device     string
	mountPoint string
	released   bool
}

// mountWritable mounts device and registers a rollback step that also goes
// through the release barrier. Rollback keys on released rather than
// isMounted: once the local umount succeeds the mount point looks free even
// while a cloned namespace still pins the device, and detaching it then would
// reintroduce the deferred ext4_put_super write.
func mountWritable(device, mountPoint string, mount func(string, string) error, undo *rollback) (*writableMount, error) {
	if err := mount(device, mountPoint); err != nil {
		return nil, err
	}
	m := &writableMount{device: device, mountPoint: mountPoint}
	undo.push("mount "+mountPoint, func() error { return m.release(context.Background()) })
	return m, nil
}

// release unmounts and waits until the device is no longer referenced by any
// mount namespace, so the caller may detach or reuse it.
func (m *writableMount) release(ctx context.Context) error {
	if m.released {
		return nil
	}
	if err := unmount(m.mountPoint); err != nil {
		return err
	}
	if err := waitDeviceReleased(ctx, m.device); err != nil {
		return err
	}
	m.released = true
	return nil
}

// unmount detaches the filesystem at mountPoint. A not-mounted path is not an
// error (delete is best-effort and idempotent).
func unmount(mountPoint string) error {
	command := exec.Command("umount", mountPoint)
	output, err := command.CombinedOutput()
	if err == nil {
		return nil
	}
	if !isMounted(mountPoint) {
		return nil
	}
	return fmt.Errorf("umount %s: %w: %s", mountPoint, err, output)
}

// isMounted reports whether mountPoint is a mount point by comparing its
// device number with its parent's.
func isMounted(mountPoint string) bool {
	var self, parent syscall.Stat_t
	if err := syscall.Stat(mountPoint, &self); err != nil {
		return false
	}
	if err := syscall.Stat(mountPoint+"/..", &parent); err != nil {
		return false
	}
	return self.Dev != parent.Dev
}

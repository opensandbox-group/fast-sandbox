package hostmount

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

var (
	syncfs        = unix.Syncfs
	openExclusive = func(device string) (int, error) {
		return unix.Open(device, unix.O_RDONLY|unix.O_EXCL|unix.O_CLOEXEC, 0)
	}
	releaseTimeout = 10 * time.Second
	releasePoll    = 20 * time.Millisecond
)

// Sync flushes the filesystem mounted at mountPoint via syncfs(2) and surfaces
// delayed writeback errors (ENOSPC/EIO), which umount(2) does not report.
func Sync(mountPoint string) error {
	dir, err := os.Open(mountPoint)
	if err != nil {
		return fmt.Errorf("open %s for syncfs: %w", mountPoint, err)
	}
	defer dir.Close()
	if err := syncfs(int(dir.Fd())); err != nil {
		return fmt.Errorf("syncfs %s: %w", mountPoint, err)
	}
	return nil
}

// WaitReleased blocks until no superblock in any mount namespace still holds
// device. umount(2) only removes this namespace's mount: a copy cloned by a
// concurrent unshare(CLONE_NEWNS) keeps the superblock alive, and its deferred
// ext4_put_super would still write to the device after it was detached or
// handed to a guest. An O_EXCL open of a block device fails with EBUSY while
// any superblock still uses it. A missing node means the device is already
// gone, so there is nothing left to protect.
func WaitReleased(ctx context.Context, device string) error {
	deadline := time.Now().Add(releaseTimeout)
	for {
		fd, err := openExclusive(device)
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
		timer := time.NewTimer(releasePoll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("wait for %s release: %w", device, ctx.Err())
		case <-timer.C:
		}
	}
}

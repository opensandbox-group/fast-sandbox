//go:build !linux

package fsimage

import (
	"context"
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

type ofdLocker struct{}

// NewOFDLocker returns an open-file-description-scoped Locker. Non-Linux hosts
// (such as macOS development machines) do not expose F_OFD_SETLK, so BSD flock
// (which is per-open-file-description on Darwin/BSD) is used for local tests.
func NewOFDLocker() Locker {
	return ofdLocker{}
}

func (ofdLocker) Name() string { return "ofd" }

func (l ofdLocker) TryLock(path string, mode LockMode) (LockHandle, error) {
	return tryFlock(path, mode)
}

func (l ofdLocker) TryLockExisting(path string, mode LockMode) (LockHandle, error) {
	return tryFlockExisting(path, mode)
}

func (l ofdLocker) Lock(ctx context.Context, path string, mode LockMode) (LockHandle, error) {
	return pollLock(ctx, l, path, mode)
}

type flockLocker struct{}

func NewFlockLocker() Locker {
	return flockLocker{}
}

func (flockLocker) Name() string { return "flock" }

func (l flockLocker) TryLock(path string, mode LockMode) (LockHandle, error) {
	return tryFlock(path, mode)
}

func (l flockLocker) TryLockExisting(path string, mode LockMode) (LockHandle, error) {
	return tryFlockExisting(path, mode)
}

func (l flockLocker) Lock(ctx context.Context, path string, mode LockMode) (LockHandle, error) {
	return pollLock(ctx, l, path, mode)
}

func tryFlock(path string, mode LockMode) (LockHandle, error) {
	f, err := openLockFile(path)
	if err != nil {
		return nil, err
	}
	return lockFlockFile(f, path, mode)
}

func tryFlockExisting(path string, mode LockMode) (LockHandle, error) {
	f, err := openExistingLockFile(path)
	if err != nil {
		return nil, err
	}
	return lockFlockFile(f, path, mode)
}

func lockFlockFile(f *os.File, path string, mode LockMode) (LockHandle, error) {
	how := unix.LOCK_EX | unix.LOCK_NB
	if mode == LockShared {
		how = unix.LOCK_SH | unix.LOCK_NB
	}
	if err := unix.Flock(int(f.Fd()), how); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %s: %w", ErrLockContended, path, err)
		}
		return nil, fmt.Errorf("flock %q: %w", path, err)
	}
	return &fdLockHandle{
		f: f,
		unlock: func(file *os.File) error {
			return unix.Flock(int(file.Fd()), unix.LOCK_UN)
		},
	}, nil
}

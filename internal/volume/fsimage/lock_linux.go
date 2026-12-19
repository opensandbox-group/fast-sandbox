//go:build linux

package fsimage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

type ofdLocker struct{}

// NewOFDLocker returns a Locker backed by Linux open-file-description byte-range
// locks (fcntl F_OFD_SETLK), used by posix, nfs4, and cephfs drivers.
func NewOFDLocker() Locker {
	return ofdLocker{}
}

func (ofdLocker) Name() string { return "ofd" }

func (l ofdLocker) TryLock(path string, mode LockMode) (LockHandle, error) {
	f, err := openLockFile(path)
	if err != nil {
		return nil, err
	}
	return lockOFDFile(f, path, mode)
}

func (l ofdLocker) TryLockExisting(path string, mode LockMode) (LockHandle, error) {
	f, err := openExistingLockFile(path)
	if err != nil {
		return nil, err
	}
	return lockOFDFile(f, path, mode)
}

func lockOFDFile(f *os.File, path string, mode LockMode) (LockHandle, error) {
	flock := unix.Flock_t{
		Type:   ofdLockType(mode),
		Whence: io.SeekStart,
		Start:  0,
		Len:    0,
		Pid:    0, // Linux requires l_pid == 0 for F_OFD_SETLK.
	}
	if err := unix.FcntlFlock(f.Fd(), unix.F_OFD_SETLK, &flock); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EACCES) {
			return nil, fmt.Errorf("%w: %s: %w", ErrLockContended, path, err)
		}
		return nil, fmt.Errorf("fcntl F_OFD_SETLK %q: %w", path, err)
	}
	return &fdLockHandle{
		f: f,
		unlock: func(file *os.File) error {
			unlockFlock := unix.Flock_t{
				Type:   unix.F_UNLCK,
				Whence: io.SeekStart,
				Start:  0,
				Len:    0,
				Pid:    0,
			}
			return unix.FcntlFlock(file.Fd(), unix.F_OFD_SETLK, &unlockFlock)
		},
	}, nil
}

func (l ofdLocker) Lock(ctx context.Context, path string, mode LockMode) (LockHandle, error) {
	return pollLock(ctx, l, path, mode)
}

func ofdLockType(mode LockMode) int16 {
	if mode == LockShared {
		return unix.F_RDLCK
	}
	return unix.F_WRLCK
}

type flockLocker struct{}

// NewFlockLocker returns a Locker backed by BSD flock(2), used by FUSE drivers
// such as juicefs that propagate FUSE_FLOCK_LOCKS across nodes.
func NewFlockLocker() Locker {
	return flockLocker{}
}

func (flockLocker) Name() string { return "flock" }

func (l flockLocker) TryLock(path string, mode LockMode) (LockHandle, error) {
	f, err := openLockFile(path)
	if err != nil {
		return nil, err
	}
	return lockFlockFile(f, path, mode)
}

func (l flockLocker) TryLockExisting(path string, mode LockMode) (LockHandle, error) {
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

func (l flockLocker) Lock(ctx context.Context, path string, mode LockMode) (LockHandle, error) {
	return pollLock(ctx, l, path, mode)
}
